//! Every sync of a cache's data file, rotated data file and WAL goes through [`LocalSync::sync`], which latches the first failure
//! (`durability::SyncLatch`). Linux reports a write-back error once per open file and marks the pages clean, so the next `fsync` succeeds
//! without having written them: after one failure no later success says anything about those files, for as long as this cache is open.

use std::io;

use glidefs_kernels::durability::SyncLatch;
use parking_lot::{Mutex, RwLock};

/// Which file a sync is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncOf {
    Data,
    Rotated,
    Wal,
}

/// The one door to a cache's syncs, and its latch.
#[derive(Debug)]
pub struct LocalSync {
    export: String,
    latch: Mutex<SyncLatch>,
    /// Read-held from before a sync's syscall until its outcome is latched. A concurrent `fsync` of the same open file may consume the
    /// error and leave this one succeeding, so a success waits (write) for every sync then running before it reads the latch.
    in_flight: RwLock<()>,
    /// Test seam: the next sync of this file fails.
    #[cfg(any(test, feature = "test-utils"))]
    fail_next: Mutex<Option<SyncOf>>,
}

fn refused() -> io::Error {
    io::Error::other("a sync of the local cache failed earlier: nothing is durable locally until the cache is opened again")
}

impl LocalSync {
    pub fn new(export: &str) -> Self {
        LocalSync {
            export: export.to_string(),
            latch: Mutex::new(SyncLatch::new()),
            in_flight: RwLock::new(()),
            #[cfg(any(test, feature = "test-utils"))]
            fail_next: Mutex::new(None),
        }
    }

    /// Whether any sync of these files has failed since the cache was opened.
    pub fn failed(&self) -> bool {
        self.latch.lock().failed()
    }

    /// Run `syscall`, a sync of `of`. `Ok` only when no sync of these files has failed: this one, an earlier one or one that ran beside it.
    /// Once one has, nothing is synced any more. `syscall` takes no lock (a success waits for the others' syscalls).
    pub fn sync(&self, of: SyncOf, syscall: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        if self.failed() {
            return Err(refused());
        }
        {
            let _running = self.in_flight.read();
            #[cfg(any(test, feature = "test-utils"))]
            let syscall = move || {
                // Bound first: the seam's lock is not held across the syscall.
                let injected = self.fail_next.lock().take_if(|f| *f == of);
                match injected {
                    Some(_) => Err(io::Error::from_raw_os_error(libc::EIO)),
                    None => syscall(),
                }
            };
            let outcome = syscall();
            let first = {
                let mut latch = self.latch.lock();
                let was = latch.failed();
                latch.record(outcome.is_ok());
                !was && latch.failed()
            };
            if first && let Err(e) = &outcome {
                tracing::error!(
                    export = %self.export,
                    file = ?of,
                    error = %e,
                    "a sync of the local cache failed: every FLUSH, FUA write and checkpoint of this export fails until it is opened again; \
                     drain or detach it to save its data to the object store"
                );
            }
            // Not the syscall's own kind: an ENOSPC here is not a full cache a guest can free, the guest sees EIO.
            outcome.map_err(io::Error::other)?;
        }
        if !cfg!(feature = "mut_sync_claim_unfenced") {
            drop(self.in_flight.write());
        }
        if self.failed() { Err(refused()) } else { Ok(()) }
    }

    /// Test seam: the next sync of `of` fails with EIO.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn fail_next(&self, of: SyncOf) {
        *self.fail_next.lock() = Some(of);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::time::Duration;

    /// Red under `mut_failed_sync_forgotten`.
    #[test]
    fn a_failed_sync_is_never_forgotten() {
        let s = LocalSync::new("x");
        s.sync(SyncOf::Data, || Ok(())).unwrap();
        assert!(s.sync(SyncOf::Wal, || Err(io::Error::from_raw_os_error(libc::ENOSPC))).is_err_and(|e| e.kind() == io::ErrorKind::Other));
        for of in [SyncOf::Data, SyncOf::Rotated, SyncOf::Wal] {
            assert!(s.sync(of, || Ok(())).is_err(), "{of:?}");
        }
        assert!(s.failed());
    }

    /// Red under `mut_sync_claim_unfenced`: a sync that succeeds while another, which consumed the error, has not yet returned.
    #[test]
    fn a_success_beside_a_failing_sync_is_refused() {
        let s = Arc::new(LocalSync::new("x"));
        let (entered, is_in) = mpsc::channel();
        let (release, gate) = mpsc::channel::<()>();
        let failing = std::thread::spawn({
            let s = Arc::clone(&s);
            move || {
                s.sync(SyncOf::Data, || {
                    entered.send(()).unwrap();
                    gate.recv().unwrap();
                    Err(io::Error::from_raw_os_error(libc::EIO))
                })
            }
        });
        is_in.recv().unwrap();
        let (done, result) = mpsc::channel();
        let other = std::thread::spawn({
            let s = Arc::clone(&s);
            move || done.send(s.sync(SyncOf::Data, || Ok(())).is_ok()).unwrap()
        });
        let early = result.recv_timeout(Duration::from_millis(200));
        release.send(()).unwrap();
        assert!(failing.join().unwrap().is_err());
        other.join().unwrap();
        let ok = early.unwrap_or_else(|_| result.recv().unwrap());
        assert!(!ok, "the success was acknowledged before the failure was latched");
    }
}
