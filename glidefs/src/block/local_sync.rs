//! Every sync of a cache's data file, rotated data file and WAL goes through [`LocalSync::sync`], which latches the first failure
//! (`durability::SyncLatch`). Linux reports a write-back error once per open file and marks the pages clean, so the next `fsync` succeeds
//! without having written them: after one failure no later success says anything about those files, until the machine restarts.
//!
//! The export's `.boot` file carries what the next open needs to know (`durability::open_trust`): the boot the cache was last opened in and the
//! boot a sync last failed in, each a sealed in-place record (`local_record::slot`) of the 36 bytes of `/proc/sys/kernel/random/boot_id`. A
//! damaged one is an error at the open. The first is written without a sync: a power cut that takes
//! it also changes the boot. The same write leaves the second slot as zeros (`local_record::mark_room`), so the mark a failed sync writes there
//! needs no new bytes on a full disk. It is written and synced when a sync fails; if that fails too the file is removed, and the next open
//! trusts only what a durable marker covers.

use std::fs::OpenOptions;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::block::local_record;
use crate::block::write_cache::CacheError;
use glidefs_kernels::durability::{self, SyncLatch, Trust};
use parking_lot::{Mutex, RwLock};

const BOOT_ID_BYTES: usize = 36;
const OPENED_AT: u64 = 0;
const SLOT_BYTES: usize = BOOT_ID_BYTES + local_record::SEAL_BYTES;
const FAILED_AT: u64 = SLOT_BYTES as u64;

/// The running boot's id; `None` when it cannot be read, which every open takes for another boot.
fn boot_id() -> Option<[u8; BOOT_ID_BYTES]> {
    let id = std::fs::read("/proc/sys/kernel/random/boot_id").ok()?;
    id.first_chunk().copied()
}

/// Which file a sync is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncOf {
    Data,
    Rotated,
    Wal,
}

#[cfg(test)]
thread_local! {
    /// Test seam: the syncs this thread asked for, in order.
    pub(crate) static SYNCED: std::cell::RefCell<Vec<SyncOf>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The one door to a cache's syncs, and its latch.
#[derive(Debug)]
pub struct LocalSync {
    export: String,
    /// The export's `.boot` file.
    record: PathBuf,
    boot: Option<[u8; BOOT_ID_BYTES]>,
    latch: Mutex<SyncLatch>,
    /// Held over every write and removal of the record, so an open's write cannot put back a record a failed sync dropped.
    record_lock: Mutex<()>,
    /// The record has said "opened in this boot": if it stops saying so, a failed sync dropped it.
    seen_record: AtomicBool,
    /// Another process may be syncing these files (a handoff), so every sync looks at the record.
    peer: AtomicBool,
    /// Read-held from before a sync's syscall until its outcome is latched. A concurrent `fsync` of the same open file may consume the
    /// error and leave this one succeeding, so a success waits (write) for every sync then running before it reads the latch.
    in_flight: RwLock<()>,
    /// Test seam: the next sync of this file fails.
    #[cfg(any(test, feature = "test-utils"))]
    fail_next: Mutex<Option<SyncOf>>,
    /// Test seam: the next sync says that it runs, then waits until it is told to go on.
    #[cfg(test)]
    hold_next: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    /// Test seam: writing the failed-sync mark fails.
    #[cfg(test)]
    fail_mark: AtomicBool,
}

fn refused() -> io::Error {
    io::Error::other("a sync of the local cache failed earlier: nothing is durable locally until the export is drained or the machine restarts")
}

impl LocalSync {
    pub fn new(export: &str, record: PathBuf) -> Self {
        LocalSync {
            export: export.to_string(),
            record,
            boot: boot_id(),
            latch: Mutex::new(SyncLatch::new()),
            record_lock: Mutex::new(()),
            seen_record: AtomicBool::new(false),
            peer: AtomicBool::new(false),
            in_flight: RwLock::new(()),
            #[cfg(any(test, feature = "test-utils"))]
            fail_next: Mutex::new(None),
            #[cfg(test)]
            hold_next: Mutex::new(None),
            #[cfg(test)]
            fail_mark: AtomicBool::new(false),
        }
    }

    /// What the record says of this boot: (the cache was opened in it, a sync failed in it). No record, or a slot a crash left unwritten,
    /// says neither; a record that cannot be read or does not check is an error.
    pub fn this_boot(&self) -> Result<(bool, bool), CacheError> {
        let Some(boot) = self.boot else { return Ok((false, false)) };
        let record = match std::fs::read(&self.record) {
            Ok(r) => r,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((false, false)),
            Err(e) => return Err(e.into()),
        };
        if glidefs_kernels::local_record::older_release(record.len() as u64, BOOT_ID_BYTES as u64, record.iter().all(|&b| b == 0)) {
            return Err(local_record::damaged(&self.record, "the boot record"));
        }
        let holds = |at: u64| -> Result<bool, CacheError> {
            Ok(local_record::slot(&record, at as usize, BOOT_ID_BYTES, &self.record, "the boot record")? == Some(&boot[..]))
        };
        let opened = holds(OPENED_AT)?;
        if opened {
            self.seen_record.store(true, Ordering::Release);
        }
        Ok((opened, holds(FAILED_AT)?))
    }

    /// A handoff has begun: until [`Self::take_over`], a sync also asks the record whether the other process failed one. Linux tells a failed
    /// write-back to every file description open at the time, not to one opened after it was reported (`errseq_t`): a successor that opens
    /// after the predecessor's failure hears nothing from its own syncs.
    pub fn share(&self) {
        self.peer.store(true, Ordering::Release);
    }

    /// The other process of the handoff is gone, or has stopped: one more look at what it left, then these files are this process's alone.
    pub fn take_over(&self) {
        self.look_again();
        self.peer.store(false, Ordering::Release);
    }

    fn look_again(&self) {
        let had_record = self.seen_record.load(Ordering::Acquire);
        // A record that cannot be read may hold the other process's failed-sync mark: taken for one.
        let (has_record, marked) = self.this_boot().unwrap_or_else(|e| {
            tracing::error!(export = %self.export, error = %e, "the boot record cannot be read: a sync is taken to have failed");
            (false, true)
        });
        let mut latch = self.latch.lock();
        let was = latch.failed();
        latch.look_again(marked, had_record, has_record);
        if !was && latch.failed() {
            tracing::error!(
                export = %self.export,
                "a sync of the local cache failed in the other process of a handoff: every FLUSH, FUA write and checkpoint of this export \
                 fails; drain or detach it to save its data to the object store"
            );
        }
    }

    /// Take the latch an open in `trust` starts with (`SyncLatch::reopened`), after the open's own syncs.
    pub fn reopen(&self, trust: Trust) {
        let reopened = SyncLatch::reopened(trust);
        if reopened.failed() {
            tracing::error!(
                export = %self.export,
                "a sync of the local cache failed earlier in this boot: every FLUSH, FUA write and checkpoint of this export fails; \
                 drain or detach it to save its data to the object store"
            );
            *self.latch.lock() = reopened;
        }
    }

    /// Record that the cache is open in this boot. Only once what an earlier boot left is recovered: from here the next open of this boot
    /// trusts the page cache. Nothing is written once a sync has failed (`durability::record_open_due`).
    pub fn record_open(&self) -> io::Result<()> {
        let _record = self.record_lock.lock();
        match self.boot {
            Some(boot) if durability::record_open_due(self.failed()) => {
                let file = self.write_record(&boot, OPENED_AT)?;
                // The mark's slot is made now, while the disk takes it (`local_record::mark_room`).
                let room = glidefs_kernels::local_record::mark_room(file.metadata()?.len(), FAILED_AT);
                file.write_all_at(&[0; SLOT_BYTES][..room as usize], 2 * FAILED_AT - room)?;
                self.seen_record.store(true, Ordering::Release);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn write_record(&self, boot: &[u8; BOOT_ID_BYTES], at: u64) -> io::Result<std::fs::File> {
        let file = OpenOptions::new().write(true).create(true).truncate(false).open(&self.record)?;
        file.write_all_at(&local_record::seal(boot), at)?;
        Ok(file)
    }

    /// Keep the failure for the next open of this boot. A record that may not survive is removed: an open then trusts only what a durable
    /// marker covers, and claims nothing it cannot read back.
    fn persist_failure(&self) {
        let _record = self.record_lock.lock();
        // With no boot id there is no mark to write, and a record an earlier process left must not outlive the failure.
        let marked = match self.boot {
            Some(boot) => self.write_mark(&boot),
            None => Err(io::Error::other("the boot id cannot be read")),
        };
        if !durability::record_is_dropped(self.latch.lock().failed(), marked.is_ok()) {
            return;
        }
        // A directory that refuses the unlink may still take a truncation, which says as much: nothing was opened in this boot.
        let dropped = match std::fs::remove_file(&self.record) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => OpenOptions::new().write(true).truncate(true).open(&self.record).map(drop),
            _ => Ok(()),
        };
        tracing::error!(export = %self.export, marked = ?marked, dropped = ?dropped, "could not record the failed sync for the next open");
    }

    fn write_mark(&self, boot: &[u8; BOOT_ID_BYTES]) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_mark.load(Ordering::Relaxed) {
            return Err(io::Error::from_raw_os_error(libc::ENOSPC));
        }
        self.write_record(boot, FAILED_AT)?.sync_data()
    }

    /// Whether a sync of these files has failed since the machine started.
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
            #[cfg(test)]
            SYNCED.with_borrow_mut(|s| s.push(of));
            #[cfg(any(test, feature = "test-utils"))]
            let syscall = move || {
                // Bound first: the seam's lock is not held across the syscall.
                let injected = self.fail_next.lock().take_if(|f| *f == of);
                match injected {
                    Some(_) => Err(io::Error::from_raw_os_error(libc::EIO)),
                    None => syscall(),
                }
            };
            #[cfg(test)]
            if let Some((runs, go_on)) = self.hold_next.lock().take() {
                runs.send(()).expect("the test waits for the sync");
                assert!(go_on.recv().is_err(), "released by a drop");
            }
            let outcome = syscall();
            let first = {
                let mut latch = self.latch.lock();
                let was = latch.failed();
                latch.record(outcome.is_ok());
                !was && latch.failed()
            };
            // Before the error is returned, and before a sync running beside this one reads the latch.
            if first {
                self.persist_failure();
            }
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
        if self.peer.load(Ordering::Acquire) {
            self.look_again();
        }
        if self.failed() { Err(refused()) } else { Ok(()) }
    }

    /// Test seam: the next sync of `of` fails with EIO.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn fail_next(&self, of: SyncOf) {
        *self.fail_next.lock() = Some(of);
    }

    /// Test seam: the next sync sends on the first channel once it runs, and goes on when the second one is dropped.
    #[cfg(test)]
    pub fn hold_next(&self) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (runs, seen) = std::sync::mpsc::channel();
        let (release, go_on) = std::sync::mpsc::channel();
        *self.hold_next.lock() = Some((runs, go_on));
        (seen, release)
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
        let dir = tempfile::TempDir::new().unwrap();
        let s = LocalSync::new("x", dir.path().join("x.boot"));
        s.sync(SyncOf::Data, || Ok(())).unwrap();
        assert!(s.sync(SyncOf::Wal, || Err(io::Error::from_raw_os_error(libc::ENOSPC))).is_err_and(|e| e.kind() == io::ErrorKind::Other));
        for of in [SyncOf::Data, SyncOf::Rotated, SyncOf::Wal] {
            assert!(s.sync(of, || Ok(())).is_err(), "{of:?}");
        }
        assert!(s.failed());
    }

    /// The next process of this boot reads the failure; a record that could not be written is gone, never left saying nothing failed.
    #[test]
    fn a_failed_sync_is_recorded_for_the_next_open() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("x.boot");
        let s = LocalSync::new("x", path.clone());
        assert_eq!(s.this_boot().unwrap(), (false, false), "no record is another boot");
        s.record_open().unwrap();
        assert_eq!(s.this_boot().unwrap(), (true, false));
        assert!(s.sync(SyncOf::Data, || Err(io::Error::from_raw_os_error(libc::EIO))).is_err());
        assert_eq!(LocalSync::new("x", path.clone()).this_boot().unwrap(), (true, true));
        std::fs::write(&path, [local_record::seal(&[b'0'; BOOT_ID_BYTES]), local_record::seal(&[b'0'; BOOT_ID_BYTES])].concat()).unwrap();
        assert_eq!(LocalSync::new("x", path.clone()).this_boot().unwrap(), (false, false), "another boot's record");

        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink("/dev/full", &path).unwrap();
        let s = LocalSync::new("x", path.clone());
        assert!(s.sync(SyncOf::Data, || Err(io::Error::from_raw_os_error(libc::EIO))).is_err());
        assert!(std::fs::symlink_metadata(&path).is_err(), "a record that cannot be written is removed");
        // A successor's takeover records its open after the latch is set: it must not put the record back without the mark.
        s.record_open().unwrap();
        assert!(std::fs::symlink_metadata(&path).is_err(), "a dropped record stays dropped");
    }

    /// Red under `mut_mark_has_no_room`: a full disk refuses a file that grows, and a daemon restarted there loses every write it answered when
    /// the mark of a failed sync cannot be written. The open makes the mark's slot, so the mark does not grow the file.
    #[test]
    fn the_failed_sync_mark_is_written_over_bytes_the_open_made() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("x.boot");
        let len = || std::fs::metadata(&path).unwrap().len();
        let s = LocalSync::new("x", path.clone());
        s.record_open().unwrap();
        assert_eq!(len(), 2 * FAILED_AT);
        fail(&s);
        assert_eq!(len(), 2 * FAILED_AT, "the mark grew the file");
        assert_eq!(LocalSync::new("x", path.clone()).this_boot().unwrap(), (true, true));
        // A later open of the same file does not write over what the second slot holds.
        LocalSync::new("x", path.clone()).record_open().unwrap();
        assert_eq!(LocalSync::new("x", path.clone()).this_boot().unwrap(), (true, true));
    }

    fn fail(s: &LocalSync) {
        assert!(s.sync(SyncOf::Data, || Err(io::Error::from_raw_os_error(libc::EIO))).is_err());
    }

    /// A handoff's two processes: the one that goes on refuses once the other has failed a sync, whether or not the other could mark it.
    /// Red under `mut_takeover_never_looks`.
    #[test]
    fn a_failed_sync_in_the_other_process_latches_this_one() {
        for mark_fails in [false, true] {
            let dir = tempfile::TempDir::new().unwrap();
            let path = dir.path().join("x.boot");
            let stays = LocalSync::new("x", path.clone());
            stays.record_open().unwrap();
            let other = LocalSync::new("x", path.clone());
            assert_eq!(other.this_boot().unwrap(), (true, false));
            other.fail_mark.store(mark_fails, Ordering::Relaxed);
            fail(&other);
            assert!(stays.sync(SyncOf::Data, || Ok(())).is_ok(), "alone, a sync asks nobody");
            stays.take_over();
            assert!(stays.failed(), "mark_fails={mark_fails}");
            stays.record_open().unwrap();
            assert_ne!(LocalSync::new("x", path).this_boot().unwrap(), (true, false), "the takeover did not write the failure away");
        }
    }

    /// Red under `mut_takeover_never_looks`: during a handoff a success is refused at once.
    #[test]
    fn a_shared_sync_asks_the_record() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("x.boot");
        let stays = LocalSync::new("x", path.clone());
        stays.record_open().unwrap();
        stays.share();
        assert!(stays.sync(SyncOf::Wal, || Ok(())).is_ok());
        fail(&LocalSync::new("x", path));
        assert!(stays.sync(SyncOf::Wal, || Ok(())).is_err());
    }

    /// A record that can be neither marked nor unlinked is emptied, and one an earlier process left goes even when this one reads no boot id.
    #[test]
    fn a_failure_that_cannot_be_marked_leaves_no_record_of_an_open() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("x.boot");
        let s = LocalSync::new("x", path.clone());
        s.record_open().unwrap();
        s.fail_mark.store(true, Ordering::Relaxed);
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        fail(&s);
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(LocalSync::new("x", path.clone()).this_boot().unwrap(), (false, false));

        let mut blind = LocalSync::new("x", path.clone());
        LocalSync::new("x", path.clone()).record_open().unwrap();
        blind.boot = None;
        fail(&blind);
        assert_eq!(LocalSync::new("x", path).this_boot().unwrap(), (false, false));
    }

    /// Red under `mut_sync_claim_unfenced`: a sync that succeeds while another, which consumed the error, has not yet returned.
    #[test]
    fn a_success_beside_a_failing_sync_is_refused() {
        let dir = tempfile::TempDir::new().unwrap();
        let s = Arc::new(LocalSync::new("x", dir.path().join("x.boot")));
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
