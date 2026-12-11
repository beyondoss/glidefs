//! The device-id map (`ublk_devices.json`): written off the `UblkServer` mutex, one write for every change that arrived while the
//! last one ran.
//!
//! `persist_devices` used to rewrite the whole file with `std::fs::write` while holding the router's global `UblkServer` mutex, on
//! every add and every delete: 7.8 ms (add) and 9.5 ms (take) on average at 50 creates/s on ext4, p95 44 ms, so 23.8 s of a 31 s
//! window the mutex was held for file writes, and a create waited p50 311 ms / p95 3.8 s for it. The mutex now only records the
//! change (a copy of the id map and a generation) and a writer task, outside it, writes the newest snapshot. A caller that must
//! not answer before its change is on disk (an add's 201, a delete's kill) awaits [`Flush::wait`] after dropping the mutex, so
//! the file still names every device a caller has been told exists, and no longer names one a caller has been told is gone.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, watch};

use glidefs_kernels::device_map_kernel::{Load, load_verdict, needs_write, written_after};

/// Writes of the map that failed (each is retried with backoff; `glidefs_ublk_device_map_write_failures_total`).
pub static WRITE_FAILURES: AtomicU64 = AtomicU64::new(0);
/// Startup files that existed and could not be used, set aside (`glidefs_ublk_device_map_quarantined_total`).
pub static QUARANTINED: AtomicU64 = AtomicU64::new(0);

/// The previous run's `{export → device id}`, read once at startup. An absent file is a first start. A file that exists and cannot be read
/// or parsed is set aside as `<name>.corrupt` (so the next write cannot destroy the evidence), counted and logged at error, and the ids are
/// re-derived: the map only states a preferred id, and the kernel assigns one when it is absent or taken, so the exports come up with new
/// `/dev/ublkbN` numbers and nothing else is lost.
pub(super) fn load(path: &Path) -> HashMap<String, i32> {
    let (absent, parsed) = match std::fs::read_to_string(path) {
        Ok(data) => (false, serde_json::from_str::<HashMap<String, i32>>(&data).map_err(|e| e.to_string())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (true, Err(e.to_string())),
        Err(e) => (false, Err(e.to_string())),
    };
    match load_verdict(absent, parsed.is_ok()) {
        Load::Fresh => HashMap::new(),
        Load::Use => parsed.unwrap_or_default(),
        Load::Quarantine => {
            QUARANTINED.fetch_add(1, Ordering::Relaxed);
            let aside = path.with_file_name(format!("{}.corrupt", path.file_name().and_then(|n| n.to_str()).unwrap_or("ublk_devices.json")));
            let moved = std::fs::rename(path, &aside);
            tracing::error!(
                path = %path.display(), aside = %aside.display(), error = %parsed.err().unwrap_or_default(), set_aside = moved.is_ok(),
                "ublk device map unusable: set aside; exports take new device ids"
            );
            HashMap::new()
        }
    }
}

struct Snapshot {
    /// Counts changes; a write of generation `g` holds every change up to `g`.
    rev: u64,
    ids: Vec<(String, i32)>,
}

type WriteFn = Arc<dyn Fn(&Path, &[(String, i32)]) -> std::io::Result<()> + Send + Sync>;

pub(super) struct DeviceMap {
    path: Option<PathBuf>,
    write: WriteFn,
    latest: parking_lot::Mutex<Snapshot>,
    written: watch::Sender<u64>,
    dirty: Arc<Notify>,
    writer: std::sync::Once,
}

/// What a caller awaits, with the mutex dropped, to know its change is in the file.
pub struct Flush {
    written: Option<watch::Receiver<u64>>,
    rev: u64,
}

impl Flush {
    pub async fn wait(mut self) {
        if let Some(rx) = self.written.as_mut() {
            let rev = self.rev;
            let _ = rx.wait_for(|w| glidefs_kernels::device_map_kernel::covered(*w, rev)).await;
        }
    }
}

impl DeviceMap {
    pub(super) fn new(path: Option<PathBuf>) -> Arc<Self> {
        Self::with_writer(path, Arc::new(write_file))
    }

    /// `new` with the file write replaced (tests hold a write open to see what arrives meanwhile).
    fn with_writer(path: Option<PathBuf>, write: WriteFn) -> Arc<Self> {
        Arc::new(Self {
            path,
            write,
            latest: parking_lot::Mutex::new(Snapshot { rev: 0, ids: Vec::new() }),
            written: watch::channel(0).0,
            dirty: Arc::new(Notify::new()),
            writer: std::sync::Once::new(),
        })
    }

    /// A handle on everything recorded so far.
    pub(super) fn flush(self: &Arc<Self>) -> Flush {
        match self.path {
            Some(_) => Flush { written: Some(self.written.subscribe()), rev: self.latest.lock().rev },
            None => Flush { written: None, rev: 0 },
        }
    }

    /// Record the map's new content. Cheap: no I/O. Returns what to await for it to be written.
    pub(super) fn record(self: &Arc<Self>, ids: Vec<(String, i32)>) -> Flush {
        let Some(path) = self.path.clone() else {
            return Flush { written: None, rev: 0 };
        };
        let rev = {
            let mut l = self.latest.lock();
            l.rev += 1;
            l.ids = ids;
            l.rev
        };
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => {
                self.writer.call_once(|| {
                    rt.spawn(write_loop(Arc::downgrade(self), Arc::clone(&self.dirty), path, Arc::clone(&self.write)));
                });
                self.dirty.notify_one();
                Flush { written: Some(self.written.subscribe()), rev }
            }
            // No runtime (a synchronous caller): write now, as before.
            Err(_) => {
                let ids = self.latest.lock().ids.clone();
                if let Err(e) = (self.write)(&path, &ids) {
                    note_failure(&path, &e); // no writer task to retry: the next change rewrites the whole map
                }
                Flush { written: None, rev }
            }
        }
    }
}

impl Drop for DeviceMap {
    fn drop(&mut self) {
        self.dirty.notify_one(); // the writer finds its map gone and ends
    }
}

fn note_failure(path: &Path, e: &std::io::Error) {
    WRITE_FAILURES.fetch_add(1, Ordering::Relaxed);
    tracing::error!(path = %path.display(), error = %e, "failed to persist ublk device map");
}

/// Write the map so a reader (a restart) sees the old file or the new one, never a torn one: a temporary file in the same directory, its
/// data fsynced, renamed over the map, and the directory fsynced so the rename itself survives a crash. `Ok` only when all of it happened.
fn write_file(path: &Path, ids: &[(String, i32)]) -> std::io::Result<()> {
    let map: HashMap<&str, i32> = ids.iter().map(|(n, d)| (n.as_str(), *d)).collect();
    let json = serde_json::to_vec(&map).map_err(std::io::Error::other)?;
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("ublk_devices.json");
    let tmp = path.with_file_name(format!("{name}.tmp"));
    let put = || -> std::io::Result<()> {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&json)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, path)?;
        let dir = match path.parent() {
            Some(d) if !d.as_os_str().is_empty() => d,
            _ => Path::new("."),
        };
        std::fs::File::open(dir)?.sync_all()
    };
    put().inspect_err(|_| {
        let _ = std::fs::remove_file(&tmp);
    })
}

async fn write_loop(map: std::sync::Weak<DeviceMap>, dirty: Arc<Notify>, path: PathBuf, write: WriteFn) {
    let mut wait_ms = 0;
    loop {
        dirty.notified().await;
        loop {
            let Some(m) = map.upgrade() else { return };
            let (rev, ids) = {
                let l = m.latest.lock();
                (l.rev, l.ids.clone())
            };
            if !needs_write(rev, *m.written.borrow()) {
                break;
            }
            let (p, w) = (path.clone(), Arc::clone(&write));
            let res = match tokio::task::spawn_blocking(move || w(&p, &ids)).await {
                Ok(r) => r,
                Err(e) => Err(std::io::Error::other(e)),
            };
            let after = written_after(*m.written.borrow(), rev, res.is_ok());
            m.written.send_replace(after);
            drop(m);
            match res {
                Ok(()) => wait_ms = 0,
                Err(e) => {
                    note_failure(&path, &e);
                    // The change is still unwritten (`written_after`), so the next pass writes it again after the wait; a flush waiting
                    // on it stays unresolved until a write lands.
                    wait_ms = glidefs_kernels::ublk_admit_kernel::backoff_ms(wait_ms);
                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(n: i32) -> Vec<(String, i32)> {
        (0..n).map(|i| (format!("e{i}"), i)).collect()
    }

    /// A writer that blocks inside the write until the test sends on `go`, then writes for real.
    fn gated() -> (WriteFn, std::sync::mpsc::Sender<()>, Arc<AtomicU64>) {
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let go_rx = std::sync::Mutex::new(go_rx);
        let started = Arc::new(AtomicU64::new(0));
        let s = Arc::clone(&started);
        let w: WriteFn = Arc::new(move |p, ids| {
            s.fetch_add(1, Ordering::SeqCst);
            go_rx.lock().unwrap().recv().unwrap();
            write_file(p, ids)
        });
        (w, go_tx, started)
    }

    /// `device_map_kernel::covered`: a flush is not resolved before the write of its change lands (red under `mut_flush_unwritten`).
    /// The write is held open until the test releases it.
    #[tokio::test]
    async fn a_flush_waits_for_the_file_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let (w, go, _) = gated();
        let map = DeviceMap::with_writer(Some(path.clone()), w);
        let flush = map.record(ids(3));
        let waited = tokio::time::timeout(Duration::from_millis(300), flush.wait()).await;
        assert!(waited.is_err(), "the flush resolved before its change was written");
        go.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), map.flush().wait()).await.expect("the write lands and the flush resolves");
        let written: HashMap<String, i32> = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(written.len(), 3);
    }

    /// `device_map_kernel::needs_write`: a change recorded while a write runs is written too, and its flush resolves (red under
    /// `mut_writer_stops_early`). The first write is held open while two more changes arrive.
    #[tokio::test]
    async fn a_change_that_arrives_during_a_write_is_written_too() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let (w, go, started) = gated();
        let map = DeviceMap::with_writer(Some(path.clone()), w);
        let first = map.record(ids(1));
        while started.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await; // the writer holds change 1 inside its write
        }
        let second = map.record(ids(5));
        let third = map.record(ids(7));
        go.send(()).unwrap();
        go.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            first.wait().await;
            second.wait().await;
            third.wait().await;
        })
        .await
        .expect("every flush resolves");
        let on_disk: HashMap<String, i32> = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(on_disk.len(), 7, "the second write holds the newest snapshot");
        assert_eq!(started.load(Ordering::SeqCst), 2, "one write for the change in flight, one for everything that arrived meanwhile");
    }

    /// `device_map_kernel::written_after`: a write that fails marks nothing written; the writer retries and the map lands once the
    /// failure clears, and the flush resolves only then (red under `mut_failed_write_marked_written`: the flush resolves with no file).
    #[tokio::test]
    async fn a_failed_write_is_retried_and_the_map_lands() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("cache");
        let path = sub.join("ublk_devices.json");
        let before = WRITE_FAILURES.load(Ordering::Relaxed);
        let map = DeviceMap::new(Some(path.clone()));
        let flush = map.record(ids(3));
        // The directory is missing, so every write fails.
        let waited = tokio::time::timeout(Duration::from_millis(300), flush.wait()).await;
        assert!(waited.is_err(), "the flush resolved though the write failed");
        assert!(WRITE_FAILURES.load(Ordering::Relaxed) > before, "a failed write is counted");
        std::fs::create_dir(&sub).unwrap();
        tokio::time::timeout(Duration::from_secs(10), map.flush().wait()).await.expect("the retry lands and the flush resolves");
        let written: HashMap<String, i32> = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(written.len(), 3);
        assert!(!sub.join("ublk_devices.json.tmp").exists(), "no temporary file is left behind");
    }

    /// A failed write never touches the previous file (the write goes to a temporary file and is renamed over it): here the temporary
    /// name is taken by a directory, so creating it fails, and the old map is still whole and unchanged.
    #[tokio::test]
    async fn a_failed_write_leaves_the_previous_map_whole() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        std::fs::write(&path, r#"{"old":7}"#).unwrap();
        std::fs::create_dir(dir.path().join("ublk_devices.json.tmp")).unwrap();
        let map = DeviceMap::new(Some(path.clone()));
        let flush = map.record(ids(2));
        assert!(tokio::time::timeout(Duration::from_millis(300), flush.wait()).await.is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), r#"{"old":7}"#, "the previous map is untouched");
        std::fs::remove_dir(dir.path().join("ublk_devices.json.tmp")).unwrap();
        tokio::time::timeout(Duration::from_secs(10), map.flush().wait()).await.expect("the retry lands");
        let written: HashMap<String, i32> = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(written.len(), 2);
    }

    /// `device_map_kernel::load_verdict`: an absent file is a first start; a map is used; a file that does not parse is set aside and
    /// counted, never silently taken for an empty map (red under `mut_corrupt_is_fresh`: nothing is set aside or counted).
    #[test]
    fn a_corrupt_device_map_is_quarantined_not_taken_for_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let q0 = QUARANTINED.load(Ordering::Relaxed);
        assert!(load(&path).is_empty());
        assert_eq!(QUARANTINED.load(Ordering::Relaxed), q0, "an absent file is a first start, not a fault");
        std::fs::write(&path, r#"{"a":1,"b":2}"#).unwrap();
        assert_eq!(load(&path).len(), 2);
        assert_eq!(QUARANTINED.load(Ordering::Relaxed), q0);
        std::fs::write(&path, r#"{"a":1,"b"#).unwrap(); // torn
        assert!(load(&path).is_empty());
        assert_eq!(QUARANTINED.load(Ordering::Relaxed), q0 + 1, "a torn file is counted");
        assert!(!path.exists(), "and set aside");
        assert_eq!(std::fs::read_to_string(dir.path().join("ublk_devices.json.corrupt")).unwrap(), r#"{"a":1,"b"#);
    }

    /// Without a cache dir nothing is written and nothing waits.
    #[tokio::test]
    async fn no_cache_dir_no_wait() {
        let map = DeviceMap::new(None);
        tokio::time::timeout(Duration::from_secs(1), map.record(ids(2)).wait()).await.unwrap();
    }
}
