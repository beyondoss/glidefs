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
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{Notify, watch};

struct Snapshot {
    /// Counts changes; a write of generation `g` holds every change up to `g`.
    rev: u64,
    ids: Vec<(String, i32)>,
}

pub(super) struct DeviceMap {
    path: Option<PathBuf>,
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
        Arc::new(Self {
            path,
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
                    rt.spawn(write_loop(Arc::downgrade(self), Arc::clone(&self.dirty), path));
                });
                self.dirty.notify_one();
                Flush { written: Some(self.written.subscribe()), rev }
            }
            // No runtime (a synchronous caller): write now, as before.
            Err(_) => {
                write_file(&path, &self.latest.lock().ids);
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

fn write_file(path: &std::path::Path, ids: &[(String, i32)]) {
    let map: HashMap<&str, i32> = ids.iter().map(|(n, d)| (n.as_str(), *d)).collect();
    match serde_json::to_string(&map) {
        Ok(json) => {
            if let Err(e) = std::fs::write(path, json) {
                tracing::warn!(path = %path.display(), error = %e, "failed to persist ublk device map");
            }
        }
        Err(e) => tracing::warn!(error = %e, "failed to serialize ublk device map"),
    }
}

async fn write_loop(map: std::sync::Weak<DeviceMap>, dirty: Arc<Notify>, path: PathBuf) {
    loop {
        dirty.notified().await;
        loop {
            let Some(m) = map.upgrade() else { return };
            let (rev, ids) = {
                let l = m.latest.lock();
                (l.rev, l.ids.clone())
            };
            if !glidefs_kernels::device_map_kernel::needs_write(rev, *m.written.borrow()) {
                break;
            }
            let p = path.clone();
            let _ = tokio::task::spawn_blocking(move || write_file(&p, &ids)).await;
            m.written.send_replace(rev);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn ids(n: i32) -> Vec<(String, i32)> {
        (0..n).map(|i| (format!("e{i}"), i)).collect()
    }

    /// `device_map_kernel::covered`: a flush is not resolved before the write of its change lands (red under `mut_flush_unwritten`).
    /// The file is a FIFO with no reader, so the writer cannot finish until the test opens it.
    #[tokio::test]
    async fn a_flush_waits_for_the_file_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        assert!(std::process::Command::new("mkfifo").arg(&path).status().unwrap().success());
        let map = DeviceMap::new(Some(path.clone()));
        let flush = map.record(ids(3));
        let waited = tokio::time::timeout(Duration::from_millis(300), flush.wait()).await;
        assert!(waited.is_err(), "the flush resolved before its change was written");
        // Release the writer: the same flush, taken again, resolves once the write lands.
        let reader = std::thread::spawn({
            let path = path.clone();
            move || std::fs::read_to_string(path).unwrap()
        });
        tokio::time::timeout(Duration::from_secs(10), map.flush().wait()).await.expect("the write lands and the flush resolves");
        let written: HashMap<String, i32> = serde_json::from_str(&reader.join().unwrap()).unwrap();
        assert_eq!(written.len(), 3);
    }

    /// `device_map_kernel::needs_write`: a change recorded while a write runs is written too, and its flush resolves (red under
    /// `mut_writer_stops_early`). The first write is held open on a FIFO while two more changes arrive.
    #[tokio::test]
    async fn a_change_that_arrives_during_a_write_is_written_too() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        assert!(std::process::Command::new("mkfifo").arg(&path).status().unwrap().success());
        let map = DeviceMap::new(Some(path.clone()));
        let first = map.record(ids(1));
        tokio::time::sleep(Duration::from_millis(200)).await; // the writer holds change 1 and blocks opening the file
        let second = map.record(ids(5));
        let third = map.record(ids(7));
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn({
            let path = path.clone();
            move || {
                for _ in 0..2 {
                    let _ = tx.send(std::fs::read_to_string(&path).unwrap());
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            first.wait().await;
            second.wait().await;
            third.wait().await;
        })
        .await
        .expect("every flush resolves");
        let one: HashMap<String, i32> = serde_json::from_str(&rx.recv().unwrap()).unwrap();
        let two: HashMap<String, i32> = serde_json::from_str(&rx.recv_timeout(Duration::from_secs(10)).unwrap()).unwrap();
        assert_eq!((one.len(), two.len()), (1, 7), "the second write holds the newest snapshot");
    }

    /// Without a cache dir nothing is written and nothing waits.
    #[tokio::test]
    async fn no_cache_dir_no_wait() {
        let map = DeviceMap::new(None);
        tokio::time::timeout(Duration::from_secs(1), map.record(ids(2)).wait()).await.unwrap();
    }
}
