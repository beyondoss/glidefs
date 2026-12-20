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

use glidefs_kernels::attempts::{Next, Site, next_try};
use glidefs_kernels::device_map_kernel::{Load, SetAside, load_verdict, needs_write, written_after};

/// Devices that could not be taken down after their map write failed at registration (`glidefs_ublk_unregister_failures_total`): each is leaked.
pub static UNREGISTER_FAILURES: AtomicU64 = AtomicU64::new(0);
/// Changes the writer gave up on after its bounded retries (`glidefs_ublk_device_map_give_ups_total`): every flush waiting on them got an error.
pub static GIVE_UPS: AtomicU64 = AtomicU64::new(0);
/// Writes of the map that failed (each is retried with backoff; `glidefs_ublk_device_map_write_failures_total`).
pub static WRITE_FAILURES: AtomicU64 = AtomicU64::new(0);
/// Startup files that existed and could not be used, set aside (`glidefs_ublk_device_map_quarantined_total`).
pub static QUARANTINED: AtomicU64 = AtomicU64::new(0);
/// Stray temporary files of a crashed run that could not be removed at startup (`glidefs_ublk_device_map_stray_tmp_failures_total`): each stays on disk.
pub static STRAY_TMP_FAILURES: AtomicU64 = AtomicU64::new(0);

/// The previous run's `{export → device id}`, read once at startup. An absent file is a first start. A file that exists and cannot be read
/// or parsed is set aside as `<name>.corrupt` (so the next write cannot destroy the evidence), counted and logged at error, and the ids are
/// re-derived: the map only states a preferred id, and the kernel assigns one when it is absent or taken, so the exports come up with new
/// `/dev/ublkbN` numbers and nothing else is lost.
pub(crate) fn load(path: &Path) -> std::io::Result<HashMap<String, i32>> {
    remove_stray_tmps(path, &STRAY_TMP_FAILURES);
    let (absent, parsed) = match std::fs::read_to_string(path) {
        Ok(data) => (false, serde_json::from_str::<HashMap<String, i32>>(&data).map_err(|e| e.to_string())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (true, Err(e.to_string())),
        Err(e) => (false, Err(e.to_string())),
    };
    let verdict = load_verdict(absent, parsed.is_ok());
    match verdict {
        Load::Quarantine(aside) => {
            QUARANTINED.fetch_add(1, Ordering::Relaxed);
            set_aside(path, aside, &parsed.err().unwrap_or_default())?;
            Ok(HashMap::new())
        }
        Load::Use => Ok(parsed.unwrap_or_default()),
        // `Fresh`: no file.
        Load::Fresh => Ok(HashMap::new()),
    }
}

/// Performs the kernel's `Load::Quarantine` verdict: the unusable file is renamed to `<name>.corrupt`. Takes the go-ahead (`SetAside`, the payload of `Load::Quarantine`, built only inside `load_verdict`) as a parameter
/// (a listed performer type), so only a caller the kernel sent here can rename; any other verdict leaves the file alone.
fn set_aside(path: &Path, _go: SetAside, why: &str) -> std::io::Result<()> {
    let aside = path.with_file_name(format!("{}.corrupt", file_name(path)));
    // The evidence must survive: when it cannot be set aside the startup fails (the next write would destroy it).
    std::fs::rename(path, &aside).inspect_err(|e| {
        tracing::error!(path = %path.display(), aside = %aside.display(), error = %why, rename_error = %e, "ublk device map unusable and could not be set aside: refusing to start over it");
    })?;
    tracing::error!(path = %path.display(), aside = %aside.display(), error = %why, "ublk device map unusable: set aside; exports take new device ids");
    Ok(())
}

fn file_name(path: &Path) -> &str {
    path.file_name().and_then(|n| n.to_str()).unwrap_or("ublk_devices.json")
}

/// The temporary files the writes of this process hold right now (registered before the file exists, until the write is over). The stray sweep
/// holds this lock while it runs, so a write cannot start under it, and it never removes a file listed here (`is_stray`). Writes of another process are told apart by the pid in the name.
static IN_FLIGHT: parking_lot::Mutex<Vec<PathBuf>> = parking_lot::Mutex::new(Vec::new());

/// A registration in [`IN_FLIGHT`]; the write's tmp file is released when it drops.
struct InFlight(PathBuf);

#[cfg(test)]
impl InFlight {
    fn register(tmp: PathBuf) -> Self {
        IN_FLIGHT.lock().push(tmp.clone());
        InFlight(tmp)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        IN_FLIGHT.lock().retain(|p| p != &self.0);
    }
}

/// The directory a map file's siblings live in (`.` for a bare file name).
fn dir_of(path: &Path) -> &Path {
    match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    }
}

/// Whether process `pid` is alive in this pid namespace, by `stat` of `/proc/<pid>`. Only `NotFound` says it is gone: any other answer (`EACCES`
/// under `hidepid`, an I/O error) cannot say, so the pid reads as alive and its file is kept. Without a readable `/proc` (`/proc/self` does not
/// stat) nothing can be told either, so every pid reads as alive. A reused pid also reads as alive: a stray file is kept (a leak), never a live
/// write's file removed.
fn pid_alive(pid: u32) -> bool {
    pid_alive_with(pid, |p| std::fs::metadata(p).map(|_| ()))
}

/// [`pid_alive`] with the `stat` given (tests inject the errors `/proc` can answer).
fn pid_alive_with(pid: u32, stat: impl Fn(&Path) -> std::io::Result<()>) -> bool {
    if let Err(_no_proc) = stat(Path::new("/proc/self")) {
        return true;
    }
    match stat(Path::new(&format!("/proc/{pid}"))) {
        Ok(()) => true,
        Err(e) if cfg!(feature = "mut_pid_alive_exists_today") => {
            let _ = e;
            false // `Path::exists()`: every stat error reads as gone
        }
        Err(e) => e.kind() != std::io::ErrorKind::NotFound,
    }
}

/// A crash between creating a temporary file and renaming it leaves `<name>.<pid>.<n>.tmp` behind. The name is read into a class (`tmp_class`) and the
/// kernel's `tmp_sweeps` decides: it removes the files of that shape that no write of this process holds ([`IN_FLIGHT`], read under the lock the sweep keeps for its whole run) and whose `<pid>` is
/// not another live process. During a handoff the predecessor and the successor share the directory, so a predecessor's write in flight is kept
/// by the pid probe ([`pid_alive`]). What the proof covers is the decision over those three facts; that the facts are true (the name parse, the
/// registry, the probe) is shell code, tested here. A file that cannot be removed is counted in `failures` (production: [`STRAY_TMP_FAILURES`]).
pub(crate) fn remove_stray_tmps(path: &Path, failures: &AtomicU64) {
    remove_stray_tmps_with(path, failures, pid_alive);
}

/// [`remove_stray_tmps`] with the process-liveness probe given (tests stand in a second process).
fn remove_stray_tmps_with(path: &Path, failures: &AtomicU64, alive: impl Fn(u32) -> bool) {
    use glidefs_kernels::device_map_kernel::{TmpClass, tmp_class, tmp_sweeps};
    let dir = dir_of(path);
    let prefix = format!("{}.", file_name(path));
    let me = std::process::id();
    let held = IN_FLIGHT.lock();
    let Ok(rd) = std::fs::read_dir(dir) else { return };
    for e in rd.flatten() {
        let n = e.file_name();
        let n = n.to_string_lossy();
        let class = tmp_class(&n, &prefix);
        let in_flight = held.iter().any(|h| h.file_name() == Some(e.file_name().as_os_str()) && dir_of(h) == dir);
        // The probe is read for an owned name only; the decision (`tmp_sweeps`, proven) never lets it keep or remove a file that is not the map's own.
        let owner_alive = match class {
            TmpClass::Owned { pid } => alive(pid),
            TmpClass::Foreign => false,
        };
        if tmp_sweeps(class, me, owner_alive, in_flight) {
            if let Err(err) = std::fs::remove_file(e.path()) {
                if err.kind() != std::io::ErrorKind::NotFound && !cfg!(feature = "mut_stray_tmp_failure_silent") {
                    failures.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(path = %e.path().display(), error = %err, "stray ublk device-map temporary file could not be removed: it stays on disk");
                }
            }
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
    state: watch::Sender<State>,
    dirty: Arc<Notify>,
    writer: std::sync::Once,
}

/// What the writer has settled: changes up to `written` are on disk; changes up to `failed` (past `written`) were given up on.
#[derive(Clone)]
struct State {
    written: u64,
    failed: u64,
    error: Arc<str>,
}

/// The map could not be written: the change the caller waited on is not on disk.
#[derive(Debug, Clone)]
pub struct WriteError(Arc<str>);

impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ublk device map not written: {}", self.0)
    }
}

impl std::error::Error for WriteError {}

/// What a caller awaits, with the mutex dropped, to know its change is in the file.
pub struct Flush {
    state: Option<watch::Receiver<State>>,
    rev: u64,
}

impl Flush {
    /// Resolves `Ok` once a write covering the change landed, `Err` once the writer gave up on it (bounded retries).
    pub async fn wait(mut self) -> Result<(), WriteError> {
        let Some(rx) = self.state.as_mut() else { return Ok(()) };
        let rev = self.rev;
        let st = rx
            .wait_for(|s| glidefs_kernels::device_map_kernel::covered(s.written, rev) || s.failed >= rev)
            .await
            .map_err(|_| WriteError("the writer ended".into()))?;
        if glidefs_kernels::device_map_kernel::covered(st.written, rev) { Ok(()) } else { Err(WriteError(Arc::clone(&st.error))) }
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
            state: watch::channel(State { written: 0, failed: 0, error: Arc::from("") }).0,
            dirty: Arc::new(Notify::new()),
            writer: std::sync::Once::new(),
        })
    }

    /// A handle on everything recorded so far.
    pub(super) fn flush(self: &Arc<Self>) -> Flush {
        match self.path {
            Some(_) => Flush { state: Some(self.state.subscribe()), rev: self.latest.lock().rev },
            None => Flush { state: None, rev: 0 },
        }
    }

    /// Record the map's new content. Cheap: no I/O. Returns what to await for it to be written.
    pub(super) fn record(self: &Arc<Self>, ids: Vec<(String, i32)>) -> Flush {
        let Some(path) = self.path.clone() else {
            return Flush { state: None, rev: 0 };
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
                Flush { state: Some(self.state.subscribe()), rev }
            }
            // No runtime (a synchronous caller): one try, and the flush says how it went (no writer task to retry it).
            Err(_) => {
                let ids = self.latest.lock().ids.clone();
                match (self.write)(&path, &ids) {
                    Ok(()) => self.state.send_modify(|s| s.written = written_after(s.written, rev, true)),
                    Err(e) => {
                        note_failure(&path, &e);
                        self.state.send_modify(|s| {
                            s.failed = s.failed.max(rev);
                            s.error = Arc::from(e.to_string());
                        });
                    }
                }
                Flush { state: Some(self.state.subscribe()), rev }
            }
        }
    }
}

impl Drop for DeviceMap {
    fn drop(&mut self) {
        self.dirty.notify_one(); // the writer finds its map gone and ends
    }
}

pub(crate) fn note_failure(path: &Path, e: &std::io::Error) {
    WRITE_FAILURES.fetch_add(1, Ordering::Relaxed);
    tracing::error!(path = %path.display(), error = %e, "failed to persist ublk device map");
}

/// Write the map so a reader (a restart) sees the old file or the new one, never a torn one: a temporary file in the same directory, its
/// data fsynced, renamed over the map, and the directory fsynced so the rename itself survives a crash. `Ok` only when all of it happened.
pub(crate) fn write_file(path: &Path, ids: &[(String, i32)]) -> std::io::Result<()> {
    let map: HashMap<&str, i32> = ids.iter().map(|(n, d)| (n.as_str(), *d)).collect();
    let json = serde_json::to_vec(&map).map_err(std::io::Error::other)?;
    static NONCE: AtomicU64 = AtomicU64::new(0);
    // Unique per writer and per write, so two writers on one cache dir never share a temporary file.
    // The kernel names it in the one shape the startup sweep reads (`tmp_class`), so a crash leaves a file the sweep removes.
    let tmp = path.with_file_name(glidefs_kernels::device_map_kernel::tmp_name(&format!("{}.", file_name(path)), std::process::id(), NONCE.fetch_add(1, Ordering::Relaxed)));
    // Registered under the lock the sweep holds for its whole run, before the file exists: until the write is over the sweep leaves this file alone.
    IN_FLIGHT.lock().push(tmp.clone());
    let _held = InFlight(tmp.clone());
    let put = || -> std::io::Result<()> {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&json)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, path)?;
        std::fs::File::open(dir_of(path))?.sync_all()
    };
    put().inspect_err(|_| {
        let _ = std::fs::remove_file(&tmp);
    })
}

async fn write_loop(map: std::sync::Weak<DeviceMap>, dirty: Arc<Notify>, path: PathBuf, write: WriteFn) {
    let mut wait_ms = 0;
    let mut given_up = 0; // changes up to here were given up on; only a newer change is tried again
    let mut failed = 0; // failed tries of the snapshot in hand
    let mut tried = 0; // the snapshot `failed` counts
    loop {
        dirty.notified().await;
        loop {
            let Some(m) = map.upgrade() else { return };
            let (rev, ids) = {
                let l = m.latest.lock();
                (l.rev, l.ids.clone())
            };
            if !needs_write(rev, m.state.borrow().written) || rev <= given_up {
                break;
            }
            if rev != tried {
                (tried, failed) = (rev, 0);
            }
            let (p, w) = (path.clone(), Arc::clone(&write));
            let res = match tokio::task::spawn_blocking(move || w(&p, &ids)).await {
                Ok(r) => r,
                Err(e) => Err(std::io::Error::other(e)),
            };
            m.state.send_modify(|s| s.written = written_after(s.written, rev, res.is_ok()));
            match res {
                Ok(()) => (wait_ms, failed) = (0, 0),
                Err(e) => {
                    note_failure(&path, &e);
                    failed += 1;
                    if next_try(Site::DeviceMapWrite, failed, true) == Next::GiveUp {
                        // Visible failure: every flush on a change up to `rev` resolves with this error; a newer change starts afresh.
                        GIVE_UPS.fetch_add(1, Ordering::Relaxed);
                        tracing::error!(path = %path.display(), error = %e, tries = failed, "ublk device map not written: giving up on this change");
                        given_up = rev;
                        (wait_ms, failed) = (0, 0);
                        m.state.send_modify(|s| {
                            s.failed = rev;
                            s.error = Arc::from(e.to_string());
                        });
                        continue;
                    }
                    drop(m);
                    // The change is still unwritten (`written_after`): the next pass writes it again after the wait.
                    wait_ms = glidefs_kernels::ublk_admit_kernel::backoff_ms(wait_ms);
                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::spawn_gate::StdGated;
    use super::*;

    fn ids(n: i32) -> Vec<(String, i32)> {
        (0..n).map(|i| (format!("e{i}"), i)).collect()
    }


    /// A writer that fails its first `n` calls with ENOSPC-like errors, then writes for real.
    fn failing(n: u32) -> (WriteFn, Arc<AtomicU64>) {
        let calls = Arc::new(AtomicU64::new(0));
        let c = Arc::clone(&calls);
        let w: WriteFn = Arc::new(move |p, ids| {
            if c.fetch_add(1, Ordering::SeqCst) < u64::from(n) { Err(std::io::Error::other("no space left")) } else { write_file(p, ids) }
        });
        (w, calls)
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

    /// `device_map_kernel::covered`: a flush is not resolved before the write of its change lands (unswept (no registered leg yet) `mut_flush_unwritten`).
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
        tokio::time::timeout(Duration::from_secs(10), map.flush().wait()).await.expect("the flush resolves").expect("the write landed");
        let written: HashMap<String, i32> = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(written.len(), 3);
    }

    /// `device_map_kernel::needs_write`: a change recorded while a write runs is written too, and its flush resolves (unswept (no registered leg yet)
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
            first.wait().await.unwrap();
            second.wait().await.unwrap();
            third.wait().await.unwrap();
        })
        .await
        .expect("every flush resolves");
        let on_disk: HashMap<String, i32> = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(on_disk.len(), 7, "the second write holds the newest snapshot");
        assert_eq!(started.load(Ordering::SeqCst), 2, "one write for the change in flight, one for everything that arrived meanwhile");
    }

    /// `device_map_kernel::written_after`: a write that fails marks nothing written; the writer retries and the map lands once the
    /// failure clears, and the flush resolves only then (unswept (no registered leg yet) `mut_failed_write_marked_written`: the flush resolves with no file).
    #[tokio::test]
    async fn a_failed_write_is_retried_and_the_map_lands() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let before = WRITE_FAILURES.load(Ordering::Relaxed);
        let (w, calls) = failing(3);
        let map = DeviceMap::with_writer(Some(path.clone()), w);
        let flush = map.record(ids(3));
        tokio::time::timeout(Duration::from_secs(10), flush.wait()).await.expect("resolves").expect("the retry landed it");
        assert_eq!(calls.load(Ordering::SeqCst), 4, "three failures, then the write");
        assert!(WRITE_FAILURES.load(Ordering::Relaxed) >= before + 3, "failed writes are counted");
        let written: HashMap<String, i32> = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(written.len(), 3);
    }

    /// The retries are bounded (`attempts::Site::DeviceMapWrite`): a write that never lands gives every waiting flush an error, counted,
    /// and a newer change starts afresh and lands once the failure clears.
    #[tokio::test]
    async fn a_write_that_never_lands_fails_every_waiter_and_a_newer_change_starts_afresh() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let g0 = GIVE_UPS.load(Ordering::Relaxed);
        let bound = u32::try_from(glidefs_kernels::attempts::bound(Site::DeviceMapWrite)).unwrap();
        let (w, calls) = failing(bound);
        let map = DeviceMap::with_writer(Some(path.clone()), w);
        let a = map.record(ids(1));
        let b = map.record(ids(2));
        let ea = tokio::time::timeout(Duration::from_secs(30), a.wait()).await.expect("the waiter is answered, not hung").unwrap_err();
        assert!(ea.to_string().contains("no space left"), "{ea}");
        assert!(tokio::time::timeout(Duration::from_secs(30), b.wait()).await.expect("answered").is_err());
        assert_eq!(calls.load(Ordering::SeqCst), u64::from(bound), "exactly the bound's tries, no more");
        assert!(GIVE_UPS.load(Ordering::Relaxed) > g0, "the give-up is counted");
        assert!(!path.exists());
        // A later flush on the same change fails too (it is not on disk); a newer change is tried afresh and lands.
        assert!(map.flush().wait().await.is_err());
        let c = map.record(ids(4));
        tokio::time::timeout(Duration::from_secs(10), c.wait()).await.expect("resolves").expect("the new change landed");
        let written: HashMap<String, i32> = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(written.len(), 4);
    }

    /// No runtime (a synchronous caller): a failed write is an error from the flush, never `Ok`.
    #[test]
    fn a_failed_synchronous_write_is_an_error_not_ok() {
        let dir = tempfile::tempdir().unwrap();
        let (w, _) = failing(1);
        let map = DeviceMap::with_writer(Some(dir.path().join("ublk_devices.json")), w);
        let flush = map.record(ids(2));
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        assert!(rt.block_on(flush.wait()).is_err(), "the write failed");
        assert!(rt.block_on(map.flush().wait()).is_err(), "and a later flush does not wait forever or say Ok");
        rt.block_on(map.record(ids(3)).wait()).expect("the next change writes the whole map");
    }

    /// A failed write never touches the previous file: here the map's name is a directory, so the rename fails after the temporary file
    /// was written; the old content is untouched and no temporary file is left.
    #[tokio::test]
    async fn a_failed_write_leaves_the_previous_map_whole_and_no_tmp() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("old"), "x").unwrap();
        let map = DeviceMap::new(Some(path.clone()));
        assert!(tokio::time::timeout(Duration::from_secs(30), map.record(ids(2)).wait()).await.unwrap().is_err());
        assert_eq!(std::fs::read_to_string(path.join("old")).unwrap(), "x");
        let tmps = std::fs::read_dir(dir.path()).unwrap().flatten().filter(|e| e.file_name().to_string_lossy().ends_with(".tmp")).count();
        assert_eq!(tmps, 0, "no temporary file is left behind");
    }

    /// `device_map_kernel::load_verdict`: an absent file is a first start; a map is used; a file that does not parse is set aside and
    /// counted, never silently taken for an empty map (unswept (no registered leg yet) `mut_corrupt_is_fresh`: nothing is set aside or counted).
    #[test]
    fn a_corrupt_device_map_is_quarantined_not_taken_for_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        assert!(load(&path).unwrap().is_empty());
        std::fs::write(&path, r#"{"a":1,"b":2}"#).unwrap();
        assert_eq!(load(&path).unwrap().len(), 2);
        let q0 = QUARANTINED.load(Ordering::Relaxed);
        std::fs::write(&path, r#"{"a":1,"b"#).unwrap(); // torn
        assert!(load(&path).unwrap().is_empty());
        assert!(QUARANTINED.load(Ordering::Relaxed) > q0, "a torn file is counted");
        assert!(!path.exists(), "and set aside");
        assert_eq!(std::fs::read_to_string(dir.path().join("ublk_devices.json.corrupt")).unwrap(), r#"{"a":1,"b"#);
    }

    /// The evidence is never destroyed: when the unusable file cannot be set aside, startup fails and the file stays.
    #[test]
    fn an_unusable_map_that_cannot_be_set_aside_fails_the_load_and_stays() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        std::fs::write(&path, "torn{").unwrap();
        std::fs::create_dir(dir.path().join("ublk_devices.json.corrupt")).unwrap();
        std::fs::write(dir.path().join("ublk_devices.json.corrupt/x"), "y").unwrap();
        assert!(load(&path).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "torn{");
    }

    /// `mut_stray_tmp_failure_silent`: a stray temporary file that cannot be removed is counted, not left on disk unnoticed.
    #[test]
    fn a_stray_tmp_that_cannot_be_removed_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let stray = dir.path().join("ublk_devices.json.2000000000.3.tmp");
        std::fs::create_dir(&stray).unwrap();
        std::fs::write(stray.join("x"), "y").unwrap(); // remove_file on a directory fails
        let failures = AtomicU64::new(0); // this test's own counter: no parallel test can move it
        remove_stray_tmps_with(&path, &failures, |_| false);
        assert_eq!(failures.load(Ordering::Relaxed), 1, "the failure is counted");
        assert!(stray.exists());
    }

    /// `mut_stray_ignores_in_flight`: the sweep never removes the temporary file a write of this process holds, and removes it once the write is over.
    #[test]
    fn a_sweep_leaves_the_tmp_file_a_write_holds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let held = dir.path().join(format!("ublk_devices.json.{}.1.tmp", std::process::id()));
        std::fs::write(&held, "half").unwrap();
        let guard = InFlight::register(held.clone());
        remove_stray_tmps_with(&path, &AtomicU64::new(0), |_| false);
        assert!(held.exists(), "a write in flight keeps its file");
        drop(guard);
        remove_stray_tmps_with(&path, &AtomicU64::new(0), |_| false);
        assert!(!held.exists(), "a file no write holds is stray");
    }

    /// `mut_pid_alive_exists_today`: only `NotFound` on `/proc/<pid>` says the owner is gone; a stat that fails otherwise (`EACCES` under `hidepid`)
    /// reads it alive, so its in-flight file is kept.
    #[test]
    fn a_pid_whose_proc_entry_cannot_be_statted_reads_alive() {
        use std::io::{Error, ErrorKind};
        let stat = |err: Option<ErrorKind>| move |p: &Path| match err {
            Some(k) if p != Path::new("/proc/self") => Err(Error::from(k)),
            _ => Ok(()),
        };
        assert!(pid_alive_with(7, stat(None)), "present");
        assert!(!pid_alive_with(7, stat(Some(ErrorKind::NotFound))), "gone");
        assert!(pid_alive_with(7, stat(Some(ErrorKind::PermissionDenied))), "hidepid: cannot tell, keep");
        assert!(pid_alive_with(7, stat(Some(ErrorKind::Other))), "I/O error: cannot tell, keep");
        assert!(pid_alive_with(7, |_| Err(Error::from(ErrorKind::NotFound))), "no /proc at all: every pid reads alive");
        assert!(pid_alive(std::process::id()), "this process is alive");
    }

    /// `mut_stray_ignores_other_process`: during a handoff the predecessor (a second process, its pid alive) is mid-write while the successor's
    /// startup sweeps the shared directory: its file stays; once that process is gone the file is stray.
    #[test]
    fn a_sweep_leaves_the_tmp_file_another_live_process_holds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let theirs = dir.path().join("ublk_devices.json.4242.1.tmp");
        std::fs::write(&theirs, "half").unwrap();
        remove_stray_tmps_with(&path, &AtomicU64::new(0), |pid| pid == 4242);
        assert!(theirs.exists(), "a live predecessor's write keeps its file");
        remove_stray_tmps_with(&path, &AtomicU64::new(0), |_| false);
        assert!(!theirs.exists(), "its file is stray once it is gone");
    }

    /// A temporary an earlier write of THIS process left (its failed cleanup) is stray though the pid probe answers alive for it: this process is not
    /// "another live process". Red under `mut_tmp_own_pid_is_live`.
    #[test]
    fn a_sweep_removes_the_tmp_file_an_earlier_write_of_this_process_left() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let mine = dir.path().join(format!("ublk_devices.json.{}.9.tmp", std::process::id()));
        std::fs::write(&mine, "half").unwrap();
        remove_stray_tmps_with(&path, &AtomicU64::new(0), |_| true);
        assert!(!mine.exists(), "this process's own leftover is stray");
    }

    /// The real probe: a child process that is running keeps its tmp file; once it has exited and been reaped the file is stray.
    #[test]
    fn the_pid_probe_tells_a_running_process_from_a_gone_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let mut child = std::process::Command::new("sleep").arg("60").spawn_gated().unwrap();
        let theirs = dir.path().join(format!("ublk_devices.json.{}.1.tmp", child.id()));
        std::fs::write(&theirs, "half").unwrap();
        remove_stray_tmps(&path, &AtomicU64::new(0));
        assert!(theirs.exists(), "a running process keeps its file");
        child.kill().unwrap();
        child.wait().unwrap();
        remove_stray_tmps(&path, &AtomicU64::new(0));
        assert!(!theirs.exists(), "a reaped process's file is stray");
    }

    /// Names that are not `<map>.<pid>.<n>.tmp` are never the sweep's to remove.
    #[test]
    fn a_sweep_removes_only_names_of_the_tmp_shape() {
        use glidefs_kernels::device_map_kernel::{TmpClass, tmp_class};
        assert_eq!(tmp_class("m.json.7.3.tmp", "m.json."), TmpClass::Owned { pid: 7 });
        for bad in ["m.json", "m.json.corrupt", "m.json.7.tmp", "m.json.x.3.tmp", "m.json.7.y.tmp", "other.7.3.tmp"] {
            assert_eq!(tmp_class(bad, "m.json."), TmpClass::Foreign, "{bad}");
        }
    }

    /// A crash between create and rename leaves a temporary file; startup removes it.
    #[test]
    fn a_stray_tmp_is_removed_at_startup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ublk_devices.json");
        let stray = dir.path().join("ublk_devices.json.2000000000.3.tmp");
        std::fs::write(&stray, "half").unwrap();
        assert!(load(&path).unwrap().is_empty());
        assert!(!stray.exists());
    }

    /// Without a cache dir nothing is written and nothing waits.
    #[tokio::test]
    async fn no_cache_dir_no_wait() {
        let map = DeviceMap::new(None);
        tokio::time::timeout(Duration::from_secs(1), map.record(ids(2)).wait()).await.unwrap().unwrap();
    }
}
