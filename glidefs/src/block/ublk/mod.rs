//! ublk transport layer — io_uring-based userspace block device (Linux 6.0+).
//!
//! Uses the `ublk_core` crate to register block devices in the kernel that route
//! I/O through io_uring to our [`BlockHandler`]. One ublk device per export.
//!
//! # Architecture
//!
//! - **UblkServer** manages per-export ublk devices
//! - **UblkDevice** handles a single block device: registration, per-queue
//!   I/O threads, and graceful teardown
//! - I/O dispatch reuses the same `BlockHandler` interface as NBD
//!
//! # Performance
//!
//! Compared to NBD:
//! - No socket overhead (shared memory via io_uring)
//! - No protocol serialization (fixed mmap'd descriptor array)
//! - Native multi-queue (per-CPU io_uring instances)
//! - Batched commit+fetch eliminates round-trips

pub mod buffer_pool;
pub mod device;
mod ffi_layout;
pub mod numa;
pub(crate) mod teardown;
mod worker_pool;
mod zc_pool;

use worker_pool::WorkerPool;

use crate::block::handler::BlockHandler;
pub use device::KernelFeatures;
use crate::block::device_map;
pub use device_map::{Flush, WriteError};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use glidefs_kernels::ublk_reserve_kernel::{self as reserve_kernel, Entry};

/// Reservations given back because their register failed (`Settle::Release`). Every one is also a visible error to the creator.
pub static RESERVATION_RELEASES: AtomicU64 = AtomicU64::new(0);
/// Reservations dropped without a settle: a register whose future was cancelled. The next operation on the table releases the name.
pub static RESERVATIONS_ABANDONED: AtomicU64 = AtomicU64::new(0);

/// Adds that hit their deadline (`ublk_reserve_kernel::deadline_step`): a register or a device-map write that did not end in time. Every one is also a visible
/// error to the creator, and the name has left `Pending` (the placed kernel device was deleted, the reservation settled).
pub static ADD_DEADLINES_EXPIRED: AtomicU64 = AtomicU64::new(0);

/// Registers that returned after their caller gave up on them and were cleaned up (a built device torn down, the name released): `Late::TearDownRelease`
/// or `Late::Release`. Each one follows an `ADD_DEADLINES_EXPIRED`.
pub static LATE_REGISTER_CLEANUPS: AtomicU64 = AtomicU64::new(0);

/// Leftover glidefs ublk devices the startup scan reclaimed (stopped and deleted: a `DEAD` one, or a `QUIESCED` one with no export to recover onto, or one whose
/// recovery failed). Each is logged at `warn` with its id and state.
pub static SCAN_RECLAIMED: AtomicU64 = AtomicU64::new(0);

/// Leftover glidefs ublk devices the startup scan chose to reclaim and could not delete (`STOP_DEV` or `DEL_DEV` failed, or the control device could
/// not be opened). Each is an `error` log; the device is still there.
pub static SCAN_RECLAIM_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Devices the startup scan found without glidefs's ownership mark and left alone (never stopped or deleted). Each is a `warn` log.
pub static SCAN_SKIPPED_UNOWNED: AtomicU64 = AtomicU64::new(0);

/// Reclaims the sweep dropped because the device at the id was no longer the one the scan chose (reused by another program, now serving, or being built by
/// this process): `reclaim_verdict` refused it. Each is a `warn` log; nothing was stopped or deleted.
pub static SCAN_RECLAIM_CHANGED: AtomicU64 = AtomicU64::new(0);

/// Parked glidefs devices the scan could not identify (their run file or control device cannot be read): left alone. Each is an `error` log.
pub static SCAN_UNKNOWN_DEVICES: AtomicU64 = AtomicU64::new(0);

/// Recoveries of a parked device that failed: the device stays parked and its export is withheld and retried. Each is an `error` log.
pub static RECOVER_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Default number of I/O queues per device.
const DEFAULT_NR_QUEUES: u16 = 1;

/// Persisted device mapping filename.
const DEVICE_MAP_FILE: &str = "ublk_devices.json";

/// Max simultaneous `UblkDevice::recover` calls during startup scan.
/// Each call holds one blocking thread for the duration of its kernel
/// control-plane work; tokio's default blocking pool is 512 so 16 is
/// comfortably below the cap while overlapping enough to amortise
/// per-device ioctl latency.
/// Concurrency cap for the recovery sweep. Each in-flight recovery
/// does one `UblkCtrl::new_simple` + `START_USER_RECOVERY` (kernel
/// ioctls on a spawn_blocking thread) plus a few `AddQueue` round-trips
/// to the worker pool. Each in-flight unit holds ~1 blocking thread
/// plus nr_queues mpsc messages — both cheap, so we lean on
/// parallelism to hit the 5s-for-1000-devices target. 64 = 64 ×
/// nr_queues=4 = 256 AddQueue in flight, well below the workers'
/// inbox capacity.
const RECOVERY_CONCURRENCY: usize = 64;

/// Max simultaneous `kill_dev`+`del_dev` ioctls during the orphan
/// sweep. Each runs in its own `spawn_blocking` thread.
const ORPHAN_SWEEP_CONCURRENCY: usize = 16;

/// Result of probing one candidate kernel ublk device during the
/// recovery scan. Built on a single blocking thread (CTRL_URING is
/// thread_local) and consumed by the async parallel `recover()` step.
struct ProbedDev {
    dev_id: i32,
    /// `dev_info.ublksrv_flags`: glidefs's ownership mark, or whatever another consumer wrote.
    mark: u64,
    state: u32,
    export_name: Option<String>,
    nr_queues: u16,
}

/// What the scan does with the probed devices. `kill` is the only list a device is deleted from, and it is complete before any recovery runs.
struct ScanPlan<H> {
    /// `(dev_id, export, handler, queues)`
    recover: Vec<(i32, String, H, u16)>,
    kill: Vec<i32>,
}

/// Ask `ublk_ctrl_kernel::scan_verdict` about every probed device. `held`: this process has or is building a device for the export;
/// `owed`: the node still owes it.
fn plan_scan<H>(
    probed: Vec<ProbedDev>,
    get_handler: impl Fn(&str) -> Option<H>,
    held: impl Fn(&str) -> bool,
    owed: impl Fn(&str) -> bool,
) -> ScanPlan<H> {
    use glidefs_kernels::ublk_ctrl_kernel::{scan_verdict, Scan};
    let mut plan = ScanPlan { recover: Vec::new(), kill: Vec::new() };
    for p in probed {
        let name = p.export_name.as_deref();
        // A device is placed when its JSON records an export that has a handler.
        let placed = p.export_name.clone().zip(name.and_then(&get_handler));
        match scan_verdict(p.mark, p.state, placed.is_some(), name.is_some_and(&held), name.is_some(), name.is_some_and(&owed)) {
            Scan::Foreign => {
                // No glidefs mark: another consumer's device, or one whose owner cannot be proven. Never stopped or deleted.
                SCAN_SKIPPED_UNOWNED.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(dev_id = p.dev_id, state = p.state, mark = p.mark, "ublk device does not carry glidefs's ownership mark; left alone");
            }
            Scan::Skip => {
                tracing::debug!(dev_id = p.dev_id, state = p.state, "skipping ublk device (LIVE, its export has a device, or the node owes it)");
            }
            Scan::Unknown => {
                SCAN_UNKNOWN_DEVICES.fetch_add(1, Ordering::Relaxed);
                tracing::error!(dev_id = p.dev_id, "a parked glidefs device has no readable record of its export: left alone");
            }
            Scan::Kill => {
                tracing::warn!(
                    dev_id = p.dev_id, state = p.state, export = ?p.export_name,
                    "glidefs device is DEAD, or parked for an export this node does not own; queuing for reclaim"
                );
                plan.kill.push(p.dev_id);
            }
            Scan::Recover => {
                // `scan_verdict` answers Recover only for a placed device.
                let (export_name, handler) = placed.expect("Recover implies placed");
                plan.recover.push((p.dev_id, export_name, handler, p.nr_queues));
            }
        }
    }
    plan
}

/// Recover each planned device, [`RECOVERY_CONCURRENCY`] at a time. A failure leaves its device parked: counted, logged, and returned by
/// name so the router withholds the export and tries again. Nothing here can delete.
async fn run_recoveries<H, D, E, F>(
    list: Vec<(i32, String, H, u16)>,
    recover: impl Fn(i32, String, H, u16) -> F,
) -> (Vec<(String, D)>, Vec<(String, E)>)
where
    E: std::fmt::Display,
    F: std::future::Future<Output = Result<D, E>>,
{
    use futures::stream::{self, StreamExt};
    let outcomes: Vec<(i32, String, Result<D, E>)> = stream::iter(list)
        .map(|(dev_id, export_name, handler, nr_queues)| {
            let built = recover(dev_id, export_name.clone(), handler, nr_queues);
            async move { (dev_id, export_name, built.await) }
        })
        .buffer_unordered(RECOVERY_CONCURRENCY)
        .collect()
        .await;
    let (mut recovered, mut parked) = (Vec::new(), Vec::new());
    for (dev_id, export_name, outcome) in outcomes {
        match outcome {
            Ok(device) => recovered.push((export_name, device)),
            Err(e) => {
                RECOVER_FAILURES.fetch_add(1, Ordering::Relaxed);
                tracing::error!(dev_id, export = %export_name, error = %e, "recovery failed: the device stays parked and is tried again");
                parked.push((export_name, e));
            }
        }
    }
    (recovered, parked)
}

/// What a recovery pass did: the devices now served, and the exports whose parked device it could not take (with why).
#[derive(Debug, Default)]
pub struct Recovered {
    pub recovered: usize,
    pub parked: Vec<(String, String)>,
}

/// The server holds as many queues as its pool has slots for. Returned (inside the `anyhow::Error`
/// from [`UblkServer::add_device`]) before any kernel device exists, so a caller can tell "full"
/// from "failed" with `downcast_ref`.
#[derive(Debug, thiserror::Error)]
#[error("ublk queue capacity reached: {held} of {capacity} queue slots held, {need} needed")]
pub struct DeviceCapacity {
    pub held: usize,
    pub need: usize,
    pub capacity: usize,
}

/// Manages ublk devices for exports.
///
/// Each export gets its own `/dev/ublkbN` device. The caller provides
/// `BlockHandler` instances, and each device runs per-queue I/O threads
/// that dispatch to the handler.
pub struct UblkServer {
    nr_queues: u16,
    /// Operator ceiling on devices (`[servers.ublk] max_devices`); can only lower the derived capacity.
    max_devices: Option<usize>,
    features: KernelFeatures,
    devices: HashMap<String, device::UblkDevice>,
    /// Parked devices a failed recovery could not let go of: never served, deleted only by a purge or detach of the name.
    halted: HashMap<String, device::UblkDevice>,
    /// Directory for persisting device ID mapping (enables stable device paths).
    cache_dir: Option<PathBuf>,
    /// The device-id map's file, written off this server's mutex (`device_map`).
    device_map: Arc<device_map::DeviceMap>,
    /// The ids the previous run persisted, read once: a lookup per add used to read and parse the file under the mutex.
    startup_ids: Option<HashMap<String, i32>>,
    /// Names the map keeps with no device of this process: the previous run's until each is published, and those [`Self::keep`] holds while
    /// the node owes them. Only [`Self::forget`] drops one. `None` until the previous run's file was read.
    kept: Option<HashMap<String, i32>>,
    /// Cached NUMA node of `cache_dir`'s backing block device, resolved
    /// once on first `add_device` / `recover`. `Some(None)` = resolved
    /// and the device reports `numa_node = -1` (single-node host,
    /// virtualized storage, ZFS pool across nodes); `Some(Some(n))` =
    /// keep queues on node `n`; `None` = not yet resolved.
    cache_dir_numa_node: std::sync::OnceLock<Option<usize>>,
    /// The worker pool that hosts every queue's `io_task` futures.
    /// Sized at construction (default = `min(num_cpus, 32)`); each
    /// worker owns one io_uring + executor and may host queues from
    /// many devices.
    /// Shared with the registers that run outside the server's lock (`Reservation`).
    pool: Arc<WorkerPool>,
    /// Names whose register is running outside the lock: the `Pending` entries of `ublk_reserve_kernel`.
    pending: HashMap<String, Pend>,
    /// The next reservation token.
    next_token: u64,
    /// Names whose device is taken out of the table and still being torn down (`Entry::Closing`): no create takes the name until
    /// [`Self::finish_teardown`], so a create never races the kernel teardown of the device it replaces.
    closing: std::collections::HashSet<String>,
    /// Reservations dropped without a settle (the register's future was cancelled): reaped under the lock by the next operation on the table.
    abandoned: Arc<std::sync::Mutex<Vec<(String, u64)>>>,
    /// Test seam: how registers fail, and the gate they wait at.
    #[cfg(any(test, feature = "test-utils"))]
    fault: Arc<RegisterFault>,
}

/// One reservation: the queue slots it holds and the token only its own register carries.
struct Pend {
    need: u16,
    token: u64,
}

/// Test seam (`test-utils`): registers wait at `gate` for a permit, then fail (`mode` 1) or panic (`mode` 2) instead of touching the kernel.
#[cfg(any(test, feature = "test-utils"))]
pub struct RegisterFault {
    pub mode: std::sync::atomic::AtomicU8,
    pub gate: tokio::sync::Semaphore,
}

#[cfg(any(test, feature = "test-utils"))]
impl Default for RegisterFault {
    fn default() -> Self {
        Self { mode: std::sync::atomic::AtomicU8::new(0), gate: tokio::sync::Semaphore::new(0) }
    }
}

/// A granted reservation: everything the register needs, owned, so the register runs without the server's lock. Settle it with
/// [`UblkServer::commit_device`] whatever the register returns.
pub struct Reservation {
    name: String,
    /// Minted at reserve: the commit publishes or releases only the `Pending` entry that holds it.
    token: u64,
    need: u16,
    handler: Arc<BlockHandler>,
    preferred_id: Option<i32>,
    preferred_node: Option<usize>,
    features: KernelFeatures,
    pool: Arc<WorkerPool>,
    /// The kernel device id the register placed (`-1` until it has one): a register that panics leaves the device up, and this names it.
    /// The register is recovering a parked device, so a panic must not delete it.
    recovering: std::sync::atomic::AtomicBool,
    placed: Arc<std::sync::atomic::AtomicI32>,
    /// Cleared by `commit_device`; a reservation dropped while still armed was abandoned (its future was cancelled) and is released.
    armed: std::sync::atomic::AtomicBool,
    abandoned: Arc<std::sync::Mutex<Vec<(String, u64)>>>,
    settled: Arc<tokio::sync::Notify>,
    #[cfg(any(test, feature = "test-utils"))]
    fault: Arc<RegisterFault>,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.armed.load(Ordering::Acquire) {
            // std mutex: held only for a push or a drain, never across an await. Poisoning cannot lose the entry that matters: take the guard.
            self.abandoned.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push((self.name.clone(), self.token));
            RESERVATIONS_ABANDONED.fetch_add(1, Ordering::Relaxed);
            self.settled.notify_waiters();
        }
    }
}

/// What a commit did with a device that was built.
pub enum Committed {
    /// The device is in the table; the path is its `/dev/ublkbN`.
    Published(PathBuf),
    /// Nothing reserves this device any more: the caller takes it down (`unregister_device`) and reports the add as failed.
    TearDown(device::UblkDevice),
}

/// What a delete found.
pub enum Taken {
    /// A live device, out of the table: tear it down.
    Device(device::UblkDevice),
    /// Nothing there: done.
    Gone,
    /// A register is running for the name, or its device is being torn down: wait for the next settle (the router's notify, created before the lock was dropped), then ask again.
    Wait,
}

impl Default for UblkServer {
    /// Equivalent to `Self::new()`. Used by `std::mem::take` in the
    /// router's shutdown path; spawns a fresh worker pool that's then
    /// immediately dropped — wasteful but correct.
    fn default() -> Self {
        Self::new()
    }
}

impl UblkServer {
    /// Create a new ublk server.
    ///
    /// Probes the running kernel for supported ublk features and spawns
    /// a worker pool sized at `min(num_cpus, 32)` workers. Must be
    /// called inside a tokio runtime context — workers re-enter the
    /// runtime to run handler futures (S3 fetches, etc.).
    pub fn new() -> Self {
        let mut features = device::detect_features();
        // `GLIDEFS_FORCE_USER_COPY=1` masks the ZC bit at startup so the
        // daemon binary uses USER_COPY+pool even on a ZC-capable kernel.
        // Pair with the matching ZC run for an apples-to-apples
        // RSS-per-export and throughput delta on the same kernel.
        if std::env::var("GLIDEFS_FORCE_USER_COPY").is_ok_and(|v| !v.is_empty()) {
            features.zero_copy = false;
            tracing::warn!(
                "GLIDEFS_FORCE_USER_COPY=1 — masking kernel ZC support; \
                 daemon will use USER_COPY+pool transport"
            );
        }
        let topology: Arc<dyn numa::NodeTopology> =
            Arc::new(numa::SysfsTopology::detect());
        let num_workers = numa::worker_count(&*topology);
        let pool = WorkerPool::new(num_workers, topology)
            .expect("failed to spawn ublk worker pool");
        Self {
            nr_queues: DEFAULT_NR_QUEUES,
            max_devices: None,
            features,
            devices: HashMap::new(),
            halted: HashMap::new(),
            cache_dir: None,
            device_map: device_map::DeviceMap::new(None),
            startup_ids: None,
            kept: None,
            cache_dir_numa_node: std::sync::OnceLock::new(),
            pool: Arc::new(pool),
            pending: HashMap::new(),
            next_token: 1,
            closing: std::collections::HashSet::new(),
            abandoned: Arc::new(std::sync::Mutex::new(Vec::new())),
            #[cfg(any(test, feature = "test-utils"))]
            fault: Arc::new(RegisterFault::default()),
        }
    }

    /// Resolve `cache_dir`'s NUMA node lazily. Cached for the server's
    /// lifetime — the underlying block device doesn't migrate. Returns
    /// `None` if `cache_dir` is unset, the path doesn't resolve, or
    /// the device reports `numa_node = -1` (no preference).
    fn preferred_node(&self) -> Option<usize> {
        *self.cache_dir_numa_node.get_or_init(|| {
            let dir = self.cache_dir.as_deref()?;
            let node = numa::numa_node_for_path(dir);
            tracing::info!(
                cache_dir = %dir.display(),
                preferred_node = ?node,
                "resolved cache_dir NUMA preference"
            );
            node
        })
    }

    /// Set the number of I/O queues per device (default: 1).
    pub fn with_nr_queues(mut self, nr_queues: u16) -> Self {
        self.nr_queues = nr_queues;
        self
    }

    /// Lower the device capacity to at most `max_devices` (never raises it).
    pub fn with_max_devices(mut self, max_devices: Option<usize>) -> Self {
        self.max_devices = max_devices;
        self
    }

    /// Queues a device gets when its export names none.
    pub fn nr_queues(&self) -> u16 {
        self.nr_queues
    }

    /// Queue slots this server can hold, or `None` when nothing but the host bounds it. On the zero-copy transport every queue takes a
    /// slot on a ZC worker's ring (`K * ZC_MAX_QUEUES` in all); `max_devices` can only lower that, counted at the server's default queues
    /// per device. A device takes as many slots as it has queues (`add_device`'s `queues`), so how many devices fit depends on the guests.
    pub fn queue_capacity(&self) -> Option<usize> {
        let zc = self.features.zero_copy.then(|| self.pool.zc_queue_capacity());
        let cfg = self.max_devices.map(|m| m.saturating_mul(usize::from(self.nr_queues.max(1))));
        match (zc, cfg) {
            (Some(z), Some(m)) => Some(z.min(m)),
            (z, m) => z.or(m),
        }
    }

    /// Queue slots held: those of the registered devices, and on the zero-copy transport those of devices still being torn down, whose
    /// queues keep their slots until the queues end. A node that read only the registered devices would admit creates the pool cannot place.
    pub fn queues_held(&self) -> usize {
        let pending: usize = self.pending.values().map(|p| usize::from(p.need)).sum();
        if self.features.zero_copy {
            // The pool already counts the queues a running register has placed, so adding every pending slot counts those twice: this
            // never admits past the pool, and is exact whenever no register is running.
            let registered: usize = self.devices.values().chain(self.halted.values()).map(|d| usize::from(d.nr_queues())).sum();
            registered.max(self.pool.zc_queues_in_use() + pending)
        } else {
            let registered: usize = self.devices.values().chain(self.halted.values()).map(|d| usize::from(d.nr_queues())).sum();
            registered + pending
        }
    }

    /// What the table holds for `name`.
    fn entry(&self, name: &str) -> Entry {
        if self.devices.contains_key(name) || self.halted.contains_key(name) {
            Entry::Live
        } else if self.closing.contains(name) {
            Entry::Closing
        } else if self.pending.contains_key(name) {
            Entry::Pending
        } else {
            Entry::Absent
        }
    }

    /// Release the reservations whose register was cancelled (`Reservation`'s drop).
    fn reap(&mut self) {
        let dropped = std::mem::take(&mut *self.abandoned.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        for (name, token) in dropped {
            if self.pending.get(&name).is_some_and(|p| p.token == token) {
                self.pending.remove(&name);
                RESERVATION_RELEASES.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// What keeps the server from being swapped out: registers running (they share its worker pool and hold reservations in its table) and
    /// devices still being torn down (their queues hold pool slots). Fed to `ublk_reserve_kernel::wait_step` with the elapsed wait.
    pub fn blockers(&mut self) -> u64 {
        self.reap();
        (self.pending.len() + self.closing.len()) as u64
    }

    /// The teardown of a device `take_or_wait` handed out has ended (done, or handed to the background teardown that owns its queue slots): the
    /// name may be created again.
    pub fn finish_teardown(&mut self, name: &str) {
        self.closing.remove(name);
    }

    /// Test seam: how registers of this server fail.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn register_fault(&self) -> Arc<RegisterFault> {
        Arc::clone(&self.fault)
    }

    /// Test seam: the name's device is being torn down.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn mark_closing(&mut self, name: &str) {
        self.closing.insert(name.to_string());
    }

    /// Reservations in flight.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Set the cache directory for persisting device ID mappings.
    /// Required for stable device paths across restarts.
    pub fn with_cache_dir(mut self, dir: PathBuf) -> Self {
        self.device_map = device_map::DeviceMap::new(Some(dir.join(DEVICE_MAP_FILE)));
        self.cache_dir = Some(dir);
        self
    }

    /// Kernel features detected at startup. Exposed for the handoff
    /// strategy selector (`crate::handoff::strategy::select`).
    pub fn kernel_features(&self) -> &KernelFeatures {
        &self.features
    }

    /// Force the legacy `UBLK_F_USER_COPY` transport on subsequent
    /// `add_device` calls, even on a kernel that advertises
    /// `UBLK_F_SUPPORT_ZERO_COPY + UBLK_F_AUTO_BUF_REG`. Used for A/B
    /// benchmarking ZC vs USER_COPY on the same kernel. Production code
    /// must not call this — the auto-detect picks the best available
    /// transport.
    pub fn force_user_copy_transport(&mut self) {
        self.features.zero_copy = false;
    }

    /// Active device IDs paired with their export names. Used by the
    /// handoff predecessor to populate the export snapshot sent in
    /// `HelloAck`.
    pub fn snapshot_dev_ids(&self) -> Vec<(i32, String)> {
        self.devices
            .iter()
            .map(|(name, dev)| (dev.dev_id(), name.clone()))
            .collect()
    }

    /// Load ALL persisted device IDs from a previous run.
    ///
    /// Returns `{export_name → dev_id}`. Stale entries are harmless —
    /// the kernel rejects duplicate IDs and we fall back to auto-assign.
    fn load_persisted_indices(&self) -> anyhow::Result<HashMap<String, i32>> {
        let Some(ref cache_dir) = self.cache_dir else {
            return Ok(HashMap::new());
        };
        let path = cache_dir.join(DEVICE_MAP_FILE);
        let map = device_map::load(&path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
        for (name, dev_id) in &map {
            tracing::debug!(export = %name, dev_id, "loaded persisted ublk device id");
        }
        Ok(map)
    }

    /// Record the current device mapping for the writer (`device_map`); no I/O. Await [`Self::flush`] with the mutex dropped to know it
    /// is on disk.
    fn persist_devices(&mut self) {
        let mut ids: HashMap<String, i32> = match self.kept() {
            Ok(k) => k.clone(),
            // The previous map cannot be read, so what it names is unknown: it is left as it is.
            Err(e) => {
                tracing::error!(error = %e, "the ublk device map cannot be read: not rewritten");
                return;
            }
        };
        ids.extend(self.devices.iter().map(|(name, dev)| (name.clone(), dev.dev_id())));
        self.device_map.record(ids.into_iter().collect());
    }

    fn kept(&mut self) -> anyhow::Result<&mut HashMap<String, i32>> {
        if self.kept.is_none() {
            self.kept = Some(self.load_persisted_indices()?);
        }
        Ok(self.kept.get_or_insert_default())
    }

    /// `name` has a device of this process: the map names it for that device, not as a kept entry.
    fn published(&mut self, name: &str) {
        if let Ok(k) = self.kept() {
            k.remove(name);
        }
    }

    /// Whether this process has a device for `name`.
    pub(crate) fn has(&self, name: &str) -> bool {
        self.devices.contains_key(name)
    }

    /// Keep `name` in the map while the node owes it, with or without a device. `false`: the map does not name it.
    pub(crate) fn keep(&mut self, name: &str) -> anyhow::Result<bool> {
        let id = self.devices.get(name).map(|d| d.dev_id());
        let kept = self.kept()?;
        if let Some(id) = id {
            kept.insert(name.to_string(), id);
        }
        let named = kept.contains_key(name);
        if named {
            self.persist_devices();
        }
        Ok(named)
    }

    /// Drop `name` from the map. Whether it was kept with no device: one may still be parked for it.
    pub(crate) fn forget(&mut self, name: &str) -> bool {
        let was = self.kept().is_ok_and(|k| k.remove(name).is_some());
        if was {
            self.persist_devices();
        }
        was && !self.devices.contains_key(name)
    }

    /// What to await, after dropping the mutex, for every change so far to be in `ublk_devices.json`.
    pub fn flush(&self) -> Flush {
        self.device_map.flush()
    }

    /// Register a ublk device for an export. Returns the `/dev/ublkbN` path.
    ///
    /// Returns an error if a device is already registered for this export.
    /// Call `remove_device` first to replace an existing device.
    ///
    /// **M6.1 crash-recovery semantics**: if the persisted device-id map
    /// names a kernel device that's still around in `UBLK_S_DEV_QUIESCED`
    /// (the state the kernel parks devices in when their userspace
    /// daemon vanishes, courtesy of `UBLK_F_USER_RECOVERY`), this call
    /// recovers that device in place instead of trying to add a new
    /// one. Without this, `UBLK_CMD_ADD_DEV` would fail with `-EEXIST`
    /// (the requested dev_id is taken); `add_device` then adds at any id, once
    /// (`ublk_ctrl_kernel::add_id_after`), and the other device keeps serving.
    ///
    /// Production flow already calls [`Self::recover_quiesced_devices`]
    /// at startup before `add_device`, so this branch is a defensive
    /// fallback for paths that bypass the orchestrated recovery scan
    /// (tests, single-export reattach, etc.).
    ///
    /// Sequential form of reserve, register, commit (the router runs the middle step outside its lock).
    pub async fn add_device(
        &mut self,
        export_name: &str,
        handler: Arc<BlockHandler>,
        queues: Option<u16>,
    ) -> anyhow::Result<PathBuf> {
        let settled = Arc::new(tokio::sync::Notify::new());
        let reservation = self.reserve_device(export_name, handler, queues, &settled).await?;
        let built = reservation.register_caught().await;
        match self.commit_device(&reservation, built)? {
            Committed::Published(path) => Ok(path),
            Committed::TearDown(device) => {
                unregister_device(export_name, device).await?;
                anyhow::bail!("ublk device for export '{export_name}' lost its reservation")
            }
        }
    }

    /// Step 1, under the lock: take the name and its queue slots. No kernel call and no probe runs here: a QUIESCED device a restart left is
    /// found by the register (`Reservation::register`). Refused with `DeviceCapacity` before any kernel device exists, or when the name already
    /// has a device, a reservation, or a device still being torn down. `settled` is woken if the reservation is dropped without a settle.
    pub async fn reserve_device(
        &mut self,
        export_name: &str,
        handler: Arc<BlockHandler>,
        queues: Option<u16>,
        settled: &Arc<tokio::sync::Notify>,
    ) -> anyhow::Result<Reservation> {
        self.reap();
        if self.startup_ids.is_none() {
            // One read of a small file, the first time only: not a kernel call.
            self.startup_ids = Some(self.load_persisted_indices()?);
        }
        let preferred_id = self.kept.as_ref().and_then(|m| m.get(export_name)).or_else(|| self.startup_ids.as_ref().and_then(|m| m.get(export_name))).copied();
        let preferred_node = self.preferred_node();

        // Slots, not devices: a device takes its queues, and a device taken for removal leaves the list at once but its queues hold their
        // slots until they end. A device admitted past the pool is refused at its last queue with the earlier ones hosted. Refused here, no
        // kernel device exists.
        let need = queues.unwrap_or(self.nr_queues).max(1);
        let held = self.queues_held();
        let capacity = self.queue_capacity().map_or(u64::MAX, |c| c as u64);
        match reserve_kernel::reserve(self.entry(export_name), held as u64, u64::from(need), capacity) {
            reserve_kernel::Reserve::Granted => {}
            reserve_kernel::Reserve::Taken => {
                anyhow::bail!("ublk device for export '{export_name}' already registered, being registered, or being torn down")
            }
            reserve_kernel::Reserve::Full => {
                return Err(DeviceCapacity { held, need: usize::from(need), capacity: capacity as usize }.into());
            }
        }
        let token = self.next_token;
        self.next_token += 1;
        self.pending.insert(export_name.to_string(), Pend { need, token });
        Ok(Reservation {
            name: export_name.to_string(),
            token,
            need,
            handler,
            preferred_id,
            preferred_node,
            features: self.features.clone(),
            pool: Arc::clone(&self.pool),
            placed: Arc::new(std::sync::atomic::AtomicI32::new(-1)),
            recovering: std::sync::atomic::AtomicBool::new(false),
            armed: std::sync::atomic::AtomicBool::new(true),
            abandoned: Arc::clone(&self.abandoned),
            settled: Arc::clone(settled),
            #[cfg(any(test, feature = "test-utils"))]
            fault: Arc::clone(&self.fault),
        })
    }

    /// Step 3, under the lock: settle the reservation with what the register returned (`ublk_reserve_kernel::settle`). A built device under its
    /// reservation is published and the device map recorded (await [`Self::flush`] with the lock dropped); a failed register gives its slots
    /// back and its error is returned; a built device nothing reserves any more is handed back to be taken down.
    pub fn commit_device(&mut self, reservation: &Reservation, built: anyhow::Result<device::UblkDevice>) -> anyhow::Result<Committed> {
        // Settled here, whatever it does: the reservation is no longer abandoned.
        reservation.armed.store(false, Ordering::Release);
        self.reap();
        let (export_name, token) = (reservation.name.as_str(), reservation.token);
        let own = self.pending.get(export_name).is_some_and(|p| p.token == token);
        match (reserve_kernel::settle(self.entry(export_name), own, built.is_ok()), built) {
            (reserve_kernel::Settle::Publish, Ok(device)) => {
                self.pending.remove(export_name);
                let path = device.dev_path().to_path_buf();
                if let Some(m) = self.startup_ids.as_mut() {
                    m.remove(export_name);
                }
                self.published(export_name);
                self.devices.insert(export_name.to_string(), device);
                self.persist_devices();
                self.log_headroom(export_name);
                Ok(Committed::Published(path))
            }
            (reserve_kernel::Settle::Release, Err(e)) => {
                self.pending.remove(export_name);
                self.hold_half_recovered(export_name, &e);
                RESERVATION_RELEASES.fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
            // `settle` is `Publish` or `TearDown` only for a built device, `Release` or `Nothing` only for a failed register.
            (_, Err(e)) => {
                self.hold_half_recovered(export_name, &e);
                Err(e)
            }
            (_, Ok(device)) => Ok(Committed::TearDown(device)),
        }
    }

    /// Surface worker headroom on every add so hot-spotting shows up in logs before it becomes an AddQueue failure. Logs the most and least
    /// loaded workers: the spread reveals hash imbalance long before any individual worker reaches AtCapacity.
    fn log_headroom(&self, export_name: &str) {
        let snap = self.pool.capacity_snapshot();
        if let (Some(min), Some(max)) = (
            snap.iter().min_by_key(|(_, u, _, _)| *u),
            snap.iter().max_by_key(|(_, u, _, _)| *u),
        ) {
            tracing::info!(
                export = %export_name,
                devices = self.devices.len(),
                workers = snap.len(),
                hottest_worker = max.0,
                hottest_used = max.1,
                hottest_hosted_queues = max.3,
                coldest_worker = min.0,
                coldest_used = min.1,
                worker_capacity = max.2,
                "ublk device added — worker headroom snapshot"
            );
        }
    }

    /// Get the device path for an export, if registered.
    pub fn get_device_path(&self, export_name: &str) -> Option<&Path> {
        self.devices.get(export_name).map(|d| d.dev_path())
    }

    /// Remove a ublk device for an export — *legacy combined API*.
    ///
    /// **Production callers should use the two-phase
    /// [`Self::take_or_wait`] instead.** This
    /// method holds the caller-side mutex (the router's
    /// `tokio::Mutex<UblkServer>`) across the entire `kill_dev` ioctl,
    /// which serializes every concurrent DELETE behind one device's
    /// `STOP_DEV` drain. At fleet scale that turns a 1000-export
    /// teardown into a single-threaded multi-hour operation.
    ///
    /// The two-phase variant lets the router release the mutex between
    /// "remove from map" (microseconds) and "kill_dev" (seconds), so
    /// deletes parallelize across whatever concurrency the API
    /// receives. We keep this method only for callers that already
    /// hold a tight scope on the lock.
    ///
    /// Idempotent: returns `Ok(())` if no device is registered for this export.
    pub async fn remove_device(&mut self, export_name: &str) -> anyhow::Result<()> {
        let Some(device) = self.devices.remove(export_name) else {
            tracing::debug!(export = %export_name, "no ublk device registered, nothing to remove");
            return Ok(());
        };
        // Persist while we still hold the lock. The slow `unregister`
        // call follows but doesn't need lock-protected state.
        self.persist_devices();
        unregister_device(export_name, device).await
    }

    /// Phase 1 of two-phase removal: take ownership of the named device's record without dropping it, and record the shrunk device map. Cheap
    /// (a map remove and a `persist_devices`, no I/O). The returned `UblkDevice` is torn down with [`unregister_device`] *outside* the
    /// `UblkServer` mutex, freeing concurrent calls to proceed. A name whose register is still running is not taken (`Taken::Wait`): the
    /// caller waits for the commit and asks again, so a delete never returns with a device still coming up behind it
    /// (`ublk_reserve_kernel::delete_action`).
    pub fn take_or_wait(&mut self, export_name: &str) -> Taken {
        self.reap();
        match reserve_kernel::delete_action(self.entry(export_name)) {
            reserve_kernel::Delete::Nothing => Taken::Gone,
            reserve_kernel::Delete::Wait => Taken::Wait,
            reserve_kernel::Delete::Take => match self.devices.remove(export_name) {
                Some(device) => {
                    // The name stays taken until `finish_teardown`: a create does not race the kernel teardown of this device.
                    self.closing.insert(export_name.to_string());
                    // Persist the now-shrunk device map while we still own the lock so a concurrent restart sees this device as already gone.
                    self.persist_devices();
                    Taken::Device(device)
                }
                None => Taken::Gone,
            },
        }
    }
}

impl Reservation {
    /// The name this reservation holds.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The token the settle checks.
    pub fn token(&self) -> u64 {
        self.token
    }

    /// Step 2, outside the server's lock, never holding it: the probe for a QUIESCED device a restart left, then `ADD_DEV`..`START_DEV` and the
    /// queue threads, or the recovery of that device in place. Hand the result to [`UblkServer::commit_device`] with this reservation.
    pub async fn register(&self) -> anyhow::Result<device::UblkDevice> {
        #[cfg(any(test, feature = "test-utils"))]
        {
            use std::sync::atomic::Ordering::Relaxed;
            let mode = self.fault.mode.load(Relaxed);
            if mode != 0 {
                // Wait at the gate, then fail (or panic) without touching the kernel.
                self.fault.gate.acquire().await.expect("the gate is never closed").forget();
                if mode == 2 {
                    self.placed.store(INJECTED_PLACED, Ordering::Release);
                    panic!("injected register panic");
                }
                anyhow::bail!("injected register failure");
            }
        }
        let handler = Arc::clone(&self.handler);
        let name = self.name.clone();
        let placed = Some(Arc::clone(&self.placed));
        // A device the previous run parked for this export is recovered in place, with the queues it has: its guest holds it open, so another
        // queue count waits for a detach.
        // The preferred id is claimed from the probe to the end of the register: the startup sweep never acts on an id a register holds. An id the sweep
        // holds is taken: nothing is probed or recovered there and the device is added at any id.
        let _claim = self.preferred_id.and_then(crate::block::ublk_id_claim::try_claim_id);
        let parked = match self.preferred_id.filter(|_| _claim.is_some()) {
            Some(dev_id) => probe_quiesced_glidefs(dev_id, &name).await?.map(|q| (dev_id, q)),
            None => None,
        };
        if let Some((dev_id, nr_queues)) = parked {
            tracing::info!(export = %name, dev_id, nr_queues, wanted_queues = self.need, "preferred dev_id is QUIESCED glidefs device — recovering in place");
            self.recovering.store(true, Ordering::Release);
            return device::UblkDevice::recover_placed(dev_id, handler, nr_queues, name, &self.features, self.preferred_node, &self.pool, placed).await;
        }
        device::UblkDevice::register_placed(handler, self.need, name, &self.features, self.preferred_id, self.preferred_node, &self.pool, placed).await
    }

    /// [`Self::register`] where a panic is not a plain failure: the kernel device it left up (`placed`) is deleted before the error is
    /// returned, and a delete that fails is counted and named in the error. Never settles a panic as a clean release over a live device.
    pub async fn register_caught(&self) -> anyhow::Result<device::UblkDevice> {
        use futures::FutureExt;
        let built = match std::panic::AssertUnwindSafe(self.register()).catch_unwind().await {
            Ok(built) => built,
            Err(_) => Err(anyhow::Error::new(device::RegisterPanicked)),
        };
        let Err(e) = built else { return built };
        if e.downcast_ref::<device::RegisterPanicked>().is_none() {
            return Err(e);
        }
        {
            use glidefs_kernels::ublk_ctrl_kernel::{Undo, after_failed_build};
            if after_failed_build(self.recovering.load(Ordering::Acquire)) == Undo::Keep {
                RECOVER_FAILURES.fetch_add(1, Ordering::Relaxed);
                return Err(anyhow::anyhow!("ublk recovery for '{}' panicked; its device stays parked", self.name));
            }
        }
        let dev_id = self.placed.load(Ordering::Acquire);
        if dev_id < 0 {
            return Err(anyhow::anyhow!("ublk register for '{}' panicked before a kernel device existed", self.name));
        }
        #[cfg(any(test, feature = "test-utils"))]
        if dev_id == INJECTED_PLACED {
            return Err(anyhow::anyhow!("ublk register for '{}' panicked (injected); its device was taken down", self.name));
        }
        match kill_dev_by_id(dev_id).await {
            Ok(()) => Err(anyhow::anyhow!("ublk register for '{}' panicked; its kernel device {dev_id} was taken down", self.name)),
            Err(k) => {
                device_map::UNREGISTER_FAILURES.fetch_add(1, Ordering::Relaxed);
                Err(anyhow::anyhow!("ublk register for '{}' panicked, and deleting its kernel device {dev_id} failed: {k}", self.name))
            }
        }
    }
}

/// `placed` value the test seam stores for an injected panic: a device id the real path never gives, so a test sees the teardown branch ran.
#[cfg(any(test, feature = "test-utils"))]
const INJECTED_PLACED: i32 = i32::MAX;

/// Delete the kernel ublk device `dev_id` (STOP, then DEL; STOP is a no-op on a stopped device). Only for a device this daemon placed or parked
/// itself, found by id.
pub async fn kill_dev_by_id(dev_id: i32) -> anyhow::Result<()> {
    tokio::task::spawn_blocking(move || {
        let ctrl = ublk_core::ctrl::UblkCtrl::new_simple(dev_id).map_err(|e| anyhow::anyhow!("open ublk device {dev_id}: {e:?}"))?;
        let killed = ctrl.kill_dev();
        let deleted = ctrl.del_dev();
        deleted.map(|_| ()).map_err(|e| anyhow::anyhow!("del_dev {dev_id}: {e:?} (kill_dev: {killed:?})"))
    })
    .await
    .map_err(|e| anyhow::anyhow!("kill_dev_by_id task: {e}"))?
}

/// Probe a kernel ublk device by id. `Some(nr_hw_queues)` iff `ublk_ctrl_kernel::add_verdict` takes it over for `export_name`: the
/// device is ours (it carries `OWNER_MARK`), is `UBLK_S_DEV_QUIESCED`, and its run-dir JSON records this export (a device recorded for
/// another export is never recovered onto this one). `None`: there is no device at the id, or it is not one to take over.
///
/// An error when what is there cannot be read (the control device fails, or a parked glidefs device has no readable record): adding a
/// device beside it would give the export a disk its running guest does not have.
///
/// Used by `add_device` to detect "the dev_id we want is parked from a previous run" and switch to the recover path instead of letting
/// `UBLK_CMD_ADD_DEV` fail with `-EEXIST`.
async fn probe_quiesced_glidefs(dev_id: i32, export_name: &str) -> anyhow::Result<Option<u16>> {
    let wanted = export_name.to_string();
    tokio::task::spawn_blocking(move || -> anyhow::Result<Option<u16>> {
        use glidefs_kernels::ublk_ctrl_kernel::{add_verdict, Add};
        let ctrl = match ublk_core::ctrl::UblkCtrl::new_simple(dev_id) {
            Ok(c) => c,
            Err(e) if glidefs_kernels::ublk_admit_kernel::gone_errno(teardown::errno(&e)) => return Ok(None),
            Err(e) => anyhow::bail!("cannot read ublk device {dev_id}, so no device is added beside it: {e:?}"),
        };
        let recorded = ctrl
            .get_target_data_from_json()
            .and_then(|v| v.get("export_name")?.as_str().map(String::from));
        match add_verdict(
            ctrl.dev_info().ublksrv_flags,
            u32::from(ctrl.dev_info().state),
            recorded.as_deref().map(str::as_bytes),
            wanted.as_bytes(),
        ) {
            Add::Recover => Ok(Some(ctrl.dev_info().nr_hw_queues)),
            Add::Register => Ok(None),
            Add::Hold => anyhow::bail!("ublk device {dev_id} is parked and has no readable record of its export: nothing is added beside it"),
        }
    })
    .await
    .map_err(|e| anyhow::anyhow!("probe of ublk device {dev_id}: {e}"))?
}

/// Whether the kernel no longer has the ublk device `dev_id` (its number is free): a teardown that failed and was handed to the background is
/// done only when this is true. It only polls, and never sends a delete: the background teardown that took the device owns the delete and retries it
/// with the device's slots held (so its number is not reused), and a delete sent again after the number was reused would delete a new device
/// (`ublk_admit_kernel::issue_delete`). Blocks up to `teardown::GONE_BUDGET`, so it runs off the runtime.
pub async fn device_released(dev_id: i32) -> bool {
    use teardown::CtrlOps;
    tokio::task::spawn_blocking(move || teardown::KernelOps.gone(dev_id).is_ok()).await.unwrap_or(false)
}

/// Phase 2 of two-phase removal. Drives the kernel-side teardown
/// (`STOP_DEV` + `DEL_DEV` + cdev-fd close) on an already-owned
/// `UblkDevice`. Does **not** require any `UblkServer` mutex. Idempotent.
/// Lifted out of `impl UblkServer` so the router can call it without any
/// lock held.
pub async fn unregister_device(
    export_name: &str,
    device: device::UblkDevice,
) -> anyhow::Result<()> {
    tracing::info!(export = %export_name, "removing ublk device");
    let dev_id = device.dev_id();
    // A device that cannot be torn down in time is already handed to the background teardown (`teardown::Teardown::detach`), which retries
    // until `DEL_DEV` succeeds and keeps the device's queue slots counted; the caller sees the error.
    device.unregister().await.inspect_err(|e| {
        tracing::warn!(export = %export_name, dev_id, error = %e, "ublk unregister did not finish; the teardown continues in the background");
    })?;
    Ok(())
}

impl UblkServer {

    /// The half-recovered device held for `name`, for a purge or detach to take down.
    pub(crate) fn take_halted(&mut self, name: &str) -> Option<device::UblkDevice> {
        self.halted.remove(name)
    }

    /// Keep the device a failed recovery could not let go of.
    fn hold_half_recovered(&mut self, name: &str, e: &anyhow::Error) {
        if let Some(d) = e.downcast_ref::<device::HalfRecovered>().and_then(device::HalfRecovered::take) {
            self.halted.insert(name.to_string(), d);
        }
    }

    /// Publish what a recovery pass built and keep what it could not.
    fn settle_recoveries(&mut self, recovered: Vec<(String, device::UblkDevice)>, parked: Vec<(String, anyhow::Error)>) -> Recovered {
        let mut out = Recovered { recovered: recovered.len(), parked: Vec::with_capacity(parked.len()) };
        for (name, dev) in recovered {
            self.published(&name);
            self.devices.insert(name, dev);
        }
        for (name, e) in parked {
            self.hold_half_recovered(&name, &e);
            out.parked.push((name, format!("{e:#}")));
        }
        out
    }

    /// Scan for ublk devices left behind by a previous crash and
    /// recover them. After the scan a glidefs-owned device (`OWNER_MARK`) is
    /// deleted only when `ublk_ctrl_kernel::scan_verdict` says so: it is
    /// `DEAD`, or it is parked for an export that has no handler and that the
    /// node does not owe (not in `owed`, not in the device map).
    ///
    /// `get_handler` resolves an export name to its `BlockHandler`.
    pub async fn recover_quiesced_devices(
        &mut self,
        get_handler: impl Fn(&str) -> Option<Arc<BlockHandler>>,
        owed: impl Fn(&str) -> bool,
    ) -> Recovered {
        self.scan_devices(None, get_handler, owed).await
    }

    /// The scan for `name`'s device alone, while others are being added: recovers it onto `handler`, or reclaims it when there is none.
    pub(crate) async fn recover_quiesced_devices_of(&mut self, name: &str, handler: Option<Arc<BlockHandler>>) -> Recovered {
        if self.halted.contains_key(name) {
            let why = "a failed recovery still holds its parked device".to_string();
            return Recovered { recovered: 0, parked: vec![(name.to_string(), why)] };
        }
        self.scan_devices(Some(name), |_| handler.clone(), |_| false).await
    }

    async fn scan_devices(
        &mut self,
        only: Option<&str>,
        get_handler: impl Fn(&str) -> Option<Arc<BlockHandler>>,
        owed: impl Fn(&str) -> bool,
    ) -> Recovered {
        if !self.features.recovery {
            tracing::debug!("kernel does not support UBLK_F_USER_RECOVERY, skipping scan");
            return Recovered::default();
        }

        // Scan + probe every candidate in one spawn_blocking. CTRL_URING
        // is thread_local, so all `UblkCtrl::new_simple` handles built
        // here (and their Drop) stay pinned to a single blocking thread.
        // The async-side parallel `recover()` calls below each spawn
        // their own blocking thread internally.
        let probed: Vec<ProbedDev> = tokio::task::spawn_blocking(|| {
            // `for_each_dev_id` demands `Fn + Clone + 'static`; route
            // collection through an Arc<Mutex<...>> rather than a
            // capture-by-mut.
            let candidates = std::sync::Arc::new(std::sync::Mutex::new(Vec::<i32>::new()));
            let c = std::sync::Arc::clone(&candidates);
            ublk_core::ctrl::UblkCtrl::for_each_dev_id(move |dev_id| {
                c.lock().unwrap().push(dev_id as i32);
            });
            let candidates: Vec<i32> = std::sync::Arc::try_unwrap(candidates)
                .unwrap()
                .into_inner()
                .unwrap();

            let mut probed = Vec::with_capacity(candidates.len());
            for dev_id in candidates {
                let ctrl = match ublk_core::ctrl::UblkCtrl::new_simple(dev_id) {
                    Ok(c) => c,
                    Err(e) => {
                        if !glidefs_kernels::ublk_admit_kernel::gone_errno(teardown::errno(&e)) {
                            SCAN_UNKNOWN_DEVICES.fetch_add(1, Ordering::Relaxed);
                            tracing::error!(dev_id, error = %e, "cannot read a ublk device: left alone");
                        }
                        continue;
                    }
                };

                // Ownership and state are judged by `ublk_ctrl_kernel::scan_verdict` below, with the
                // export the run-dir JSON records.
                let mark = ctrl.dev_info().ublksrv_flags;
                let state = u32::from(ctrl.dev_info().state);
                let export_name = ctrl
                    .get_target_data_from_json()
                    .and_then(|v| v.get("export_name")?.as_str().map(String::from));
                let nr_queues = ctrl.dev_info().nr_hw_queues;
                probed.push(ProbedDev { dev_id, mark, state, export_name, nr_queues });
            }
            probed
        })
        .await
        .unwrap_or_default();

        if probed.is_empty() {
            return Recovered::default();
        }

        tracing::info!(count = probed.len(), "scanning ublk devices for QUIESCED state");

        // What the node owes: the caller's list, and every name the device map keeps (a detach or a purge takes it out before it asks
        // for this scan). A map that cannot be read proves nothing was purged.
        let kept: Option<std::collections::HashSet<String>> = match self.kept() {
            Ok(k) => Some(k.keys().cloned().collect()),
            Err(e) => {
                tracing::error!(error = %e, "the ublk device map cannot be read: no parked device is reclaimed");
                None
            }
        };
        let probed = probed.into_iter().filter(|p| only.is_none_or(|n| p.export_name.as_deref() == Some(n))).collect();
        let plan = plan_scan(
            probed,
            get_handler,
            |name| !reserve_kernel::recover_may_insert(self.entry(name)),
            |name| owed(name) || kept.as_ref().is_none_or(|k| k.contains(name)),
        );
        let orphans_to_kill = plan.kill;

        // Run `recover()` concurrently. Each call wraps its kernel ops
        // in its own `spawn_blocking` (separate CTRL_URING per thread),
        // so concurrency here translates directly to overlapped control-
        // plane ioctls. Worker pool absorbs concurrent `AddQueue` since
        // dispatch hashes by `(export, qid)` across K workers.
        let preferred_node = self.preferred_node();
        let (recovered, parked) = run_recoveries(plan.recover, |dev_id, export_name, handler, nr_queues| {
            let features = self.features.clone();
            let pool = &self.pool;
            async move {
                tracing::info!(dev_id, export = %export_name, nr_queues, "recovering QUIESCED ublk device");
                device::UblkDevice::recover(dev_id, handler, nr_queues, export_name, &features, preferred_node, pool).await
            }
        })
        .await;
        let out = self.settle_recoveries(recovered, parked);

        // Detach the orphan sweep into a background task so daemon
        // startup isn't blocked on it.
        //
        // Each `del_dev` ioctl waits inside the kernel for the per-device
        // tag set to fully idle (`ublk_wait_tagset_rqs_idle` and friends
        // at `ublk_ctrl_del_dev+0x116`). When the host already has many
        // active devices contending for the block layer, that wait can
        // run for minutes per orphan — measured up to 10 min/device at
        // 1000-device density. Awaiting the sweep inline turns a
        // 740-orphan recovery into a multi-hour boot; the daemon's
        // `/health/ready` endpoint would stay down the entire time,
        // systemd's `TimeoutStartSec` would expire, the restart loop
        // would kick in, and the host would be effectively offline.
        //
        // Correctness argument for backgrounding: a reclaimed device is DEAD,
        // or parked for an export this node does not own. They serve no
        // live I/O. While they sit unreaped, they consume kernel state
        // (a `ublk_device` struct + cdev fd) but nothing serves data
        // through them — recovery already classified them as orphan
        // precisely because no handler exists. The async sweep cleans
        // them up over the next few minutes/hours without blocking the
        // legit recovered devices from serving I/O.
        if !orphans_to_kill.is_empty() {
            let count = orphans_to_kill.len();
            tracing::warn!(
                count,
                "spawning background orphan sweep — daemon ready before completion"
            );
            tokio::task::spawn(async move {
                use futures::stream::{self, StreamExt};
                let deleted = stream::iter(orphans_to_kill)
                    .map(|dev_id| async move {
                        tokio::task::spawn_blocking(move || {
                            // Held to the end of the STOP and DEL: a register that wants this id leaves it (and adds at another) while it is held, and
                            // one that holds it first makes the sweep leave it.
                            let Some(_claim) = crate::block::ublk_id_claim::try_claim_id(dev_id) else {
                                SCAN_RECLAIM_CHANGED.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(dev_id, "a register holds the ublk device id of a reclaim; left alone");
                                return 0usize;
                            };
                            let ctrl = match ublk_core::ctrl::UblkCtrl::new_simple(dev_id) {
                                Ok(c) => c,
                                Err(e) => {
                                    SCAN_RECLAIM_FAILURES.fetch_add(1, Ordering::Relaxed);
                                    tracing::error!(dev_id, error = ?e, "cannot open a leftover ublk device to reclaim it: the device is leaked");
                                    return 0usize;
                                }
                            };
                            // The id was chosen at probe time and may have been freed and reused since: `new_simple` has just read the device at
                            // that id afresh, and `reclaim_verdict` judges that device, not the probed one.
                            let ours_now = ctrl.dev_info().ublksrv_pid == std::process::id() as i32;
                            if !glidefs_kernels::ublk_ctrl_kernel::reclaim_verdict(ctrl.dev_info().ublksrv_flags, u32::from(ctrl.dev_info().state), ours_now) {
                                SCAN_RECLAIM_CHANGED.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(dev_id, state = ctrl.dev_info().state, mark = ctrl.dev_info().ublksrv_flags, ours_now, "the ublk device at a reclaim id changed since the scan; left alone");
                                return 0usize;
                            }
                            // STOP first (a DEAD or already stopped device has nothing to stop: a failure here is not the end, the
                            // delete below says whether the device went), then DEL.
                            if let Err(e) = ctrl.kill_dev() {
                                tracing::warn!(dev_id, error = ?e, "stop of a leftover ublk device failed; deleting it anyway");
                            }
                            match ctrl.del_dev() {
                                Ok(_) => {
                                    SCAN_RECLAIMED.fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(dev_id, "reclaimed a leftover glidefs ublk device");
                                    1
                                }
                                Err(e) => {
                                    SCAN_RECLAIM_FAILURES.fetch_add(1, Ordering::Relaxed);
                                    tracing::error!(dev_id, error = ?e, "del_dev on a leftover ublk device failed: the device is leaked");
                                    0
                                }
                            }
                        })
                        .await
                        .unwrap_or_else(|e| {
                            SCAN_RECLAIM_FAILURES.fetch_add(1, Ordering::Relaxed);
                            tracing::error!(dev_id, error = %e, "the reclaim of a leftover ublk device panicked: the device may be leaked");
                            0
                        })
                    })
                    .buffer_unordered(ORPHAN_SWEEP_CONCURRENCY)
                    .fold(0usize, |acc, n| async move { acc + n })
                    .await;
                tracing::info!(deleted, "background orphan sweep complete");
            });
        }

        self.persist_devices();
        out
    }

    /// Recover a known list of QUIESCED ublk devices identified by
    /// `(dev_id, export_name)` pairs — fast path for graceful handoff.
    ///
    /// Unlike [`recover_quiesced_devices`], this skips the kernel scan
    /// (`for_each_dev_id` + per-device state probe) entirely. The
    /// handoff predecessor already knows which devices it owns and
    /// passes the list via the handoff socket; the successor goes
    /// directly into the parallel `recover()` loop.
    ///
    /// This shaves the per-device kernel scan from the stall window —
    /// at 1000-device density, the scan alone is ~150 ms. With this
    /// path the only kernel work in the stall window is the actual
    /// `START_USER_RECOVERY` + per-tag FETCH_REQ + `END_USER_RECOVERY`
    /// trio per device.
    ///
    /// **State preconditions** (caller responsibility — not re-checked):
    /// - Every `dev_id` in `ids` references a device the kernel has in
    ///   QUIESCED state. If the device is LIVE or already deleted, the
    ///   recovery ioctl will fail and the device will be reported as
    ///   failed (returned as part of `usize` shortfall).
    /// - The `BlockHandler` returned by `get_handler(export_name)` is
    ///   ready to serve I/O (foyer cache open, WAL replayed, etc.).
    /// - `nr_queues` per device matches the kernel's view; mismatch
    ///   causes recovery to fail.
    ///
    /// Returns the number of successfully recovered devices.
    pub async fn recover_devices_by_id(
        &mut self,
        ids: &[(i32, String)],
        get_handler: impl Fn(&str) -> Option<std::sync::Arc<BlockHandler>>,
    ) -> Recovered {
        if !self.features.recovery {
            tracing::warn!(
                "kernel does not support UBLK_F_USER_RECOVERY; cannot recover handoff devices"
            );
            return Recovered::default();
        }
        if ids.is_empty() {
            return Recovered::default();
        }

        // Poll for QUIESCED state before recovery. Faster than
        // having `UblkDevice::recover` retry `start_user_recover` on
        // -EBUSY (each ioctl is ~1ms; hammering it 100x = 100ms+
        // worth of kernel work per device). Bounded 1s budget.
        let mut unready: Vec<(String, String)> = Vec::new();
        let probed: Vec<(i32, String, u16)> = {
            let ids = ids.to_vec();
            tokio::task::spawn_blocking(move || {
                let mut out = Vec::with_capacity(ids.len());
                for (dev_id, export_name) in ids {
                    let total_budget = std::time::Duration::from_secs(1);
                    let deadline = std::time::Instant::now() + total_budget;
                    let fast_phase_end =
                        std::time::Instant::now() + std::time::Duration::from_millis(100);
                    let result = loop {
                        let Ok(ctrl) = ublk_core::ctrl::UblkCtrl::new_simple(dev_id) else {
                            break None;
                        };
                        let state = u32::from(ctrl.dev_info().state);
                        if state == ublk_core::sys::UBLK_S_DEV_QUIESCED {
                            break Some((ctrl.dev_info().nr_hw_queues, state));
                        }
                        let now = std::time::Instant::now();
                        if now >= deadline {
                            break Some((ctrl.dev_info().nr_hw_queues, state));
                        }
                        let delay = if now < fast_phase_end {
                            std::time::Duration::from_micros(50)
                        } else {
                            std::time::Duration::from_millis(1)
                        };
                        std::thread::sleep(delay);
                    };
                    match result {
                        None => {
                            tracing::warn!(
                                dev_id, export = %export_name,
                                "handoff: cannot open ublk ctrl, skipping"
                            );
                            continue;
                        }
                        Some((_nr_queues, state))
                            if state != ublk_core::sys::UBLK_S_DEV_QUIESCED =>
                        {
                            tracing::warn!(
                                dev_id, export = %export_name, state,
                                "handoff: device never reached QUIESCED, skipping"
                            );
                            continue;
                        }
                        Some((nr_queues, _)) => {
                            out.push((dev_id, export_name, nr_queues));
                        }
                    }
                }
                out
            })
            .await
            .unwrap_or_default()
        };

        for (_, name) in ids.iter().filter(|(_, n)| !probed.iter().any(|(_, p, _)| p == n)) {
            unready.push((name.clone(), "its device could not be read or never reached QUIESCED".to_string()));
        }

        // Resolve handlers. Missing handler = caller bug (successor's
        // router should have every export the predecessor's snapshot
        // listed). Log and skip rather than kill the kernel device —
        // unlike crash recovery, in handoff we know who owns what.
        let mut to_recover: Vec<(i32, String, std::sync::Arc<BlockHandler>, u16)> =
            Vec::with_capacity(probed.len());
        for (dev_id, export_name, nr_queues) in probed {
            // This function holds the server's lock throughout, so no commit can change the entry before the insert below.
            if !reserve_kernel::recover_may_insert(self.entry(&export_name)) {
                tracing::debug!(
                    dev_id, export = %export_name,
                    "handoff: already registered or being registered, skipping"
                );
                continue;
            }
            let Some(handler) = get_handler(&export_name) else {
                tracing::error!(
                    dev_id, export = %export_name,
                    "handoff: no handler for known export — successor's router is incomplete"
                );
                unready.push((export_name, "the successor has no handler for it".to_string()));
                continue;
            };
            to_recover.push((dev_id, export_name, handler, nr_queues));
        }

        tracing::info!(count = to_recover.len(), "handoff: recovering devices");

        // Parallel recover() loop — same machinery as the crash-recovery
        // path, just without scan-then-classify.
        let preferred_node = self.preferred_node();
        let (recovered, parked) = run_recoveries(to_recover, |dev_id, export_name, handler, nr_queues| {
            let features = self.features.clone();
            let pool = &self.pool;
            async move { device::UblkDevice::recover(dev_id, handler, nr_queues, export_name, &features, preferred_node, pool).await }
        })
        .await;
        let mut out = self.settle_recoveries(recovered, parked);
        out.parked.append(&mut unready);
        self.persist_devices();
        out
    }

    /// Shutdown the ublk transport without removing kernel devices.
    ///
    /// **M6.1**: this no longer calls `kill_dev`. Calling `STOP_DEV` on
    /// a device with VMs writing to it deadlocks the kernel: the
    /// `io_wq` workers wait for userspace COMMITs that never arrive
    /// (because the userspace queue threads / worker pool are exiting),
    /// leaving D-state threads behind that can only be cleared by a
    /// reboot. We hit this once during M0/M1 deployment.
    ///
    /// Instead: the worker pool drops its hosted `Rc<UblkQueue>`s and
    /// closes its io_uring fds, the daemon drops the persisted device
    /// map (so a clean restart starts fresh), and the kernel handles
    /// the userspace-vanishes case via `UBLK_F_USER_RECOVERY` —
    /// devices transition to QUIESCED, bios queue up, and the next
    /// daemon's `recover_quiesced_devices()` reattaches them.
    ///
    /// This means a clean shutdown is **indistinguishable from a crash**
    /// from the kernel's point of view. That's the design intent of
    /// `UBLK_F_USER_RECOVERY`: the device persists across daemon
    /// lifetimes. Operators that want a device truly gone must call
    /// `remove_device` (which still does call `kill_dev`, with the
    /// caller-owns-quiescing-the-VMs contract documented there).
    ///
    /// Snapshot per-worker capacity and utilization. Cheap (relaxed
    /// atomic loads, no lock or message roundtrip to the worker threads).
    /// Returned tuples are `(worker_idx, used_slots, capacity_slots,
    /// hosted_queues)` — used by the `/metrics` endpoint and a debug
    /// log line on every `add_device` so we see drift toward hot-spotting
    /// before it becomes an AddQueue failure.
    pub fn worker_capacity_snapshot(&self) -> Vec<(usize, usize, usize, usize)> {
        self.pool.capacity_snapshot()
    }

    /// There is no per-device failure mode in this path, just resource drops; a worker thread that panicked while stopping is returned.
    pub async fn shutdown(self) -> anyhow::Result<()> {
        let device_count = self.devices.len();
        let dev_ids: Vec<i32> = self.devices.values().map(|d| d.dev_id()).collect();

        // Drop the worker pool — every worker receives `Shutdown`,
        // drops its hosted queues' Rc clones (the io_task futures are
        // cancelled by executor drop), and exits. The kernel sees each
        // worker's io_uring fd close and transitions the corresponding
        // ublk device(s) to QUIESCED via UBLK_F_USER_RECOVERY.
        // A register running outside the lock holds the pool too: the router swaps the server out only when idle (`is_idle`), so the pool is
        // ours alone here. A pool still shared is an error, not a silent skip.
        // A failed pool shutdown (a worker thread panicked) is returned once the rest of the shutdown has run: the devices are still released.
        let pool_result = match Arc::try_unwrap(self.pool) {
            Ok(pool) => pool.shutdown().await,
            Err(_) => Err(std::io::Error::other("ublk worker pool still in use by a running register: shutdown refused")),
        };

        // Drop the per-device records (they hold Arc<UblkDev>; once
        // every UblkQueue's Arc clone is gone via the pool drop, this
        // is the last reference and the kernel record is freed).
        // Explicit drop for clarity.
        drop(self.devices);

        // Persisted dev_id map: keep it. On next start the daemon's
        // `recover_quiesced_devices` reads kernel state directly via
        // `for_each_dev_id`, so the map is just a hint for stable
        // /dev/ublkbN paths after a true clean restart.
        if let Some(ref cache_dir) = self.cache_dir {
            // Touch nothing — the map remains accurate as long as the
            // kernel devices it points to are still QUIESCED.
            let _ = cache_dir;
        }

        // The LIVE→QUIESCED transition is driven by the kernel observing
        // the last io_uring fd touching the cdev close. Closing happens
        // synchronously when we drop the worker pool + devices above,
        // but the kernel's state-machine update is itself asynchronous —
        // returning before it lands creates a flaky window where a
        // subsequent `add_device(recover)` on the same dev_id (e.g.
        // fs_crash_recovery phase 3) issues `GET_DEV_INFO2` against an
        // in-flight transition and the kernel responds `-EOPNOTSUPP`.
        // Poll each device for QUIESCED state with a bounded *outer*
        // deadline AND a per-probe `timeout`, so a stuck control-plane
        // ioctl in `UblkCtrl::new_simple` can't park the awaiter forever
        // (the outer-deadline-only version wedged CI when a probe
        // blocked in the kernel — `spawn_blocking` doesn't cancel on
        // await abandonment, so the wrapping `timeout` is the only
        // way to actually move past it).
        // After dropping the worker pool and devices we own no userspace
        // refs on the cdev, but the kernel-side transition runs in
        // `ublk_ch_release_work_fn` (drivers/block/ublk_drv.c) which
        // reschedules itself every 1 jiffy until io_uring's bvec
        // registered-buffer GC drops the last bvec ref — measured ~50 ms
        // on HZ=1000 Azure 6.17. Returning before that lands creates
        // a race where the next `add_device` sees `state=LIVE`, falls
        // through to the fresh-ADD path with the persisted dev_id, hits
        // `-EEXIST` from `ublk_alloc_dev_number`, ublk-core retries with
        // the legacy IOC opcode, and the kernel — built without
        // `CONFIG_BLKDEV_UBLK_LEGACY_OPCODES` — responds `-EOPNOTSUPP`.
        // Net symptom: `UringIOError(-95)` at `ublk ctrl build`.
        //
        // Empirically: 40% failure rate without this wait, 0% with it
        // (n=50 each, fs_crash_recovery::test_fs_crash_fsync_honored_ublk).
        // The probe is bounded both per-call (200 ms via `tokio::timeout`,
        // because `spawn_blocking` doesn't cancel on await abandonment)
        // and per-server (2 s total across all devices). A stuck probe
        // logs and we proceed — better to ship the next add_device with a
        // 200 ms tail-latency hit than to hang shutdown forever.
        let outer_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        for dev_id in dev_ids {
            while std::time::Instant::now() < outer_deadline {
                let probe = tokio::time::timeout(
                    std::time::Duration::from_millis(200),
                    tokio::task::spawn_blocking(move || -> Option<u32> {
                        let ctrl = ublk_core::ctrl::UblkCtrl::new_simple(dev_id).ok()?;
                        Some(u32::from(ctrl.dev_info().state))
                    }),
                )
                .await;
                let state = probe.ok().and_then(|r| r.ok()).flatten();
                match state {
                    Some(s) if s == ublk_core::sys::UBLK_S_DEV_QUIESCED => break,
                    None => break, // device gone or probe timed out
                    _ => {
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    }
                }
            }
        }

        tracing::info!(
            count = device_count,
            "ublk transport shut down (kernel devices left QUIESCED for recovery)"
        );
        pool_result.map_err(|e| anyhow::anyhow!("ublk worker pool shutdown failed: {e}"))
    }
}

/// The scan's decision and its recovery step, with a fake in place of the kernel.
#[cfg(test)]
mod scan_shell_tests {
    use super::*;

    const QUIESCED: u32 = 2;

    fn parked(dev_id: i32, export: Option<&str>) -> ProbedDev {
        let mark = glidefs_kernels::ublk_ctrl_kernel::OWNER_MARK;
        ProbedDev { dev_id, mark, state: QUIESCED, export_name: export.map(String::from), nr_queues: 1 }
    }

    /// A device whose recovery fails is on no list a delete reads, is returned by name, and the next pass takes it.
    #[tokio::test]
    async fn a_failed_recovery_leaves_the_device_parked_and_the_next_pass_recovers_it() {
        let failures = RECOVER_FAILURES.load(Ordering::Relaxed);
        for attempt in 0..2 {
            let plan = plan_scan(vec![parked(7, Some("vol"))], |_| Some(()), |_| false, |_| true);
            assert!(plan.kill.is_empty());
            let (recovered, left) =
                run_recoveries(plan.recover, |id, _, (), _| async move { if attempt == 0 { Err("ring setup failed") } else { Ok(id) } }).await;
            if attempt == 0 {
                assert!(recovered.is_empty());
                assert_eq!(left, vec![("vol".to_string(), "ring setup failed")]);
            } else {
                assert_eq!(recovered, vec![("vol".to_string(), 7)]);
                assert!(left.is_empty());
            }
        }
        assert!(RECOVER_FAILURES.load(Ordering::Relaxed) > failures);
    }

    /// `mut_scan_reclaims_unnamed`: only a parked device naming an export nobody owes is deleted.
    #[test]
    fn only_a_parked_device_of_an_export_nobody_owes_is_deleted() {
        let unknown = SCAN_UNKNOWN_DEVICES.load(Ordering::Relaxed);
        let probed = vec![parked(1, None), parked(2, Some("owed")), parked(3, Some("purged")), parked(4, Some("held"))];
        let plan = plan_scan(probed, |_| None::<()>, |n| n == "held", |n| n == "owed");
        assert_eq!(plan.kill, vec![3]);
        assert!(plan.recover.is_empty());
        assert!(SCAN_UNKNOWN_DEVICES.load(Ordering::Relaxed) > unknown);
    }
}
