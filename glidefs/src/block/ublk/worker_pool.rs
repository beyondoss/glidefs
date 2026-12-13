//! Worker pool for the multiplexed ublk transport.
//!
//! Each worker is a dedicated OS thread owning one io_uring + eventfd +
//! [`QueueExecutor`]. Many ublk queues (from many devices) are hosted per
//! worker; their `io_task` futures all coexist in the worker's executor and
//! their submissions all flow through the worker's single `WorkerRing`.
//!
//! # Cross-thread protocol
//!
//! Async-land code interacts with a worker through its [`WorkerHandle`] —
//! `Send` because it's just an `mpsc::Sender + JoinHandle`. The worker
//! thread itself owns `Rc`-backed state (queues, executor, ring) so it is
//! `!Send` by construction; the single-issuer io_uring constraint cannot
//! be violated by accident.
//!
//! Every `WorkerHandle::send` writes to the worker's eventfd in addition
//! to pushing into the channel — that wakes the worker's `io_uring_enter`
//! immediately, so AddQueue/RemoveQueue/Shutdown latency is bounded by
//! one wake hop, not by the submit timeout.

use std::collections::HashMap;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};

use crate::block::handler::BlockHandler;
use ublk_core::UblkUringData;
use ublk_core::io::{UblkDev, UblkQueue, WorkerRing};

use super::device::{
    EventFd, QueueExecutor, ZcRoute, drain_eventfd, io_task, is_zero_copy, place_zero_copy,
    signal_eventfd,
};
use super::numa::NodeTopology;
use super::zc_pool::ZcPool;

/// Bounded inbox capacity. 64 is comfortable for the AddQueue/RemoveQueue
/// traffic we expect (one device add ≈ `nr_queues` messages).
const WORKER_INBOX_CAPACITY: usize = 64;

/// `WakeupBits` capacity in 64-bit words. 1024 words = 65 536 bits =
/// ~1024 queues × depth=64 tags + slack for daemons. At 16 workers and
/// `nr_queues=4` this supports up to ~4096 devices. Memory cost per
/// worker is ~8 KiB of atomic state — negligible.
///
/// Originally 128 words (8192 bits, ~128 queues/worker). At 1000 devices
/// × 4 queues hashed across 16 workers (~250 queues/worker average) this
/// overflowed and `QueueExecutor::spawn`'s capacity assert panicked,
/// killing the worker thread mid-`AddQueue`. Surfaced during M7 scale
/// bring-up.
const WORKER_WAKEUP_WORDS: usize = 1024;

/// Worker io_uring SQ/CQ depth. Sized so many queues' tags can submit
/// concurrently without spilling. Worker SQs need to fit
/// `nr_queues × depth` outstanding ublk commands plus the eventfd
/// PollAdd; 1024 is generous.
const WORKER_SQ_DEPTH: u32 = 1024;
const WORKER_CQ_DEPTH: u32 = 2048;

/// Time spent in `io_uring_enter` before falling through to drain the
/// inbox / re-tick. With the eventfd fast-wake on `WorkerHandle::send`,
/// this is just an upper bound on idle latency, not the common path.
const WORKER_IDLE_NSEC: u32 = 250_000_000; // 250 ms

/// Stable identifier for a hosted queue. `(dev_id, qid)` is unique
/// across the daemon (the kernel guarantees unique `dev_id`s within
/// glidefs's namespace).
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct QueueKey {
    pub dev_id: i32,
    pub qid: u16,
}

/// Cross-thread message to a worker.
pub(super) enum WorkerMsg {
    /// Stop hosting queues, drain the executor, and exit.
    Shutdown { done: oneshot::Sender<()> },
    /// Construct and host a new queue. The worker builds the
    /// [`UblkQueue`] from the given `dev` + its own ring, then spawns
    /// one `io_task` per tag into its executor. `ready` fires when the
    /// queue is fully wired up — at that point the kernel's
    /// `START_DEV` may proceed safely.
    AddQueue {
        dev: Arc<UblkDev>,
        handler: Arc<BlockHandler>,
        qid: u16,
        ready: oneshot::Sender<Result<(), String>>,
    },
    /// Drop the named queue's `Rc<UblkQueue>`. The queue's `io_task`
    /// futures are still running in the executor — they exit naturally
    /// when the kernel signals `UBLK_IO_RES_ABORT` on `kill_dev`. M4
    /// minimal: this is best-effort; M6 makes the drain explicit.
    RemoveQueue {
        key: QueueKey,
        done: oneshot::Sender<()>,
    },
}

/// Lock-free per-worker counters published by the worker thread after
/// every AddQueue / RemoveQueue / tick that frees a slot. Read by anyone
/// (HTTP `/metrics`, debug-log emitters, scheduling heuristics).
///
/// All reads use `Ordering::Relaxed`; these are observability counters,
/// not synchronization. Inconsistent snapshots (e.g., `used` momentarily
/// higher than `hosted * queue_depth`) are acceptable.
pub(super) struct WorkerStats {
    /// Task slots currently holding a future (live io_tasks + daemons).
    pub used: AtomicUsize,
    /// `WakeupBits` total slot capacity — constant after worker startup.
    pub capacity: AtomicUsize,
    /// Number of ublk queues hosted on this worker (= `hosted.len()`).
    pub hosted_queues: AtomicUsize,
}

impl WorkerStats {
    fn new() -> Self {
        Self {
            used: AtomicUsize::new(0),
            capacity: AtomicUsize::new(0),
            hosted_queues: AtomicUsize::new(0),
        }
    }
}

/// Async-side handle to one worker. `Send`.
pub(super) struct WorkerHandle {
    inbox: mpsc::Sender<WorkerMsg>,
    /// Worker's eventfd, cloned here so that every `send` can write to
    /// it — the write generates a CQE on the worker's PollAdd watcher,
    /// which immediately unblocks `io_uring_enter`. Without this, msgs
    /// would sit in the inbox until the next ~250ms timeout fires.
    eventfd: Arc<EventFd>,
    /// Live stats published by the worker thread. Cloned into the
    /// worker so updates and reads share the same Arc'd counters.
    stats: Arc<WorkerStats>,
    join: Option<JoinHandle<()>>,
    pub(super) idx: usize,
}

/// Send-able snapshot of a worker's send-side state for use from
/// `spawn_blocking` contexts where the caller can't borrow
/// `&WorkerPool`. Bundles the inbox sender + eventfd so blocking-side
/// code can `inbox.blocking_send(msg)` then signal the eventfd to wake
/// the worker's `io_uring_enter` immediately.
#[derive(Clone)]
pub(super) struct WorkerHandleSnapshot {
    pub(super) inbox: mpsc::Sender<WorkerMsg>,
    pub(super) eventfd: Arc<EventFd>,
}

impl WorkerHandle {
    fn spawn(
        idx: usize,
        cpu: usize,
        tokio_handle: tokio::runtime::Handle,
        zc: Arc<ZcPool>,
    ) -> std::io::Result<Self> {
        let (tx, rx) = mpsc::channel(WORKER_INBOX_CAPACITY);
        // Build the eventfd async-side so we can hand a clone to the
        // handle (for fast-wake on send) and a clone to the worker
        // (for the executor wakers + PollAdd watcher).
        let eventfd = Arc::new(EventFd::new()?);
        let efd_for_thread = Arc::clone(&eventfd);
        let stats = Arc::new(WorkerStats::new());
        let stats_for_thread = Arc::clone(&stats);
        let join = std::thread::Builder::new()
            .name(format!("ublk-worker-{idx}"))
            .spawn(move || {
                // Catch panics at the worker boundary. A panic here would
                // otherwise terminate the OS thread silently, orphaning
                // every queue assigned to this worker (kernel devices
                // remain in QUIESCED state until next-daemon recovery).
                // Unwind drops the worker's UblkQueue/UblkDev locals via
                // RAII, releasing the io_uring fixed-file slot and mmap
                // before catch_unwind observes the panic.
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    worker_thread_main(
                        idx,
                        cpu,
                        rx,
                        tokio_handle,
                        efd_for_thread,
                        stats_for_thread,
                        zc,
                    )
                }));
                if let Err(payload) = result {
                    crate::task::record_panic();
                    let msg = crate::task::panic_message(payload.as_ref());
                    tracing::error!(worker = idx, cpu, "ublk worker thread panicked: {}", msg,);
                    // Pool detects worker death lazily: subsequent
                    // WorkerHandle::send to this worker fails with
                    // SendError (channel disconnected because rx was
                    // dropped during the unwind). That propagates as
                    // an AddQueue/RemoveQueue failure to the caller,
                    // which surfaces it via the existing error path.
                }
            })?;
        Ok(Self {
            inbox: tx,
            eventfd,
            stats,
            join: Some(join),
            idx,
        })
    }

    /// Borrow the live `WorkerStats` for read-only observation.
    #[allow(dead_code)] // wired through pool below
    pub(super) fn stats(&self) -> &Arc<WorkerStats> {
        &self.stats
    }

    /// Send a message and wake the worker's `io_uring_enter`. Returns
    /// `Err` only if the worker has exited and the channel is closed.
    pub(super) async fn send(
        &self,
        msg: WorkerMsg,
    ) -> Result<(), mpsc::error::SendError<WorkerMsg>> {
        self.inbox.send(msg).await?;
        signal_eventfd(self.eventfd.fd());
        Ok(())
    }
}

/// Pool of K worker threads, partitioned across NUMA nodes.
///
/// # Layout
///
/// Workers are grouped per NUMA node. On a single-socket box the
/// topology probe returns one node, so this collapses to a flat list —
/// identical behavior to the pre-NUMA pool. On a 2-socket AWS metal
/// box the probe returns two nodes, each containing half the workers,
/// each pinned to a CPU on its own node.
///
/// Placement (`worker_for`) hashes within the device's preferred node
/// when one is known (resolved from the data file's backing NVMe via
/// [`super::numa::numa_node_for_path`]), or round-robins across all
/// workers when not. Both paths use the same FNV-1a + qid_seed hash
/// the pre-NUMA pool used, just with a different modulus.
///
/// # Shutdown
///
/// Prefer `shutdown().await` over relying on `Drop`. The `Drop` impl is a
/// safety net only: it drops the inbox senders so workers exit on
/// `Disconnected`, but it does **not** join the threads — joining would
/// block the caller (and a tokio runtime thread, if dropped from async)
/// for up to `WORKER_IDLE_NSEC × num_workers` while workers wait out
/// their `io_uring_enter` timeouts. Use `shutdown()` for a clean,
/// non-blocking join via `spawn_blocking`.
pub(super) struct WorkerPool {
    /// Workers grouped by NUMA-node index (matches the order of
    /// `topology.nodes()`). Each inner Vec is non-empty: every probed
    /// node gets at least one worker, even if `total_workers <
    /// num_nodes`.
    nodes: Vec<Vec<WorkerHandle>>,
    topology: Arc<dyn NodeTopology>,
    /// Zero-copy workers, paired by index with the workers above. Lazily
    /// started, so a host without kernel ZC never creates a thread.
    zc: Arc<ZcPool>,
    /// Queue slots of devices in background teardown that the pool has freed but whose kernel device is not yet deleted (see `teardown`).
    teardown_held: Arc<AtomicUsize>,
}

impl WorkerPool {
    /// Spawn workers, partitioned across the topology's NUMA nodes.
    ///
    /// `total_workers` is a target; the actual count is `num_nodes ×
    /// max(1, total_workers / num_nodes)`. On a single-node host this
    /// equals `total_workers`. On a 2-node host with `total_workers =
    /// 16` it equals 16 (8 per node). On `total_workers = 1` with two
    /// nodes the result is 2 (one per node) — we never leave a node
    /// without a worker, because a device pinned to that node would
    /// otherwise be unplaceable.
    ///
    /// Caller must be inside a tokio runtime context
    /// (`tokio::runtime::Handle::current()` succeeds) so workers can
    /// re-enter it for `tokio::spawn`-using handler futures.
    pub(super) fn new(
        total_workers: usize,
        topology: Arc<dyn NodeTopology>,
    ) -> std::io::Result<Self> {
        Self::build(total_workers, topology, None)
    }

    /// As [`Self::new`], with a lower per-ZC-worker queue limit (tests
    /// exercising a full pool without 256 real queues per worker).
    #[cfg(test)]
    pub(super) fn new_with_zc_limit(
        total_workers: usize,
        topology: Arc<dyn NodeTopology>,
        zc_max_queues: usize,
    ) -> std::io::Result<Self> {
        Self::build(total_workers, topology, Some(zc_max_queues))
    }

    fn build(
        total_workers: usize,
        topology: Arc<dyn NodeTopology>,
        zc_max_queues: Option<usize>,
    ) -> std::io::Result<Self> {
        if total_workers == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "WorkerPool needs at least one worker",
            ));
        }
        let nodes_topo = topology.nodes();
        if nodes_topo.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "NodeTopology returned zero nodes",
            ));
        }
        let num_nodes = nodes_topo.len();
        let per_node = (total_workers / num_nodes).max(1);

        let handle = tokio::runtime::Handle::current();
        // `(node_index, cpu)` per worker, in worker-index order. Round-robin
        // within each node's CPU list so workers pin to distinct CPUs when
        // there are enough; otherwise they share.
        let layout: Vec<(usize, usize)> = nodes_topo
            .iter()
            .enumerate()
            .flat_map(|(ni, node)| {
                (0..per_node).map(move |slot| (ni, node.cpus[slot % node.cpus.len()]))
            })
            .collect();
        let mut zc_pool = ZcPool::new(&layout);
        if let Some(m) = zc_max_queues {
            zc_pool = zc_pool.with_max_queues(m);
        }
        let zc = Arc::new(zc_pool);
        let mut nodes: Vec<Vec<WorkerHandle>> = Vec::with_capacity(num_nodes);
        let mut next_idx = 0usize;
        for node in nodes_topo {
            let mut node_workers = Vec::with_capacity(per_node);
            for _ in 0..per_node {
                let cpu = layout[next_idx].1;
                match WorkerHandle::spawn(next_idx, cpu, handle.clone(), Arc::clone(&zc)) {
                    Ok(h) => node_workers.push(h),
                    Err(e) => {
                        tracing::error!(
                            worker = next_idx,
                            node = node.id,
                            cpu,
                            error = %e,
                            spawned = next_idx,
                            "failed to spawn worker; aborting pool init"
                        );
                        return Err(e);
                    }
                }
                next_idx += 1;
            }
            nodes.push(node_workers);
        }
        tracing::info!(
            total = next_idx,
            nodes = num_nodes,
            per_node,
            "ublk worker pool spawned"
        );
        Ok(Self {
            nodes,
            topology,
            zc,
            teardown_held: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Zero-copy queues the host can hold (`K * ZC_MAX_QUEUES`).
    pub(super) fn zc_queue_capacity(&self) -> usize {
        self.zc.queue_capacity()
    }

    /// Zero-copy queue slots in use (see `ZcPool::queues_in_use`), plus the slots of devices in background teardown that are freed but whose kernel
    /// device is not yet deleted: admission counts a device until it is really gone.
    pub(super) fn zc_queues_in_use(&self) -> usize {
        self.zc.queues_in_use() + self.teardown_held.load(Ordering::Acquire)
    }

    /// The hold a `teardown::Teardown` adds to while its device is not deleted.
    pub(super) fn teardown_held(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.teardown_held)
    }

    pub(super) fn num_workers(&self) -> usize {
        self.nodes.iter().map(|n| n.len()).sum()
    }

    #[cfg(test)]
    pub(super) fn num_nodes(&self) -> usize {
        self.nodes.len()
    }

    /// Snapshot per-worker capacity / utilization for observability.
    /// Cheap (relaxed atomic loads, no roundtrip to the worker thread).
    /// Returns one `(idx, used, capacity, hosted_queues)` tuple per worker.
    #[allow(dead_code)] // exposed for /metrics + debug logging
    pub(super) fn capacity_snapshot(&self) -> Vec<(usize, usize, usize, usize)> {
        self.nodes
            .iter()
            .flat_map(|n| n.iter())
            .map(|w| {
                let s = w.stats();
                (
                    w.idx,
                    s.used.load(Ordering::Relaxed),
                    s.capacity.load(Ordering::Relaxed),
                    s.hosted_queues.load(Ordering::Relaxed),
                )
            })
            .collect()
    }

    /// Send-able snapshot of `worker_for(export_name, qid,
    /// preferred_node)`'s send side. Used from `spawn_blocking` callers
    /// that can't hold a `&WorkerPool` borrow across the closure.
    pub(super) fn worker_snapshot(
        &self,
        export_name: &str,
        qid: u16,
        preferred_node: Option<usize>,
    ) -> WorkerHandleSnapshot {
        let w = self.worker_for(export_name, qid, preferred_node);
        WorkerHandleSnapshot {
            inbox: w.inbox.clone(),
            eventfd: Arc::clone(&w.eventfd),
        }
    }

    /// Pick the worker that should host this `(export_name, qid)`.
    ///
    /// If `preferred_node` is `Some(id)` and the topology knows that
    /// node, the hash distributes within that node's workers — keeping
    /// io_uring submission and NVMe completion on the same socket. If
    /// `preferred_node` is `None` (data file's backing device reported
    /// `numa_node = -1`, ZFS-on-multiple-NVMe, single-node host, etc.)
    /// the hash distributes across all workers globally — matches
    /// pre-NUMA behavior.
    ///
    /// Hash uses inline FNV-1a + a `qid_seed` permutation. Deterministic
    /// across runs given the same pool size, which makes placement
    /// reproducible in tests.
    pub(super) fn worker_for(
        &self,
        export_name: &str,
        qid: u16,
        preferred_node: Option<usize>,
    ) -> &WorkerHandle {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325; // FNV-1a 64-bit offset basis
        for &b in export_name.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3); // FNV prime
        }
        // Mix qid in via a multiplier large enough to distribute across
        // the low bits regardless of name-hash; doesn't need to be a
        // cryptographic PRP, just a permutation.
        let qid_seed: u64 = u64::from(qid).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mixed = h ^ qid_seed;

        // Resolve a per-node bucket when the device has a preference
        // we can honor; otherwise spread across every worker.
        if let Some(node_id) = preferred_node
            && let Some(node_idx) = self.topology.index_of(node_id)
            && let Some(workers) = self.nodes.get(node_idx)
            && !workers.is_empty()
        {
            let bucket = mixed as usize % workers.len();
            return &workers[bucket];
        }
        let total = self.num_workers();
        debug_assert!(total > 0, "pool constructed with at least one worker");
        let bucket = mixed as usize % total;
        // Walk node-by-node to flatten the global bucket index.
        let mut cursor = bucket;
        for node_workers in &self.nodes {
            if cursor < node_workers.len() {
                return &node_workers[cursor];
            }
            cursor -= node_workers.len();
        }
        unreachable!("bucket modulo num_workers is always within range")
    }

    /// Send `Shutdown` to every worker and join the threads. Acks and
    /// thread joins run concurrently so total shutdown latency is
    /// bounded by the slowest single worker, not by N×latency.
    pub(super) async fn shutdown(mut self) -> std::io::Result<()> {
        let total = self.num_workers();
        let mut done_rxs: Vec<(usize, oneshot::Receiver<()>)> = Vec::with_capacity(total);
        for w in self.nodes.iter().flat_map(|n| n.iter()) {
            let (done_tx, done_rx) = oneshot::channel();
            let _ = w.send(WorkerMsg::Shutdown { done: done_tx }).await;
            done_rxs.push((w.idx, done_rx));
        }

        // Await every ack in parallel.
        let ack_futs = done_rxs.into_iter().map(|(idx, rx)| async move {
            match rx.await {
                Ok(()) => tracing::debug!(worker = idx, "worker shutdown ack"),
                // Sender dropped without ack — worker exited unexpectedly
                // (panic, channel-close path, etc.). The thread join below
                // will surface the panic itself; this just makes the early
                // exit visible in the shutdown trace.
                Err(_) => {
                    tracing::warn!(worker = idx, "worker exited without sending shutdown ack")
                }
            }
        });
        futures::future::join_all(ack_futs).await;

        // Join every thread in parallel. `JoinHandle::join` blocks, so
        // each goes through its own `spawn_blocking` and we wait for
        // the set with `join_all`.
        let join_futs: Vec<_> = self
            .nodes
            .iter_mut()
            .flat_map(|n| n.iter_mut())
            .filter_map(|w| w.join.take().map(|j| (w.idx, j)))
            .map(|(idx, join)| {
                tokio::task::spawn_blocking(move || match join.join() {
                    Ok(()) => None,
                    Err(e) => {
                        crate::task::record_panic();
                        tracing::error!(worker = idx, ?e, "worker thread panicked");
                        Some(idx)
                    }
                })
            })
            .collect();
        let mut panicked: Vec<usize> = Vec::new();
        let mut join_failed = 0usize;
        for r in futures::future::join_all(join_futs).await {
            match r {
                Ok(Some(idx)) => panicked.push(idx),
                Ok(None) => {}
                // The blocking task that joins the thread failed (cancelled or panicked itself): the thread's outcome is unknown.
                Err(_) => join_failed += 1,
            }
        }

        // The workers' executors are gone, so every ZC queue has been told
        // to stop. Close the ZC rings too: the kernel moves a device to
        // QUIESCED only when the last ring touching its cdev closes.
        self.zc.shutdown().await;

        tracing::info!(count = total, "ublk worker pool shut down");
        crate::task::worker_stop_result(&panicked, join_failed)
    }
}

impl Drop for WorkerPool {
    /// Final safety net: dropping the pool drops every inbox sender (so
    /// each worker's `rx.try_recv()` returns `Disconnected` and the loop
    /// exits). We deliberately do **not** `JoinHandle::join` here —
    /// joining would block the caller for up to
    /// `WORKER_IDLE_NSEC × num_workers` while workers wait out their
    /// `io_uring_enter` timeouts, which is unacceptable if `drop()` runs
    /// on a tokio runtime thread. Callers that need a clean join must
    /// call `shutdown().await` before dropping.
    fn drop(&mut self) {
        let leftover: Vec<usize> = self
            .nodes
            .iter()
            .flat_map(|n| n.iter())
            .filter(|w| w.join.is_some())
            .map(|w| w.idx)
            .collect();
        if !leftover.is_empty() {
            tracing::warn!(
                workers = ?leftover,
                "WorkerPool dropped without shutdown(); threads will exit on \
                 channel-disconnect but are not joined here to avoid blocking"
            );
        }
        // Senders drop with `self.nodes`; JoinHandles drop unjoined.
    }
}

// ---------------------------------------------------------------------------
// Worker thread
// ---------------------------------------------------------------------------

/// A RemoveQueue that has dropped its `hosted` entry but is still
/// waiting for the io_task futures to drop their `Rc<UblkQueue>`
/// clones. We `weak.upgrade().is_none()` after each executor tick to
/// detect when the last clone has been dropped — at which point
/// `UblkQueue::Drop` has *just run* on this thread (it runs wherever
/// the last `Rc` lives, which is the worker thread because the io_task
/// futures and their `Rc` clones never leave it). Drop unmaps the
/// cdev's `io_cmd_buf` and releases the io_uring fixed-file slot —
/// both of which the kernel `UBLK_CMD_DEL_DEV` blocks on. So acking
/// `done` here gates the caller's `del_dev` ioctl on the actual mmap
/// release, not just on the bookkeeping removal.
struct PendingRemove {
    key: QueueKey,
    weak: Weak<UblkQueue>,
    done: Option<oneshot::Sender<()>>,
}

/// Per-worker state hosted on the worker thread. `!Send` (holds `Rc`).
struct WorkerState<'a> {
    ring: WorkerRing,
    eventfd: Arc<EventFd>,
    executor: QueueExecutor<'a>,
    /// Queues currently hosted on this worker. Each `Rc<UblkQueue>` is
    /// also captured by its tag's `io_task` futures in the executor; the
    /// queue is dropped only when both this map's entry is removed AND
    /// every io_task referencing it has exited.
    hosted: HashMap<QueueKey, Rc<UblkQueue>>,
    /// RemoveQueue requests that have dropped their `hosted` entry but
    /// are waiting for io_tasks to release their `Rc<UblkQueue>` clones.
    /// Drained after each `tick()`: entries whose `weak.upgrade()`
    /// returns `None` are acked and removed. See `PendingRemove`.
    pending_removes: Vec<PendingRemove>,
    /// Set when a `WorkerMsg::Shutdown` arrives. The main loop exits as
    /// soon as the inbox is fully drained for this iteration.
    shutdown_done: Option<oneshot::Sender<()>>,
    /// Zero-copy workers; a ZC queue's `io_task` hands its ring to one.
    zc: Arc<ZcPool>,
    /// Live counters this worker publishes to anyone reading via
    /// `WorkerHandle::stats()`. Updated after AddQueue / RemoveQueue /
    /// every `tick()` so used/hosted_queues reflect the latest state.
    stats: Arc<WorkerStats>,
}

fn worker_thread_main(
    idx: usize,
    cpu: usize,
    mut rx: mpsc::Receiver<WorkerMsg>,
    tokio_handle: tokio::runtime::Handle,
    eventfd: Arc<EventFd>,
    stats: Arc<WorkerStats>,
    zc: Arc<ZcPool>,
) {
    // Pin this worker thread to its assigned CPU. The CPU is chosen by
    // `WorkerPool::new` from the worker's owning NUMA node's `cpulist`,
    // so on a 2-socket box workers assigned to node 0 land on socket 0
    // CPUs and node 1's workers land on socket 1 CPUs. io_uring SQ/CQ
    // processing stays on-core, the executor's task storage hits L1,
    // and the kernel scheduler stops migrating us.
    //
    // Best-effort: a failure here just means the kernel's default
    // load-balancer continues to manage placement — degraded but
    // correct. Logged as a warning so it's visible.
    // SAFETY:
    // - `cpu_set_t` is a plain C struct with no invalid bit patterns; zero is
    //   the correct initial state and CPU_ZERO is functionally a memset(0).
    // - `set` is stack-allocated, properly aligned, and outlives the
    //   `sched_setaffinity` call (we don't return the address).
    // - `gettid()` always succeeds and returns the current thread's tid, which
    //   is a valid target for the calling process's `sched_setaffinity`.
    // - `size_of::<cpu_set_t>()` matches the kernel's expected mask size on
    //   the libc-supported architectures (x86-64, aarch64).
    // - `cpu < CPU_SETSIZE` invariant for `CPU_SET`: the topology's `cpulist`
    //   is sourced from `/sys/devices/system/node/nodeN/cpulist`, which the
    //   kernel guarantees is ≤ NR_CPUS, which is ≤ CPU_SETSIZE (1024) on all
    //   libc-supported archs. `CPU_SET` writes one bit; out-of-range would
    //   be OOB.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        let tid = libc::gettid();
        let ret = libc::sched_setaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if ret != 0 {
            let err = std::io::Error::last_os_error();
            tracing::warn!(
                worker = idx,
                cpu,
                error = %err,
                "sched_setaffinity failed; worker will run with default scheduling"
            );
        } else {
            tracing::debug!(worker = idx, cpu, "worker pinned to CPU");
        }
    }

    // Build the per-thread io_uring with SINGLE_ISSUER. coop_taskrun is
    // intentionally OMITTED — see device.rs::queue_io_loop for the
    // FETCH_REQ/START mutex deadlock rationale that applies here too.
    let ring = match io_uring::IoUring::builder()
        .setup_cqsize(WORKER_CQ_DEPTH)
        .setup_single_issuer()
        .build(WORKER_SQ_DEPTH)
        .map_err(ublk_core::UblkError::IOError)
        .and_then(WorkerRing::from_io_uring)
    {
        Ok(r) => r,
        Err(e) => {
            // Without a tracing subscriber (e.g. integration tests run
            // by `cargo test`), the structured log below disappears.
            // Mirror to stderr so the actual io_uring error reaches the
            // user instead of the opaque "worker startup failed" string
            // that `drain_until_shutdown` reports via AddQueue's reply.
            let err_str = format!("io_uring init failed: {e:?}");
            eprintln!("ublk-worker-{idx}: {err_str}");
            tracing::error!(worker = idx, error = ?e, "failed to init worker io_uring");
            drain_until_shutdown(&mut rx, &err_str);
            return;
        }
    };

    let mut state = WorkerState {
        ring: ring.clone(),
        eventfd: Arc::clone(&eventfd),
        executor: QueueExecutor::new(WORKER_WAKEUP_WORDS, Arc::clone(&eventfd)),
        hosted: HashMap::new(),
        pending_removes: Vec::new(),
        shutdown_done: None,
        zc,
        stats: Arc::clone(&stats),
    };
    // Publish the fixed slot capacity once so readers see a sensible
    // value before the first AddQueue.
    state
        .stats
        .capacity
        .store(state.executor.capacity(), Ordering::Relaxed);

    // Tokio handlers (S3 fetches, write_cache flush, etc.) call
    // `tokio::spawn`, `Notify`, etc. The runtime context must be set
    // before any io_task runs.
    let _tokio_guard = tokio_handle.enter();

    // Eventfd watcher daemon — keeps a `PollAdd` registered on the
    // eventfd so cross-thread wakes (executor wakers OR inbox sends)
    // generate a CQE that unblocks `io_uring_enter`.
    {
        let ring_for_daemon = ring.clone();
        let efd_fd = eventfd.fd();
        state.executor.spawn_daemon(async move {
            loop {
                let sqe = io_uring::opcode::PollAdd::new(
                    io_uring::types::Fd(efd_fd),
                    libc::POLLIN as u32,
                )
                .build();
                // SAFETY: a PollAdd names only the eventfd number, no memory. The eventfd stays open for the daemon's life:
                // the worker's `Arc<EventFd>` (`eventfd`) is dropped after `state` (and with it this daemon task).
                let result = match unsafe {
                    ublk_core::uring_async::ublk_submit_sqe_async(
                        &ring_for_daemon,
                        sqe,
                        UblkUringData::Target as u64,
                    )
                }
                .await
                {
                    Ok(r) => r,
                    Err(_) => break,
                };
                if result < 0 {
                    break;
                }
                drain_eventfd(efd_fd);
            }
        });
    }

    tracing::debug!(worker = idx, "worker thread ready");

    // Main event loop. All async machinery happens inside `block_on`
    // because the io_task futures use `.await`.
    let main_loop = run_worker_loop(idx, &ring, &eventfd, &mut state, &mut rx);
    block_on(main_loop);

    // Fire shutdown ack only after the loop fully unwinds (resources
    // dropped). Async-side caller blocks on this, so it must be the
    // last signal.
    let ack = state.shutdown_done.take();
    drop(state); // drops executor (tasks), hosted queues, eventfd Arc
    if let Some(done) = ack {
        let _ = done.send(());
    }
    tracing::debug!(worker = idx, "worker thread exited");
}

/// Worker main loop. Drains the inbox, drives io_uring, ticks the
/// executor, repeats. Exits on `Shutdown` or channel close.
async fn run_worker_loop(
    idx: usize,
    ring: &WorkerRing,
    eventfd: &Arc<EventFd>,
    state: &mut WorkerState<'_>,
    rx: &mut mpsc::Receiver<WorkerMsg>,
) {
    loop {
        // Track whether this iteration's inbox drain spawned new io_tasks.
        // Used below to decide whether to tick the executor BEFORE the
        // io_uring_enter call — see the comment block at that site.
        let mut just_added_queue = false;

        // Drain inbox non-blockingly. Multiple messages can arrive between
        // ticks (especially during a multi-queue device add).
        loop {
            use mpsc::error::TryRecvError;
            match rx.try_recv() {
                Ok(WorkerMsg::Shutdown { done }) => {
                    state.shutdown_done = Some(done);
                    tracing::debug!(worker = idx, "shutdown received");
                    return;
                }
                Ok(WorkerMsg::AddQueue {
                    dev,
                    handler,
                    qid,
                    ready,
                }) => {
                    handle_add_queue(idx, ring, state, dev, handler, qid, ready);
                    publish_stats(state);
                    just_added_queue = true;
                }
                Ok(WorkerMsg::RemoveQueue { key, done }) => {
                    // Drop the `hosted` map's `Rc<UblkQueue>` clone. The
                    // io_task futures still hold their own clones — they
                    // get dropped only after `kill_dev` fires abort CQEs
                    // and the io_tasks see `QueueIsDown`. Park the ack
                    // in `pending_removes` and gate it on `Weak::upgrade
                    // ().is_none()` after each tick, which is the moment
                    // `UblkQueue::Drop` has run on this thread (it
                    // munmaps `io_cmd_buf` and clears the io_uring
                    // fixed-file slot — both required for `del_dev` to
                    // unblock on the caller side).
                    if let Some(queue_rc) = state.hosted.remove(&key) {
                        let weak = Rc::downgrade(&queue_rc);
                        drop(queue_rc);
                        if weak.upgrade().is_none() {
                            // Already fully gone (no io_tasks captured a
                            // clone — possible after AddQueue failure).
                            let _ = done.send(());
                        } else {
                            state.pending_removes.push(PendingRemove {
                                key,
                                weak,
                                done: Some(done),
                            });
                            tracing::debug!(
                                worker = idx,
                                ?key,
                                "queue removal pending io_task drain"
                            );
                        }
                    } else {
                        // Not hosted — idempotent ack.
                        let _ = done.send(());
                    }
                    publish_stats(state);
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    tracing::debug!(worker = idx, "inbox disconnected, exiting");
                    return;
                }
            }
        }

        // CONDITIONAL pre-submit tick — only when this iteration's inbox
        // drain just added a queue (and thus spawned `queue_depth` fresh
        // io_tasks). Those io_tasks submit their initial FETCH_REQ
        // uring_cmd SQEs on their FIRST poll, *not* at spawn-time. If we
        // entered io_uring_enter first with `to_wait=1`, we'd block for
        // up to WORKER_IDLE_NSEC (250ms) waiting for CQEs that
        // physically can't arrive yet — no SQE has been submitted.
        //
        // The kernel's `ublk_ctrl_start_dev` blocks on
        // `wait_for_completion` until every queue's `nr_io_ready`
        // reaches `queue_depth`, so without this tick that 250ms
        // idle-timeout directly pinned device-add latency at exactly
        // 250ms (the daemon experiences it as a 250ms `START_DEV`
        // ioctl). Polling first flushes the FETCH_REQ SQEs into the
        // ring, then the submit pushes them to the kernel immediately,
        // which marks the queues ready and releases `start_dev`.
        //
        // **Conservative scoping**: gated on `just_added_queue` so this
        // change ONLY affects the device-add cold path. In steady-state
        // I/O (no new AddQueues this iteration), behavior is byte-for-
        // byte identical to before the fix — preserves whatever subtle
        // invariant `test_overwrite_survives_restart_ublk` relies on.
        if just_added_queue {
            state.executor.tick();
        }

        // Drive io_uring. ALWAYS block in the kernel for up to
        // WORKER_IDLE_NSEC, waking immediately when an SQE completes or the
        // eventfd fires.
        //
        // The eventfd watcher is a *daemon* task (`spawn_daemon` above) that
        // keeps a `PollAdd` permanently armed on the eventfd and re-arms it
        // forever, independent of any hosted queue. Every `WorkerHandle::send`
        // (AddQueue / RemoveQueue / Shutdown) writes the eventfd → PollAdd CQE
        // → `io_uring_enter` returns at once. So a queue-less worker has
        // nothing to gain from busy-polling: no I/O can target it until a
        // queue is assigned, and that assignment wakes it via the eventfd.
        //
        // Previously this was `if all_done() { 0 } else { 1 }` — i.e. a worker
        // with no hosted queues used `to_wait = 0`, making `io_uring_enter`
        // return instantly and busy-spin a full core. With N idle workers
        // (N = pool size − workers hosting queues) that burned ~N cores doing
        // nothing; on a host running few VMs that's most of the pool. Channel
        // close (sender dropped with no final message) is still noticed within
        // one WORKER_IDLE_NSEC tick, which is fine for shutdown latency.
        let to_wait = 1;
        let ts = io_uring::types::Timespec::new().nsec(WORKER_IDLE_NSEC);
        let submit_result = ring.with_mut(|r| {
            let args = io_uring::types::SubmitArgs::new().timespec(&ts);
            r.submitter().submit_with_args(to_wait, &args)
        });
        // ETIME is the expected wakeup path when nothing else completed within
        // WORKER_IDLE_NSEC; any other error means the ring is in a degraded
        // state (EAGAIN/EBUSY/EINVAL...) and silently swallowing it would mask
        // a stuck worker behind apparent normal ticking.
        if let Err(e) = submit_result
            && e.raw_os_error() != Some(libc::ETIME)
        {
            tracing::warn!(
                worker = idx,
                error = %e,
                "io_uring submit_with_args failed"
            );
        }

        // Reap CQEs and route to futures via slab.
        ring.with_mut(|r| {
            while let Some(cqe) = r.completion().next() {
                ublk_core::uring_async::ublk_wake_task(cqe.user_data(), &cqe);
            }
        });

        // Drain eventfd writes accumulated since last tick — the PollAdd
        // daemon does this on its own awakening, but if we got here via
        // the inbox-send signal alone (no PollAdd CQE yet), we need to
        // clear the counter so the daemon's next PollAdd actually fires
        // on the *next* signal.
        drain_eventfd(eventfd.fd());

        // Run the executor.
        state.executor.tick();

        // Tick may have caused io_tasks to complete (`kill_dev` abort
        // CQEs, normal completion, panic). Their captured `Rc<UblkQueue>`
        // clones dropped along with the task slots. For any RemoveQueue
        // that's waiting on its queue to fully die, check whether the
        // last clone is now gone — if so, `UblkQueue::Drop` just ran on
        // this thread (munmapping `io_cmd_buf` and clearing the cdev
        // fixed-file slot), and we can ack the caller. They'll then
        // safely run `del_dev`, which kernel-blocks on exactly those
        // two cleanups.
        state.pending_removes.retain_mut(|pending| {
            if pending.weak.upgrade().is_none() {
                if let Some(done) = pending.done.take() {
                    tracing::debug!(
                        worker = idx,
                        key = ?pending.key,
                        "queue fully drained — acking RemoveQueue"
                    );
                    let _ = done.send(());
                }
                false
            } else {
                true
            }
        });

        // Tick may have freed slots (task completion / panic / shutdown).
        // Refresh `used` so observability reflects the latest state and
        // future preflight `available()` checks see the right headroom
        // through the published counter (handle_add_queue uses the live
        // executor directly, but external readers see this counter).
        publish_stats(state);
    }
}

/// Update the worker's published `WorkerStats` snapshot. Cheap (two
/// relaxed atomic stores). Called after every state-changing event so
/// readers see fresh counters without an extra round-trip to the worker.
///
/// `capacity` is intentionally NOT republished here: the executor's slot
/// capacity (`WORKER_WAKEUP_WORDS × 64`) is fixed at construction and
/// cannot change for the worker's lifetime — it's stored once at startup
/// (see `worker_thread_main`). If executor capacity ever becomes mutable
/// (e.g. dynamic `WakeupBits` resize), update this function to match.
fn publish_stats(state: &WorkerState<'_>) {
    state
        .stats
        .used
        .store(state.executor.used(), Ordering::Relaxed);
    state
        .stats
        .hosted_queues
        .store(state.hosted.len(), Ordering::Relaxed);
}

fn handle_add_queue(
    worker_idx: usize,
    ring: &WorkerRing,
    state: &mut WorkerState<'_>,
    dev: Arc<UblkDev>,
    handler: Arc<BlockHandler>,
    qid: u16,
    ready: oneshot::Sender<Result<(), String>>,
) {
    let t_total = Instant::now();
    let dev_id = dev.dev_info.dev_id as i32;
    let queue_depth = dev.dev_info.queue_depth;
    let key = QueueKey { dev_id, qid };

    if state.hosted.contains_key(&key) {
        let _ = ready.send(Err(format!("queue {key:?} already hosted")));
        return;
    }

    // Preflight: reserve `queue_depth` slots in the executor before we
    // construct UblkQueue. If we can't fit all tags, fail the AddQueue
    // cleanly without leaving the kernel device half-attached. The
    // executor's `available()` returns `free_list.len() + (capacity -
    // high_water_mark)` — the count of slots we can spawn into without
    // hitting AtCapacity. Because the worker is single-threaded, this
    // count is stable between here and the final spawn below.
    let t_preflight = Instant::now();
    let needed = queue_depth as usize;
    let avail = state.executor.available();
    let t_preflight_us = t_preflight.elapsed().as_micros();
    if avail < needed {
        tracing::error!(
            worker = worker_idx,
            ?key,
            needed,
            available = avail,
            capacity = state.executor.capacity(),
            "AddQueue refused — executor cannot fit queue_depth tags"
        );
        let _ = ready.send(Err(format!(
            "worker {worker_idx} at capacity (need {needed} slots, {avail} available of {})",
            state.executor.capacity()
        )));
        return;
    }

    let t_queue_new = Instant::now();
    let q = match UblkQueue::new(qid, Arc::clone(&dev), ring) {
        Ok(q) => Rc::new(q),
        Err(e) => {
            let _ = ready.send(Err(format!("UblkQueue::new failed: {e:?}")));
            return;
        }
    };
    let t_queue_new_us = t_queue_new.elapsed().as_micros();

    // Spawn one io_task per tag. Each future captures `Rc<UblkQueue>`
    // by value, so the queue stays alive as long as any tag's task is
    // pending. The preflight above guarantees every spawn succeeds —
    // an Err here would be a freelist/capacity-accounting bug.
    //
    // Failure mode if the preflight invariant *does* break: the panic
    // propagates up through `block_on` and kills this worker thread.
    // Tasks for tags 0..panic-point are live in the executor holding
    // `Rc<UblkQueue>` clones; they're dropped when the executor is
    // dropped on thread exit, freeing the queue. The kernel device is
    // left half-attached (this worker hosted some of its queues, none
    // of which can now process IO) — the device add as a whole fails
    // because `ready` below never fires. All other queues hosted on
    // this worker are also lost. This is a "should be unreachable"
    // path; if it ever fires, it's a bug in `QueueExecutor::available`.
    //
    // Zero-copy: place the queue on its ZC worker now, before reporting
    // ready. A full ZC pool refuses this AddQueue, which fails the device
    // add cleanly; discovering it later, inside tag 0's task, left the
    // device parked in START_DEV.
    let mut ready = Some(ready);
    let mut zc_ticket = if is_zero_copy(&q) {
        let zc_route = ZcRoute {
            pool: Arc::clone(&state.zc),
            preferred: worker_idx,
        };
        match place_zero_copy(&q, Arc::clone(&handler), &zc_route) {
            Ok(t) => Some(t),
            Err(e) => {
                tracing::error!(worker = worker_idx, ?key, error = ?e, "ZC queue placement failed");
                let _ = ready
                    .take()
                    .map(|r| r.send(Err(format!("ZC queue placement failed: {e:?}"))));
                return;
            }
        }
    } else {
        None
    };
    let t_spawn_loop = Instant::now();
    for tag in 0..queue_depth {
        let q_for_task = q.clone();
        let h_for_task = Arc::clone(&handler);
        // Tag 0 of a ZC queue owns the ticket and the `AddQueue` reply: it
        // answers once the ZC worker has armed the queue.
        let ticket = if tag == 0 {
            zc_ticket.take().and_then(|t| ready.take().map(|r| (t, r)))
        } else {
            None
        };
        state
            .executor
            .spawn(async move {
                match io_task(&q_for_task, tag, &h_for_task, ticket).await {
                    Ok(()) => {}
                    Err(ublk_core::UblkError::QueueIsDown) => {
                        // Normal kill_dev / shutdown path.
                    }
                    Err(e) => {
                        tracing::error!(qid, tag, error = ?e, "ublk io_task failed");
                    }
                }
            })
            .expect("preflight reserved queue_depth slots; spawn must not fail");
    }
    let t_spawn_loop_us = t_spawn_loop.elapsed().as_micros();

    state.hosted.insert(key, q);
    tracing::debug!(
        target: "glidefs.timing",
        worker = worker_idx,
        dev_id,
        qid,
        depth = queue_depth,
        total_us = t_total.elapsed().as_micros() as u64,
        preflight_us = t_preflight_us as u64,
        queue_new_us = t_queue_new_us as u64,
        spawn_loop_us = t_spawn_loop_us as u64,
        "handle_add_queue timing"
    );
    // User-copy queues are ready now; a ZC queue's tag 0 answers once armed.
    if let Some(r) = ready.take() {
        let _ = r.send(Ok(()));
    }
}

/// Drain the inbox after a startup failure, sending acks where requested
/// so async-side callers don't hang forever. `reason` is propagated into
/// every AddQueue reply so the device-add path surfaces the actual
/// startup error (e.g. the underlying io_uring init failure) rather than
/// the opaque "worker startup failed" message it used to return.
fn drain_until_shutdown(rx: &mut mpsc::Receiver<WorkerMsg>, reason: &str) {
    while let Some(msg) = rx.blocking_recv() {
        match msg {
            WorkerMsg::Shutdown { done } => {
                let _ = done.send(());
                break;
            }
            WorkerMsg::AddQueue { ready, .. } => {
                let _ = ready.send(Err(reason.to_string()));
            }
            WorkerMsg::RemoveQueue { done, .. } => {
                let _ = done.send(());
            }
        }
    }
}

/// Minimal `block_on` for the worker thread. Drives a single future with
/// a thread-park/unpark waker. We don't need a full executor here because
/// the future internally pumps `io_uring_enter`, which is what actually
/// blocks; this is just the outermost driver.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    use std::sync::Arc as StdArc;
    use std::task::{Context, Poll, Wake, Waker};

    struct ThreadWaker(std::thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: StdArc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &StdArc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(StdArc::new(ThreadWaker(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut fut = std::pin::pin!(future);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => std::thread::park(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::ublk::numa::FakeTopology;

    /// Build a single-node FakeTopology with enough CPUs for any test
    /// pool size we use. The pool's sched_setaffinity calls will hit
    /// real CPUs on the test box, but the topology view drives the
    /// partitioning logic.
    fn single_node_topo() -> Arc<dyn NodeTopology> {
        Arc::new(FakeTopology::single_node(64))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pool_spawns_and_shuts_down() {
        let pool = WorkerPool::new(4, single_node_topo()).expect("spawn pool");
        assert_eq!(pool.num_workers(), 4);
        pool.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pool_size_one_works() {
        let pool = WorkerPool::new(1, single_node_topo()).expect("spawn pool");
        pool.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pool_size_sixteen_works() {
        let pool = WorkerPool::new(16, single_node_topo()).expect("spawn pool");
        assert_eq!(pool.num_workers(), 16);
        pool.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pool_size_zero_returns_invalid_input() {
        match WorkerPool::new(0, single_node_topo()) {
            Ok(_) => panic!("must reject zero workers"),
            Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pool_drop_without_shutdown_does_not_block() {
        // Drop must NOT join — joining would block the caller (a tokio
        // thread, here) for up to WORKER_IDLE_NSEC per worker. With 2
        // workers at 250ms each, a blocking drop would take ~500ms;
        // we require it to return in well under that.
        let pool = WorkerPool::new(2, single_node_topo()).expect("spawn pool");
        assert_eq!(pool.num_workers(), 2);
        let start = std::time::Instant::now();
        drop(pool);
        let elapsed = start.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(100),
            "Drop blocked for {elapsed:?}; should be non-blocking"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_for_spreads_qids_across_workers() {
        let pool = WorkerPool::new(4, single_node_topo()).expect("spawn pool");
        // For nr_queues=4 we expect distinct workers per qid for the
        // same export name (assuming the qid_seed actually distributes).
        let mut seen = std::collections::HashSet::new();
        for qid in 0..4u16 {
            seen.insert(pool.worker_for("test-export", qid, None).idx);
        }
        // Best-effort: ≥ 2 distinct workers across 4 qids. (4/4 distinct
        // is not guaranteed for arbitrary inputs but the seed is chosen
        // to be a permutation; if this fails we want to know.)
        assert!(
            seen.len() >= 2,
            "qid_seed didn't spread: only {} workers",
            seen.len()
        );
        pool.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pool_partitions_workers_across_two_nodes() {
        // 4 total workers, 2 nodes → 2 per node.
        let topo: Arc<dyn NodeTopology> = Arc::new(FakeTopology::two_node(2, 2));
        let pool = WorkerPool::new(4, topo).expect("spawn pool");
        assert_eq!(pool.num_workers(), 4);
        assert_eq!(pool.num_nodes(), 2);
        pool.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pool_gives_each_node_a_worker_even_when_undersized() {
        // 1 total requested, 2 nodes → must still get 1 per node so
        // a device pinned to either node is placeable.
        let topo: Arc<dyn NodeTopology> = Arc::new(FakeTopology::two_node(2, 2));
        let pool = WorkerPool::new(1, topo).expect("spawn pool");
        assert_eq!(pool.num_workers(), 2);
        assert_eq!(pool.num_nodes(), 2);
        pool.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_for_with_preferred_node_stays_in_node() {
        // 8 total, 2 nodes → 4 per node. Workers 0..4 belong to node 0,
        // 4..8 to node 1.
        let topo: Arc<dyn NodeTopology> = Arc::new(FakeTopology::two_node(4, 4));
        let pool = WorkerPool::new(8, topo).expect("spawn pool");
        for qid in 0..16u16 {
            let w = pool.worker_for("any-export", qid, Some(0));
            assert!(
                w.idx < 4,
                "preferred node 0 must land in 0..4, got {}",
                w.idx
            );
        }
        for qid in 0..16u16 {
            let w = pool.worker_for("any-export", qid, Some(1));
            assert!(
                w.idx >= 4 && w.idx < 8,
                "preferred node 1 must land in 4..8, got {}",
                w.idx
            );
        }
        pool.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_for_spreads_qids_across_nodes_when_no_preference() {
        // Without a preferred node we should still see both nodes
        // hosting at least one qid for a typical 4-queue device.
        let topo: Arc<dyn NodeTopology> = Arc::new(FakeTopology::two_node(2, 2));
        let pool = WorkerPool::new(4, topo).expect("spawn pool");
        let mut seen_workers = std::collections::HashSet::new();
        for qid in 0..8u16 {
            seen_workers.insert(pool.worker_for("export-name", qid, None).idx);
        }
        assert!(
            seen_workers.len() >= 2,
            "round-robin fallback didn't spread across workers: {seen_workers:?}"
        );
        pool.shutdown().await.expect("shutdown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_for_unknown_node_falls_back_to_global() {
        // FakeTopology has nodes 0..1; asking for node 7 should fall
        // back to the global round-robin rather than panicking.
        let topo: Arc<dyn NodeTopology> = Arc::new(FakeTopology::two_node(2, 2));
        let pool = WorkerPool::new(4, topo).expect("spawn pool");
        // Just exercise it across a range of qids; we only care that
        // it doesn't panic and lands somewhere valid.
        for qid in 0..8u16 {
            let w = pool.worker_for("x", qid, Some(7));
            assert!(w.idx < 4);
        }
        pool.shutdown().await.expect("shutdown");
    }

    // -----------------------------------------------------------------
    // Zero-copy thread budget
    // -----------------------------------------------------------------

    /// Threads of this process that exist because of ZC queues: the ZC
    /// workers (`glidefs-zc-*`, minus the shared dispatch runtime, a host
    /// constant) and io-wq workers the kernel spawned for our rings.
    fn zc_threads() -> (usize, usize) {
        let (mut zc, mut iowq) = (0, 0);
        for t in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
            let comm = std::fs::read_to_string(t.path().join("comm")).unwrap_or_default();
            if comm.starts_with("glidefs-zc-") && !comm.starts_with("glidefs-zc-disp") {
                zc += 1;
            } else if comm.starts_with("iou-wrk") {
                iowq += 1;
            }
        }
        (zc, iowq)
    }

    /// Host a ZC queue set for `devices` real (never started) kernel ublk
    /// devices on a `workers`-thread pool and report the ZC thread cost.
    ///
    /// The kernel here may be too old for AUTO_BUF_REG, so the transport is
    /// *simulated at the transport boundary*: each device is a genuine
    /// `UBLK_CMD_ADD_DEV` device whose userspace `dev_info.flags` is marked
    /// zero-copy, which is exactly the bit `io_task` dispatches on. The ZC
    /// worker then does everything it does in production (mmap the cdev's
    /// io_desc area, arm queue_depth FETCH uring_cmds per queue) minus
    /// the bio DMA, which needs a started device on a >= 6.17 kernel.
    async fn zc_thread_cost(devices: usize, workers: usize) -> (usize, usize) {
        use std::sync::mpsc as std_mpsc;
        use ublk_core::ctrl::UblkCtrlBuilder;
        use ublk_core::io::UblkDev;
        use ublk_core::{UblkFlags, sys};

        let pool = WorkerPool::new(workers, single_node_topo()).expect("spawn pool");
        let (handler, _tmp) = crate::block::handler::tests::test_handler().await;
        let handler = Arc::new(handler);

        let mut snaps = Vec::new();
        for i in 0..devices {
            for qid in 0..4u16 {
                snaps.push(pool.worker_snapshot(&format!("zcpool-{i}"), qid, None));
            }
        }

        let (armed_tx, armed_rx) = std_mpsc::channel::<Result<(), String>>();
        let (teardown_tx, teardown_rx) = std_mpsc::channel::<()>();
        // The control plane's io_uring is thread-local: build, use and drop
        // every ctrl on this one thread, as `register_inner` does.
        let handler_for_ctrl = Arc::clone(&handler);
        let ctrl_thread = std::thread::spawn(move || {
            let mut keep = Vec::new();
            let mut readys = Vec::new();
            let r: Result<(), String> = (|| {
                for i in 0..devices {
                    let ctrl = UblkCtrlBuilder::default()
                        .name("zcpool-test")
                        .id(-1)
                        .nr_queues(4)
                        .depth(crate::block::ublk::device::QUEUE_DEPTH)
                        .io_buf_bytes(crate::block::ublk::device::IO_BUF_BYTES)
                        .dev_flags(UblkFlags::UBLK_DEV_F_ADD_DEV)
                        .ctrl_flags(u64::from(sys::UBLK_F_CMD_IOCTL_ENCODE))
                        .build()
                        .map_err(|e| format!("ctrl build: {e:?}"))?;
                    let mut dev = UblkDev::new(
                        ctrl.get_name(),
                        |d: &mut UblkDev| {
                            d.tgt.dev_size = 1 << 20;
                            Ok(())
                        },
                        &ctrl,
                    )
                    .map_err(|e| format!("UblkDev::new: {e:?}"))?;
                    // The simulated-ZC bit (see fn docs).
                    dev.dev_info.flags |=
                        u64::from(sys::UBLK_F_AUTO_BUF_REG | sys::UBLK_F_SUPPORT_ZERO_COPY);
                    let dev = Arc::new(dev);
                    for qid in 0..4u16 {
                        let snap = &snaps[i * 4 + qid as usize];
                        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
                        snap.inbox
                            .blocking_send(WorkerMsg::AddQueue {
                                dev: Arc::clone(&dev),
                                handler: Arc::clone(&handler_for_ctrl),
                                qid,
                                ready: ready_tx,
                            })
                            .map_err(|_| "worker channel closed".to_string())?;
                        signal_eventfd(snap.eventfd.fd());
                        readys.push(ready_rx);
                    }
                    keep.push((ctrl, dev));
                }
                for r in readys {
                    r.blocking_recv()
                        .map_err(|_| "ready dropped".to_string())?
                        .map_err(|e| format!("AddQueue: {e}"))?;
                }
                Ok(())
            })();
            let failed = r.is_err();
            let _ = armed_tx.send(r);
            if failed {
                // fall through to cleanup too
            }
            let _ = teardown_rx.recv();
            // cdev fds first, then DEL_DEV via the ctrl's Drop.
            let (ctrls, devs): (Vec<_>, Vec<_>) = keep.into_iter().unzip();
            drop(devs);
            drop(ctrls);
        });

        let armed = tokio::task::spawn_blocking(move || armed_rx.recv())
            .await
            .unwrap()
            .expect("ctrl thread");
        armed.expect("device setup");

        // Let the io_tasks run their first poll and the ZC workers arm.
        // Sample until the count stops moving.
        let mut last = (usize::MAX, usize::MAX);
        let mut stable = 0;
        for _ in 0..100 {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let now = zc_threads();
            if now == last {
                stable += 1;
                if stable >= 10 {
                    break;
                }
            } else {
                stable = 0;
                last = now;
            }
        }
        let cost = zc_threads();
        zc_hosted_assert(&pool, devices * 4).await;

        tokio::time::timeout(std::time::Duration::from_secs(60), pool.shutdown())
            .await
            .expect("pool shutdown hung")
            .expect("pool shutdown");
        teardown_tx.send(()).unwrap();
        tokio::task::spawn_blocking(move || ctrl_thread.join().unwrap())
            .await
            .unwrap();
        cost
    }

    /// Every queue really was placed on a ZC worker (so a low thread count
    /// is not just "nothing happened").
    async fn zc_hosted_assert(pool: &WorkerPool, queues: usize) {
        for _ in 0..100 {
            if pool.zc.hosted_queues() == queues {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(
            pool.zc.hosted_queues(),
            queues,
            "ZC queues were not all placed"
        );
    }

    /// Thread count must be set by the host (worker count), not by how many
    /// devices exist. On the per-queue-thread design this is 4 threads per
    /// device (32 at 8 devices, 160 at 40).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn zc_threads_are_bounded_by_workers_not_devices() {
        if !std::path::Path::new("/dev/ublk-control").exists() || unsafe { libc::geteuid() } != 0 {
            eprintln!("skip: needs root and /dev/ublk-control");
            return;
        }
        const WORKERS: usize = 4;
        // Keep the test well under the pool's capacity and leave room for
        // whatever else is running (the kernel's `ublks_max` bounds only
        // unprivileged devices; glidefs runs as root).
        const LARGE: usize = 40;
        let (small, small_iowq) = zc_thread_cost(8, WORKERS).await;
        let (large, large_iowq) = zc_thread_cost(LARGE, WORKERS).await;
        eprintln!(
            "zc threads: 8 devices={small} {LARGE} devices={large} (io-wq {small_iowq}/{large_iowq})"
        );
        assert!(
            small >= 1 && large >= 1,
            "no ZC threads at all — queues not hosted?"
        );
        assert!(
            small <= WORKERS,
            "8 devices spawned {small} ZC threads (> {WORKERS} workers)"
        );
        assert!(
            large <= WORKERS,
            "{LARGE} devices spawned {large} ZC threads (> {WORKERS} workers)"
        );
        let iowq_cap =
            WORKERS * (ublk_core::zc::ZC_IOWQ_BOUNDED + ublk_core::zc::ZC_IOWQ_UNBOUNDED) as usize;
        assert!(
            large_iowq <= iowq_cap,
            "io-wq workers {large_iowq} exceed cap {iowq_cap}"
        );
    }

    // -----------------------------------------------------------------
    // Zero-copy capacity: sizing, spread, and a full pool failing cleanly
    // -----------------------------------------------------------------

    /// The 72-CPU / 2-node AWS metal host: K = min(cpus, 32) workers, 16 per
    /// node, and a ZC slot for each. The host once got 2 (one per node)
    /// because the count came from the cgroup CPU quota, not the topology.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metal_host_gets_k_zc_workers() {
        let topo: Arc<dyn NodeTopology> = Arc::new(FakeTopology::two_node(36, 36));
        let k = crate::block::ublk::numa::worker_count(&*topo);
        assert_eq!(
            k, 32,
            "72 CPUs on 2 nodes must size the pool at min(cpus, 32)"
        );
        let pool = WorkerPool::new(k, topo).expect("spawn pool");
        assert_eq!(pool.num_workers(), 32);
        assert_eq!(pool.num_nodes(), 2);
        assert_eq!(
            pool.zc.num_slots(),
            32,
            "one ZC worker slot per user-copy worker"
        );
        pool.shutdown().await.expect("shutdown");
    }

    /// 320 devices x 4 queues (1280 queues; the 2-worker pool topped out at
    /// 512) all place, and spread across every worker instead of piling on a
    /// few.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn zc_queues_spread_and_none_refused_at_scale() {
        let topo: Arc<dyn NodeTopology> = Arc::new(FakeTopology::two_node(36, 36));
        let pool = WorkerPool::new(32, topo).expect("spawn pool");
        const DEVICES: usize = 320;
        for i in 0..DEVICES {
            for qid in 0..4u16 {
                let preferred = pool.worker_for(&format!("vm-{i}-disk"), qid, None).idx;
                assert!(
                    pool.zc.reserve_for_test(preferred).is_some(),
                    "queue {i}/{qid} refused for capacity"
                );
            }
        }
        let loads: Vec<usize> = (0..32).map(|w| pool.zc.queues_on(w)).collect();
        let total: usize = loads.iter().sum();
        assert_eq!(total, DEVICES * 4);
        let mean = total / 32;
        let (min, max) = (*loads.iter().min().unwrap(), *loads.iter().max().unwrap());
        assert!(
            min > 0 && max <= 2 * mean,
            "uneven spread: min {min} max {max} mean {mean}: {loads:?}"
        );
        pool.shutdown().await.expect("shutdown");
    }

    /// A preferred worker that is full spills to the next (same node first);
    /// only when every worker is full does placement say no.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn zc_full_worker_spills_then_pool_refuses() {
        let topo: Arc<dyn NodeTopology> = Arc::new(FakeTopology::two_node(2, 2));
        let pool = WorkerPool::new_with_zc_limit(4, topo, 3).expect("spawn pool");
        // Everything prefers worker 0: workers fill in turn, node 0 first.
        for n in 0..12 {
            let got = pool
                .zc
                .reserve_for_test(0)
                .unwrap_or_else(|| panic!("queue {n} refused"));
            let expect = [0, 0, 0, 1, 1, 1, 2, 2, 2, 3, 3, 3][n];
            assert_eq!(got, expect, "queue {n}");
        }
        assert!(
            pool.zc.reserve_for_test(0).is_none(),
            "13th queue must be refused"
        );
        pool.shutdown().await.expect("shutdown");
    }

    /// End to end at the AddQueue layer: when the ZC pool is full the queue's
    /// `AddQueue` is answered with an error. Before, the refusal surfaced
    /// later as ENOSPC inside tag 0's `io_task` after `ready` had already
    /// said OK, so the device add never failed and `START_DEV` waited forever.
    ///
    /// ZC is simulated as in `zc_thread_cost`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn full_zc_pool_fails_the_add_queue_not_the_io_task() {
        if !std::path::Path::new("/dev/ublk-control").exists() || unsafe { libc::geteuid() } != 0 {
            eprintln!("skip: needs root and /dev/ublk-control");
            return;
        }
        use ublk_core::ctrl::UblkCtrlBuilder;
        use ublk_core::io::UblkDev;
        use ublk_core::{UblkFlags, sys};

        // One worker, room for one device (4 queues).
        let pool = WorkerPool::new_with_zc_limit(1, single_node_topo(), 4).expect("spawn pool");
        let (handler, _tmp) = crate::block::handler::tests::test_handler().await;
        let handler = Arc::new(handler);
        let snaps: Vec<_> = (0..4u16)
            .map(|q| pool.worker_snapshot("full-zc", q, None))
            .collect();

        // Each queue's AddQueue reply, per device. The ctrl thread keeps the
        // devices alive until told to tear down (after the pool, whose ZC
        // rings pin the cdevs, has shut down).
        let (replies_tx, replies_rx) = std::sync::mpsc::channel();
        let (teardown_tx, teardown_rx) = std::sync::mpsc::channel::<()>();
        let ctrl_thread = std::thread::spawn(move || {
            let mut keep = Vec::new();
            let mut replies: Vec<Vec<Result<(), String>>> = Vec::new();
            for _ in 0..2 {
                let ctrl = UblkCtrlBuilder::default()
                    .name("zcfull-test")
                    .id(-1)
                    .nr_queues(4)
                    .depth(crate::block::ublk::device::QUEUE_DEPTH)
                    .io_buf_bytes(crate::block::ublk::device::IO_BUF_BYTES)
                    .dev_flags(UblkFlags::UBLK_DEV_F_ADD_DEV)
                    .ctrl_flags(u64::from(sys::UBLK_F_CMD_IOCTL_ENCODE))
                    .build()
                    .expect("ctrl");
                let mut dev = UblkDev::new(
                    ctrl.get_name(),
                    |d: &mut UblkDev| {
                        d.tgt.dev_size = 1 << 20;
                        Ok(())
                    },
                    &ctrl,
                )
                .expect("dev");
                dev.dev_info.flags |=
                    u64::from(sys::UBLK_F_AUTO_BUF_REG | sys::UBLK_F_SUPPORT_ZERO_COPY);
                let dev = Arc::new(dev);
                let mut readys = Vec::new();
                for qid in 0..4u16 {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    snaps[qid as usize]
                        .inbox
                        .blocking_send(WorkerMsg::AddQueue {
                            dev: Arc::clone(&dev),
                            handler: Arc::clone(&handler),
                            qid,
                            ready: tx,
                        })
                        .expect("send");
                    signal_eventfd(snaps[qid as usize].eventfd.fd());
                    readys.push(rx);
                }
                replies.push(
                    readys
                        .into_iter()
                        .map(|rx| {
                            // A hang here is the bug: the reply must come.
                            let deadline = Instant::now() + std::time::Duration::from_secs(20);
                            let mut rx = rx;
                            loop {
                                match rx.try_recv() {
                                    Ok(r) => break r,
                                    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                                        if Instant::now() < deadline =>
                                    {
                                        std::thread::sleep(std::time::Duration::from_millis(10))
                                    }
                                    Err(_) => break Err("no reply".to_string()),
                                }
                            }
                        })
                        .collect(),
                );
                keep.push((ctrl, dev));
            }
            replies_tx.send(replies).unwrap();
            let _ = teardown_rx.recv();
            let (ctrls, devs): (Vec<_>, Vec<_>) = keep.into_iter().unzip();
            drop(devs);
            drop(ctrls);
        });
        let results = tokio::task::spawn_blocking(move || replies_rx.recv().unwrap())
            .await
            .unwrap();

        assert!(
            results[0].iter().all(Result::is_ok),
            "first device must fit: {:?}",
            results[0]
        );
        assert!(
            results[1].iter().all(Result::is_err),
            "device past capacity must be refused at AddQueue: {:?}",
            results[1]
        );
        assert!(
            results[1][0].as_ref().unwrap_err().contains("placement"),
            "{:?}",
            results[1]
        );
        pool.shutdown().await.expect("shutdown");
        teardown_tx.send(()).unwrap();
        tokio::task::spawn_blocking(move || ctrl_thread.join().unwrap())
            .await
            .unwrap();
    }

    /// A registration that cannot place all its queues must fail and delete its device, not leave the queues it did place hosted with `DEL_DEV`
    /// waiting in the kernel for ever. Two shapes: the pool has room for 2 of the device's 4 queues (the last two are refused), and for none (all
    /// four are refused, the shape of a full node). Real ZC kernel and root only (skipped otherwise).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_registration_that_cannot_place_its_queues_deletes_its_device() {
        let features = crate::block::ublk::device::detect_features();
        if !std::path::Path::new("/dev/ublk-control").exists()
            || unsafe { libc::geteuid() } != 0
            || !features.zero_copy
        {
            eprintln!("skip: needs root, /dev/ublk-control and a zero-copy kernel");
            return;
        }
        let devs = || {
            std::fs::read_dir("/dev")
                .unwrap()
                .filter(|e| {
                    e.as_ref()
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with("ublkc")
                })
                .count()
        };
        let (handler, _tmp) = crate::block::handler::tests::test_handler().await;
        let handler = Arc::new(handler);
        for (limit, name) in [(6usize, "room-for-two"), (4usize, "room-for-none")] {
            let before = devs();
            let pool =
                WorkerPool::new_with_zc_limit(1, single_node_topo(), limit).expect("spawn pool");
            let first = crate::block::ublk::device::UblkDevice::register(
                Arc::clone(&handler),
                4,
                "fits".into(),
                &features,
                None,
                None,
                &pool,
            )
            .await
            .expect("the first device fits");
            assert_eq!(pool.zc_queues_in_use(), 4);
            // A hang here is the bug: the rollback must return.
            let second = tokio::time::timeout(
                std::time::Duration::from_secs(60),
                crate::block::ublk::device::UblkDevice::register(
                    Arc::clone(&handler),
                    4,
                    name.into(),
                    &features,
                    None,
                    None,
                    &pool,
                ),
            )
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{name}: the failed registration returned (its delete did not wait for ever)"
                )
            });
            assert!(second.is_err(), "{name}: the queues do not fit");
            assert_eq!(
                devs(),
                before + 1,
                "{name}: the failed device is deleted, the first one stays"
            );
            // Its slots come back once the aborted queues end.
            let deadline = Instant::now() + std::time::Duration::from_secs(10);
            while pool.zc_queues_in_use() != 4 && Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert_eq!(
                pool.zc_queues_in_use(),
                4,
                "{name}: the failed device gives its slots back"
            );
            first.unregister().await.expect("the first device deletes");
            assert_eq!(devs(), before, "{name}: nothing is left");
            pool.shutdown().await.expect("shutdown");
        }
    }
}
