//! Single ublk device record + executor primitives shared with the
//! worker pool. The per-device-thread / `run_target` model was deleted
//! in M7; what remains:
//!
//! - [`UblkDevice`]: a thin data record (`dev_id`, `dev_path`,
//!   `Arc<UblkDev>`). Construction (`register`/`recover`) runs the
//!   full control-plane sequence on one `spawn_blocking` thread and
//!   dispatches per-queue `AddQueue` to the worker pool.
//! - [`EventFd`], [`WakeupBits`], [`QueueExecutor`]: shared by the
//!   worker pool's `worker_thread_main` event loop.
//! - [`io_task`]: per-tag FETCH/COMMIT loop, spawned into the worker's
//!   executor via `WorkerMsg::AddQueue`.

use crate::block::handler::BlockHandler;
use crate::task;
use std::cell::{Cell, UnsafeCell};
use std::future::Future;
use std::os::unix::io::RawFd;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use ublk_core::ctrl::{UblkCtrl, UblkCtrlBuilder};
use ublk_core::helpers::IoBuf;
use ublk_core::io::{UblkDev, UblkQueue};
use ublk_core::{BufDesc, UblkError, UblkFlags, sys};

use super::zc_pool::ZcTicket;

/// Max devices being registered at once (see `register_inner`).
const REGISTER_CONCURRENCY: usize = 16;
static REGISTER_PERMITS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(REGISTER_CONCURRENCY);

/// Devices whose export's previous id was taken by another device when it was added, so they were added at any id
/// (`glidefs_ublk_id_hint_taken_total`).
pub static UBLK_ID_HINT_TAKEN: AtomicU64 = AtomicU64::new(0);

/// Per-queue I/O depth (max inflight commands per queue).
///
/// Empirically (see plan: we-do-not-need-dazzling-dewdrop) depth=64 captures
/// 98% of the read-path peak (452k → 444k IOPS on local cache hits) and 100% of
/// the write-path peak. Going higher inflates IoBuf virtual memory without
/// material throughput. Going lower starts to leave IOPS on the table at
/// jobs ≥ 4.
pub(super) const QUEUE_DEPTH: u16 = 64;

/// Max I/O buffer size per tag. Sized to the WriteCache block size (128 KB) — the
/// kernel splits any larger upstream bio into 128 KB chunks at `max_sectors_kb`,
/// which we pin via `max_io_buf_bytes` below. The previous 512 KB was over-spec:
/// at 5k devices it puts warm-baseline RSS at ~21 GiB; sized to the block size
/// it's ~5 GiB.
pub(super) const IO_BUF_BYTES: u32 = 128 * 1024;

/// `IO_BUF_BYTES` as `usize`, for compile-time coupling with
/// `buffer_pool::SLOT_SIZE`. Keep these two equal.
pub(super) const IO_BUF_BYTES_USIZE: usize = IO_BUF_BYTES as usize;

/// io_uring idle timeout in seconds. Controls worst-case latency from `kill_dev()` to queue exit.
///
/// When a queue has no inflight I/O, the thread blocks in `io_uring_enter()` for up to this
/// duration. Lower = faster shutdown of idle devices; the idle wakeup cost is negligible
/// (3 atomic swaps + Cell check).
const URING_IDLE_SECS: u64 = 2;

/// io_uring fixed-file index for the data file.
///
/// ublk_core auto-registers `fds[0]` as the ublk control device fd. We register
/// the data file at `fds[1]` in `tgt_init`, so io_uring Read/Write ops use
/// `types::Fixed(DATA_FILE_FD_INDEX)` with `Flags::FIXED_FILE`.
const DATA_FILE_FD_INDEX: u32 = 1;

// ---------------------------------------------------------------------------
// Kernel feature detection
// ---------------------------------------------------------------------------

/// A register panicked: the kernel device it was building may be up. The caller deletes the device it published in `placed`, loudly.
#[derive(Debug, thiserror::Error)]
#[error("ublk register panicked")]
pub struct RegisterPanicked;

/// Kernel ublk capabilities detected at startup.
#[derive(Debug, Clone)]
pub struct KernelFeatures {
    /// `UBLK_F_USER_RECOVERY` — device survives daemon crash in QUIESCED state.
    pub recovery: bool,
    /// `UBLK_F_CMD_IOCTL_ENCODE` — uring commands use ioctl encoding.
    /// Required on kernels built without `CONFIG_BLKDEV_UBLK_LEGACY_OPCODES`.
    pub ioctl_encode: bool,
    /// `UBLK_F_PER_IO_DAEMON` — kernel 6.16+. Per-tag daemon ownership
    /// instead of per-queue. Enables true zero-stall daemon handoff
    /// (see `handoff::strategy::piod`). Currently always `false` on our
    /// production kernel (6.12); detection wired for future PIOD support.
    pub per_io_daemon: bool,
    /// `UBLK_F_SUPPORT_ZERO_COPY` + `UBLK_F_AUTO_BUF_REG` — kernel ≥6.11
    /// (usable from ≥6.17). When both bits are present, ublk-core's
    /// auto-detect flips the device to the zero-copy transport when the
    /// caller sets `UBLK_DEV_F_PREFER_ZERO_COPY`.
    pub zero_copy: bool,
}

/// Probe the running kernel for supported ublk feature flags.
///
/// Returns conservative defaults (all false) on pre-6.5 kernels where
/// `get_features()` is unavailable.
pub fn detect_features() -> KernelFeatures {
    let raw = UblkCtrl::get_features().unwrap_or(0);
    let recovery = (raw & u64::from(sys::UBLK_F_USER_RECOVERY)) != 0;
    let ioctl_encode = (raw & u64::from(sys::UBLK_F_CMD_IOCTL_ENCODE)) != 0;
    let per_io_daemon = (raw & u64::from(sys::UBLK_F_PER_IO_DAEMON)) != 0;
    let zero_copy = (raw & u64::from(sys::UBLK_F_SUPPORT_ZERO_COPY)) != 0
        && (raw & u64::from(sys::UBLK_F_AUTO_BUF_REG)) != 0;

    tracing::info!(
        recovery,
        ioctl_encode,
        per_io_daemon,
        zero_copy,
        raw_features = format_args!("0x{:x}", raw),
        "ublk kernel feature detection"
    );

    KernelFeatures {
        recovery,
        ioctl_encode,
        per_io_daemon,
        zero_copy,
    }
}

// ---------------------------------------------------------------------------
// Device mode
// ---------------------------------------------------------------------------

/// Whether to create a fresh device or recover a QUIESCED one.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DeviceMode {
    /// Allocate a new device ID.
    Add,
    /// Recover a QUIESCED device with a known ID.
    Recover { dev_id: i32 },
}

/// A registered ublk block device.
///
/// **M4 model**: queues are hosted in the [`WorkerPool`]; this struct just
/// keeps the device record alive and tracks which workers host it. There
/// is no per-device OS thread anymore — `nr_queues` independent worker
/// threads (chosen by hash) drive this device's queues alongside queues
/// from many other devices.
///
/// Drop ordering: the device's `Arc<UblkDev>` is held here AND in each
/// hosted [`UblkQueue`] in the workers. Even if `unregister` is skipped
/// (Drop path), the workers' `Rc<UblkQueue>` keeps the device alive
/// until `kill_dev` triggers `UBLK_IO_RES_ABORT` and io_task futures
/// return.
///
/// [`WorkerPool`]: super::worker_pool::WorkerPool
#[must_use = "call .unregister() to cleanly shut down the device"]
pub struct UblkDevice {
    dev_id: i32,
    dev_path: PathBuf,
    nr_queues: u16,
    /// Lookup key used by the worker pool to pick a worker for each
    /// queue. Same key passed to `pool.worker_for(name, qid)` at
    /// register-time so removal hits the same worker.
    export_name: String,
    /// Send-side handles to the workers hosting each queue.
    /// `worker_handles[qid as usize]` is the worker that owns
    /// `(dev_id, qid)`. Stored here so `unregister` can send
    /// `RemoveQueue` messages without re-acquiring the `WorkerPool`
    /// (which lives behind a `tokio::Mutex<UblkServer>` that the caller
    /// must release before driving the slow `kill_dev` ioctl).
    ///
    /// **Why this is load-bearing**: the worker's `hosted` HashMap
    /// holds an `Rc<UblkQueue>` for this device. `UblkQueue::Drop`
    /// calls `munmap` on the cdev's `io_cmd_buf`, and **the kernel
    /// `UBLK_CMD_DEL_DEV` ioctl blocks until that mmap is released**.
    /// Without sending `RemoveQueue` before `del_dev`, the `Rc` in
    /// `hosted` keeps the queue alive, the munmap never runs, and
    /// `del_dev` hangs forever — observed during M7 1000-device
    /// teardown as 10+ minute DELETE latencies with the kernel stack
    /// stuck in `ublk_ctrl_del_dev+0x116`.
    worker_handles: Vec<super::worker_pool::WorkerHandleSnapshot>,
    /// The owning Arc of the kernel device record. Held to keep the
    /// underlying mmaps + control fd alive while workers' UblkQueues
    /// reference it. Dropped in `unregister`/`Drop`.
    _dev: Arc<UblkDev>,
    /// The pool's hold for devices in background teardown (see `teardown`).
    teardown_held: Arc<std::sync::atomic::AtomicUsize>,
}

impl UblkDevice {
    /// Register a new ublk device backed by the given handler.
    ///
    /// Builds a fresh `UblkCtrl` + `UblkDev`, dispatches one `AddQueue`
    /// per qid to the appropriate worker (via
    /// [`WorkerPool::worker_for`]), waits for all queues to come up,
    /// then issues `START_DEV`. Returns once `/dev/ublkbN` is serving
    /// I/O.
    ///
    /// `preferred_id`: request a specific device ID to reclaim a device
    /// path after a crash. `None` = auto-assign.
    ///
    /// [`WorkerPool::worker_for`]: super::worker_pool::WorkerPool::worker_for
    pub async fn register(
        handler: Arc<BlockHandler>,
        nr_queues: u16,
        export_name: String,
        features: &KernelFeatures,
        preferred_id: Option<i32>,
        preferred_node: Option<usize>,
        pool: &super::worker_pool::WorkerPool,
    ) -> anyhow::Result<Self> {
        Self::register_placed(handler, nr_queues, export_name, features, preferred_id, preferred_node, pool, None).await
    }

    /// [`Self::register`] that publishes the kernel device id into `placed` the moment the kernel has one (before queues, `START_DEV`), so a caller
    /// whose future panics or is cancelled can still find and delete the device.
    pub async fn register_placed(
        handler: Arc<BlockHandler>,
        nr_queues: u16,
        export_name: String,
        features: &KernelFeatures,
        preferred_id: Option<i32>,
        preferred_node: Option<usize>,
        pool: &super::worker_pool::WorkerPool,
        placed: Option<Arc<std::sync::atomic::AtomicI32>>,
    ) -> anyhow::Result<Self> {
        Self::register_inner(
            handler,
            nr_queues,
            export_name,
            DeviceMode::Add,
            features,
            preferred_id,
            preferred_node,
            pool,
            placed,
        )
        .await
    }

    /// Recover a QUIESCED ublk device after a daemon crash.
    ///
    /// Sends `START_USER_RECOVERY`, then re-attaches via the worker pool
    /// using `UBLK_DEV_F_RECOVER_DEV`. The kernel replays in-flight I/Os
    /// via `UBLK_F_USER_RECOVERY_REISSUE` (safe — our write cache is
    /// idempotent).
    pub async fn recover(
        dev_id: i32,
        handler: Arc<BlockHandler>,
        nr_queues: u16,
        export_name: String,
        features: &KernelFeatures,
        preferred_node: Option<usize>,
        pool: &super::worker_pool::WorkerPool,
    ) -> anyhow::Result<Self> {
        Self::recover_placed(dev_id, handler, nr_queues, export_name, features, preferred_node, pool, None).await
    }

    /// [`Self::recover`] with the device id published into `placed` (the id is known up front).
    pub async fn recover_placed(
        dev_id: i32,
        handler: Arc<BlockHandler>,
        nr_queues: u16,
        export_name: String,
        features: &KernelFeatures,
        preferred_node: Option<usize>,
        pool: &super::worker_pool::WorkerPool,
        placed: Option<Arc<std::sync::atomic::AtomicI32>>,
    ) -> anyhow::Result<Self> {
        if let Some(p) = &placed {
            p.store(dev_id, Ordering::Release);
        }
        // Control-plane: tell the kernel we're taking over. This is
        // synchronous w.r.t. the kernel mutex, so we go through
        // spawn_blocking to keep the async runtime responsive.
        let dev_id_for_recover = dev_id;
        tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let ctrl = UblkCtrl::new_simple(dev_id_for_recover).map_err(|e| {
                anyhow::anyhow!("UblkCtrl::new_simple({dev_id_for_recover}) failed: {e}")
            })?;
            ctrl.start_user_recover().map_err(|e| {
                anyhow::anyhow!("start_user_recover({dev_id_for_recover}) failed: {e}")
            })?;
            Ok(())
        })
        .await??;

        Self::register_inner(
            handler,
            nr_queues,
            export_name,
            DeviceMode::Recover { dev_id },
            features,
            None,
            preferred_node,
            pool,
            placed,
        )
        .await
    }

    /// Shared body for `register` and `recover`. Builds the kernel
    /// device, hands queues to workers, starts the device. **All
    /// control-plane work happens on a single `spawn_blocking` thread**
    /// because `ublk-core`'s `CTRL_URING` is `thread_local!` and the
    /// `UblkCtrl` handle is bound to its building thread for the life
    /// of any control op (including `Drop`). Worker AddQueue dispatch
    /// uses `mpsc::Sender::blocking_send` + `oneshot::Receiver::blocking_recv`
    /// to talk to the async-side workers without needing to leave
    /// the blocking thread.
    async fn register_inner(
        handler: Arc<BlockHandler>,
        nr_queues: u16,
        export_name: String,
        mode: DeviceMode,
        features: &KernelFeatures,
        preferred_id: Option<i32>,
        preferred_node: Option<usize>,
        pool: &super::worker_pool::WorkerPool,
        placed: Option<Arc<std::sync::atomic::AtomicI32>>,
    ) -> anyhow::Result<Self> {
        let dev_size = handler.device_size();
        #[allow(clippy::cast_possible_truncation)]
        let bs_shift = handler.block_size().trailing_zeros() as u8; // block_size is power of 2, trailing_zeros <= 13

        let mut dev_flags = match mode {
            DeviceMode::Add => UblkFlags::UBLK_DEV_F_ADD_DEV,
            DeviceMode::Recover { .. } => UblkFlags::UBLK_DEV_F_RECOVER_DEV,
        };
        let preferred_dev_id: i32 = match mode {
            DeviceMode::Add => preferred_id.unwrap_or(-1),
            DeviceMode::Recover { dev_id } => dev_id,
        };

        let mut ctrl_flags: u64 = 0;
        if features.recovery {
            ctrl_flags |=
                u64::from(sys::UBLK_F_USER_RECOVERY) | u64::from(sys::UBLK_F_USER_RECOVERY_REISSUE);
        }
        if features.ioctl_encode {
            ctrl_flags |= u64::from(sys::UBLK_F_CMD_IOCTL_ENCODE);
        }
        // USER_COPY decouples buffer ownership from tag arming — `io_task`
        // allocates buffers on demand from a per-worker pool (see
        // buffer_pool.rs) and pread/pwrites to /dev/ublkcN at
        // `ublk_user_copy_pos`, instead of holding a 128 KB IoBuf for every
        // tag's lifetime. Empirically this caps total bounce RSS at
        // K × POOL_SLOTS × SLOT_SIZE (= 512 MB on 16 workers) regardless of
        // device count.
        //
        // Transport selection: prefer kernel zero-copy when available
        // (`UBLK_F_SUPPORT_ZERO_COPY + UBLK_F_AUTO_BUF_REG`, kernel ≥6.11
        // with ublk_drv from ≥6.17 actually working). On older kernels
        // fall back to USER_COPY. `UblkCtrl::new` queries
        // `UBLK_CMD_GET_FEATURES` and, if `UBLK_DEV_F_PREFER_ZERO_COPY`
        // is set in `dev_flags`, ORs the ZC bits into `dev_info.flags`
        // when both kernel-feature bits are present. Otherwise leaves them
        // off and the USER_COPY request below takes effect.
        //
        // `GLIDEFS_BOUNCE_MODE=1` (test-only) disables both transports and
        // forces the legacy per-tag-IoBuf path.
        let use_zc = features.zero_copy && std::env::var_os("GLIDEFS_BOUNCE_MODE").is_none();
        if use_zc {
            dev_flags |= UblkFlags::UBLK_DEV_F_PREFER_ZERO_COPY;
            tracing::info!(
                export = %export_name,
                "ublk: zero-copy transport (AUTO_BUF_REG) selected"
            );
        } else if std::env::var_os("GLIDEFS_BOUNCE_MODE").is_none() {
            ctrl_flags |= u64::from(sys::UBLK_F_USER_COPY);
            tracing::info!(
                export = %export_name,
                "ublk: USER_COPY transport selected (kernel lacks ZC)"
            );
        }

        // Snapshot per-worker handles so the spawn_blocking closure can
        // reach them without borrowing `pool`. Each entry is a Send
        // tuple (`mpsc::Sender` + `Arc<EventFd>` are both Send).
        let nr_queues_max = nr_queues;
        let mut worker_dispatch: Vec<(usize, super::worker_pool::WorkerHandleSnapshot)> =
            Vec::with_capacity(nr_queues_max as usize);
        for qid in 0..nr_queues_max {
            worker_dispatch.push((
                qid as usize,
                pool.worker_snapshot(&export_name, qid, preferred_node),
            ));
        }
        // Surface qid→worker placement so we can see whether queues
        // spread across workers (parallel mmaps) or pile on a few
        // (serial). Stage 3a investigation.
        {
            let placement: Vec<(u16, usize)> = (0..nr_queues_max)
                .map(|qid| {
                    let w = pool.worker_for(&export_name, qid, preferred_node);
                    (qid, w.idx)
                })
                .collect();
            tracing::info!(
                target: "glidefs.timing",
                export = %export_name,
                nr_queues = nr_queues_max,
                placement = ?placement,
                "ublk queue→worker placement"
            );
        }

        let export_for_json = export_name.clone();
        let export_for_log = export_name.clone();
        let handler_for_workers = Arc::clone(&handler);
        let teardown_held = pool.teardown_held();
        let teardown_held_for_rollback = Arc::clone(&teardown_held);

        // All control-plane ops in one blocking task — same thread for
        // build, UblkDev::new, start_dev, and the original ctrl's Drop.
        // CTRL_URING is initialized once (during build) and used for
        // every subsequent op including Drop.
        #[derive(Default)]
        struct RegTimings {
            ctrl_build_us: u128,
            dev_new_us: u128,
            addqueue_send_us: u128,
            ready_recv_us: u128,
            configure_queue_us: u128,
            configure_queue_last_us: u128,
            start_dev_us: u128,
            spawn_blocking_total_us: u128,
        }
        // Bound concurrent registrations. Each holds a blocking thread (and
        // the thread's CTRL_URING with its io-wq worker) for the whole
        // add, including START_DEV, so an unbounded burst of creates became a
        // tokio thread plus an iou-wrk per device.
        let _permit = REGISTER_PERMITS
            .acquire()
            .await
            .map_err(|_| anyhow::anyhow!("register semaphore closed"))?;
        let outcome: anyhow::Result<(i32, PathBuf, Arc<UblkDev>, u16, RegTimings)> =
            tokio::task::spawn_blocking(move || {
                let t_blocking_start = std::time::Instant::now();
                let mut timings = RegTimings::default();

                let t = std::time::Instant::now();
                // The id is a hint: the one this export's device had before a restart, kept so `/dev/ublkbN` is stable. An id the kernel
                // already gave to another device (`-EEXIST`) asks again for any id, once (`ublk_ctrl_kernel::add_id_after`).
                let build = |id: i32| {
                    UblkCtrlBuilder::default()
                        .name("glidefs")
                        // The ownership mark the restart scan and `add_verdict` read back (`ublk_ctrl_kernel::OWNER_MARK`): the kernel keeps it from this ADD_DEV.
                        .ctrl_target_flags(glidefs_kernels::ublk_ctrl_kernel::OWNER_MARK)
                        .id(id)
                        .nr_queues(nr_queues_max)
                        .depth(QUEUE_DEPTH)
                        .io_buf_bytes(IO_BUF_BYTES)
                        .dev_flags(dev_flags)
                        .ctrl_flags(ctrl_flags)
                        .build()
                };
                let ctrl = match build(preferred_dev_id) {
                    Err(UblkError::UringIOError(res))
                        if glidefs_kernels::ublk_ctrl_kernel::add_id_after(res, preferred_dev_id)
                                == glidefs_kernels::ublk_ctrl_kernel::AddId::AnyId =>
                    {
                        tracing::warn!(export = %export_for_log, dev_id = preferred_dev_id, "ublk: the export's previous device id is taken; adding at any id");
                        // The hint's `-EEXIST` stays in the error if the second add fails too; the counter counts only a hint that was
                        // replaced by a device.
                        let second = build(glidefs_kernels::ublk_ctrl_kernel::ANY_ID);
                        match &second {
                            Ok(_) => {
                                UBLK_ID_HINT_TAKEN.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(e) => tracing::warn!(export = %export_for_log, first = res, error = ?e, "ublk: the add at any id failed after the hint was taken"),
                        }
                        second.map_err(|e| anyhow::anyhow!("ublk ctrl build failed at any id: {e:?} (the add at id {preferred_dev_id} failed first: {res})"))
                    }
                    other => other.map_err(|e| anyhow::anyhow!("ublk ctrl build failed: {e:?}")),
                }?;
                timings.ctrl_build_us = t.elapsed().as_micros();
                if let Some(p) = &placed {
                    p.store(i32::try_from(ctrl.dev_info().dev_id).unwrap_or(-1), Ordering::Release);
                }

                let tgt_init = move |d: &mut UblkDev| {
                    d.tgt.dev_size = dev_size;
                    d.set_target_json(serde_json::json!({ "export_name": export_for_json }));
                    d.tgt.params = sys::ublk_params {
                        types: sys::UBLK_PARAM_TYPE_BASIC | sys::UBLK_PARAM_TYPE_DISCARD,
                        basic: sys::ublk_param_basic {
                            attrs: sys::UBLK_ATTR_VOLATILE_CACHE | sys::UBLK_ATTR_FUA,
                            logical_bs_shift: 9,
                            physical_bs_shift: bs_shift,
                            io_opt_shift: bs_shift,
                            io_min_shift: 9,
                            max_sectors: d.dev_info.max_io_buf_bytes >> 9,
                            dev_sectors: dev_size >> 9,
                            ..Default::default()
                        },
                        discard: sys::ublk_param_discard {
                            discard_alignment: 0,
                            discard_granularity: 4096,
                            max_discard_sectors: 0,
                            max_write_zeroes_sectors: 1 << 15,
                            max_discard_segments: 0,
                            reserved0: 0,
                        },
                        ..Default::default()
                    };
                    Ok(())
                };
                let t = std::time::Instant::now();
                let dev = Arc::new(
                    UblkDev::new(ctrl.get_name(), tgt_init, &ctrl)
                        .map_err(|e| anyhow::anyhow!("UblkDev::new failed: {e:?}"))?,
                );
                timings.dev_new_us = t.elapsed().as_micros();

                let actual_nr_queues = dev.dev_info.nr_hw_queues;

                // AddQueue dispatch via blocking sends. Each worker's
                // mpsc::Sender accepts blocking_send from a sync ctx.
                //
                // From the first dispatch on, a worker may host a queue of this device, and a hosted
                // queue maps the char device and holds an `Arc<UblkDev>`, which the kernel's
                // `DEL_DEV` waits out (`ublk_ctrl_del_dev`). So every failure below, wherever it
                // happens, leaves through `rollback`, which removes every dispatched queue before the
                // `ctrl` drop deletes the device. (Returning with `?` here once left queues hosted
                // and the delete in the kernel for ever.)
                let dev_id_i32 = i32::try_from(dev.dev_info.dev_id)
                    .map_err(|_| anyhow::anyhow!("dev_id overflows i32"))?;
                let t = std::time::Instant::now();
                let mut failure: Option<anyhow::Error> = None;
                let mut dispatched: Vec<(u16, usize, tokio::sync::oneshot::Receiver<Result<(), String>>)> =
                    Vec::with_capacity(actual_nr_queues as usize);
                for qid in 0..actual_nr_queues {
                    let (worker_idx, snap) = &worker_dispatch[qid as usize];
                    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
                    if snap
                        .inbox
                        .blocking_send(super::worker_pool::WorkerMsg::AddQueue {
                            dev: Arc::clone(&dev),
                            handler: Arc::clone(&handler_for_workers),
                            qid,
                            ready: ready_tx,
                        })
                        .is_err()
                    {
                        failure = Some(anyhow::anyhow!("worker {worker_idx} channel closed"));
                        break;
                    }
                    super::device::signal_eventfd(snap.eventfd.fd());
                    dispatched.push((qid, *worker_idx, ready_rx));
                }
                timings.addqueue_send_us = t.elapsed().as_micros();

                // Every dispatched queue is answered (placed, or refused), and every answer is read:
                // a refusal does not stop the loop, because the queues after it are hosted all the same.
                let mut dispatched_qids: Vec<u16> = Vec::with_capacity(dispatched.len());
                for (qid_, worker_idx, ready_rx) in dispatched {
                    let t_recv = std::time::Instant::now();
                    let result = ready_rx.blocking_recv();
                    timings.ready_recv_us += t_recv.elapsed().as_micros();
                    dispatched_qids.push(qid_);
                    match result {
                        Err(_) => {
                            failure.get_or_insert_with(|| {
                                anyhow::anyhow!("worker {worker_idx} dropped ready sender")
                            });
                        }
                        Ok(Err(s)) => {
                            failure.get_or_insert_with(|| {
                                anyhow::anyhow!("worker {worker_idx} AddQueue failed: {s}")
                            });
                        }
                        Ok(Ok(())) if failure.is_none() => {
                            // `configure_queue` records the queue's owner thread
                            // tid and, on the last queue, calls `build_json` —
                            // which is what populates `/run/ublksrvd/{dev_id}.json`
                            // with `target_data.export_name`. Without it the next
                            // daemon's recover_quiesced_devices can't identify
                            // which export each kernel device belongs to.
                            //
                            // We pass `0` as the tid because under the worker-
                            // pool model many queues share one worker thread —
                            // there's no meaningful 1:1 mapping. The tid is only
                            // used for diagnostics; recovery doesn't depend on it.
                            let t_cfg = std::time::Instant::now();
                            let _ = ctrl.configure_queue(&dev, qid_, 0);
                            let cfg_us = t_cfg.elapsed().as_micros();
                            // The last configure_queue triggers build_json (one
                            // ioctl per qid for queue_affinity) — track it
                            // separately so we can see if it dominates.
                            if (qid_) + 1 == actual_nr_queues {
                                timings.configure_queue_last_us = cfg_us;
                            } else {
                                timings.configure_queue_us += cfg_us;
                            }
                        }
                        Ok(Ok(())) => {}
                    }
                }

                // All queues attached. Issue START_DEV (or
                // END_USER_RECOVERY for the recovery path; ublk-core's
                // start_dev() picks based on device state).
                let t = std::time::Instant::now();
                if failure.is_none()
                    && let Err(e) = ctrl.start_dev(&dev)
                {
                    failure = Some(anyhow::anyhow!("start_dev failed: {e:?}"));
                }
                timings.start_dev_us = t.elapsed().as_micros();

                if let Some(e) = failure {
                    use glidefs_kernels::ublk_ctrl_kernel::{Undo, after_failed_build};
                    match after_failed_build(matches!(mode, DeviceMode::Recover { .. })) {
                        Undo::Delete => {
                            rollback(&ctrl, dev, dev_id_i32, &worker_dispatch, &dispatched_qids, teardown_held_for_rollback);
                            return Err(e);
                        }
                        // The guest holds this device open: no STOP, no DEL.
                        Undo::Keep => {
                            if release_queues(dev_id_i32, &worker_dispatch, &dispatched_qids) {
                                drop(dev);
                                return Err(e);
                            }
                            // A queue's FETCHes are armed and only STOP_DEV or this process's exit ends them: the handles stay, so a purge
                            // can take the device down and a restart can recover it.
                            let queues = u16::try_from(worker_dispatch.len()).unwrap_or(u16::MAX);
                            let half = UblkDevice {
                                dev_id: dev_id_i32,
                                dev_path: PathBuf::from(ctrl.get_bdev_path()),
                                nr_queues: queues,
                                export_name: export_for_log.clone(),
                                worker_handles: worker_dispatch.into_iter().map(|(_, snap)| snap).collect(),
                                _dev: dev,
                                teardown_held: teardown_held_for_rollback,
                            };
                            return Err(anyhow::Error::new(HalfRecovered(std::sync::Mutex::new(Some(half)), format!("{e:#}"))));
                        }
                    }
                }

                let dev_id = i32::try_from(ctrl.dev_info().dev_id)
                    .map_err(|_| anyhow::anyhow!("dev_id overflows i32"))?;
                let dev_path = PathBuf::from(ctrl.get_bdev_path());

                // Disarm the ctrl's destructive Drop. Its kernel device
                // is now LIVE and owned by the worker pool's queues;
                // when the caller wants removal, they go through
                // `unregister` (which builds a fresh `new_simple` ctrl
                // and calls kill_dev). The original ctrl drops cleanly
                // on this thread when the closure returns.
                ctrl.disarm_drop();

                timings.spawn_blocking_total_us = t_blocking_start.elapsed().as_micros();

                Ok((dev_id, dev_path, dev, actual_nr_queues, timings))
            })
            .await
            // A panic in the control-plane thread leaves the kernel device wherever it was: say so, typed, so the caller deletes it by id.
            .map_err(|e| if e.is_panic() { anyhow::Error::new(RegisterPanicked) } else { anyhow::Error::new(e) })?;

        let (dev_id_assigned, dev_path, dev, actual_nr_queues, timings) = outcome?;
        if actual_nr_queues != nr_queues {
            tracing::warn!(
                requested = nr_queues,
                actual = actual_nr_queues,
                "ublk allocated different nr_queues than requested"
            );
        }

        // Block-layer tunables (scheduler=none, wbt_lat_usec=0,
        // add_random=0, read_ahead_kb=0) are NOT applied here. They
        // ship as a udev rule in `deploy/udev/99-glidefs-ublk.rules`
        // which fires during the kernel's `add_disk` KOBJ_ADD uevent
        // — before userspace can open /dev/ublkbN and before any bios
        // are routed through the device.
        //
        // Why udev instead of a post-add_disk sysfs write from here:
        // changing `scheduler` calls `elv_iosched_store` →
        // `blk_mq_freeze_queue_wait`, which on kernel 6.17+ counts
        // our armed FETCH_REQ uring_cmds as in-flight requests. They
        // never "complete" — they're parked waiting for the next
        // I/O — so the freeze blocks indefinitely. We reproduced this
        // on Azure 6.17 with the tokio worker's kernel stack pinned
        // in `blk_mq_freeze_queue_wait`. udev fires the writes during
        // KOBJ_ADD, before FETCH_REQs are armed, so the freeze has
        // nothing to wait for.

        #[allow(clippy::cast_possible_truncation)]
        let ctrl_build_us = timings.ctrl_build_us as u64; // timing < u64::MAX micros (realistic)
        #[allow(clippy::cast_possible_truncation)]
        let dev_new_us = timings.dev_new_us as u64; // timing < u64::MAX micros
        #[allow(clippy::cast_possible_truncation)]
        let addqueue_send_us = timings.addqueue_send_us as u64; // timing < u64::MAX micros
        #[allow(clippy::cast_possible_truncation)]
        let ready_recv_us = timings.ready_recv_us as u64; // timing < u64::MAX micros
        #[allow(clippy::cast_possible_truncation)]
        let configure_queue_us = timings.configure_queue_us as u64; // timing < u64::MAX micros
        #[allow(clippy::cast_possible_truncation)]
        let configure_queue_last_us = timings.configure_queue_last_us as u64; // timing < u64::MAX micros
        #[allow(clippy::cast_possible_truncation)]
        let start_dev_us = timings.start_dev_us as u64; // timing < u64::MAX micros
        #[allow(clippy::cast_possible_truncation)]
        let spawn_blocking_total_us = timings.spawn_blocking_total_us as u64; // timing < u64::MAX micros

        tracing::info!(
            target: "glidefs.timing",
            export = %export_name,
            dev_id = dev_id_assigned,
            nr_queues = actual_nr_queues,
            ctrl_build_us,
            dev_new_us,
            addqueue_send_us,
            ready_recv_us,
            configure_queue_us,
            configure_queue_last_us,
            start_dev_us,
            spawn_blocking_total_us,
            "register_inner timing breakdown"
        );

        tracing::info!(
            dev_id = dev_id_assigned,
            path = %dev_path.display(),
            queues = actual_nr_queues,
            "ublk device registered (worker-pool hosted)"
        );

        // Stash one WorkerHandleSnapshot per queue so `unregister` can
        // send RemoveQueue messages without holding the UblkServer mutex
        // (the mutex serializes unrelated operations; the slow path here
        // is `kill_dev` which we drive outside the lock).
        let worker_handles: Vec<super::worker_pool::WorkerHandleSnapshot> = (0..actual_nr_queues)
            .map(|qid| pool.worker_snapshot(&export_name, qid, preferred_node))
            .collect();

        Ok(Self {
            dev_id: dev_id_assigned,
            dev_path,
            nr_queues: actual_nr_queues,
            export_name,
            worker_handles,
            _dev: dev,
            teardown_held,
        })
    }

    /// Queues this device holds slots for (what the kernel allocated, which is what the pool counts).
    pub fn nr_queues(&self) -> u16 {
        self.nr_queues
    }

    /// The kernel-assigned device ID.
    pub fn dev_id(&self) -> i32 {
        self.dev_id
    }

    /// The block device path (e.g., `/dev/ublkb0`).
    pub fn dev_path(&self) -> &Path {
        &self.dev_path
    }

    /// Stop and unregister this ublk device.
    ///
    /// Sends `kill_dev` (STOP_DEV + DEL_DEV) — io_task futures see
    /// `QueueIsDown` and exit. Then sends `RemoveQueue` to each hosting
    /// worker so they drop their `Rc<UblkQueue>` reference. The
    /// device's `Arc<UblkDev>` drops at the end of this function;
    /// the kernel device disappears once the last reference to its
    /// underlying mmaps/fds is gone.
    ///
    /// **NOTE (M6 future fix)**: `kill_dev` will deadlock the kernel
    /// if VMs have inflight bios at the moment of call (see plan,
    /// M6.1). For M4 we accept this hazard — production removal goes
    /// through `box-manager` which quiesces VMs first. M6 replaces
    /// `kill_dev`-on-shutdown with `UBLK_F_USER_RECOVERY` auto-quiesce.
    pub async fn unregister(self) -> anyhow::Result<()> {
        tracing::info!(dev_id = self.dev_id, "unregistering ublk device");

        // Take ownership of every field so we control individual drop
        // points. In particular `_dev: Arc<UblkDev>` owns the open
        // `cdev_file` (`fs::File`), and the kernel `DEL_DEV` ioctl
        // blocks until that fd is `close()`d at the kernel-side
        // `f_count == 0`. We must drop the Arc *before* calling
        // `del_dev`, otherwise the daemon's own reference keeps the
        // cdev alive and the kernel waits forever on it.
        //
        // `UblkDevice` has no `Drop` impl (it would only trace, and would forbid this move-out), so the fields destructure
        // safely and each drops at the point we choose.
        let UblkDevice { dev_id, dev_path: _dev_path, export_name: _export_name, worker_handles, _dev, teardown_held, .. } = self;

        // Four things have to happen, in a partial order, for the
        // kernel device to fully go away:
        //
        // (a) `STOP_DEV` (kernel): transitions LIVE→STOPPED and aborts
        //     every pending ublk FETCH command via
        //     `UBLK_IO_RES_ABORT`. The userspace io_task futures see
        //     `QueueIsDown` and return.
        //
        // (b) `UblkQueue::Drop` (worker thread): runs only when every
        //     `Rc<UblkQueue>` clone has been dropped — the `hosted`
        //     map's clone plus one per io_task. Drop munmaps
        //     `io_cmd_buf` and clears the cdev's io_uring fixed-file
        //     slot. UblkQueue's `dev: Arc<UblkDev>` is also dropped
        //     here, dropping one of the daemon-side Arc clones.
        //
        // (c) Drop the daemon's last `Arc<UblkDev>` (the `_dev` we
        //     just destructured). `UblkDev::Drop` runs `deinit_cdev`
        //     which `close()`s the kernel cdev fd that the daemon
        //     opened at `UblkQueue::new`. *This is the step my
        //     previous fix missed* — keeping `_dev` alive across the
        //     `del_dev` call deadlocked us at
        //     `ublk_ctrl_del_dev+0x116`.
        //
        // (d) `DEL_DEV` (kernel): the kernel waits for `f_count == 0`
        //     on the cdev (i.e., until every userspace fd referencing
        //     it is closed — including the one (c) just closed) and
        //     for in-flight commands to drain.
        //
        // We run (a) on a blocking thread concurrently with (b) (the
        // worker's tick processes the abort CQEs from (a)). Once both
        // have reported done, we explicitly drop `_dev` for (c), then
        // call `del_dev` on a blocking thread for (d).
        let td = super::teardown::Teardown::new(
            dev_id,
            worker_handles.iter().cloned().enumerate().map(|(qid, snap)| (qid as u16, snap)),
            Some(_dev),
            teardown_held,
            Arc::new(super::teardown::KernelOps),
        );
        let t0 = std::time::Instant::now();
        // A worker whose inbox stays full or that never answers must not hang the caller (a wedged DELETE): the wait is bounded, the caller
        // fails visibly, and the device is torn down in the background until `DEL_DEV` succeeds.
        // The blocking closure detaches an unfinished teardown itself (`Teardown::finish`): the device's fate does not depend on this future
        // being polled to its end.
        if !td.finish(super::teardown::INLINE_BUDGET, "unregister").await? {
            anyhow::bail!(
                "ublk device {dev_id}: teardown did not finish; it continues in the background and the device keeps its queue slots until DEL_DEV succeeds"
            );
        }
        let t_del = t0.elapsed();

        #[allow(clippy::cast_possible_truncation)]
        let ms_total = t_del.as_millis() as u64; // timing < u64::MAX millis

        tracing::info!(
            dev_id,
            ms_total,
            "unregister timing"
        );

        Ok(())
    }

    /// Drain this device's queues from the worker pool without sending
    /// `kill_dev`. Caller still owns the kernel device. Useful for
    /// tests and for the M6 shutdown path.
    ///
    /// Uses the `worker_handles` snapshots cached at register time so
    /// routing stays consistent regardless of pool hash topology.
    pub async fn drain_queues(&self) -> anyhow::Result<()> {
        for (qid, handle) in self.worker_handles.iter().enumerate() {
            let key = super::worker_pool::QueueKey {
                dev_id: self.dev_id,
                qid: qid as u16,
            };
            let (done_tx, done_rx) = tokio::sync::oneshot::channel();
            handle
                .inbox
                .send(super::worker_pool::WorkerMsg::RemoveQueue { key, done: done_tx })
                .await
                .map_err(|_| anyhow::anyhow!("worker channel closed for qid {qid}"))?;
            super::device::signal_eventfd(handle.eventfd.fd());
            // Best-effort; the Rc<UblkQueue> drop happens in the
            // worker thread.
            let _ = done_rx.await;
        }
        Ok(())
    }
}

// `UblkDevice` deliberately has no `Drop`: dropping it never calls `kill_dev` (it deadlocks if VMs are still writing, see
// `UblkServer::shutdown`). The kernel device persists, QUIESCED via `UBLK_F_USER_RECOVERY` once the worker pool's fds close, for the next
// daemon's `recover_quiesced_devices` (or an operator `kill_dev` from a fresh `UblkCtrl::new_simple`). `unregister` is the explicit removal.

// QueueLatch + run_target's per-queue thread coordination removed in M7.
// The worker-pool path (M4+) uses `oneshot` channels from
// `WorkerMsg::AddQueue.ready` for the same purpose, with parallel
// dispatch through `buffer_unordered`.

// ---------------------------------------------------------------------------
// eventfd + QueueExecutor (cross-thread wakeup for tokio → io_uring)
// ---------------------------------------------------------------------------
//
// Problem: tasks awaiting tokio futures (e.g., S3 fetches) get stuck when
// `io_uring_enter()` blocks the queue thread. When tokio completes a future
// on its worker thread and calls `wake()`, the executor must unblock
// `io_uring_enter()` to poll the woken task.
//
// Fix: QueueExecutor — a minimal single-threaded executor where EVERY waker
// writes to an eventfd. The eventfd is registered with io_uring via PollAdd,
// so any wake() from any source (tokio, io_uring CQE, internal) generates a
// CQE that unblocks io_uring_enter(). No wrapper or combined waker needed —
// the eventfd signal is baked into every waker by construction.

/// Wrapper around Linux `eventfd(2)` for cross-thread signaling.
pub(super) struct EventFd(RawFd);

impl EventFd {
    pub(super) fn new() -> std::io::Result<Self> {
        // SAFETY: eventfd is a well-defined Linux syscall.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(Self(fd))
    }

    pub(super) fn fd(&self) -> RawFd {
        self.0
    }
}

impl Drop for EventFd {
    fn drop(&mut self) {
        // SAFETY: `self.0` is the eventfd `new` created; this struct is its only owner (no `Clone`, the raw fd is handed out only
        // by `fd()` for calls made while an `Arc<EventFd>` is held: `TaskWaker`/`WakeupBits` and the worker keep the Arc), and Drop
        // runs once, so the fd is closed exactly once and no holder can signal a recycled fd number.
        unsafe {
            libc::close(self.0);
        }
    }
}

/// Undo a registration that failed after its queues went to workers: a [`Teardown`] removes every dispatched queue (the worker drops its
/// `Rc<UblkQueue>` once `STOP_DEV` has aborted the queue's FETCHes), closes the daemon's own `Arc<UblkDev>`, and only then deletes the kernel
/// device (`ublk_admit_kernel::teardown_step`: the kernel's `DEL_DEV` waits for the char device's last file and mapping).
///
/// Runs on the ctrl thread (`CTRL_URING` is thread local) for at most `INLINE_BUDGET`. A step that fails (`STOP_DEV`, `DEL_DEV`, a worker that does
/// not answer) hands the device to the background teardown, which retries until `DEL_DEV` succeeds and keeps the device's queue slots counted
/// until then: the failed registration is reported at once and the device is never left for a restart.
///
/// [`Teardown`]: super::teardown::Teardown
fn rollback(
    ctrl: &UblkCtrl,
    dev: Arc<UblkDev>,
    dev_id: i32,
    dispatch: &[(usize, super::worker_pool::WorkerHandleSnapshot)],
    dispatched_qids: &[u16],
    teardown_held: Arc<std::sync::atomic::AtomicUsize>,
) {
    let td = super::teardown::Teardown::new(
        dev_id,
        dispatched_qids.iter().map(|&qid| (qid, dispatch[qid as usize].1.clone())),
        Some(dev),
        teardown_held,
        Arc::new(super::teardown::KernelOps),
    );
    // The teardown deletes the device itself; the ctrl's own destructive Drop must not race it.
    ctrl.disarm_drop();
    if let Err(unfinished) = td.run_inline(super::teardown::INLINE_BUDGET) {
        unfinished.detach("registration rollback");
    }
}

/// How long a failed recovery waits for a worker to drop a queue before it holds the device instead.
const RELEASE_QUEUE_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

/// Ask the workers to drop the dispatched queues of a recovery that failed, without stopping the device. True when every one is gone, so
/// closing the char device leaves it as parked as it was found. A queue whose FETCHes are armed does not answer.
fn release_queues(dev_id: i32, dispatch: &[(usize, super::worker_pool::WorkerHandleSnapshot)], dispatched_qids: &[u16]) -> bool {
    let waiting: Vec<_> = dispatched_qids
        .iter()
        .filter_map(|&qid| {
            let snap = &dispatch[qid as usize].1;
            let (done, gone) = tokio::sync::oneshot::channel();
            let key = super::worker_pool::QueueKey { dev_id, qid };
            snap.inbox.blocking_send(super::worker_pool::WorkerMsg::RemoveQueue { key, done }).ok()?;
            signal_eventfd(snap.eventfd.fd());
            Some(gone)
        })
        .collect();
    let deadline = std::time::Instant::now() + RELEASE_QUEUE_BUDGET;
    waiting.into_iter().all(|mut gone| loop {
        match gone.try_recv() {
            Ok(()) => break true,
            // A worker that is gone dropped its queues with it.
            Err(tokio::sync::oneshot::error::TryRecvError::Closed) => break true,
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => break false,
        }
    })
}

/// A recovery that failed with queues it cannot let go of: the device, still parked and never deleted, held by this process.
pub struct HalfRecovered(std::sync::Mutex<Option<UblkDevice>>, String);

impl std::fmt::Debug for HalfRecovered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("HalfRecovered").field(&self.1).finish()
    }
}

impl HalfRecovered {
    /// The held device, once.
    pub fn take(&self) -> Option<UblkDevice> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
    }
}

impl std::fmt::Display for HalfRecovered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "recovery failed with armed queues; the device stays parked and held until a purge or a restart: {}", self.1)
    }
}

impl std::error::Error for HalfRecovered {}

/// Write 1 to an eventfd, waking any io_uring PollAdd watching it.
///
/// Called from tokio worker threads via the QueueExecutor waker. The write is
/// non-blocking (`EFD_NONBLOCK`); failure is silently ignored since it
/// only means the eventfd counter is already at u64::MAX (practically
/// impossible).
pub(super) fn signal_eventfd(fd: RawFd) {
    let val: u64 = 1;
    // SAFETY: writes 8 bytes from the live local `val`. `fd` is an eventfd kept open by the caller's `Arc<EventFd>` (`fd()`
    // is only called on a held Arc: `signal_eventfd(x.eventfd.fd())` at each call site).
    let ret = unsafe { libc::write(fd, &val as *const u64 as *const libc::c_void, 8) };
    debug_assert!(
        ret == 8 || ret == -1,
        "eventfd write returned unexpected {ret}"
    );
}

/// Drain accumulated eventfd signals (non-blocking read).
pub(super) fn drain_eventfd(fd: RawFd) {
    let mut val: u64 = 0;
    // SAFETY: reads 8 bytes into the live local `val`. `fd` is the worker's eventfd, kept open by the `Arc<EventFd>` the worker
    // holds for its whole run (worker_pool.rs `eventfd`).
    let ret = unsafe { libc::read(fd, &mut val as *mut u64 as *mut libc::c_void, 8) };
    // EAGAIN is expected when no signals are pending (EFD_NONBLOCK).
    debug_assert!(
        ret == 8 || ret == -1,
        "eventfd read returned unexpected {ret}"
    );
}

// ---------------------------------------------------------------------------
// QueueExecutor: minimal single-threaded executor with eventfd wakers
// ---------------------------------------------------------------------------

/// Atomic bitmask for task wakeups.
///
/// Runtime-sized — capacity (in 64-bit words) is fixed at construction. The
/// per-device executor passes 3 (192 bits = `QUEUE_DEPTH` + eventfd daemon +
/// slack). The worker-pool executor will pass enough to fit Σ-tasks across
/// all hosted queues + daemons.
///
/// `wake()` sets one bit with a single `fetch_or` + signals the eventfd.
/// Duplicate wakeups collapse naturally (OR is idempotent).
/// `drain_with()` swaps each word atomically and yields each set bit's index
/// to the caller — no allocation.
pub(super) struct WakeupBits {
    words: Box<[AtomicU64]>,
    /// Owns a reference to the eventfd. Holding the `Arc` here (cloned into
    /// every `TaskWaker` via `WakeupBits` itself) guarantees the fd cannot
    /// close while any waker is still live — no use-after-close possible
    /// from a stray `wake()` after the executor's owner drops the eventfd.
    efd: Arc<EventFd>,
}

impl WakeupBits {
    pub(super) fn new(num_words: usize, efd: Arc<EventFd>) -> Self {
        assert!(num_words > 0, "WakeupBits needs at least one word");
        let words: Vec<AtomicU64> = (0..num_words).map(|_| AtomicU64::new(0)).collect();
        Self {
            words: words.into_boxed_slice(),
            efd,
        }
    }

    /// Total task index capacity (number of bits).
    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.words.len() * 64
    }

    /// Mark a task as needing a poll + signal the eventfd.
    #[inline]
    pub(super) fn wake(&self, idx: usize) {
        self.words[idx / 64].fetch_or(1u64 << (idx % 64), Ordering::Release);
        signal_eventfd(self.efd.fd());
    }

    /// Atomically drain all pending wakeup bits, yielding each task index to
    /// `f`. Bits that arrive between word swaps are deferred to the next
    /// drain (the eventfd signal ensures prompt re-entry to the event loop).
    pub(super) fn drain_with(&self, mut f: impl FnMut(usize)) {
        for (word_idx, word_atomic) in self.words.iter().enumerate() {
            let mut word = word_atomic.swap(0, Ordering::Acquire);
            while word != 0 {
                let bit = word.trailing_zeros() as usize;
                word &= word - 1;
                f(word_idx * 64 + bit);
            }
        }
    }
}

/// Per-task waker: sets an atomic bit + signals eventfd on `wake()`.
///
/// Uses `std::task::Wake` — no raw vtable. Clone = `Arc::clone` (one atomic
/// increment). Wake = one `fetch_or` + one `write(2)` syscall. Zero heap
/// allocation on the hot path.
struct TaskWaker {
    bits: Arc<WakeupBits>,
    idx: usize,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.bits.wake(self.idx);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.bits.wake(self.idx);
    }
}

/// Minimal single-threaded async executor with atomic-bitmask wakers.
///
/// Every waker signals an eventfd, so any `wake()` from any thread (tokio
/// workers, io_uring CQE handlers, internal) unblocks `io_uring_enter()`.
/// No wrapper or combined waker needed — the signal is baked into every waker.
///
/// Slot storage is a **slab with freelist**: completed (or panicked) task
/// slots are reused on the next `spawn`. This is what makes the executor
/// safe under the worker-pool churn pattern (devices added and removed over
/// the lifetime of the daemon). The previous append-only design leaked one
/// slot per add/remove cycle and would have hit `AtCapacity` after a few
/// hundred churn iterations on any one worker.
///
/// Hot-path costs:
/// - `tick()`: word-by-word atomic swaps to drain, then iterate set bits
///   (zero alloc)
/// - `wake()`: one atomic `fetch_or` + one `write(2)` syscall
/// - Waker clone: one atomic increment (`Arc::clone`)
/// - Duplicate wakeups collapse (OR is idempotent → one poll per tick)
/// - `all_done()`: O(1) counter check
/// - `spawn`: O(1) — pops from freelist when available, else grows the slab
///   by one (waker allocated once per slot, then reused on every refill)
pub(super) struct QueueExecutor<'a> {
    /// Task futures. `UnsafeCell` for interior mutability (single-threaded).
    /// A slot may be `None` if its task has completed/panicked and the slot
    /// is in `free_list`, awaiting reuse.
    tasks: Vec<UnsafeCell<Option<Pin<Box<dyn Future<Output = ()> + 'a>>>>>,
    /// Pre-allocated wakers, one per slot. The waker for slot `idx` carries
    /// `(WakeupBits, idx)` and is constructed once when the slot is first
    /// allocated — subsequent spawns into the same slot reuse the waker.
    /// Passed by reference in `tick()` so the polled future only takes an
    /// atomic increment if it internally clones the waker.
    wakers: Vec<Waker>,
    /// Shared atomic bitmask + eventfd.
    bits: Arc<WakeupBits>,
    /// Number of live I/O tasks (excludes daemons). O(1) completion check.
    alive: Cell<usize>,
    /// Number of daemon tasks (spawned first, indices 0..num_daemons).
    /// Daemon tasks don't gate shutdown and are never freed (they live for
    /// the executor's whole lifetime), so they never enter `free_list`.
    num_daemons: usize,
    /// LIFO of slot indices that completed and can be reused by the next
    /// `spawn`. Only contains indices >= `num_daemons`. Single-threaded
    /// access — no atomic ops needed.
    free_list: Vec<usize>,
}

/// Error returned by [`QueueExecutor::spawn`] when the bitmap slot
/// space is exhausted. Propagated up the worker's `handle_add_queue`
/// path as a soft AddQueue failure (the requesting `UblkDevice::
/// register_inner` returns it as an `anyhow::Error` rather than
/// killing the worker thread).
#[derive(Debug)]
pub(super) enum SpawnError {
    AtCapacity { capacity: usize },
}

impl std::fmt::Display for SpawnError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SpawnError::AtCapacity { capacity } => write!(
                f,
                "QueueExecutor at capacity ({capacity} tasks); host \
                 fewer queues per worker or bump WORKER_WAKEUP_WORDS"
            ),
        }
    }
}

impl std::error::Error for SpawnError {}

impl<'a> QueueExecutor<'a> {
    /// Construct an executor with `num_words × 64` task index slots.
    ///
    /// Takes an `Arc<EventFd>` so the eventfd outlives any `TaskWaker`
    /// reachable through `Arc<WakeupBits>` — preventing use-after-close from
    /// late `wake()` calls.
    pub(super) fn new(num_words: usize, efd: Arc<EventFd>) -> Self {
        Self {
            tasks: Vec::new(),
            wakers: Vec::new(),
            bits: Arc::new(WakeupBits::new(num_words, efd)),
            alive: Cell::new(0),
            num_daemons: 0,
            free_list: Vec::new(),
        }
    }

    /// Total task-slot capacity (the upper bound `spawn` will refuse past).
    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.bits.capacity()
    }

    /// Number of slots currently holding a task (daemons + live I/O tasks).
    /// `capacity() - used()` is an upper bound on how many more `spawn`s
    /// will succeed before AtCapacity (lower bound: 0, since spawns from
    /// other code paths between calls can consume slots — though in
    /// practice every executor is single-owner so this is exact).
    #[inline]
    pub(super) fn used(&self) -> usize {
        // tasks.len() is the high-water mark of distinct slot indices
        // allocated; free_list holds slots that are currently empty.
        self.tasks.len() - self.free_list.len()
    }

    /// Slots available for `spawn` without growing the slab past capacity.
    /// Use this as a preflight check before a batch of spawns where you
    /// need all-or-nothing semantics (e.g., spawning `queue_depth` tags
    /// for one ublk queue — half-spawned tags would leak slots forever).
    #[inline]
    pub(super) fn available(&self) -> usize {
        self.free_list.len() + (self.bits.capacity() - self.tasks.len())
    }

    /// Spawn a daemon task that does NOT count toward `all_done()`.
    ///
    /// Must be called before any `spawn()` calls. Used for helper tasks
    /// (e.g., the eventfd PollAdd watcher) whose lifetime should not gate
    /// the event loop exit.
    pub(super) fn spawn_daemon(&mut self, future: impl Future<Output = ()> + 'a) {
        debug_assert_eq!(
            self.alive.get(),
            0,
            "spawn_daemon must be called before spawn"
        );
        let idx = self.tasks.len();
        assert!(
            idx < self.bits.capacity(),
            "QueueExecutor capacity {} exceeded by spawn_daemon",
            self.bits.capacity()
        );
        self.tasks.push(UnsafeCell::new(Some(Box::pin(future))));
        self.wakers.push(Waker::from(Arc::new(TaskWaker {
            bits: Arc::clone(&self.bits),
            idx,
        })));
        self.num_daemons = idx + 1;
        // Mark for initial poll.
        self.bits.words[idx / 64].fetch_or(1u64 << (idx % 64), Ordering::Release);
    }

    /// Spawn an I/O task that counts toward `all_done()`.
    ///
    /// Reuses a slot from `free_list` if one is available (the case after
    /// a device has been removed from this worker); otherwise grows the
    /// slab by one slot. Returns `Err(SpawnError::AtCapacity)` when both
    /// the freelist is empty *and* the slab is at `bits.capacity()`.
    ///
    /// Callers that need all-or-nothing batch semantics (e.g., spawning
    /// `queue_depth` tags for one ublk queue) should preflight with
    /// `available() >= n` before the first spawn — otherwise a mid-batch
    /// failure leaves earlier tags running but partially wired up.
    pub(super) fn spawn(
        &mut self,
        future: impl Future<Output = ()> + 'a,
    ) -> Result<(), SpawnError> {
        if let Some(idx) = self.free_list.pop() {
            // Reuse: the waker for this idx is already in `wakers` and
            // remains valid (it points to the same WakeupBits + idx).
            // SAFETY: single-threaded; this slot is None (was just freed)
            // and no one else holds a borrow into it.
            unsafe {
                *self.tasks[idx].get() = Some(Box::pin(future));
            }
            self.alive.set(self.alive.get() + 1);
            // Mark for initial poll. Note: a stale `wake()` from a waker
            // clone held by the previous tenant's leftover tokio future
            // would land on this same idx — that's a spurious wakeup of
            // the new task, which is contract-compliant for futures and
            // costs at most one extra `poll()` per stale wake.
            self.bits.words[idx / 64].fetch_or(1u64 << (idx % 64), Ordering::Release);
            return Ok(());
        }
        let idx = self.tasks.len();
        if idx >= self.bits.capacity() {
            return Err(SpawnError::AtCapacity {
                capacity: self.bits.capacity(),
            });
        }
        self.tasks.push(UnsafeCell::new(Some(Box::pin(future))));
        self.wakers.push(Waker::from(Arc::new(TaskWaker {
            bits: Arc::clone(&self.bits),
            idx,
        })));
        self.alive.set(self.alive.get() + 1);
        // Mark for initial poll.
        self.bits.words[idx / 64].fetch_or(1u64 << (idx % 64), Ordering::Release);
        Ok(())
    }

    /// Poll all woken tasks. Called after `io_uring_enter()` returns.
    ///
    /// Drains the atomic bitmask in one shot, then iterates set bits.
    /// Tasks woken during this call are deferred to the next `tick()`
    /// (the eventfd signal ensures prompt re-entry to the event loop).
    ///
    /// A panic from a task's `poll` is caught: the task is dropped and (if
    /// it's an I/O task) `alive` is decremented. The panic does not propagate
    /// to the worker thread — co-tenant tasks keep running. Required for the
    /// multi-tenant worker-pool model where one device's bug must not take
    /// down the whole worker.
    pub(super) fn tick(&mut self) {
        // We collect freed indices via this fixed-size local rather than
        // borrowing `&mut self.free_list` inside `drain_with`'s closure
        // (which captures `&self.bits`/`&self.tasks`/`&self.wakers`).
        // Daemon completions are not pushed onto the freelist — daemons
        // are never reissued. In practice the per-tick freed count is
        // tiny (one per task that finishes this tick), so this stays
        // O(woken-tasks) like the previous implementation.
        let num_daemons = self.num_daemons;
        let tasks = &self.tasks;
        let wakers = &self.wakers;
        let alive = &self.alive;
        let mut freed_in_tick: smallvec::SmallVec<[usize; 16]> = smallvec::SmallVec::new();
        self.bits.drain_with(|idx| {
            if idx >= tasks.len() {
                return;
            }
            // SAFETY: single-threaded — only this thread accesses the tasks vec.
            // Wakers only touch the atomic WakeupBits, never the task storage.
            let slot = unsafe { &mut *tasks[idx].get() };
            if let Some(task) = slot {
                let mut cx = TaskContext::from_waker(&wakers[idx]);
                let outcome = std::panic::catch_unwind(
                    std::panic::AssertUnwindSafe(|| task.as_mut().poll(&mut cx)),
                );
                let done = match outcome {
                    Ok(Poll::Ready(())) => true,
                    Ok(Poll::Pending) => false,
                    Err(payload) => {
                        let msg = panic_payload_to_str(&payload);
                        tracing::error!(task_idx = idx, panic = %msg, "ublk task panicked; dropping");
                        true
                    }
                };
                if done {
                    *slot = None;
                    if idx >= num_daemons {
                        alive.set(alive.get() - 1);
                        freed_in_tick.push(idx);
                    }
                }
            }
        });
        // Return freed slots to the freelist so the next `spawn` reuses
        // them instead of growing the slab. Without this, every device
        // add/remove cycle leaks `nr_queues × queue_depth` slots per
        // worker — a hard ceiling at ~256 cycles for the production
        // 1024-word / 4-queue / 64-depth configuration.
        for idx in freed_in_tick {
            self.free_list.push(idx);
        }
    }

    /// Check if all I/O tasks have completed (daemons excluded).
    pub(super) fn all_done(&self) -> bool {
        self.alive.get() == 0
    }
}

/// Best-effort decode of a panic payload for logging.
fn panic_payload_to_str(payload: &Box<dyn std::any::Any + Send>) -> &str {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "<non-string panic>"
    }
}

/// Per-tag async I/O task. Runs in a worker's [`QueueExecutor`] and
/// pumps the FETCH → dispatch → COMMIT cycle for one tag's lifetime.
///
/// Allocates a per-tag `IoBuf` for kernel↔userspace data transfer
/// (non-zero-copy is the only path glidefs ships).
pub(super) async fn io_task(
    q: &UblkQueue,
    tag: u16,
    handler: &Arc<BlockHandler>,
    zc_ticket: Option<(ZcTicket, tokio::sync::oneshot::Sender<Result<(), String>>)>,
) -> Result<(), UblkError> {
    let dev_flags = q.dev.dev_info.flags;
    if is_zero_copy(q) {
        // ZC queues are driven by a shared ZC worker (see `zc_pool`) that
        // owns the ring the queue's FETCHes live on. The queue was placed
        // on that worker when it was added (`place_zero_copy`, before the
        // device could start); tag 0's `io_task` holds the ticket and lives
        // until the queue ends. All other tags' `io_task`s return
        // immediately so their executor slots are freed.
        if let Some((ticket, ready)) = zc_ticket {
            return run_zero_copy(ticket, q.dev.dev_info.dev_id, q.get_qid(), ready, handler).await;
        }
        return Ok(());
    }
    let user_copy = (dev_flags & u64::from(ublk_core::sys::UBLK_F_USER_COPY)) != 0;
    if user_copy {
        return io_task_user_copy(q, tag, &**handler).await;
    }

    let transport = queue_transport(q);
    let mut buffer = IoBuf::<u8>::new(q.dev.dev_info.max_io_buf_bytes as usize);

    // Initial fetch.
    q.submit_io_prep_cmd(tag, BufDesc::Slice(buffer.as_slice()), 0, Some(&buffer))
        .await?;

    loop {
        let iod = q.get_iod(tag);
        // One decoder for the operation and the FUA bit on every transport (`durability::decode_io`).
        let io = glidefs_kernels::durability::decode_io(transport, iod.op_flags);
        let (op, fua) = (u32::from(io.op), io.fua);
        let offset = iod.start_sector << 9;
        let byte_len = u64::from(iod.nr_sectors) * 512;
        debug_assert!(
            byte_len <= u64::from(u32::MAX),
            "nr_sectors {nr_sectors} exceeds u32 byte range",
            nr_sectors = iod.nr_sectors,
        );
        let length = byte_len as u32;

        let result = dispatch_io(op, offset, length, fua, &mut buffer, handler).await;

        q.submit_io_commit_cmd(tag, BufDesc::Slice(buffer.as_slice()), result)
            .await?;
    }
}

/// Bridge between glidefs's `BlockHandler` and ublk-core's `ZcTarget`.
///
/// The kernel auto-registers each bio's pages as an io_uring fixed buffer at
/// `buf_index=tag` on FETCH; this target tells the kernel where the *other*
/// end of the DMA is:
///
/// - **WRITE** (one chunk): bio → cache file at device offset via
///   `WRITE_FIXED(data_file_fd, dst_offset=offset, buf_index=tag)`. The
///   kernel DMAs directly to the cache SSD. After `pre_write` lands
///   metadata (backfill, set-present); `after_write` does the state-machine
///   commit.
/// - **READ (hot, all-DIRTY)**: cache file → bio via N `READ_FIXED` SQEs,
///   one per chunk, all targeting `buf_index=tag` at the chunk's
///   `buf_offset`. No userspace copy on the data plane.
/// - **READ (cold S3 / Zero / mixed)**: for each non-LocalSsd chunk we
///   pwrite into the cache file at the block's start offset (backfill —
///   the same disk write a future write-path backfill would do), then
///   submit `READ_FIXED` from the same cache fd. `Zero` chunks read from
///   `/dev/zero`. No memfd staging area.
///
/// **Rotation safety**: the dispatcher acquires `handler.zc_inflight_enter()`
/// (an `ArcRwLockReadGuard` on the cache's `data_file` lock) *before*
/// capturing the data-file fd, and forwards it to the worker via
/// `ZcQueueHandle::submit(.., keepalive=Some(guard))`. The worker holds it
/// in the per-tag inflight slot until `after_write`/`after_read` returns +
/// COMMIT goes out. Rotation (`flush.rs::rotate_data_file_inner`) acquires
/// `data_file.write()` and blocks until every inflight guard drops, so the
/// state-map transition in `commit_after_zc_write` always operates on the
/// same active file the kernel wrote to.
///
/// All async handler work (`pre_write`, `resolve_read`, cold pwrites)
/// happens on tokio tasks. The ZC worker thread never blocks on async
/// futures — it dispatches to a tokio task, returns `Deferred`, and the
/// task pushes the data-plane SQE back via `ZcQueueHandle::submit`.
/// # Empirical performance characterization
///
/// Measured on Ubuntu 6.17.0-1013-azure (the same kernel build CI runs).
/// `fio_benchmark` with bs=4k/128k, QD=64, runtime=15s, prefilled cache.
///
/// **Dispatch hot path is essentially free.** Instrumented hit-rate and
/// per-call latency on the inline fast path:
///   - writes: 99.9% inline (1,474,861 / 1,476,935), ~59 ns avg per dispatch
///   - reads:  100% inline (2,444,354 / 2,444,407),  ~69 ns avg per dispatch
///
/// At ~100k IOPS this is <0.6% of per-IO budget. Optimizing dispatch
/// further is wasted work — the constraint is elsewhere.
///
/// **Where ZC wins, where ZC loses:**
///
/// | workload     | ZC vs USER_COPY (homelab QEMU 4-core) | ZC vs USER_COPY (Azure GHA 4-vCPU) |
/// |--------------|---------------------------------------|------------------------------------|
/// | 4k randwrite | -7% (in noise; flips +2.7% at 1cpu)   | -16%                               |
/// | 4k randread  |  ≈0%                                  | -10%                               |
/// | 4k mixed     | +10%                                  | (not measured)                     |
/// | 128k seq RW  | (not measured here)                   | **+97% / +59%**                    |
///
/// **Why ZC trails on small random writes on slower CPUs**: kernel
/// `WRITE_FIXED` with `UBLK_F_AUTO_BUF_REG` has fixed per-IO bvec setup
/// overhead — registering the bio's pages as an io_uring fixed buffer,
/// reference-counting them, releasing on completion. At 128 KiB this
/// overhead amortizes across many bytes and ZC wins by 60-100% from
/// skipping the userspace memcpy. At 4 KiB the bvec setup is the
/// dominant cost and USER_COPY's straight `pread`+`pwrite` (which has
/// less kernel bookkeeping) edges ahead.
///
/// CPU-amplified: the regression is bigger on Azure (-16%) than on my
/// homelab (-7%) because the kernel-side bvec work is more CPU-bound
/// than the userspace memcpy USER_COPY does. Slower CPU → larger ratio.
///
/// **Conclusion**: the small-IO ratio is an intrinsic property of the
/// kernel ZC ABI, not a fixable bug in this code. The 99%+ inline-hit
/// rate proves the userspace fast path is doing its job. The 128k+97%
/// win and the multi-device CPU savings justify keeping ZC as the
/// default on capable kernels — workloads that hit the small-IO
/// regression hardest can opt out via `GLIDEFS_FORCE_USER_COPY=1`.
struct GlidefsZcTarget {
    handler: Arc<BlockHandler>,
    /// The queue's transport (`durability::transport_of`), the one `decode_io` reads descriptors with.
    transport: glidefs_kernels::durability::Transport,
    runtime: tokio::runtime::Handle,
    /// Process-wide `/dev/zero` (see [`dev_zero_fd`]; not owned here). Used
    /// as the source fd for `READ_FIXED` covering all-zero chunks — no
    /// userspace memset, no pwrite of zeros to the cache file.
    dev_zero_fd: std::os::fd::RawFd,
    /// Per-queue scratch memfd, sized to `queue_depth * max_io_buf_bytes`.
    /// Tag T owns the slot at byte offset `T * scratch_slot_bytes`.
    ///
    /// **Why this exists:** the ZC cold-read path fetches data from S3
    /// (already in userspace) and must DMA it into the bio via
    /// `READ_FIXED`. The previous implementation pwrote that data into
    /// the active cache file at the block's device offset, then
    /// `READ_FIXED`'d from there. That races with concurrent kernel
    /// `WRITE_FIXED`s to the same offset: read pwrites stale (S3) bytes
    /// after write lands new bytes → silent write loss (caught by
    /// `zc_glidefs_concurrent_rw_race_on_evicted_block`).
    ///
    /// Per-tag scratch is isolated from device-offset writes by
    /// construction. The earlier "no memfd staging area" directive
    /// targeted per-IO BIO REGISTRATION in the hot path — the kernel
    /// still auto-registers the bio directly; no userspace memfd
    /// appears in the WRITE_FIXED or hot-path READ_FIXED sequence. The
    /// cold path inherently has a userspace bounce (the decompressed
    /// S3 `Bytes`); the scratch slot is just where we land it.
    scratch_fd: std::os::fd::RawFd,
    /// Bytes per tag in the scratch memfd. Equals `max_io_buf_bytes`.
    scratch_slot_bytes: u64,
    /// Per tag: bytes of its scratch slot a cold read has written and
    /// `after_read` has not yet released. The memfd is shmem, charged to
    /// glidefs's cgroup and unreclaimable without swap, so a slot is only
    /// borrowed for the read: `after_read` punches it back out. Without that
    /// the pages stayed resident for the life of the device (12 MiB per
    /// device after a cold boot, measured), and a cold fill of ~1,000 devices
    /// reached the service's `MemoryMax` (shmem 6.6 GiB of 8 GiB) and was
    /// OOM-killed.
    scratch_used: Arc<[std::sync::atomic::AtomicU32]>,
}

impl Drop for GlidefsZcTarget {
    fn drop(&mut self) {
        if self.scratch_fd >= 0 {
            // SAFETY: `scratch_fd` is the memfd created in `place_zero_copy` that this target exclusively owns (never dup'd or
            // handed out as an owner); Drop runs once, so it is closed exactly once.
            unsafe { libc::close(self.scratch_fd) };
        }
    }
}

impl ublk_core::zc::ZcTarget for GlidefsZcTarget {
    fn dispatch(
        &self,
        _op: u8,
        op_flags: u32,
        offset: u64,
        length: u32,
        tag: u16,
        handle: &ublk_core::zc::ZcQueueHandle,
    ) -> ublk_core::zc::ZcDispatch {
        use ublk_core::zc::{ZcAction, ZcChunk, ZcChunkOp, ZcDispatch};

        // The same decoder as the USER_COPY path: a FUA write is a FUA write on every transport (`durability::decode_io`).
        let io = glidefs_kernels::durability::decode_io(self.transport, op_flags);
        let fua = io.fua;
        match u32::from(io.op) {
            op if crate::block::ublk_zc_policy::zc_no_payload(op)
                == Some(crate::block::ublk_zc_policy::ZcNoPayload::AdvertisedNoop) =>
            {
                ZcDispatch::Inline {
                    action: ZcAction::Complete(0),
                    keepalive: None,
                }
            }
            sys::UBLK_IO_OP_FLUSH => {
                // FLUSH must be Deferred, not Inline. `handler.flush()` →
                // `cache.flush()` acquires `data_file.read()` task-fairly.
                // If a rotation writer is queued (which happens almost
                // continuously under sustained writes with small
                // `flush_threshold`), running it inline parks the
                // io_uring loop on that read. The loop can no longer
                // service WRITE_FIXED CQEs, so the inflight `read_arc()`
                // guards never drop, so the rotation writer never
                // proceeds — three-actor deadlock. Spawning offloads
                // the blocking acquisition to a tokio worker; the loop
                // keeps draining CQEs, the inflight guards release on
                // schedule, the rotation completes, this task's read
                // unblocks, FLUSH completes. Caught by
                // `zc_glidefs_flush_rotation_deadlock`.
                let handler = Arc::clone(&self.handler);
                let handle = handle.clone();
                self.runtime.spawn(async move {
                    let mut guard = SubmitGuard::new(tag, handle);
                    let res = tokio::task::spawn_blocking(move || handler.flush())
                        .await
                        .map(|inner| match inner {
                            Ok(()) => 0,
                            Err(_) => -libc::EIO,
                        })
                        .unwrap_or(-libc::EIO);
                    guard.commit(ZcAction::Complete(res), None);
                });
                ZcDispatch::Deferred
            }
            sys::UBLK_IO_OP_WRITE_ZEROES => {
                // Advertised (max_write_zeroes_sectors = 16 MiB). The USER_COPY
                // path calls handler.write_zeroes; ZC used to Complete(0) and
                // leave guest-visible stale bytes. Run the same handler.
                let handler = Arc::clone(&self.handler);
                let handle = handle.clone();
                self.runtime.spawn(async move {
                    let mut guard = SubmitGuard::new(tag, handle);
                    let res = run_mutating("ublk-zc-write-zeroes", || {
                        handler.write_zeroes(offset, length, fua)
                    })
                    .await;
                    guard.commit(ZcAction::Complete(res), None);
                });
                ZcDispatch::Deferred
            }
            sys::UBLK_IO_OP_WRITE => {
                // Inline fast path: avoid `runtime.spawn` + mpsc/eventfd
                // round-trip when (1) the rotation gate is uncontended and
                // (2) `pre_write` would not need an S3 backfill. Both are
                // the steady-state hot path under sustained workloads with
                // a warm cache. Measured: ~5-10 μs saved per IO at small
                // block sizes — closes the ZC-vs-USER_COPY write gap
                // surfaced by the parallel-fio bench.
                //
                // Correctness:
                //  * `try_zc_inflight_enter` returns `None` if a rotation
                //    writer is queued — never blocks the loop thread.
                //    Falls through to the deferred path which CAN park
                //    the dispatch worker on the gate.
                //  * `pre_write_sync` returns `None` if backfill is
                //    needed — falls through.
                //  * On the inline path the gate moves into the inflight
                //    slot's keepalive (via `ZcDispatch::Inline { ..,
                //    keepalive }`), guaranteeing the same active file
                //    for the entire kernel WRITE_FIXED window. Identical
                //    lifetime to the deferred path.
                if let Some(gate) = self.handler.try_zc_inflight_enter() {
                    if let Some(pre_res) = self.handler.pre_write_sync(offset, u64::from(length), fua) {
                        // The claims ride with the gate in the keepalive; any other exit drops them.
                        let claims = match pre_res {
                            Ok(claims) => claims,
                            Err(e) => {
                                tracing::warn!(?e, offset, length, "ZC pre_write_sync failed");
                                return ZcDispatch::Inline {
                                    action: ZcAction::Complete(-libc::EIO),
                                    keepalive: None,
                                };
                            }
                        };
                        use std::os::unix::io::AsRawFd;
                        let fd = (*gate).as_raw_fd_for_ublk_zc();
                        match self.handler.zc_promote_for_write_with(
                            &*gate,
                            offset,
                            u64::from(length),
                        ) {
                            Ok(promoted) => {
                                let action = ZcAction::Chunks(vec![ZcChunk {
                                    op: ZcChunkOp::WriteFixed {
                                        fd,
                                        dst_offset: offset,
                                    },
                                    buf_offset: 0,
                                    length,
                                }]);
                                return ZcDispatch::Inline {
                                    action,
                                    keepalive: Some(Box::new(crate::block::handler::ZcWriteHold::new(claims, gate, promoted))),
                                };
                            }
                            Err(crate::block::error::CommandError::BlockEvicted) => {
                                // A flush evicted a (sub-block) block out from
                                // under us — eviction doesn't take the rotation
                                // gate, so it can race even while we hold the
                                // read side. Drop the gate and fall through to
                                // the deferred path, which re-backfills the
                                // block from S3 before the kernel write. Without
                                // this, a partial WRITE_FIXED would land on
                                // sparse zeros → corrupt block (see
                                // `zc_prepare_write`).
                                drop(gate);
                            }
                            Err(e) => {
                                tracing::warn!(?e, offset, length, "ZC promote failed (inline)");
                                return ZcDispatch::Inline {
                                    action: ZcAction::Complete(-libc::EIO),
                                    keepalive: None,
                                };
                            }
                        }
                    } else {
                        // Pre-write needs async backfill — drop the gate
                        // before falling through (the deferred path
                        // re-acquires it after the async backfill resolves).
                        drop(gate);
                    }
                }

                // Slow path: gate contended OR backfill required.
                let handler = Arc::clone(&self.handler);
                let handle = handle.clone();
                self.runtime.spawn(async move {
                    let mut guard = SubmitGuard::new(tag, handle);
                    // `zc_prepare_write` backfills NOT_PRESENT blocks, acquires
                    // the rotation gate, and promotes SYNCING blocks under the
                    // gate — re-backfilling if a flush evicts a block in the
                    // unguarded backfill→gate window (the
                    // `fio_verify_random_cold_wake` corruption for sub-block
                    // writes). It returns the held gate; we submit WRITE_FIXED
                    // and forward the gate as keepalive so it outlives the
                    // kernel I/O (and `after_write`'s commit). Promote runs
                    // BEFORE the kernel data write to satisfy `write_order`'s
                    // phase order `Promote* → PwriteData → WalAppend →
                    // TransitionDirty`; running it after WRITE_FIXED would
                    // re-copy stale flushing-file data over the new bytes.
                    match handler.zc_prepare_write(offset, u64::from(length), fua).await {
                        Ok(hold) => {
                            let fd = hold.gate().as_raw_fd_for_ublk_zc();
                            let action = ZcAction::Chunks(vec![ZcChunk {
                                op: ZcChunkOp::WriteFixed {
                                    fd,
                                    dst_offset: offset,
                                },
                                buf_offset: 0,
                                length,
                            }]);
                            guard.commit(action, Some(Box::new(hold)));
                        }
                        Err(e) => {
                            tracing::warn!(?e, offset, length, "ZC prepare_write failed");
                            guard.commit(ZcAction::Complete(-libc::EIO), None);
                        }
                    }
                });
                ZcDispatch::Deferred
            }
            sys::UBLK_IO_OP_READ => {
                // Inline fast path mirroring the WRITE case: if the gate
                // is uncontended AND every block in the range is DIRTY
                // (no cold-fetch needed), the entire dispatch is
                // synchronous — skip `runtime.spawn` and the mpsc/eventfd
                // round-trip. Closes the read-tail regression introduced
                // by the WRITE fast path (reads competing with inline
                // writes on the loop thread saw their p99 widen).
                if let Some(gate) = self.handler.try_zc_inflight_enter() {
                    if let Some(action) =
                        try_zc_read_hot_path(&self.handler, &*gate, offset, length)
                    {
                        return ZcDispatch::Inline {
                            action,
                            keepalive: Some(Box::new(gate)),
                        };
                    }
                    drop(gate);
                }

                // Slow path: cold read or contended gate.
                let handler = Arc::clone(&self.handler);
                let handle = handle.clone();
                let dev_zero_fd = self.dev_zero_fd;
                let scratch_fd = self.scratch_fd;
                let scratch_slot_offset = u64::from(tag) * self.scratch_slot_bytes;
                let scratch_used = Arc::clone(&self.scratch_used);
                self.runtime.spawn(async move {
                    let mut guard = SubmitGuard::new(tag, handle);
                    // Try the hot path FIRST, under the rotation gate.
                    // If every block in the range is DIRTY (and no flush
                    // rotation is in progress), we can submit LocalSsd
                    // chunks directly without touching the async cold
                    // path. The gate keeps the read plan's `file_offset`
                    // pointers consistent with the data file the kernel
                    // will read from at WRITE_FIXED submission time.
                    //
                    // Cold path (mismatched state, cross-block boundary,
                    // S3-resident data) doesn't hold the gate across
                    // the async fetch — rotation can proceed during S3
                    // I/O. We re-acquire the gate for the brief data-
                    // plane window (pwrite + READ_FIXED).
                    {
                        let gate = handler.zc_inflight_enter();
                        if let Some(action) = try_zc_read_hot_path(&handler, &*gate, offset, length)
                        {
                            guard.commit(action, Some(Box::new(gate)));
                            return;
                        }
                        // Drop gate before async cold path.
                    }

                    match handler.resolve_read(offset, length).await {
                        Ok(plan) => {
                            // Re-acquire gate for the data plane.
                            let gate = handler.zc_inflight_enter();
                            let action = build_read_chunks_in_file(
                                &plan,
                                dev_zero_fd,
                                scratch_fd,
                                scratch_slot_offset,
                                &scratch_used[usize::from(tag)],
                            );
                            guard.commit(action, Some(Box::new(gate)));
                        }
                        Err(e) => {
                            tracing::warn!(?e, offset, length, "ZC resolve_read failed");
                            guard.commit(ZcAction::Complete(-libc::EIO), None);
                        }
                    }
                });
                ZcDispatch::Deferred
            }
            _ => ZcDispatch::Inline {
                action: ZcAction::Complete(-libc::EIO),
                keepalive: None,
            },
        }
    }

    fn after_read(
        &self,
        _op: u8,
        _op_flags: u32,
        _offset: u64,
        _length: u32,
        tag: u16,
        result: i32,
        _keepalive: Option<&(dyn std::any::Any + Send)>,
    ) -> i32 {
        // Every chunk has completed, so the bio no longer needs the slot.
        // One atomic swap on the hot path; the syscall only after a cold read.
        let used = self.scratch_used[usize::from(tag)].swap(0, std::sync::atomic::Ordering::AcqRel);
        if used > 0 {
            let off = u64::from(tag) * self.scratch_slot_bytes;
            // SAFETY: scratch_fd is the memfd this target owns; PUNCH_HOLE with
            // KEEP_SIZE frees the pages and leaves the file size alone.
            let rc = unsafe {
                libc::fallocate(
                    self.scratch_fd,
                    libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                    off as libc::off_t,
                    self.scratch_slot_bytes as libc::off_t,
                )
            };
            if rc < 0 {
                tracing::warn!(
                    error = %std::io::Error::last_os_error(),
                    tag,
                    "ZC scratch slot release failed; its pages stay resident"
                );
            }
        }
        result
    }

    #[allow(clippy::cast_possible_wrap)]
    fn after_write(
        &self,
        _op: u8,
        op_flags: u32,
        offset: u64,
        length: u32,
        _tag: u16,
        result: i32,
        keepalive: Option<&(dyn std::any::Any + Send)>,
    ) -> ublk_core::zc::ZcAck {
        use ublk_core::zc::ZcAck;
        // The keepalive is the write's `ZcWriteHold` (gate + claims). It drops at `finalize` after this returns, on
        // every outcome; `settle` tells its claims whether the write committed (`claim_kernel::zc_write_fate`), so a
        // failed write gives its CLEAN blocks back.
        let hold: Option<&crate::block::handler::ZcWriteHold> =
            keepalive.and_then(|k| k.downcast_ref::<crate::block::handler::ZcWriteHold>());
        let ack = if result < 0 {
            ZcAck::Done(result)
        } else if let Some((hold, landed)) = hold.and_then(|h| h.landed().map(|l| (h, l))) {
            match self
                .handler
                .commit_after_zc_write_with(
                    hold.gate(),
                    landed,
                    offset,
                    u64::from(length),
                    glidefs_kernels::durability::decode_io(self.transport, op_flags).fua,
                )
            {
                // The write owes a sync (FUA): the worker acknowledges it after one sync for its whole batch (`sync_owed`).
                Ok(true) => ZcAck::SyncThen(length as i32),
                Ok(false) => ZcAck::Done(length as i32),
                Err(e) => {
                    tracing::warn!(?e, offset, length, "ZC commit_after_zc_write failed");
                    ZcAck::Done(-libc::EIO)
                }
            }
        } else {
            tracing::error!(offset, length, "ZC after_write: missing write hold (rotation gate and claims)");
            ZcAck::Done(-libc::EIO)
        };
        if let Some(hold) = hold {
            let result = match ack {
                ZcAck::Done(r) | ZcAck::SyncThen(r) => r,
            };
            // Before the claims drop: what a failed write landed must not stay in a block that is given back.
            if result < 0 {
                self.handler.discard_failed_write(hold.gate(), offset, u64::from(length));
            }
            hold.claims().settle(result);
        }
        ack
    }

    /// One `flush` for every FUA write of the batch (`WriteCache::flush` also shares it with any flush running meanwhile), off the worker
    /// thread: `flush` takes the rotation gate, which a queued rotation holds until the in-flight writes' guards drop, and those drop on
    /// the worker (the same deadlock `UBLK_IO_OP_FLUSH` avoids).
    fn sync_owed(&self, done: Box<dyn FnOnce(bool) + Send>) {
        let handler = Arc::clone(&self.handler);
        self.runtime.spawn(async move {
            let ok = tokio::task::spawn_blocking(move || handler.flush()).await.is_ok_and(|r| r.is_ok());
            done(ok);
        });
    }
}

/// Drop-guard around `ZcQueueHandle::submit` for ZC dispatch tasks. If a
/// spawned task panics or is cancelled before calling `commit`, the guard's
/// `Drop` posts `-EIO` so the kernel I/O doesn't hang forever. The kernel
/// `STOP_DEV` path would eventually clean it up, but that requires device
/// teardown — fatal for a single misbehaving I/O.
struct SubmitGuard {
    tag: u16,
    handle: Option<ublk_core::zc::ZcQueueHandle>,
}

impl SubmitGuard {
    fn new(tag: u16, handle: ublk_core::zc::ZcQueueHandle) -> Self {
        Self {
            tag,
            handle: Some(handle),
        }
    }

    fn commit(
        &mut self,
        action: ublk_core::zc::ZcAction,
        keepalive: Option<ublk_core::zc::Keepalive>,
    ) {
        if let Some(handle) = self.handle.take() {
            handle.submit(self.tag, action, keepalive);
        }
    }
}

impl Drop for SubmitGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            tracing::error!(
                tag = self.tag,
                "ZC dispatch task dropped without commit — sending -EIO"
            );
            handle.submit(
                self.tag,
                ublk_core::zc::ZcAction::Complete(-libc::EIO),
                None,
            );
        }
    }
}

/// Under-gate hot-path check for ZC reads.
///
/// Returns `Some(action)` if EVERY block in `[offset, offset+length)` is
/// currently DIRTY (and no flush rotation is in progress) — the read can
/// be served as direct `READ_FIXED` from the held gate's data file
/// without touching the async cold path. Returns `None` if any block
/// requires S3 fetch or backfill — caller drops the gate and falls
/// through to the async resolution.
///
/// Critical correctness property: the all-DIRTY check is done WHILE
/// HOLDING the gate. Rotation can't transition any DIRTY block to
/// SYNCING during the check, so by the time we emit LocalSsd entries
/// the data is guaranteed to be in the active file the gate's fd
/// points to. Without the gate, rotation between check and submit
/// could redirect the data to the flushing file — caught by the soak
/// test as a read-back-zero corruption.
fn try_zc_read_hot_path(
    handler: &BlockHandler,
    df: &crate::block::write_cache::SyncFile,
    offset: u64,
    length: u32,
) -> Option<ublk_core::zc::ZcAction> {
    use std::os::unix::io::AsRawFd;
    use ublk_core::zc::{ZcAction, ZcChunk, ZcChunkOp};

    let block_size = handler.block_size() as u64;
    if length == 0 || block_size == 0 {
        return None;
    }
    let start_block = offset / block_size;
    let end_block = (offset + u64::from(length) - 1) / block_size;

    if !handler.zc_all_dirty_under_gate(start_block, end_block) {
        return None;
    }

    let fd = df.as_raw_fd();
    #[allow(clippy::cast_possible_truncation)]
    let num_chunks = (end_block - start_block + 1) as usize;
    let mut chunks: Vec<ZcChunk> = Vec::with_capacity(num_chunks);
    let mut buf_offset: u32 = 0;
    for i in 0..num_chunks {
        let block_idx = start_block + i as u64;
        let chunk_start_byte = block_idx * block_size;
        let slice_start = if block_idx == start_block {
            #[allow(clippy::cast_possible_truncation)]
            {
                (offset - chunk_start_byte) as u32
            }
        } else {
            0
        };
        let slice_end = if block_idx == end_block {
            let end_byte = offset + u64::from(length);
            #[allow(clippy::cast_possible_truncation)]
            let relative_end = (end_byte - chunk_start_byte) as u32;
            relative_end.min(block_size as u32)
        } else {
            block_size as u32
        };
        let slice_len = slice_end - slice_start;
        chunks.push(ZcChunk {
            op: ZcChunkOp::ReadFixed {
                fd,
                src_offset: chunk_start_byte + u64::from(slice_start),
            },
            buf_offset,
            length: slice_len,
        });
        buf_offset = buf_offset.saturating_add(slice_len);
    }
    Some(ZcAction::Chunks(chunks))
}

/// Translate a `ReadPlan` into one or more `READ_FIXED` chunks.
///
/// - `ChunkSource::InMemory(data)`: pwrite the slice into this tag's
///   scratch slot (memfd, per-tag isolated), then `READ_FIXED` from
///   `scratch_fd` at `slot_offset + within_slot_offset`. Critically,
///   the scratch is NOT the device-offset cache file — that means a
///   concurrent ZC write's `WRITE_FIXED` to the same block offset can't
///   collide with our cold-read pwrite. See
///   `zc_glidefs_concurrent_rw_race_on_evicted_block` for the failure
///   mode the prior cache-file-pwrite version produced.
/// - `ChunkSource::Zero`: `READ_FIXED` from `/dev/zero` into the bio.
fn build_read_chunks_in_file(
    plan: &crate::block::write_cache::ReadPlan,
    dev_zero_fd: std::os::fd::RawFd,
    scratch_fd: std::os::fd::RawFd,
    scratch_slot_offset: u64,
    scratch_used_bytes: &std::sync::atomic::AtomicU32,
) -> ublk_core::zc::ZcAction {
    use crate::block::write_cache::ChunkSource;
    use ublk_core::zc::{ZcAction, ZcChunk, ZcChunkOp};

    if plan.entries.is_empty() {
        return ZcAction::Complete(0);
    }

    let mut chunks: Vec<ZcChunk> = Vec::with_capacity(plan.entries.len());
    let mut buf_offset: u32 = 0;
    let mut scratch_used: u64 = 0;
    for entry in plan.entries.iter() {
        #[allow(clippy::cast_possible_truncation)]
        let slice_len = entry.slice_len as u32;
        let chunk_op = match &entry.source {
            ChunkSource::InMemory(data) => {
                // Land just the needed slice into this tag's scratch slot.
                let slice = &data[entry.slice_start..entry.slice_start + entry.slice_len];
                let scratch_off = scratch_slot_offset + scratch_used;
                // SAFETY: scratch_fd is a memfd we own; the buffer is
                // a valid `&[u8]`. pwrite never reads from the buffer
                // after returning. Failure returns negative; we propagate.
                let written = unsafe {
                    libc::pwrite(
                        scratch_fd,
                        slice.as_ptr() as *const libc::c_void,
                        slice.len(),
                        scratch_off as libc::off_t,
                    )
                };
                if written < 0 || written as usize != slice.len() {
                    tracing::warn!(
                        scratch_off,
                        len = slice.len(),
                        written,
                        "ZC cold-read scratch pwrite failed"
                    );
                    return ZcAction::Complete(-libc::EIO);
                }
                let op = ZcChunkOp::ReadFixed {
                    fd: scratch_fd,
                    src_offset: scratch_off,
                };
                scratch_used += entry.slice_len as u64;
                // Published after every pwrite, so an error return below still
                // leaves `after_read` knowing what to release.
                #[allow(clippy::cast_possible_truncation)]
                scratch_used_bytes.store(scratch_used as u32, std::sync::atomic::Ordering::Release);
                op
            }
            ChunkSource::Zero => ZcChunkOp::ReadFixed {
                fd: dev_zero_fd,
                src_offset: 0,
            },
        };
        chunks.push(ZcChunk {
            op: chunk_op,
            buf_offset,
            length: slice_len,
        });
        buf_offset = buf_offset.saturating_add(slice_len);
    }
    ZcAction::Chunks(chunks)
}

/// Dedicated multi-thread tokio runtime for the ZC dispatch hot path.
///
/// Reason it exists: the ZC worker thread calls `runtime.spawn(...)` for each
/// FETCH it dispatches (async `pre_write` / `resolve_read` then a back-
/// channel submit). Those tasks must make progress *concurrently* with
/// whoever owns the parent runtime — e.g. a test using `Command::output()`
/// synchronously on a `current_thread` runtime would block its only thread,
/// starving any spawned ZC dispatch task and hanging the device. Production
/// already uses `#[tokio::main]` (multi-thread), but tests routinely don't.
/// Owning our own runtime is the architectural fix.
///
/// Shared across all ZC queues / devices in the process. Sized to
/// `available_parallelism` so it scales with the host. Lazy init; lives for
/// the rest of the process — never explicitly dropped (no clean point).
fn zc_dispatch_runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(build_zc_dispatch_runtime)
}

/// Built on whichever thread places the first queue, so its threads must not keep that thread's CPU pin. The first queue is
/// placed by `place_zero_copy` on a worker pinned to one CPU (`worker_pool::worker_thread_main`), and a thread inherits its
/// creator's affinity: without the reset every dispatch thread shares that one CPU, one core serves every device's reads (a
/// single CPU at ~100% from ~75 creates/s while 95 others idled: the wall150 profile). The mask to restore is the process's
/// own: the main thread's, which no worker's pin changes.
fn build_zc_dispatch_runtime() -> tokio::runtime::Runtime {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .max(4);
    let mask = process_cpu_mask();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cpus)
        .thread_name("glidefs-zc-dispatch")
        .on_thread_start(move || {
            if let Some(m) = &mask {
                set_thread_cpu_mask(m);
            }
        })
        .enable_all()
        .build()
        .expect("failed to build ZC dispatch runtime")
}

/// The CPUs the process may run on: the main thread's affinity (`tid == pid`), which no worker's pin changes.
fn process_cpu_mask() -> Option<libc::cpu_set_t> {
    // SAFETY: `cpu_set_t` is plain data (zero is a valid empty set); `getpid` names this process's main thread; the
    // size matches the libc type.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        let ret = libc::sched_getaffinity(libc::getpid(), std::mem::size_of::<libc::cpu_set_t>(), &mut set);
        if ret != 0 {
            tracing::warn!(error = %std::io::Error::last_os_error(), "ZC dispatch runtime: the process CPU mask is unreadable; its threads keep their creator's");
            return None;
        }
        Some(set)
    }
}

/// Give the calling thread `mask`. Best-effort: a refusal leaves the inherited mask (slower, never wrong).
fn set_thread_cpu_mask(mask: &libc::cpu_set_t) {
    // SAFETY: `mask` is a valid `cpu_set_t`; pid 0 is the calling thread.
    let ret = unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), mask) };
    if ret != 0 {
        tracing::warn!(error = %std::io::Error::last_os_error(), "ZC dispatch thread could not reset its CPU mask; it keeps its creator's");
    }
}

/// Where a ZC queue's ring lives: the shared ZC worker pool and the worker
/// index the queue's `(export, qid)` hash selected (placement starts there).
pub(super) struct ZcRoute {
    pub(super) pool: Arc<super::zc_pool::ZcPool>,
    pub(super) preferred: usize,
}

/// `/dev/zero`, opened once for the process. Source fd for `READ_FIXED` on
/// zero-block chunks — kernel reads zeros straight into the bio, no
/// userspace memset, no per-tag scratch. The fd is never closed.
fn dev_zero_fd() -> std::io::Result<std::os::fd::RawFd> {
    use std::os::fd::AsRawFd;
    static ZERO: std::sync::OnceLock<std::fs::File> = std::sync::OnceLock::new();
    if let Some(f) = ZERO.get() {
        return Ok(f.as_raw_fd());
    }
    let f = std::fs::File::open("/dev/zero")?;
    Ok(ZERO.get_or_init(|| f).as_raw_fd())
}

/// Whether the queue's device uses the kernel zero-copy transport.
/// The queue's transport, from the device's flags (`durability::transport_of`).
pub(super) fn queue_transport(q: &UblkQueue) -> glidefs_kernels::durability::Transport {
    let user_copy = (q.dev.dev_info.flags & u64::from(ublk_core::sys::UBLK_F_USER_COPY)) != 0;
    glidefs_kernels::durability::transport_of(is_zero_copy(q), user_copy)
}

pub(super) fn is_zero_copy(q: &UblkQueue) -> bool {
    let dev_flags = q.dev.dev_info.flags;
    (dev_flags & u64::from(ublk_core::sys::UBLK_F_AUTO_BUF_REG)) != 0
        && (dev_flags & u64::from(ublk_core::sys::UBLK_F_SUPPORT_ZERO_COPY)) != 0
}

/// Place a queue on a shared ZC worker. Called from the worker's
/// `AddQueue` handler, so a full ZC pool (or any other placement failure)
/// refuses the queue and fails the device add with an error. Placing it later,
/// inside the queue's task, left the device waiting in `START_DEV` for FETCHes
/// that never came while the control plane retried.
///
/// Drive the returned ticket with [`run_zero_copy`].
///
/// **Why a worker pool, not a thread per queue**: the kernel requires
/// `IORING_SETUP_SINGLE_ISSUER` on a ZC ring — only one thread may push
/// SQEs — and a ring costs its SQ/CQ memory, a registered-buffer table and
/// io-wq workers on top of the thread. One of each per queue meant 4 threads,
/// 4 rings and up to ~4 io-wq workers per device: ~10,000 threads and
/// ~5.5 MB per VM at ~1,400 devices. A worker multiplexes every queue placed
/// on it (`ublk_core::zc`), so all of that is bounded by the worker count.
/// The dedicated ZC dispatch runtime (see [`zc_dispatch_runtime`]) still owns
/// the async handler work.
pub(super) fn place_zero_copy(
    q: &UblkQueue,
    handler: Arc<BlockHandler>,
    zc: &ZcRoute,
) -> Result<ZcTicket, UblkError> {
    use std::os::fd::RawFd;
    let cdev_fd: RawFd = q.dev.tgt.fds[0];
    let qid = q.get_qid();
    let queue_depth = q.dev.dev_info.queue_depth;
    let dev_id = q.dev.dev_info.dev_id;
    let runtime = zc_dispatch_runtime().handle().clone();

    let dev_zero_fd = dev_zero_fd().map_err(UblkError::IOError)?;

    // Per-queue scratch memfd, sized to queue_depth × max_io_buf_bytes.
    // Each tag T owns slot at byte offset T * max_io_buf_bytes. Used as
    // the bounce target for cold-path reads (InMemory chunks) so the
    // pwrite can't collide with concurrent device-offset writes. See
    // `GlidefsZcTarget::scratch_fd` doc-comment for the failure mode
    // this prevents.
    let max_io_buf_bytes = q.dev.dev_info.max_io_buf_bytes;
    let scratch_slot_bytes = u64::from(max_io_buf_bytes);
    let scratch_total = scratch_slot_bytes
        .checked_mul(u64::from(queue_depth))
        .ok_or(UblkError::OtherError(-libc::EINVAL))?;
    let scratch_name = std::ffi::CString::new(format!("glidefs-zc-scratch-{}-{}", dev_id, qid))
        .map_err(|_| UblkError::OtherError(-libc::EINVAL))?;
    // SAFETY: memfd_create(2) reads the live NUL-terminated `scratch_name` and takes integer flags; a negative result is
    // checked on the next line before the fd is used.
    let scratch_fd =
        unsafe { libc::syscall(libc::SYS_memfd_create, scratch_name.as_ptr(), 0u32) as RawFd };
    if scratch_fd < 0 {
        return Err(UblkError::IOError(std::io::Error::last_os_error()));
    }
    // SAFETY: `scratch_fd` is the memfd just created and still owned here; ftruncate takes integers only.
    if unsafe { libc::ftruncate(scratch_fd, scratch_total as i64) } < 0 {
        let err = std::io::Error::last_os_error();
        // SAFETY: the same fd, owned here and not yet handed to the target, so this is its only close.
        unsafe { libc::close(scratch_fd) };
        return Err(UblkError::IOError(err));
    }

    // The target owns `scratch_fd` from here: its Drop closes it, whether
    // the queue is never placed (below) or ends.
    let target: Arc<dyn ublk_core::zc::ZcTarget> = Arc::new(GlidefsZcTarget {
        handler,
        transport: queue_transport(q),
        runtime,
        dev_zero_fd,
        scratch_fd,
        scratch_slot_bytes,
        scratch_used: (0..queue_depth)
            .map(|_| std::sync::atomic::AtomicU32::new(0))
            .collect(),
    });

    zc.pool
        .add_queue(zc.preferred, cdev_fd, qid, queue_depth, target)
}

/// Await a placed ZC queue until it ends. `ready` is the queue's `AddQueue`
/// reply: it fires once the ZC worker has armed the queue's FETCHes (or with
/// why it could not), so the device only starts once every queue is armed.
pub(super) async fn run_zero_copy(
    ticket: ZcTicket,
    dev_id: u32,
    qid: u16,
    ready: tokio::sync::oneshot::Sender<Result<(), String>>,
    handler: &BlockHandler,
) -> Result<(), UblkError> {
    // Drop guard: if this future is cancelled (worker pool shutdown during
    // handoff cutover, panic during normal shutdown, etc.) tell the ZC
    // worker to stop serving the queue. The kernel LIVE -> QUIESCED
    // transition (UBLK_F_USER_RECOVERY contract) needs the ring itself
    // closed, which `WorkerPool::shutdown` does right after the workers
    // exit (`ZcPool::shutdown`) — caught by `handoff_durability_crh_per_pr`
    // + `fs_crash_recovery::test_fs_crash_fsync_honored_ublk`.
    struct RemoveOnDrop {
        worker: ublk_core::zc::ZcWorkerHandle,
        key: u64,
    }
    impl Drop for RemoveOnDrop {
        fn drop(&mut self) {
            // Idempotent: a queue that already ended ignores a stale key.
            self.worker.remove_queue(self.key);
        }
    }
    let _guard = RemoveOnDrop {
        worker: ticket.worker.clone(),
        key: ticket.key,
    };

    match ticket.ready.await {
        Ok(Ok(())) => {
            let _ = ready.send(Ok(()));
        }
        Ok(Err(e)) => {
            tracing::error!(dev_id, qid, worker = ticket.worker_idx, error = %e, "ZC queue add failed");
            let _ = ready.send(Err(format!("ZC queue add failed: {e}")));
            return Err(UblkError::OtherError(-libc::EIO));
        }
        Err(_) => {
            let _ = ready.send(Err("ZC worker exited before arming the queue".to_string()));
            return Err(UblkError::OtherError(-libc::EIO));
        }
    }

    // Kernel `STOP_DEV` aborts in-flight FETCHes → the worker observes the
    // ABORT CQEs, releases the queue's slot and fires `done`.
    // A worker that stopped for any cause but a requested shutdown (a ring error or a panic) reports a
    // negative result: its in-flight tags were never committed, so the export is degraded (every
    // operation returns EIO) rather than left hanging with a clean-looking end.
    match ticket.done.await {
        Ok(0) => Ok(()),
        Ok(r) => {
            tracing::error!(dev_id, qid, worker = ticket.worker_idx, result = r, "ZC worker failed; its queue is lost");
            handler.mark_degraded("ublk ZC worker failed");
            Err(UblkError::OtherError(r))
        }
        Err(_) => {
            tracing::error!(dev_id, qid, worker = ticket.worker_idx, "ZC worker dropped its queue without a result");
            handler.mark_degraded("ublk ZC worker dropped its queue");
            Err(UblkError::OtherError(-libc::EIO))
        }
    }
}

/// A `pread`/`pwrite` return as the completion kernel takes it: the byte count, or `-errno` for a failure.
fn syscall_ret(ret: isize) -> i64 {
    if ret < 0 {
        -i64::from(std::io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO))
    } else {
        ret as i64
    }
}

/// `UBLK_F_USER_COPY` variant of `io_task`.
///
/// The kernel does NOT auto-copy WRITE data into a userspace buffer; instead
/// each tag's data lives at a kernel-managed cmd buffer position addressable
/// via pread/pwrite on /dev/ublkcN. This means no per-tag buffer is held; we
/// allocate fresh per-I/O — which makes total RSS bounded by *concurrent
/// inflight*, not by *armed tag count*. The per-worker pool design that the
/// bounce protocol made infeasible becomes feasible here.
///
/// Trade-off: one pread or pwrite syscall per I/O (kernel-side copy still
/// happens, just at our request). Validated empirically against fio_verify.
async fn io_task_user_copy(
    q: &UblkQueue,
    tag: u16,
    handler: &BlockHandler,
) -> Result<(), UblkError> {
    let cdev_fd = q.dev.tgt.fds[0];
    let qid = q.get_qid();

    // Initial fetch — no buffer attached, empty slice.
    q.submit_io_prep_cmd(tag, BufDesc::Slice(&[]), 0, None)
        .await?;

    let transport = queue_transport(q);
    loop {
        let iod = q.get_iod(tag);
        // One decoder for the operation and the FUA bit on every transport (`durability::decode_io`).
        let io = glidefs_kernels::durability::decode_io(transport, iod.op_flags);
        let (op, fua) = (u32::from(io.op), io.fua);
        let offset = iod.start_sector << 9;
        let byte_len = u64::from(iod.nr_sectors) * 512;
        debug_assert!(
            byte_len <= u64::from(u32::MAX),
            "nr_sectors {nr_sectors} exceeds u32 byte range",
            nr_sectors = iod.nr_sectors,
        );
        let length = byte_len as u32;

        // FLUSH / DISCARD / WRITE_ZEROES carry no userspace data — skip the
        // buffer dance entirely.
        let result = match op {
            sys::UBLK_IO_OP_FLUSH | sys::UBLK_IO_OP_DISCARD | sys::UBLK_IO_OP_WRITE_ZEROES => {
                Box::pin(dispatch_cold(op, offset, length, fua, handler)).await
            }
            sys::UBLK_IO_OP_READ | sys::UBLK_IO_OP_WRITE => {
                // Acquire a bounce buffer for this I/O. Normal path: a slot
                // from this worker's pool, parking on backpressure if all
                // slots are momentarily in flight — pool size is a *true*
                // ceiling on bounce RSS, and `backpressure_waits` exposes
                // undersizing. Degraded path: if the pool couldn't be mmap'd
                // (host OOM at worker init), this hands back a heap buffer so
                // the daemon keeps serving instead of aborting; the worker
                // upgrades back to the pool once memory recovers.
                //
                // `None` means either an invalid oversized request or the
                // doubly-degraded case: no pool *and* the heap fallback couldn't
                // be committed (host critically OOM). Fail just this one I/O
                // with EIO — the daemon stays up serving every other tag and VM.
                let Some(mut iobuf) = super::buffer_pool::acquire_io_buf(length as usize).await
                else {
                    tracing::error!(
                        qid,
                        tag,
                        length,
                        max_len = super::buffer_pool::SLOT_SIZE,
                        "bounce buffer unavailable or length invalid — failing this I/O with EIO",
                    );
                    q.submit_io_commit_cmd(tag, BufDesc::Slice(&[]), -libc::EIO)
                        .await?;
                    continue;
                };
                let Some(buf) = iobuf.as_mut_slice(length as usize) else {
                    tracing::error!(
                        qid,
                        tag,
                        length,
                        max_len = super::buffer_pool::SLOT_SIZE,
                        "bounce buffer length exceeds slot size — failing this I/O with EIO",
                    );
                    q.submit_io_commit_cmd(tag, BufDesc::Slice(&[]), -libc::EIO)
                        .await?;
                    continue;
                };

                if op == sys::UBLK_IO_OP_WRITE {
                    // Copy WRITE data out of the kernel cmd buffer into ours.
                    // Blocking libc::pread is deliberate here: empirically
                    // faster than io_uring async submit for ~1 µs cdev ops
                    // — the SQE/CQE/waker overhead outweighs the syscall
                    // cost, and the kernel never stalls on cdev reads in
                    // practice. Measured 28 % throughput drop when we used
                    // io_uring instead.
                    let pos = ublk_core::io::UblkIOCtx::ublk_user_copy_pos(qid, tag, 0);
                    // SAFETY: `buf` is a live `&mut [u8]` of exactly `length` bytes (`as_mut_slice(length)` above, which fails
                    // the IO instead when the slot is smaller), so pread writes only inside it. `cdev_fd` is the char device
                    // owned by the queue's `Arc<UblkDev>`, open while this task runs. `pos` addresses this (qid, tag)'s USER_COPY window.
                    let ret = unsafe {
                        libc::pread(
                            cdev_fd,
                            buf.as_mut_ptr() as *mut libc::c_void,
                            length as usize,
                            pos as libc::off_t,
                        )
                    };
                    let copied = glidefs_kernels::completion_kernel::copy_result(length, syscall_ret(ret));
                    if copied < 0 {
                        tracing::error!(
                            qid,
                            tag,
                            length,
                            ret,
                            result = copied,
                            "USER_COPY pread WRITE-data failed or came up short"
                        );
                        copied
                    } else {
                        handle_io(op, offset, length, fua, buf, handler).await
                    }
                } else {
                    let res = handle_io(op, offset, length, fua, buf, handler).await;
                    if op == sys::UBLK_IO_OP_READ && res > 0 {
                        let pos = ublk_core::io::UblkIOCtx::ublk_user_copy_pos(qid, tag, 0);
                        // SAFETY: `buf` holds at least `res` initialised bytes: `res > 0` here and it is the byte count
                        // `handle_io` reported for this READ of `length` bytes, so `res <= length`, and `buf` is
                        // `as_mut_slice(length)` (the match arm above; an oversized `length` never reaches this point, it
                        // fails the IO with EIO). pwrite only reads them. `cdev_fd` as for the
                        // WRITE-path pread.
                        let ret = unsafe {
                            libc::pwrite(
                                cdev_fd,
                                buf.as_ptr() as *const libc::c_void,
                                res as usize,
                                pos as libc::off_t,
                            )
                        };
                        let copied = glidefs_kernels::completion_kernel::copy_result(res as u32, syscall_ret(ret));
                        if copied < 0 {
                            tracing::error!(
                                qid,
                                tag,
                                res,
                                ret,
                                result = copied,
                                "USER_COPY pwrite READ-data failed or came up short"
                            );
                        }
                        copied
                    } else {
                        res
                    }
                }
                // `iobuf` drops here: a pool slot releases back to the pool
                // before the commit-and-fetch await — keeping buffers free
                // for another tag that wakes first and triggers the FIFO
                // waker for the oldest backpressure-parked future — while a
                // heap fallback buffer is simply freed.
            }
            _ => -libc::EINVAL,
        };

        q.submit_io_commit_cmd(tag, BufDesc::Slice(&[]), result)
            .await?;
    }
}

/// Run a mutating ublk handler call with panic isolation: a panic answers `-EIO` and leaves the queue running. The export is marked
/// degraded by the handler entry the panic unwound through (`BlockHandler::entered`), as on every transport.
///
/// `name` is the static op label used in logs (e.g. "ublk-write").
async fn run_mutating<F, Fut>(name: &'static str, op: F) -> i32
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<(), crate::block::error::CommandError>>,
{
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;
    match AssertUnwindSafe(op()).catch_unwind().await {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => -e.to_linux_errno(),
        Err(payload) => {
            task::record_panic();
            tracing::error!(
                task = name,
                "ublk mutating handler panicked: {}",
                task::panic_message(payload.as_ref()),
            );
            -libc::EIO
        }
    }
}

/// Synchronous variant for `BlockHandler::flush`. Same contract; uses
/// `std::panic::catch_unwind` instead of the async `.catch_unwind()`.
fn run_mutating_sync<F>(name: &'static str, op: F) -> i32
where
    F: FnOnce() -> Result<(), crate::block::error::CommandError>,
{
    use std::panic::AssertUnwindSafe;
    match std::panic::catch_unwind(AssertUnwindSafe(op)) {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => -e.to_linux_errno(),
        Err(payload) => {
            task::record_panic();
            tracing::error!(
                task = name,
                "ublk mutating handler panicked: {}",
                task::panic_message(payload.as_ref()),
            );
            -libc::EIO
        }
    }
}

/// Handle cold I/O ops (FLUSH, DISCARD, WRITE_ZEROES).
///
/// Called via `Box::pin` from the I/O loop so these large async state machines
/// (trim/write_zeroes chain into backfill → S3) don't inflate the hot future.
async fn dispatch_cold(
    op: u32,
    offset: u64,
    length: u32,
    fua: bool,
    handler: &BlockHandler,
) -> i32 {
    match op {
        sys::UBLK_IO_OP_FLUSH => run_mutating_sync("ublk-flush", || handler.flush()),
        sys::UBLK_IO_OP_DISCARD => {
            run_mutating("ublk-trim", || handler.trim(offset, length, fua)).await
        }
        sys::UBLK_IO_OP_WRITE_ZEROES => {
            run_mutating("ublk-write-zeroes", || {
                handler.write_zeroes(offset, length, fua)
            })
            .await
        }
        _ => -libc::EINVAL,
    }
}

/// Dispatch a single I/O op to the BlockHandler (non-zero-copy path).
///
/// `buf` must be pre-sliced to `length` bytes. For WRITE ops, it contains the
/// data to write (kernel filled it). For READ ops, it will be filled with read
/// data. For FLUSH/DISCARD/WRITE_ZEROES, `buf` is unused (pass `&mut []`).
///
/// Returns bytes transferred (positive) on success, negative errno on error.
async fn handle_io(
    op: u32,
    offset: u64,
    length: u32,
    fua: bool,
    buf: &mut [u8],
    handler: &BlockHandler,
) -> i32 {
    match op {
        sys::UBLK_IO_OP_READ => {
            debug_assert!(buf.len() >= length as usize, "read buf too small");
            match handler.read_into(offset, length, buf).await {
                Ok(n) => i32::try_from(n).unwrap_or(-libc::EIO),
                Err(e) => -e.to_linux_errno(),
            }
        }
        sys::UBLK_IO_OP_WRITE => {
            debug_assert_eq!(buf.len(), length as usize, "write buf/length mismatch");
            // Run through the panic-isolating wrapper so a write_cache
            // panic marks the export degraded instead of poisoning peer
            // queues (as NBD closes its connection).
            let result =
                run_mutating("ublk-write", || handler.write(offset, buf, fua)).await;
            if result == 0 {
                i32::try_from(length).unwrap_or(-libc::EIO)
            } else {
                result
            }
        }
        _ => Box::pin(dispatch_cold(op, offset, length, fua, handler)).await,
    }
}

/// Dispatch an I/O command from the io_uring queue to the BlockHandler.
///
/// The tokio runtime context is entered once per queue thread in
/// `queue_io_loop`, so handler methods can use `tokio::spawn` and
/// `tokio::sync::Notify` without per-call setup.
async fn dispatch_io(
    op: u32,
    offset: u64,
    length: u32,
    fua: bool,
    buffer: &mut IoBuf<u8>,
    handler: &BlockHandler,
) -> i32 {
    // Handle metadata-only ops (FLUSH, DISCARD, WRITE_ZEROES) before slicing the
    // buffer — these don't need data and their length may exceed the buffer size
    // (e.g. max_discard_sectors = 16MB vs 512KB IO_BUF_BYTES).
    match op {
        sys::UBLK_IO_OP_FLUSH | sys::UBLK_IO_OP_DISCARD | sys::UBLK_IO_OP_WRITE_ZEROES => {
            return Box::pin(dispatch_cold(op, offset, length, fua, handler)).await;
        }
        _ => {}
    }
    let buf = &mut buffer.as_mut_slice()[..length as usize];
    handle_io(op, offset, length, fua, buf, handler).await
}

/// The zero-copy target without a kernel, for `sim/`. `dispatch` takes a queue only a ublk worker can make (`ublk_core::zc::ZcQueueHandle` has no
/// other constructor), so the simulator walks its arms itself and calls what is under them, and the other target methods, through here.
#[cfg(feature = "test-utils")]
pub mod kernelless {
    use super::{BlockHandler, GlidefsZcTarget, build_read_chunks_in_file, dev_zero_fd, try_zc_read_hot_path};
    use std::os::fd::{IntoRawFd, OwnedFd};
    use std::sync::Arc;

    pub use glidefs_kernels::completion_kernel;
    pub use glidefs_kernels::durability::{UBLK_IO_F_FUA, owed_ack};
    pub use ublk_core::sys::{UBLK_IO_OP_READ, UBLK_IO_OP_WRITE};
    pub use ublk_core::zc::{ZcAck, ZcAction, ZcChunkOp, ZcTarget};

    /// The most one read or write request carries: the kernel splits a larger bio (`max_sectors`).
    pub const MAX_IO_BYTES: u32 = super::IO_BUF_BYTES;

    /// One queue's target with a single tag.
    pub struct Target(GlidefsZcTarget);

    impl Target {
        /// `scratch` is the tag's cold-read slot, which `place_zero_copy` makes a memfd.
        pub fn new(handler: Arc<BlockHandler>, runtime: tokio::runtime::Handle, scratch: OwnedFd) -> std::io::Result<Self> {
            Ok(Self(GlidefsZcTarget {
                handler,
                transport: glidefs_kernels::durability::transport_of(true, false),
                runtime,
                dev_zero_fd: dev_zero_fd()?,
                scratch_fd: scratch.into_raw_fd(),
                scratch_slot_bytes: u64::from(super::IO_BUF_BYTES),
                scratch_used: std::iter::once(std::sync::atomic::AtomicU32::new(0)).collect(),
            }))
        }

        /// `after_write`, `after_read` and `sync_owed`.
        pub fn target(&self) -> &dyn ZcTarget {
            &self.0
        }

        pub fn read_hot(&self, df: &crate::block::write_cache::SyncFile, offset: u64, length: u32) -> Option<ZcAction> {
            try_zc_read_hot_path(&self.0.handler, df, offset, length)
        }

        pub fn read_cold(&self, plan: &crate::block::write_cache::ReadPlan) -> ZcAction {
            build_read_chunks_in_file(plan, self.0.dev_zero_fd, self.0.scratch_fd, 0, &self.0.scratch_used[0])
        }
    }

    pub async fn run_mutating<F, Fut>(name: &'static str, handler: &BlockHandler, op: F) -> i32
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<(), crate::block::error::CommandError>>,
    {
        super::run_mutating(name, handler, op).await
    }
}

#[cfg(all(test, feature = "test-utils"))]
mod tests {
    use super::*;
    use crate::block::cache::SimpleBlockCache;
    use crate::block::content_store::ContentStore;
    use crate::block::metrics::ExportMetrics;
    use crate::block::pack::DEFAULT_FLUSH_THRESHOLD;
    use crate::block::pack_index_cache::PackIndexCache;
    use crate::block::volume_manifest::VolumeManifest;
    use crate::block::write_cache::{WriteCache, WriteCacheConfig};
    use object_store::memory::InMemory;
    use std::sync::atomic::AtomicU64;
    use tempfile::TempDir;
    use tokio::sync::Notify;

    const DEVICE_SIZE: u64 = 1024 * 1024; // 1MB
    const BLOCK_SIZE: usize = 4096;

    async fn make_handler(readonly: bool) -> (BlockHandler, TempDir) {
        let temp = TempDir::new().unwrap();
        let config = WriteCacheConfig {
            cache_dir: temp.path().to_path_buf(),
            device_name: "ublk-test".to_string(),
            device_size: DEVICE_SIZE,
            block_size: BLOCK_SIZE,
        };
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = Arc::new(ContentStore::new_for_test(Arc::clone(&object_store), "test"));
        let clean_cache: Arc<dyn crate::block::cache::BlockCache> =
            Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            DEVICE_SIZE,
            BLOCK_SIZE as u32,
        )));
        let metrics = Arc::new(ExportMetrics::new());
        let cache = WriteCache::open(config).unwrap().skip_recovery_for_test();
        let handler = BlockHandler::new(
            Arc::new(cache),
            content_store,
            clean_cache,
            pack_index_cache,
            volume_manifest,
            DEVICE_SIZE,
            readonly,
            metrics,
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        );
        (handler, temp)
    }

    // Tests exercise handle_io directly — the same function dispatch_io calls —
    // so dispatch logic can't silently diverge from tests.

    #[tokio::test]
    async fn write_read_roundtrip() {
        let (handler, _dir) = make_handler(false).await;

        let mut buf = vec![0x42u8; BLOCK_SIZE];
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_WRITE,
            0,
            BLOCK_SIZE as u32,
            false,
            &mut buf,
            &handler,
        )
        .await;
        assert_eq!(result, BLOCK_SIZE as i32);

        let mut buf = vec![0u8; BLOCK_SIZE];
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_READ,
            0,
            BLOCK_SIZE as u32,
            false,
            &mut buf,
            &handler,
        )
        .await;
        assert_eq!(result, BLOCK_SIZE as i32);
        assert_eq!(buf, vec![0x42u8; BLOCK_SIZE]);
    }

    #[tokio::test]
    async fn flush_returns_ok() {
        let (handler, _dir) = make_handler(false).await;
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_FLUSH,
            0,
            0,
            false,
            &mut [],
            &handler,
        )
        .await;
        assert_eq!(result, 0);
    }

    #[tokio::test]
    async fn discard_returns_ok() {
        let (handler, _dir) = make_handler(false).await;
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_DISCARD,
            0,
            BLOCK_SIZE as u32,
            false,
            &mut [],
            &handler,
        )
        .await;
        assert_eq!(result, 0);
    }

    #[test]
    fn zc_policy_opcodes_match_sys() {
        use crate::block::ublk_zc_policy::{self, ZcNoPayload};
        assert_eq!(sys::UBLK_IO_OP_FLUSH, ublk_zc_policy::UBLK_IO_OP_FLUSH);
        assert_eq!(sys::UBLK_IO_OP_DISCARD, ublk_zc_policy::UBLK_IO_OP_DISCARD);
        assert_eq!(
            sys::UBLK_IO_OP_WRITE_ZEROES,
            ublk_zc_policy::UBLK_IO_OP_WRITE_ZEROES
        );
        assert_eq!(
            ublk_zc_policy::zc_no_payload(sys::UBLK_IO_OP_WRITE_ZEROES),
            Some(ZcNoPayload::RunHandler)
        );
    }

    #[tokio::test]
    async fn write_zeroes_clears_data() {
        let (handler, _dir) = make_handler(false).await;

        // Write non-zero data.
        let mut buf = vec![0xFFu8; BLOCK_SIZE];
        handle_io(
            ublk_core::sys::UBLK_IO_OP_WRITE,
            0,
            BLOCK_SIZE as u32,
            false,
            &mut buf,
            &handler,
        )
        .await;

        // Write zeroes over it.
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_WRITE_ZEROES,
            0,
            BLOCK_SIZE as u32,
            false,
            &mut [],
            &handler,
        )
        .await;
        assert_eq!(result, 0);

        // Read back — should be zeros.
        let mut buf = vec![0xFFu8; BLOCK_SIZE];
        handle_io(
            ublk_core::sys::UBLK_IO_OP_READ,
            0,
            BLOCK_SIZE as u32,
            false,
            &mut buf,
            &handler,
        )
        .await;
        assert_eq!(buf, vec![0u8; BLOCK_SIZE]);
    }

    #[tokio::test]
    async fn unknown_op_returns_einval() {
        let (handler, _dir) = make_handler(false).await;
        let result = handle_io(0xFF, 0, 0, false, &mut [], &handler).await;
        assert_eq!(result, -libc::EINVAL);
    }

    #[tokio::test]
    async fn a_panic_in_a_ublk_op_answers_eio_and_the_export_refuses_the_next() {
        for op in [ublk_core::sys::UBLK_IO_OP_WRITE, ublk_core::sys::UBLK_IO_OP_FLUSH, ublk_core::sys::UBLK_IO_OP_DISCARD] {
            let (handler, _dir) = make_handler(false).await;
            handler.panic_in_next_entry();
            let mut buf = vec![0x42u8; BLOCK_SIZE];
            assert_eq!(handle_io(op, 0, BLOCK_SIZE as u32, false, &mut buf, &handler).await, -libc::EIO, "op {op}");
            assert!(handler.is_degraded(), "op {op}: the panic must mark the export degraded");
            let next = handle_io(ublk_core::sys::UBLK_IO_OP_READ, 0, BLOCK_SIZE as u32, false, &mut buf, &handler).await;
            assert_eq!(next, -libc::EIO, "op {op}: a degraded export answers no read");
        }
    }

    #[tokio::test]
    async fn read_beyond_device_returns_zeros() {
        let (handler, _dir) = make_handler(false).await;
        let mut buf = vec![0xFFu8; BLOCK_SIZE];
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_READ,
            DEVICE_SIZE,
            BLOCK_SIZE as u32,
            false,
            &mut buf,
            &handler,
        )
        .await;
        assert_eq!(
            result, BLOCK_SIZE as i32,
            "OOB read should succeed with zero-fill"
        );
        assert!(buf.iter().all(|&b| b == 0), "OOB read should return zeros");
    }

    /// The kernel's decoder reads the bit the ublk header defines.
    #[test]
    fn ublk_fua_bit_is_the_kernels() {
        assert_eq!(glidefs_kernels::durability::UBLK_IO_F_FUA, sys::UBLK_IO_F_FUA);
        use glidefs_kernels::durability::{Transport, decode_io};
        for tr in [Transport::UserCopy, Transport::NeedGetData, Transport::ZeroCopy] {
            let io = decode_io(tr, sys::UBLK_IO_OP_WRITE | sys::UBLK_IO_F_FUA);
            assert!(io.fua, "{tr:?}");
            assert_eq!(u32::from(io.op), sys::UBLK_IO_OP_WRITE);
            assert!(!decode_io(tr, sys::UBLK_IO_OP_WRITE).fua);
        }
    }

    #[tokio::test]
    async fn write_with_fua_succeeds() {
        let (handler, _dir) = make_handler(false).await;
        let mut buf = vec![0xABu8; BLOCK_SIZE];
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_WRITE,
            0,
            BLOCK_SIZE as u32,
            true,
            &mut buf,
            &handler,
        )
        .await;
        assert_eq!(result, BLOCK_SIZE as i32);
    }

    #[tokio::test]
    async fn write_readonly_returns_erofs() {
        let (handler, _dir) = make_handler(true).await;
        let mut buf = vec![0x42u8; BLOCK_SIZE];
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_WRITE,
            0,
            BLOCK_SIZE as u32,
            false,
            &mut buf,
            &handler,
        )
        .await;
        assert_eq!(result, -libc::EROFS);
    }

    #[tokio::test]
    async fn zero_length_read_returns_zero() {
        let (handler, _dir) = make_handler(false).await;
        let result = handle_io(
            ublk_core::sys::UBLK_IO_OP_READ,
            0,
            0,
            false,
            &mut [],
            &handler,
        )
        .await;
        assert_eq!(result, 0);
    }

    // ---- WakeupBits / QueueExecutor tests --------------------------------

    fn empty_cpu_set() -> libc::cpu_set_t {
        // SAFETY: an all-zero `cpu_set_t` is a valid empty set (plain bit array).
        unsafe { std::mem::zeroed() }
    }
    fn cpu_isset(c: usize, set: &libc::cpu_set_t) -> bool {
        // SAFETY: CPU_ISSET reads bit `c` of the live `set`; every caller passes c < CPU_SETSIZE.
        unsafe { libc::CPU_ISSET(c, set) }
    }
    fn cpu_set(c: usize, set: &mut libc::cpu_set_t) {
        // SAFETY: CPU_SET writes bit `c` of the live, exclusively borrowed `set`; callers pass c < CPU_SETSIZE.
        unsafe { libc::CPU_SET(c, set) }
    }

    /// A throwaway eventfd for tests where we don't actually wait on it.
    fn test_efd() -> Arc<EventFd> {
        Arc::new(EventFd::new().expect("eventfd"))
    }

    #[test]
    fn wakeup_bits_capacity_matches_word_count() {
        let efd = test_efd();
        let bits = WakeupBits::new(5, efd);
        assert_eq!(bits.capacity(), 320);
    }

    #[test]
    fn wakeup_bits_roundtrip_with_runtime_size() {
        // Pick indices that span multiple words (across the boundary at 64).
        let efd = test_efd();
        let bits = WakeupBits::new(4, efd); // 256 bits
        bits.wake(3);
        bits.wake(63);
        bits.wake(64);
        bits.wake(200);
        let mut seen: Vec<usize> = Vec::new();
        bits.drain_with(|i| seen.push(i));
        seen.sort_unstable();
        assert_eq!(seen, vec![3, 63, 64, 200]);
        // After drain, all bits cleared.
        let mut second: Vec<usize> = Vec::new();
        bits.drain_with(|i| second.push(i));
        assert!(second.is_empty(), "second drain should be empty");
    }

    #[test]
    fn wakeup_bits_idempotent_double_wake() {
        let efd = test_efd();
        let bits = WakeupBits::new(2, efd);
        bits.wake(7);
        bits.wake(7);
        bits.wake(7);
        let mut count = 0;
        bits.drain_with(|_| count += 1);
        assert_eq!(count, 1, "duplicate wakes must collapse");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn executor_catches_panic_in_task() {
        // A task that panics once should be dropped; another task on the same
        // executor must keep running. This is the M1 isolation guarantee.
        use std::cell::RefCell;
        use std::rc::Rc;

        let efd = test_efd();
        let mut exe = QueueExecutor::new(2, efd);

        let healthy_polled = Rc::new(RefCell::new(0u32));
        let healthy_polled_c = Rc::clone(&healthy_polled);

        // Panicking task: panics on first poll.
        exe.spawn(async {
            panic!("intentional test panic");
        })
        .expect("spawn within capacity");

        // Healthy task: increments a counter then returns Ready.
        exe.spawn(async move {
            *healthy_polled_c.borrow_mut() += 1;
        })
        .expect("spawn within capacity");

        exe.tick();
        // Both tasks should have completed (the panicking one via drop, the
        // healthy one via Ready). Executor must report all_done.
        assert!(exe.all_done(), "panicking task must not block all_done");
        assert_eq!(*healthy_polled.borrow(), 1, "healthy co-tenant must run");
    }

    #[test]
    fn executor_capacity_fails_soft() {
        // Spawn until capacity is reached, then verify the next spawn returns
        // SpawnError::AtCapacity rather than panicking.
        let efd = test_efd();
        let mut exe = QueueExecutor::new(1, efd); // 64 slots
        for _ in 0..64 {
            exe.spawn(async {}).expect("spawn within capacity");
        }
        let err = exe.spawn(async {}).expect_err("must fail at capacity");
        assert!(matches!(err, SpawnError::AtCapacity { capacity: 64 }));
    }

    #[test]
    fn executor_slot_reuse_across_completion_cycles() {
        // The defining property of the slab+freelist design: completing tasks
        // free their slots, and a subsequent `spawn` reuses them instead of
        // growing the slab. Without this, every add_device → remove_device
        // cycle leaks `nr_queues × queue_depth` slots per worker — the
        // production hazard the slab replaces.
        let efd = test_efd();
        let mut exe = QueueExecutor::new(1, efd); // 64 slots
        // Fill, drain, fill again — repeated many more times than the slab
        // would tolerate under append-only semantics (64 slots → 64 / 64 = 1
        // pre-slab churn cycle was the old ceiling).
        for cycle in 0..10 {
            assert_eq!(exe.used(), 0, "cycle {cycle} should start empty");
            for _ in 0..64 {
                exe.spawn(async {}).expect("spawn within capacity");
            }
            assert_eq!(exe.used(), 64, "cycle {cycle} fills the slab");
            assert_eq!(exe.available(), 0, "no slots free until tick");
            exe.tick();
            assert!(exe.all_done(), "all tasks completed on first poll");
            assert_eq!(exe.used(), 0, "cycle {cycle} drained the slab");
            assert_eq!(exe.available(), 64, "all slots reusable after tick");
        }
    }

    #[test]
    fn executor_panic_releases_slot_to_freelist() {
        // Companion to `executor_catches_panic_in_task`: not only must the
        // panic not kill the worker, it must also return the slot to the
        // freelist so the next spawn can reuse it. Otherwise panics leak
        // slots over time and become a slower variant of the same
        // exhaustion bug.
        let efd = test_efd();
        let mut exe = QueueExecutor::new(1, efd); // 64 slots
        // Fill with panicking tasks. (Some will be polled in the order set
        // by the bitmap drain, but every task eventually panics on first
        // poll.)
        for _ in 0..64 {
            exe.spawn(async { panic!("expected") })
                .expect("spawn within capacity");
        }
        assert_eq!(exe.used(), 64);
        exe.tick();
        // Every slot must be back on the freelist.
        assert_eq!(exe.used(), 0, "panicked tasks must free their slots");
        assert_eq!(exe.available(), 64);
        // And the slab must be reusable for normal tasks.
        for _ in 0..64 {
            exe.spawn(async {}).expect("freed slots must be reusable");
        }
    }

    #[test]
    fn executor_available_preflight_is_exact() {
        // Verify the invariant `worker_pool::handle_add_queue` relies on:
        // after a successful preflight `available() >= n`, the next n
        // `spawn()` calls always succeed. (Single-threaded by construction,
        // so this is mechanical — but a regression would silently break
        // the all-or-nothing AddQueue contract.)
        let efd = test_efd();
        let mut exe = QueueExecutor::new(1, efd); // 64 slots

        // Establish a mix of fresh + freelist slots: spawn 32, complete
        // them, then mix with 16 unrelated spawns. Freelist has 32; slab
        // high-water is 48; capacity 64 → available = 32 + (64 - 48) = 48.
        for _ in 0..32 {
            exe.spawn(async {}).expect("spawn within capacity");
        }
        exe.tick();
        for _ in 0..16 {
            exe.spawn(async { std::future::pending::<()>().await })
                .expect("spawn within capacity");
        }
        let n = exe.available();
        assert_eq!(n, 48);
        for _ in 0..n {
            exe.spawn(async { std::future::pending::<()>().await })
                .expect("preflight guaranteed this spawn must succeed");
        }
        assert_eq!(exe.available(), 0);
        assert!(matches!(
            exe.spawn(async {}).unwrap_err(),
            SpawnError::AtCapacity { .. }
        ));
    }

    /// The dispatch runtime is built on a worker pinned to one CPU and must still run on every CPU the process may use. Before
    /// the reset, every dispatch thread inherited the pin: one core served all devices (the wall150 profile).
    #[test]
    fn the_dispatch_runtime_built_on_a_pinned_thread_is_not_pinned() {
        let allowed = process_cpu_mask().expect("sched_getaffinity");
        let n_allowed = (0..libc::CPU_SETSIZE as usize).filter(|&c| cpu_isset(c, &allowed)).count();
        if n_allowed < 2 {
            panic!("needs a host with at least two CPUs to tell a pinned runtime from an unpinned one");
        }
        let first = (0..libc::CPU_SETSIZE as usize).find(|&c| cpu_isset(c, &allowed)).unwrap();
        let counts = std::thread::spawn(move || {
            // The pin `worker_thread_main` gives the thread that places the first queue.
            let mut one = empty_cpu_set();
            cpu_set(first, &mut one);
            set_thread_cpu_mask(&one);
            let rt = build_zc_dispatch_runtime();
            // Every worker reports the CPUs it may run on.
            let seen = std::sync::Arc::new(std::sync::Mutex::new(std::collections::BTreeSet::new()));
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
            let joins: Vec<_> = (0..4)
                .map(|_| {
                    let (seen, barrier) = (seen.clone(), barrier.clone());
                    rt.spawn(async move {
                        // A blocking wait holds this worker until four tasks run at once: four distinct workers.
                        barrier.wait();
                        let mut m = empty_cpu_set();
                        // SAFETY: sched_getaffinity(0, ..) fills the live `m` (size_of is its size) for the calling thread.
                        unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut m) };
                        let n = (0..libc::CPU_SETSIZE as usize).filter(|&c| cpu_isset(c, &m)).count();
                        // SAFETY: gettid(2) takes no arguments and cannot fail.
                        seen.lock().unwrap().insert((unsafe { libc::gettid() }, n));
                    })
                })
                .collect();
            rt.block_on(async { for j in joins { j.await.unwrap(); } });
            let v: Vec<(i32, usize)> = seen.lock().unwrap().iter().copied().collect();
            v
        })
        .join()
        .unwrap();
        assert!(counts.len() >= 2, "expected several distinct dispatch threads, saw {counts:?}");
        for (tid, n) in &counts {
            assert_eq!(*n, n_allowed, "dispatch thread {tid} may run on {n} of the process's {n_allowed} CPUs: it kept its creator's pin");
        }
    }
}
