//! Tearing a ublk device down until it is really gone.
//!
//! A device is torn down in the order the kernel needs (`ublk_admit_kernel::teardown_step`): `STOP_DEV` (aborts the queues' FETCHes), every hosted
//! queue removed from its worker, `DEL_DEV_ASYNC` while the daemon's own `Arc<UblkDev>` still holds the char device open, then that handle closed
//! and the kernel asked until the device number is free. The caller runs [`Teardown::run_inline`] for a bounded time.
//!
//! Why the delete is asynchronous and the handle outlives it: the kernel's `ublk_ctrl_del_dev` drops the device's last reference while it still holds
//! the global `ublk_ctl_mutex` (which `ADD_DEV` and every other delete need), and the release of the last reference (`ublk_cdev_rel` ->
//! `blk_mq_free_tag_set` -> `srcu_barrier`) waits an SRCU grace period, 2-8 ms. A synchronous delete with the handle closed first makes that the
//! mutex's hold time: every create and delete queues behind it (measured on a loaded i7i.metal: 118 deletes/s, the lock held by a sleeping task 95% of
//! the time). With our handle open the kernel's put is not the last, the delete returns after the 0.3 ms of real work, and the release runs in our
//! own `close(2)` of the char device, on this thread, outside the mutex and in parallel with every other teardown.
//! If a step fails (a control command, a worker whose inbox stays full or that never answers) the device is not left behind: [`Teardown::detach`]
//! hands it to a thread that retries with a bounded backoff (`ublk_admit_kernel::backoff_ms`) until `DEL_DEV` succeeds. The queues it has
//! removed stay counted against the pool's capacity until then (`SlotHold`, released only when `teardown_holds_slots` says the device is
//! deleted), so admission never over-admits while a kernel device is still there. Each hand-off, failed attempt and completion is logged and counted.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use glidefs_kernels::ublk_admit_kernel as kernel;
use glidefs_kernels::ublk_admit_kernel::{DelMode, DelVerdict, TeardownStep};
use tokio::sync::{mpsc::error::TrySendError, oneshot};
use ublk_core::UblkError;
use ublk_core::ctrl::UblkCtrl;

use super::device::signal_eventfd;
use super::worker_pool::{QueueKey, WorkerHandleSnapshot, WorkerMsg};

/// How long a caller waits for a teardown before it hands the device to the background and fails visibly.
pub(super) const INLINE_BUDGET: Duration = Duration::from_secs(30);

/// Teardowns handed to the background (a failed `STOP_DEV` / `DEL_DEV`, a worker that did not answer in time).
pub static TEARDOWNS_BACKGROUNDED: AtomicU64 = AtomicU64::new(0);
/// Background teardowns that ended with `DEL_DEV` done.
pub static TEARDOWNS_COMPLETED: AtomicU64 = AtomicU64::new(0);
/// Teardown attempts that failed a control command (`STOP_DEV` or `DEL_DEV`).
pub static TEARDOWN_ATTEMPTS_FAILED: AtomicU64 = AtomicU64::new(0);

/// Teardowns that fell back to the synchronous `DEL_DEV` because the kernel answered `DEL_DEV_ASYNC` `-EOPNOTSUPP` (the kernel is then remembered, so normally
/// one, but concurrent teardowns that asked before it was learned each count; every later delete is synchronous: `glidefs_ublk_del_async_unsupported_total`, `glidefs_ublk_del_sync_total`).
pub static DEL_ASYNC_UNSUPPORTED: AtomicU64 = AtomicU64::new(0);
/// Deletes issued synchronously (a kernel without `DEL_DEV_ASYNC`).
pub static DEL_SYNC: AtomicU64 = AtomicU64::new(0);
/// Release polls whose `GET_DEV_INFO` failed with something other than the device being gone or still present (not `-ENODEV`/`-ENOENT`/`-EBUSY`).
pub static DEL_RELEASE_PROBE_FAILED: AtomicU64 = AtomicU64::new(0);
/// Asynchronous deletes the kernel took whose device was not released within the wait (the step failed and is retried, its slots held).
pub static DEL_NOT_RELEASED: AtomicU64 = AtomicU64::new(0);
/// Whether this kernel has `DEL_DEV_ASYNC`: true until a kernel answers the opcode `-EOPNOTSUPP`.
static KERNEL_HAS_DEL_ASYNC: AtomicBool = AtomicBool::new(true);

/// The control commands a teardown issues. `Err` carries the negative errno.
pub(super) trait CtrlOps: Send + Sync {
    fn stop(&self, dev_id: i32) -> Result<(), i32>;
    /// `DEL_DEV_ASYNC` (`DelMode::Async`): the device leaves the kernel's namespace and is released with its last open handle. `DEL_DEV` (`Sync`):
    /// returns once the device is released, every handle closed. Idempotent.
    fn delete(&self, dev_id: i32, mode: DelMode) -> Result<(), i32>;
    /// Whether the kernel is believed to have `DEL_DEV_ASYNC`.
    fn async_supported(&self) -> bool;
    /// The kernel answered `DEL_DEV_ASYNC` as an opcode it does not know: every later delete is synchronous.
    fn async_unsupported(&self);
    /// `Ok` once the kernel no longer has the device (its number is free); `Err(-EBUSY)` while it still does after a bounded wait.
    fn gone(&self, dev_id: i32) -> Result<(), i32>;
}

/// How long [`CtrlOps::gone`] waits for a device whose handles are closed to be released.
const GONE_BUDGET: Duration = Duration::from_secs(5);

/// The kernel's control device.
pub(super) struct KernelOps;

fn errno(e: &UblkError) -> i32 {
    match e {
        UblkError::UringIOError(n) | UblkError::OtherError(n) => *n,
        UblkError::IOError(io) => -io.raw_os_error().unwrap_or(libc::EIO),
        _ => -libc::EIO,
    }
}

impl CtrlOps for KernelOps {
    fn stop(&self, dev_id: i32) -> Result<(), i32> {
        let ctrl = UblkCtrl::new_simple(dev_id).map_err(|e| errno(&e))?;
        ctrl.kill_dev().map(|_| ()).map_err(|e| errno(&e))
    }

    fn delete(&self, dev_id: i32, mode: DelMode) -> Result<(), i32> {
        let ctrl = UblkCtrl::new_simple(dev_id).map_err(|e| errno(&e))?;
        match mode {
            DelMode::Async => ctrl.del_dev_async(),
            DelMode::Sync => ctrl.del_dev(),
        }
        .map(|_| ())
        .map_err(|e| errno(&e))
    }

    fn async_supported(&self) -> bool {
        KERNEL_HAS_DEL_ASYNC.load(Ordering::Relaxed)
    }

    fn async_unsupported(&self) {
        KERNEL_HAS_DEL_ASYNC.store(false, Ordering::Relaxed);
    }

    fn gone(&self, dev_id: i32) -> Result<(), i32> {
        let t0 = Instant::now();
        loop {
            match UblkCtrl::new_simple(dev_id) {
                Err(e) if kernel::gone_errno(errno(&e)) => return Ok(()),
                Err(e) => return Err(errno(&e)),
                Ok(_) if t0.elapsed() >= GONE_BUDGET => return Err(-libc::EBUSY),
                Ok(_) => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    }
}

enum Queue {
    /// `RemoveQueue` not yet queued (the worker's inbox is full).
    Unsent(WorkerHandleSnapshot, QueueKey),
    /// Queued; resolves when the worker dropped the queue, or closes when the worker is gone.
    Pending(oneshot::Receiver<()>),
    Gone,
}

/// Queue slots of a device in teardown that the pool has already freed but whose kernel device is not yet deleted.
struct SlotHold {
    counter: Arc<AtomicUsize>,
    held: usize,
}

impl SlotHold {
    fn add(&mut self, n: usize) {
        self.held += n;
        self.counter.fetch_add(n, Ordering::AcqRel);
    }

    /// Give the slots back only when `teardown_holds_slots` says the device is deleted.
    fn settle(&mut self, deleted: bool) {
        if !kernel::teardown_holds_slots(deleted) {
            self.counter.fetch_sub(self.held, Ordering::AcqRel);
            self.held = 0;
        }
    }
}

pub(super) enum Step {
    Done,
    /// A queue is still hosted or a `RemoveQueue` still queued behind a full inbox.
    Waiting,
    /// A control command failed.
    Failed,
}

pub(super) struct Teardown {
    dev_id: i32,
    queues: Vec<Queue>,
    dispatched: u64,
    removed: u64,
    stopped: bool,
    /// The daemon's own handle on the char device (an `Arc<UblkDev>`); closed after `DEL_DEV_ASYNC`, which is what releases the device.
    dev: Option<Arc<dyn Any + Send + Sync>>,
    /// The kernel took (or may have taken) the delete: never sent again, only polled for the release.
    delete_taken: bool,
    /// How the device's release is confirmed: `Async` polls the kernel; `Sync` is done when the delete returned.
    confirm: DelMode,
    held: Option<SlotHold>,
    counter: Arc<AtomicUsize>,
    ops: Arc<dyn CtrlOps>,
}

impl Teardown {
    /// `queues`: every queue handed to a worker for this device, with the worker's handle. `counter` is the pool's teardown hold.
    pub(super) fn new(
        dev_id: i32,
        queues: impl IntoIterator<Item = (u16, WorkerHandleSnapshot)>,
        dev: Option<Arc<dyn Any + Send + Sync>>,
        counter: Arc<AtomicUsize>,
        ops: Arc<dyn CtrlOps>,
    ) -> Self {
        let queues: Vec<Queue> = queues
            .into_iter()
            .map(|(qid, snap)| Queue::Unsent(snap, QueueKey { dev_id, qid }))
            .collect();
        Self {
            dev_id,
            dispatched: queues.len() as u64,
            queues,
            removed: 0,
            stopped: false,
            dev,
            delete_taken: false,
            confirm: DelMode::Async,
            held: None,
            counter,
            ops,
        }
    }

    fn mark_gone(&mut self, i: usize) {
        self.queues[i] = Queue::Gone;
        self.removed += 1;
        if let Some(h) = self.held.as_mut() {
            h.add(1);
        }
    }

    /// Queue every `RemoveQueue` that is not queued yet and collect the answers that came.
    fn advance_queues(&mut self) {
        for i in 0..self.queues.len() {
            if let Queue::Unsent(snap, key) = &self.queues[i] {
                let (done, rx) = oneshot::channel();
                match snap
                    .inbox
                    .try_send(WorkerMsg::RemoveQueue { key: *key, done })
                {
                    Ok(()) => {
                        signal_eventfd(snap.eventfd.fd());
                        self.queues[i] = Queue::Pending(rx);
                    }
                    // Wait for room: a dropped removal is a queue that stays hosted for ever.
                    Err(TrySendError::Full(_)) => {}
                    // The worker thread is gone with its ring: its queue is already removed.
                    Err(TrySendError::Closed(_)) => {
                        tracing::warn!(
                            dev_id = self.dev_id,
                            qid = key.qid,
                            "ublk teardown: worker inbox closed (worker exited)"
                        );
                        self.mark_gone(i);
                    }
                }
            }
            if let Queue::Pending(rx) = &mut self.queues[i]
                && !matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty))
            {
                self.mark_gone(i);
            }
        }
    }

    fn settle(&mut self, deleted: bool) {
        if let Some(h) = self.held.as_mut() {
            h.settle(deleted);
        }
    }

    /// One pass: whatever `teardown_step` allows next, repeated while it makes progress.
    pub(super) fn step(&mut self) -> Step {
        self.advance_queues();
        let mut fell_back = false;
        loop {
            match kernel::teardown_step(self.stopped, self.dispatched, self.removed) {
                TeardownStep::Stop => {
                    match self.ops.stop(self.dev_id) {
                        Ok(()) => {}
                        Err(e) if kernel::gone_errno(e) => {}
                        Err(e) => return self.failed("STOP_DEV", e),
                    }
                    self.stopped = true;
                    self.advance_queues();
                }
                TeardownStep::Wait => {
                    self.settle(false);
                    return Step::Waiting;
                }
                TeardownStep::Delete => {
                    // The kernel frees a device's number only at its release, so a delete it took is never sent again: after the number was reused,
                    // a retry would delete the new device. A retry only polls for the release.
                    if kernel::issue_delete(self.delete_taken) {
                        let mode = kernel::del_mode(self.ops.async_supported());
                        // Under `mut_teardown_closes_before_delete` the handle closes first, so the kernel's put inside the asynchronous delete is the last
                        // one and the release (an SRCU grace period) runs under its global mutex.
                        if kernel::close_before_delete(mode) {
                            self.dev = None;
                        }
                        let res = match self.ops.delete(self.dev_id, mode) {
                            Ok(()) => 0,
                            Err(e) => e,
                        };
                        match kernel::del_verdict(mode, res) {
                            DelVerdict::Issued => {
                                self.delete_taken = true;
                                self.confirm = mode;
                                if matches!(mode, DelMode::Sync) {
                                    DEL_SYNC.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            DelVerdict::Interrupted => {
                                // The kernel may have removed the device: never delete again, confirm by the release poll.
                                self.delete_taken = true;
                                self.confirm = DelMode::Async;
                                tracing::warn!(
                                    dev_id = self.dev_id,
                                    "ublk teardown: the delete was interrupted; waiting for the device's release instead of deleting again"
                                );
                            }
                            // A second `Unsupported` in one pass (the mode did not change) is a failure, never a loop.
                            DelVerdict::Unsupported if !fell_back => {
                                fell_back = true;
                                // This kernel has no `DEL_DEV_ASYNC`: every delete from now is synchronous. Visible: counted and logged, never silent.
                                self.ops.async_unsupported();
                                DEL_ASYNC_UNSUPPORTED.fetch_add(1, Ordering::Relaxed);
                                tracing::error!(
                                    dev_id = self.dev_id,
                                    "ublk teardown: the kernel does not know DEL_DEV_ASYNC; deleting synchronously (slower under churn)"
                                );
                                continue;
                            }
                            DelVerdict::Unsupported | DelVerdict::Failed => {
                                return self.failed(
                                    if matches!(mode, DelMode::Async) {
                                        "DEL_DEV_ASYNC"
                                    } else {
                                        "DEL_DEV"
                                    },
                                    res,
                                );
                            }
                        }
                    }
                    // Closing the handle is what releases the device (outside the kernel's mutex); the device is deleted when its number is free.
                    self.dev = None;
                    let released = match self.confirm {
                        DelMode::Async => self.ops.gone(self.dev_id),
                        DelMode::Sync => Ok(()),
                    };
                    if !kernel::deleted(self.confirm, released.is_ok()) {
                        let e = released.err().unwrap_or(-libc::EBUSY);
                        if e == -libc::EBUSY {
                            DEL_NOT_RELEASED.fetch_add(1, Ordering::Relaxed);
                        } else {
                            DEL_RELEASE_PROBE_FAILED.fetch_add(1, Ordering::Relaxed);
                        }
                        return self.failed("DEL_DEV_ASYNC (device not released)", e);
                    }
                    self.settle(true);
                    return Step::Done;
                }
            }
        }
    }

    fn failed(&mut self, command: &str, errno: i32) -> Step {
        TEARDOWN_ATTEMPTS_FAILED.fetch_add(1, Ordering::Relaxed);
        tracing::error!(
            dev_id = self.dev_id,
            errno,
            command,
            "ublk teardown: control command failed; it is retried"
        );
        self.settle(false);
        Step::Failed
    }

    /// Run for at most `budget`. `Err` returns the unfinished teardown: a control command failed or the workers did not answer in time.
    pub(super) fn run_inline(mut self, budget: Duration) -> Result<(), Self> {
        let t0 = Instant::now();
        let mut last_warn = t0;
        loop {
            match self.step() {
                Step::Done => return Ok(()),
                Step::Failed => return Err(self),
                Step::Waiting => {
                    if t0.elapsed() >= budget {
                        return Err(self);
                    }
                    if last_warn.elapsed() >= Duration::from_secs(5) {
                        tracing::warn!(
                            dev_id = self.dev_id,
                            removed = self.removed,
                            dispatched = self.dispatched,
                            "ublk teardown: waiting for workers to remove queues"
                        );
                        last_warn = Instant::now();
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }

    /// Run to the end on a blocking thread, whatever becomes of the caller: the blocking closure detaches an unfinished teardown itself,
    /// so a caller that is dropped (its client went away) or whose await is cancelled cannot leave the device in the kernel with no
    /// retry and its slots released. `Ok(true)`: deleted inline. `Ok(false)`: unfinished, now owned by the background thread.
    pub(super) async fn finish(
        self,
        budget: Duration,
        why: &'static str,
    ) -> Result<bool, tokio::task::JoinError> {
        if cfg!(feature = "mut_teardown_detach_in_caller") {
            return Ok(
                match tokio::task::spawn_blocking(move || self.run_inline(budget)).await? {
                    Ok(()) => true,
                    Err(unfinished) => {
                        unfinished.detach(why);
                        false
                    }
                },
            );
        }
        tokio::task::spawn_blocking(move || match self.run_inline(budget) {
            Ok(()) => true,
            Err(unfinished) => {
                unfinished.detach(why);
                false
            }
        })
        .await
    }

    /// Hand the unfinished teardown to a thread that retries until `DEL_DEV` succeeds. The queues already removed stay counted against the
    /// pool until then.
    pub(super) fn detach(mut self, why: &str) {
        TEARDOWNS_BACKGROUNDED.fetch_add(1, Ordering::Relaxed);
        let mut hold = SlotHold {
            counter: Arc::clone(&self.counter),
            held: 0,
        };
        hold.add(self.removed as usize);
        self.held = Some(hold);
        let dev_id = self.dev_id;
        tracing::error!(
            dev_id,
            why,
            removed = self.removed,
            dispatched = self.dispatched,
            "ublk teardown handed to the background: the device stays until DEL_DEV succeeds"
        );
        if let Err(e) = std::thread::Builder::new()
            .name(format!("ublk-teardown-{dev_id}"))
            .spawn(move || self.run_background())
        {
            // The device is really still there, so its slots stay held (visibly: the counter and this log).
            tracing::error!(dev_id, error = %e, "ublk teardown: cannot spawn the background thread");
        }
    }

    fn run_background(mut self) {
        let mut wait = 0;
        loop {
            match self.step() {
                Step::Done => {
                    TEARDOWNS_COMPLETED.fetch_add(1, Ordering::Relaxed);
                    tracing::info!(
                        dev_id = self.dev_id,
                        "ublk teardown: device deleted in the background"
                    );
                    return;
                }
                Step::Failed | Step::Waiting => {
                    wait = kernel::backoff_ms(wait);
                    std::thread::sleep(Duration::from_millis(wait));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::ublk::device::EventFd;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::mpsc;

    /// Control commands that fail a set number of times, and record their order.
    struct Fake {
        stop_fails: AtomicUsize,
        del_fails: AtomicUsize,
        log: Mutex<Vec<&'static str>>,
        deleted: AtomicBool,
        del_errno: i32,
        gone_fails: AtomicUsize,
        /// The kernel knows `DEL_DEV_ASYNC` (when false it answers it `-EOPNOTSUPP`).
        async_ok: AtomicBool,
        /// The errno the asynchronous delete answers when `async_ok` is false.
        async_errno: i32,
        /// The teardown has learned the kernel lacks `DEL_DEV_ASYNC`.
        marked_sync: AtomicBool,
    }

    impl Fake {
        fn new(stop_fails: usize, del_fails: usize) -> Arc<Self> {
            Arc::new(Self {
                stop_fails: AtomicUsize::new(stop_fails),
                del_fails: AtomicUsize::new(del_fails),
                log: Mutex::new(Vec::new()),
                deleted: AtomicBool::new(false),
                del_errno: -libc::EBUSY,
                gone_fails: AtomicUsize::new(0),
                async_ok: AtomicBool::new(true),
                async_errno: -libc::EOPNOTSUPP,
                marked_sync: AtomicBool::new(false),
            })
        }
    }

    fn dec(n: &AtomicUsize) -> bool {
        n.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
            .is_ok()
    }

    impl CtrlOps for Fake {
        fn stop(&self, _: i32) -> Result<(), i32> {
            if dec(&self.stop_fails) {
                self.log.lock().unwrap().push("stop-fail");
                return Err(-libc::EIO);
            }
            self.log.lock().unwrap().push("stop");
            Ok(())
        }

        fn delete(&self, _: i32, mode: DelMode) -> Result<(), i32> {
            if matches!(mode, DelMode::Async) && !self.async_ok.load(Ordering::SeqCst) {
                self.log.lock().unwrap().push("del-async-unsupported");
                return Err(self.async_errno);
            }
            if dec(&self.del_fails) {
                self.log.lock().unwrap().push("del-fail");
                return Err(self.del_errno);
            }
            if matches!(mode, DelMode::Sync) {
                self.log.lock().unwrap().push("del-sync");
                self.deleted.store(true, Ordering::SeqCst);
            } else {
                self.log.lock().unwrap().push("del");
            }
            Ok(())
        }

        fn async_supported(&self) -> bool {
            !self.marked_sync.load(Ordering::SeqCst)
        }

        fn async_unsupported(&self) {
            self.log.lock().unwrap().push("mark-sync");
            self.marked_sync.store(true, Ordering::SeqCst);
        }

        fn gone(&self, _: i32) -> Result<(), i32> {
            if dec(&self.gone_fails) {
                self.log.lock().unwrap().push("gone-fail");
                return Err(-libc::EBUSY);
            }
            self.log.lock().unwrap().push("gone");
            self.deleted.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    /// A worker handle plus the receiving end a test plays the worker with.
    fn worker(capacity: usize) -> (WorkerHandleSnapshot, mpsc::Receiver<WorkerMsg>) {
        let (tx, rx) = mpsc::channel(capacity);
        (
            WorkerHandleSnapshot {
                inbox: tx,
                eventfd: Arc::new(EventFd::new().unwrap()),
            },
            rx,
        )
    }

    /// The worker answers every `RemoveQueue` it receives.
    fn answer_all(mut rx: mpsc::Receiver<WorkerMsg>) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            while let Some(msg) = rx.blocking_recv() {
                if let WorkerMsg::RemoveQueue { done, .. } = msg {
                    let _ = done.send(());
                }
            }
        })
    }

    fn job(
        ops: Arc<Fake>,
        counter: &Arc<AtomicUsize>,
        workers: usize,
    ) -> (Teardown, Vec<std::thread::JoinHandle<()>>) {
        let mut handles = Vec::new();
        let mut queues = Vec::new();
        for q in 0..workers {
            let (snap, rx) = worker(8);
            handles.push(answer_all(rx));
            queues.push((q as u16, snap));
        }
        (
            Teardown::new(7, queues, None, Arc::clone(counter), ops),
            handles,
        )
    }

    fn wait_for(f: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !f() {
            assert!(Instant::now() < deadline, "timed out");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// A teardown whose caller goes away mid-run is still finished: the blocking closure owns the retry. The workers answer only after the
    /// caller is aborted, and the first `DEL_DEV` fails, so the inline run ends unfinished with nobody awaiting it. Red under
    /// `mut_teardown_detach_in_caller` (the caller detaches, and is gone).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_caller_dropped_mid_teardown_does_not_strand_the_device() {
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 1);
        let gate = Arc::new(AtomicBool::new(false));
        let mut queues = Vec::new();
        for q in 0..2u16 {
            let (snap, mut rx) = worker(8);
            let gate = Arc::clone(&gate);
            std::thread::spawn(move || {
                while let Some(msg) = rx.blocking_recv() {
                    while !gate.load(Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    if let WorkerMsg::RemoveQueue { done, .. } = msg {
                        let _ = done.send(());
                    }
                }
            });
            queues.push((q, snap));
        }
        let td = Teardown::new(
            7,
            queues,
            None,
            Arc::clone(&counter),
            Arc::clone(&ops) as Arc<dyn CtrlOps>,
        );
        let caller = tokio::spawn(td.finish(Duration::from_secs(30), "test"));
        tokio::time::sleep(Duration::from_millis(100)).await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        gate.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ops.deleted.load(Ordering::SeqCst) {
            assert!(
                Instant::now() < deadline,
                "the device was never deleted: its teardown was dropped with its caller"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        wait_for(|| counter.load(Ordering::SeqCst) == 0);
    }

    /// A teardown whose `STOP_DEV` fails is not left behind: it is handed to the background, retried, and ends with the device deleted; the stop
    /// came before the delete and the failures are counted.
    #[test]
    fn a_failed_stop_is_retried_in_the_background_until_the_device_is_deleted() {
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(3, 0);
        let (td, _w) = job(Arc::clone(&ops), &counter, 4);
        let failed0 = TEARDOWN_ATTEMPTS_FAILED.load(Ordering::Relaxed);
        let bg0 = TEARDOWNS_BACKGROUNDED.load(Ordering::Relaxed);
        let td = td
            .run_inline(Duration::from_secs(5))
            .err()
            .expect("the stop failed: the teardown is unfinished");
        td.detach("test");
        wait_for(|| ops.deleted.load(Ordering::SeqCst));
        wait_for(|| counter.load(Ordering::SeqCst) == 0);
        let log = ops.log.lock().unwrap().clone();
        assert_eq!(
            log,
            ["stop-fail", "stop-fail", "stop-fail", "stop", "del", "gone"],
            "stop succeeds before the delete runs"
        );
        assert!(TEARDOWN_ATTEMPTS_FAILED.load(Ordering::Relaxed) >= failed0 + 3);
        assert!(TEARDOWNS_BACKGROUNDED.load(Ordering::Relaxed) > bg0);
    }

    /// A device whose `DEL_DEV` keeps failing stays counted against capacity (every queue it had removed holds its slot) until the delete
    /// happens. Red under `mut_teardown_releases_before_delete`.
    #[test]
    fn a_failed_delete_keeps_the_slots_held() {
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 4);
        let (td, _w) = job(Arc::clone(&ops), &counter, 4);
        let td = td
            .run_inline(Duration::from_secs(5))
            .err()
            .expect("the delete failed");
        td.detach("test");
        // Three more failed deletes (2 + 4 + 8 ms of backoff) happen before the fourth retry succeeds: the slots are held until it does.
        loop {
            // Counter first: if the delete has not happened after this read, the slots cannot have been released before it.
            let held = counter.load(Ordering::SeqCst);
            if ops.deleted.load(Ordering::SeqCst) {
                break;
            }
            assert_eq!(
                held, 4,
                "the device is still in the kernel: its four queues stay counted"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        wait_for(|| counter.load(Ordering::SeqCst) == 0);
    }

    /// The delete never runs before the stop, and a missing device is a finished delete (a repeat is idempotent).
    #[test]
    fn a_device_the_kernel_no_longer_has_is_deleted() {
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Arc::new(Fake {
            stop_fails: AtomicUsize::new(0),
            del_fails: AtomicUsize::new(1),
            log: Mutex::new(Vec::new()),
            deleted: AtomicBool::new(false),
            del_errno: -libc::ENODEV,
            gone_fails: AtomicUsize::new(0),
            async_ok: AtomicBool::new(true),
            async_errno: -libc::EOPNOTSUPP,
            marked_sync: AtomicBool::new(false),
        });
        let (td, _w) = job(Arc::clone(&ops), &counter, 2);
        assert!(
            td.run_inline(Duration::from_secs(5)).is_ok(),
            "-ENODEV on the delete is success"
        );
        assert_eq!(counter.load(Ordering::SeqCst), 0);
        // An error that is not "missing" is not a success.
        let ops = Fake::new(0, 1);
        let (td, _w) = job(Arc::clone(&ops), &counter, 2);
        assert!(
            td.run_inline(Duration::from_secs(5)).is_err(),
            "-EBUSY on the delete is not success"
        );
    }

    /// A worker whose inbox stays full no longer hangs the caller: the inline run ends at its budget with the teardown unfinished, the
    /// background finishes it once the worker drains its inbox, and nothing is deleted before the queue is removed.
    #[test]
    fn a_wedged_worker_fails_the_caller_visibly_and_the_background_finishes() {
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 0);
        let (snap, mut rx) = worker(1);
        // Fill the inbox: the worker is wedged and takes nothing.
        let (filler, _filler_rx) = oneshot::channel();
        snap.inbox
            .try_send(WorkerMsg::RemoveQueue {
                key: QueueKey { dev_id: 99, qid: 0 },
                done: filler,
            })
            .unwrap();
        let td = Teardown::new(7, [(0u16, snap)], None, Arc::clone(&counter), ops.clone());
        let t0 = Instant::now();
        let td = td
            .run_inline(Duration::from_millis(100))
            .err()
            .expect("the inbox never drained: unfinished");
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "bounded by the budget"
        );
        assert!(
            !ops.deleted.load(Ordering::SeqCst),
            "no delete while the queue is still hosted"
        );
        td.detach("test");
        // The worker recovers: it drains the filler and then answers the real removal.
        let _ = rx.blocking_recv().unwrap();
        let w = std::thread::spawn(move || {
            if let Some(WorkerMsg::RemoveQueue { done, key }) = rx.blocking_recv() {
                assert_eq!(key.dev_id, 7);
                let _ = done.send(());
            }
        });
        wait_for(|| ops.deleted.load(Ordering::SeqCst));
        w.join().unwrap();
        assert_eq!(*ops.log.lock().unwrap(), ["stop", "del", "gone"]);
        wait_for(|| counter.load(Ordering::SeqCst) == 0);
    }

    /// The device's last open handle outlives `DEL_DEV_ASYNC`: the kernel's put inside the delete is then not the last one, and the release
    /// (an SRCU grace period) runs in our `close(2)`, not under the kernel's global `ublk_ctl_mutex`. Red under `mut_teardown_closes_before_delete`.
    #[test]
    fn the_char_device_handle_closes_after_the_delete_not_before() {
        struct Handle(Arc<Fake>);
        impl Drop for Handle {
            fn drop(&mut self) {
                self.0.log.lock().unwrap().push("close");
            }
        }
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 0);
        let (td, _w) = job(Arc::clone(&ops), &counter, 2);
        let mut td = td;
        td.dev = Some(Arc::new(Handle(Arc::clone(&ops))));
        assert!(td.run_inline(Duration::from_secs(5)).is_ok());
        assert_eq!(
            *ops.log.lock().unwrap(),
            ["stop", "del", "close", "gone"],
            "the handle is still open when the kernel is asked to delete, and closed before the device counts as gone"
        );
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    /// A device the kernel has not released yet (a handle of ours or a worker's still open) is not deleted: its queue slots stay held and the
    /// teardown retries until the kernel's number is free.
    #[test]
    fn a_device_the_kernel_has_not_released_keeps_its_slots_until_it_is() {
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 0);
        ops.gone_fails.store(3, Ordering::SeqCst);
        let unreleased0 = DEL_NOT_RELEASED.load(Ordering::Relaxed);
        let (td, _w) = job(Arc::clone(&ops), &counter, 4);
        let td = td
            .run_inline(Duration::from_secs(5))
            .err()
            .expect("the device is still there: unfinished");
        td.detach("test");
        loop {
            let held = counter.load(Ordering::SeqCst);
            if ops.deleted.load(Ordering::SeqCst) {
                break;
            }
            assert_eq!(
                held, 4,
                "the kernel still has the device: its four queues stay counted"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        wait_for(|| counter.load(Ordering::SeqCst) == 0);
        let log = ops.log.lock().unwrap().clone();
        assert_eq!(log.iter().filter(|l| **l == "gone-fail").count(), 3);
        assert!(
            DEL_NOT_RELEASED.load(Ordering::Relaxed) >= unreleased0 + 3,
            "every delete the kernel took but did not release is counted"
        );
        assert_eq!(log.last(), Some(&"gone"));
    }
    /// A kernel without `DEL_DEV_ASYNC` answers it `-EOPNOTSUPP`: the delete falls back to the synchronous `DEL_DEV`, handle closed first, counted and
    /// remembered (the next delete does not ask the async opcode again). Red under `mut_del_mode_ignores_support` (never learns, never deletes).
    #[test]
    fn a_kernel_without_async_delete_falls_back_to_the_synchronous_delete_visibly() {
        struct Handle(Arc<Fake>);
        impl Drop for Handle {
            fn drop(&mut self) {
                self.0.log.lock().unwrap().push("close");
            }
        }
        let fallbacks0 = DEL_ASYNC_UNSUPPORTED.load(Ordering::Relaxed);
        let sync0 = DEL_SYNC.load(Ordering::Relaxed);
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 0);
        ops.async_ok.store(false, Ordering::SeqCst);
        let (mut td, _w) = job(Arc::clone(&ops), &counter, 2);
        td.dev = Some(Arc::new(Handle(Arc::clone(&ops))));
        assert!(td.run_inline(Duration::from_secs(5)).is_ok());
        assert_eq!(
            *ops.log.lock().unwrap(),
            [
                "stop",
                "del-async-unsupported",
                "mark-sync",
                "close",
                "del-sync"
            ],
            "the synchronous delete runs with the handle closed, and no release wait"
        );
        assert!(
            DEL_ASYNC_UNSUPPORTED.load(Ordering::Relaxed) > fallbacks0,
            "the fallback is counted"
        );
        assert!(
            DEL_SYNC.load(Ordering::Relaxed) > sync0,
            "the synchronous delete is counted"
        );
        assert_eq!(counter.load(Ordering::SeqCst), 0);
        // The next device on this kernel does not ask the asynchronous opcode again.
        ops.log.lock().unwrap().clear();
        let (td, _w) = job(Arc::clone(&ops), &counter, 1);
        assert!(td.run_inline(Duration::from_secs(5)).is_ok());
        assert_eq!(*ops.log.lock().unwrap(), ["stop", "del-sync"]);
    }

    /// Only the answer to an opcode the kernel does not know falls back: an `-EBUSY` (or any other failure) of the asynchronous delete fails the step
    /// visibly and is retried asynchronously, never turned into a synchronous delete that could hang on a handle that is still open.
    /// Red under `mut_any_error_is_unsupported`.
    #[test]
    fn a_failed_async_delete_is_retried_not_turned_into_a_synchronous_one() {
        let failed0 = TEARDOWN_ATTEMPTS_FAILED.load(Ordering::Relaxed);
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 1);
        let (td, _w) = job(Arc::clone(&ops), &counter, 1);
        let td = td
            .run_inline(Duration::from_secs(5))
            .err()
            .expect("the delete failed: unfinished");
        assert!(
            TEARDOWN_ATTEMPTS_FAILED.load(Ordering::Relaxed) > failed0,
            "the failure is counted"
        );
        assert!(td.run_inline(Duration::from_secs(5)).is_ok());
        assert_eq!(
            *ops.log.lock().unwrap(),
            ["stop", "del-fail", "del", "gone"],
            "retried with the same asynchronous delete"
        );
    }
    /// A delete the kernel took is never sent again: the kernel frees the device number at its release, so a retry after the number went to a new device
    /// would delete that device. The retry only polls. Red under `mut_reissue_delete_on_retry`.
    #[test]
    fn a_retry_after_an_unreleased_delete_only_polls_and_never_deletes_a_reused_id() {
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 0);
        ops.gone_fails.store(1, Ordering::SeqCst);
        let (td, _w) = job(Arc::clone(&ops), &counter, 1);
        let td = td
            .run_inline(Duration::from_secs(5))
            .err()
            .expect("the kernel has not released the device: unfinished");
        // The holder closes and a new device takes the same number: any delete sent now would hit it.
        ops.log.lock().unwrap().push("id-reused");
        assert!(td.run_inline(Duration::from_secs(5)).is_ok());
        assert_eq!(
            *ops.log.lock().unwrap(),
            ["stop", "del", "gone-fail", "id-reused", "gone"],
            "no delete after the id was reused"
        );
    }

    /// A synchronous delete interrupted (`-EINTR`) may have removed the device: the retry polls the release and never deletes again.
    #[test]
    fn an_interrupted_synchronous_delete_is_not_sent_again() {
        let counter = Arc::new(AtomicUsize::new(0));
        let ops = Fake::new(0, 1);
        ops.async_ok.store(false, Ordering::SeqCst);
        let ops = Arc::new(Fake {
            del_errno: -libc::EINTR,
            ..Arc::try_unwrap(ops).ok().unwrap()
        });
        let (td, _w) = job(Arc::clone(&ops), &counter, 1);
        assert!(td.run_inline(Duration::from_secs(5)).is_ok());
        let log = ops.log.lock().unwrap().clone();
        assert_eq!(
            log.iter()
                .filter(|l| l.starts_with("del-fail") || **l == "del-sync")
                .count(),
            1,
            "one delete: {log:?}"
        );
        assert_eq!(log.last(), Some(&"gone"));
    }
}
