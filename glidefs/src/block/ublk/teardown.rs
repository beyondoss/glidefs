//! Tearing a ublk device down until it is really gone.
//!
//! A device is torn down in the order the kernel needs (`ublk_admit_kernel::teardown_step`): `STOP_DEV` (aborts the queues' FETCHes), every hosted
//! queue removed from its worker, the daemon's own `Arc<UblkDev>` closed, `DEL_DEV`. The caller runs [`Teardown::run_inline`] for a bounded time.
//! If a step fails (a control command, a worker whose inbox stays full or that never answers) the device is not left behind: [`Teardown::detach`]
//! hands it to a thread that retries with a bounded backoff (`ublk_admit_kernel::backoff_ms`) until `DEL_DEV` succeeds. The queues it has
//! removed stay counted against the pool's capacity until then (`SlotHold`, released only when `teardown_holds_slots` says the device is
//! deleted), so admission never over-admits while a kernel device is still there. Each hand-off, failed attempt and completion is logged and counted.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use glidefs_kernels::ublk_admit_kernel as kernel;
use glidefs_kernels::ublk_admit_kernel::TeardownStep;
use tokio::sync::{mpsc::error::TrySendError, oneshot};
use ublk_core::ctrl::UblkCtrl;
use ublk_core::io::UblkDev;
use ublk_core::UblkError;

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

/// The two control commands a teardown issues. `Err` carries the negative errno.
pub(super) trait CtrlOps: Send + Sync {
    fn stop(&self, dev_id: i32) -> Result<(), i32>;
    fn delete(&self, dev_id: i32) -> Result<(), i32>;
}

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

    fn delete(&self, dev_id: i32) -> Result<(), i32> {
        let ctrl = UblkCtrl::new_simple(dev_id).map_err(|e| errno(&e))?;
        ctrl.del_dev().map(|_| ()).map_err(|e| errno(&e))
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
    /// The daemon's own handle on the char device; closed before `DEL_DEV`.
    dev: Option<Arc<UblkDev>>,
    held: Option<SlotHold>,
    counter: Arc<AtomicUsize>,
    ops: Arc<dyn CtrlOps>,
}

impl Teardown {
    /// `queues`: every queue handed to a worker for this device, with the worker's handle. `counter` is the pool's teardown hold.
    pub(super) fn new(
        dev_id: i32,
        queues: impl IntoIterator<Item = (u16, WorkerHandleSnapshot)>,
        dev: Option<Arc<UblkDev>>,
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
                match snap.inbox.try_send(WorkerMsg::RemoveQueue { key: *key, done }) {
                    Ok(()) => {
                        signal_eventfd(snap.eventfd.fd());
                        self.queues[i] = Queue::Pending(rx);
                    }
                    // Wait for room: a dropped removal is a queue that stays hosted for ever.
                    Err(TrySendError::Full(_)) => {}
                    // The worker thread is gone with its ring: its queue is already removed.
                    Err(TrySendError::Closed(_)) => {
                        tracing::warn!(dev_id = self.dev_id, qid = key.qid, "ublk teardown: worker inbox closed (worker exited)");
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
                    // The cdev fd closes before the kernel is asked to remove the device.
                    self.dev = None;
                    match self.ops.delete(self.dev_id) {
                        Ok(()) => {}
                        Err(e) if kernel::gone_errno(e) => {}
                        Err(e) => return self.failed("DEL_DEV", e),
                    }
                    self.settle(true);
                    return Step::Done;
                }
            }
        }
    }

    fn failed(&mut self, command: &str, errno: i32) -> Step {
        TEARDOWN_ATTEMPTS_FAILED.fetch_add(1, Ordering::Relaxed);
        tracing::error!(dev_id = self.dev_id, errno, command, "ublk teardown: control command failed; it is retried");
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
                        tracing::warn!(dev_id = self.dev_id, removed = self.removed, dispatched = self.dispatched, "ublk teardown: waiting for workers to remove queues");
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
    pub(super) async fn finish(self, budget: Duration, why: &'static str) -> Result<bool, tokio::task::JoinError> {
        if cfg!(feature = "mut_teardown_detach_in_caller") {
            return Ok(match tokio::task::spawn_blocking(move || self.run_inline(budget)).await? {
                Ok(()) => true,
                Err(unfinished) => {
                    unfinished.detach(why);
                    false
                }
            });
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
        let mut hold = SlotHold { counter: Arc::clone(&self.counter), held: 0 };
        hold.add(self.removed as usize);
        self.held = Some(hold);
        let dev_id = self.dev_id;
        tracing::error!(dev_id, why, removed = self.removed, dispatched = self.dispatched, "ublk teardown handed to the background: the device stays until DEL_DEV succeeds");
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
                    tracing::info!(dev_id = self.dev_id, "ublk teardown: device deleted in the background");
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
    }

    impl Fake {
        fn new(stop_fails: usize, del_fails: usize) -> Arc<Self> {
            Arc::new(Self {
                stop_fails: AtomicUsize::new(stop_fails),
                del_fails: AtomicUsize::new(del_fails),
                log: Mutex::new(Vec::new()),
                deleted: AtomicBool::new(false),
                del_errno: -libc::EBUSY,
            })
        }
    }

    fn dec(n: &AtomicUsize) -> bool {
        n.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1)).is_ok()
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

        fn delete(&self, _: i32) -> Result<(), i32> {
            if dec(&self.del_fails) {
                self.log.lock().unwrap().push("del-fail");
                return Err(self.del_errno);
            }
            self.log.lock().unwrap().push("del");
            self.deleted.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    /// A worker handle plus the receiving end a test plays the worker with.
    fn worker(capacity: usize) -> (WorkerHandleSnapshot, mpsc::Receiver<WorkerMsg>) {
        let (tx, rx) = mpsc::channel(capacity);
        (WorkerHandleSnapshot { inbox: tx, eventfd: Arc::new(EventFd::new().unwrap()) }, rx)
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

    fn job(ops: Arc<Fake>, counter: &Arc<AtomicUsize>, workers: usize) -> (Teardown, Vec<std::thread::JoinHandle<()>>) {
        let mut handles = Vec::new();
        let mut queues = Vec::new();
        for q in 0..workers {
            let (snap, rx) = worker(8);
            handles.push(answer_all(rx));
            queues.push((q as u16, snap));
        }
        (Teardown::new(7, queues, None, Arc::clone(counter), ops), handles)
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
        let td = Teardown::new(7, queues, None, Arc::clone(&counter), Arc::clone(&ops) as Arc<dyn CtrlOps>);
        let caller = tokio::spawn(td.finish(Duration::from_secs(30), "test"));
        tokio::time::sleep(Duration::from_millis(100)).await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        gate.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ops.deleted.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "the device was never deleted: its teardown was dropped with its caller");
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
        let td = td.run_inline(Duration::from_secs(5)).err().expect("the stop failed: the teardown is unfinished");
        td.detach("test");
        wait_for(|| ops.deleted.load(Ordering::SeqCst));
        wait_for(|| counter.load(Ordering::SeqCst) == 0);
        let log = ops.log.lock().unwrap().clone();
        assert_eq!(log, ["stop-fail", "stop-fail", "stop-fail", "stop", "del"], "stop succeeds before the delete runs");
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
        let td = td.run_inline(Duration::from_secs(5)).err().expect("the delete failed");
        td.detach("test");
        // Three more failed deletes (2 + 4 + 8 ms of backoff) happen before the fourth retry succeeds: the slots are held until it does.
        loop {
            // Counter first: if the delete has not happened after this read, the slots cannot have been released before it.
            let held = counter.load(Ordering::SeqCst);
            if ops.deleted.load(Ordering::SeqCst) {
                break;
            }
            assert_eq!(held, 4, "the device is still in the kernel: its four queues stay counted");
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
        });
        let (td, _w) = job(Arc::clone(&ops), &counter, 2);
        assert!(td.run_inline(Duration::from_secs(5)).is_ok(), "-ENODEV on the delete is success");
        assert_eq!(counter.load(Ordering::SeqCst), 0);
        // An error that is not "missing" is not a success.
        let ops = Fake::new(0, 1);
        let (td, _w) = job(Arc::clone(&ops), &counter, 2);
        assert!(td.run_inline(Duration::from_secs(5)).is_err(), "-EBUSY on the delete is not success");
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
        snap.inbox.try_send(WorkerMsg::RemoveQueue { key: QueueKey { dev_id: 99, qid: 0 }, done: filler }).unwrap();
        let td = Teardown::new(7, [(0u16, snap)], None, Arc::clone(&counter), ops.clone());
        let t0 = Instant::now();
        let td = td.run_inline(Duration::from_millis(100)).err().expect("the inbox never drained: unfinished");
        assert!(t0.elapsed() < Duration::from_secs(5), "bounded by the budget");
        assert!(!ops.deleted.load(Ordering::SeqCst), "no delete while the queue is still hosted");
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
        assert_eq!(*ops.log.lock().unwrap(), ["stop", "del"]);
        wait_for(|| counter.load(Ordering::SeqCst) == 0);
    }
}
