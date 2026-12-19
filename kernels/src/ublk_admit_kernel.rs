//! Whether a ublk device may be added, and when a device whose queues were handed to workers may be deleted: pure functions, proven with Verus.
//! Called by `glidefs`'s `ublk/mod.rs` (`UblkServer::add_device`) and `ublk/device.rs` (`register_inner`'s rollback, `unregister`).
//!
//! * [`admit`]: a device that needs `need` zero-copy queue slots is admitted only when `held` slots (reserved or hosted, including the queues of
//!   devices still being torn down) plus `need` fit the pool's `capacity`. So no queue of an admitted device is ever refused mid-device, which
//!   left the device half placed and its `DEL_DEV` waiting forever.
//! * [`del_may_run`]: `UBLK_CMD_DEL_DEV` waits in the kernel (`ublk_ctrl_del_dev`, `wait_event(ublk_idr_wq, ublk_idr_freed(idx))`) until every
//!   file and mapping of the char device is gone, and a queue a worker hosts holds both. So the delete runs only once every queue handed to a
//!   worker has been acknowledged removed (or its worker is gone).
//!
//! * [`teardown_step`], [`teardown_holds_slots`], [`backoff_ms`], [`gone_errno`]: a device whose rollback or unregister could not finish (a `STOP_DEV` or
//!   `DEL_DEV` that failed, a worker whose inbox stayed full) is torn down in the background until `DEL_DEV` succeeds. The step runs the delete only
//!   after the stop and every queue's removal; the device's slots stay held until the delete has happened; the wait between attempts is bounded;
//!   `-ENOENT` / `-ENODEV` mean the kernel device is already gone (idempotent).
//!
//! * [`del_mode`], [`close_before_delete`], [`del_verdict`], [`deleted`]: how the delete runs. A kernel with `UBLK_U_CMD_DEL_DEV_ASYNC` is asked to delete
//!   with the daemon's char-device handle still open: the kernel's put inside the delete is then not the last, so the device's release (an SRCU grace
//!   period of 2-8 ms) runs in the daemon's own `close(2)` and not under the global `ublk_ctl_mutex`. A kernel that answers that opcode `-EOPNOTSUPP` is
//!   asked with the synchronous `DEL_DEV` instead, handle closed first (the kernel's `DEL_DEV` waits for the last handle). `-ENODEV`/`-ENOENT` mean the
//!   device does not exist ([`gone_errno`]). An asynchronous delete has only been *issued* when the kernel answers: the device is deleted, and its slots and
//!   number reusable, once the kernel reports it released. A delete the kernel took (or that was interrupted, `-EINTR`) is never issued again ([`issue_delete`]):
//!   the kernel frees the device number only at its release, so a retry after the number was reused would delete a *new* device; a retry only polls for the release.
//!
//! * [`queues_request_ok`]: an export's `ublk_queues` request is valid only in `1..=MAX_DEVICE_QUEUES` (4, the most one device may spread over; what
//!   the orchestrator's placement assumes). The API answers a typed 400 `ublk_queues_invalid` for anything else, before any export exists.
//!
//! Theorems (the rows' whole text, no bound on the counters):
//! * [`thm_an_admitted_device_fits_the_pool`]: `admit` implies `held + need <= capacity`; liveness: whenever it fits, it is admitted.
//! * [`thm_a_device_is_deleted_only_after_every_dispatched_queue_is_removed`]: `del_may_run` implies `removed >= dispatched`; liveness: once
//!   every dispatched queue is removed the delete runs.
//!
//! * [`thm_a_background_teardown_deletes_only_a_stopped_device_with_every_queue_removed`]: `teardown_step` is `Delete` only when stopped and `removed >= dispatched`;
//!   liveness: stopped with every queue removed it deletes, and unstopped it stops.
//! * [`thm_a_device_in_teardown_holds_its_slots_until_deleted`]: slots are held exactly while the device is not deleted.
//! * [`thm_the_teardown_wait_is_bounded_and_grows_to_its_cap`]: `backoff_ms` never exceeds `BACKOFF_CAP_MS`, is at least `BACKOFF_BASE_MS`, and grows while below the cap.
//! * [`thm_only_a_missing_device_counts_as_deleted`]: `gone_errno` holds only for `-ENOENT` and `-ENODEV`; liveness: both do.
//!
//! * [`thm_the_delete_mode_follows_the_kernel_and_the_handle_outlives_only_an_async_delete`]: `del_mode` is `Async` exactly when the kernel supports it;
//!   `close_before_delete` holds exactly for `Sync`. Liveness: both modes are reachable.
//! * [`thm_only_an_unknown_opcode_falls_back_to_the_synchronous_delete`]: `del_verdict` is `Unsupported` only for an `Async` delete answered `-EOPNOTSUPP`;
//!   a non-negative or gone answer is `Issued`, every other failure is `Failed` (counted, retried), never a fallback. Liveness: that answer falls back.
//! * [`thm_a_delete_the_kernel_took_is_never_issued_again`]: `issue_delete` holds exactly while no delete was taken; `del_verdict` is `Interrupted` only for `-EINTR`
//!   (never a fallback, never a failure to re-issue). Liveness: a first delete is issued.
//! * [`thm_an_async_delete_is_done_only_once_the_kernel_released_the_device`]: `deleted(Async, released)` iff `released`; `deleted(Sync, _)` holds (the
//!   synchronous delete returns after the release). Liveness: a released device is deleted.
//!
//! * [`thm_a_queue_request_is_valid_only_between_one_and_the_cap`]: `queues_request_ok(q)` iff `1 <= q <= MAX_DEVICE_QUEUES` (so every valid request is accepted and nothing above the cap is).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail):
//! `mut_queues_unbounded` (any positive count is valid: `tests/device_kernels.rs::ua7_...`, `block::api::tests::a_ublk_queues_request_outside_one_to_four_is_a_typed_400`),
//! `mut_admit_ignores_need` (a device is admitted while one slot is free: `tests/device_kernels.rs::ua1_a_device_is_admitted_only_when_all_its_queues_fit`),
//! `mut_del_before_removed` (the delete runs with queues still hosted: `tests/device_kernels.rs::ua2_a_delete_waits_for_every_dispatched_queue`; the live `worker_pool::tests::a_registration_that_cannot_place_its_queues_deletes_its_device` hangs on the code before this change).

//! `mut_teardown_deletes_unstopped` (the background delete runs before the stop: `ua3_...`), `mut_teardown_releases_before_delete` (a device whose delete failed
//! gives its slots back: `ua4_...`, `ublk::teardown::tests::a_failed_delete_keeps_the_slots_held`), `mut_backoff_unbounded` (the wait doubles for ever: `ua5_...`),
//! `mut_any_error_is_gone` (every error counts as deleted: `ua6_...`).
//! `mut_del_mode_ignores_support` (always `Async`, so a kernel without the opcode never deletes: `ua8_...`), `mut_teardown_closes_before_delete` (the handle closes
//! before an asynchronous delete: `ua8_...`, `ublk::teardown::tests::the_char_device_handle_closes_after_the_delete_not_before`), `mut_any_error_is_unsupported`
//! (every failed async delete falls back: `ua9_...`), `mut_reissue_delete_on_retry` (a retry sends the delete again, so after the number was reused it deletes a new device: `ua11_...`, `ublk::teardown::tests::a_retry_after_an_unreleased_delete_only_polls_and_never_deletes_a_reused_id`), `mut_async_delete_counts_as_deleted` (the device is deleted when the delete was only issued, so its
//! slots are reused before the release: `ua10_...`, `ublk::teardown::tests::a_device_the_kernel_has_not_released_keeps_its_slots_until_it_is`).

use vstd::prelude::*;

verus! {

pub open spec fn admit_spec(held: u64, need: u64, capacity: u64) -> bool {
    need <= capacity && held <= capacity - need
}

/// `held`: queue slots reserved or hosted on the pool (a device being torn down still holds its own); `need`: the new device's queues; `capacity`: the pool's slots.
#[cfg(not(feature = "mut_admit_ignores_need"))]
pub fn admit(held: u64, need: u64, capacity: u64) -> (r: bool)
    ensures
        r == admit_spec(held, need, capacity),
{
    need <= capacity && held <= capacity - need
}

/// Mutation: a device is admitted while any slot is free, whatever it needs.
#[cfg(feature = "mut_admit_ignores_need")]
pub fn admit(held: u64, need: u64, capacity: u64) -> (r: bool)
    ensures
        r == admit_spec(held, need, capacity),
{
    held < capacity
}

pub open spec fn del_may_run_spec(dispatched: u64, removed: u64) -> bool {
    removed >= dispatched
}

/// `dispatched`: queues handed to workers for this device; `removed`: those acknowledged removed (a worker that is gone counts as having removed its queues).
#[cfg(not(feature = "mut_del_before_removed"))]
pub fn del_may_run(dispatched: u64, removed: u64) -> (r: bool)
    ensures
        r == del_may_run_spec(dispatched, removed),
{
    removed >= dispatched
}

/// Mutation: the delete runs as soon as the first queue is removed.
#[cfg(feature = "mut_del_before_removed")]
pub fn del_may_run(dispatched: u64, removed: u64) -> (r: bool)
    ensures
        r == del_may_run_spec(dispatched, removed),
{
    removed >= 1 || dispatched == 0
}

pub proof fn thm_an_admitted_device_fits_the_pool(held: u64, need: u64, capacity: u64)
    ensures
        admit_spec(held, need, capacity) ==> held + need <= capacity,
        // Liveness partner: a device that fits is admitted.
        (held + need <= capacity) ==> admit_spec(held, need, capacity),
{
}

pub proof fn thm_a_device_is_deleted_only_after_every_dispatched_queue_is_removed(dispatched: u64, removed: u64)
    ensures
        del_may_run_spec(dispatched, removed) ==> removed >= dispatched,
        // Liveness partner: with every queue removed the delete runs.
        del_may_run_spec(dispatched, dispatched),
{
}

/// What the next background teardown step does.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum TeardownStep {
    /// `STOP_DEV` has not succeeded.
    Stop,
    /// Stopped, but a queue is still hosted: wait for its removal.
    Wait,
    /// Stopped with every queue removed: `DEL_DEV`.
    Delete,
}

pub open spec fn teardown_step_spec(stopped: bool, dispatched: u64, removed: u64) -> TeardownStep {
    if !stopped {
        TeardownStep::Stop
    } else if !del_may_run_spec(dispatched, removed) {
        TeardownStep::Wait
    } else {
        TeardownStep::Delete
    }
}

#[cfg(not(feature = "mut_teardown_deletes_unstopped"))]
pub fn teardown_step(stopped: bool, dispatched: u64, removed: u64) -> (r: TeardownStep)
    ensures
        r == teardown_step_spec(stopped, dispatched, removed),
{
    if !stopped {
        TeardownStep::Stop
    } else if removed < dispatched {
        TeardownStep::Wait
    } else {
        TeardownStep::Delete
    }
}

/// Mutation: the delete runs as soon as every queue is removed, whether or not the stop succeeded.
#[cfg(feature = "mut_teardown_deletes_unstopped")]
pub fn teardown_step(stopped: bool, dispatched: u64, removed: u64) -> (r: TeardownStep)
    ensures
        r == teardown_step_spec(stopped, dispatched, removed),
{
    if removed < dispatched && stopped {
        TeardownStep::Wait
    } else if removed >= dispatched {
        TeardownStep::Delete
    } else {
        TeardownStep::Stop
    }
}

pub open spec fn teardown_holds_slots_spec(deleted: bool) -> bool {
    !deleted
}

/// Whether a device in background teardown still counts against the pool's capacity: until its `DEL_DEV` has succeeded.
#[cfg(not(feature = "mut_teardown_releases_before_delete"))]
pub fn teardown_holds_slots(deleted: bool) -> (r: bool)
    ensures
        r == teardown_holds_slots_spec(deleted),
{
    !deleted
}

/// Mutation: the slots are given back whether or not the delete happened.
#[cfg(feature = "mut_teardown_releases_before_delete")]
pub fn teardown_holds_slots(deleted: bool) -> (r: bool)
    ensures
        r == teardown_holds_slots_spec(deleted),
{
    false
}

pub const BACKOFF_BASE_MS: u64 = 2;
pub const BACKOFF_CAP_MS: u64 = 2000;

/// The wait after a teardown attempt that made no progress, given the previous wait (0 before the first).
#[cfg(not(feature = "mut_backoff_unbounded"))]
pub fn backoff_ms(prev: u64) -> (r: u64)
    ensures
        r <= BACKOFF_CAP_MS,
        r >= BACKOFF_BASE_MS,
        prev < BACKOFF_CAP_MS ==> r > prev,
{
    if prev < BACKOFF_BASE_MS {
        BACKOFF_BASE_MS
    } else if prev >= BACKOFF_CAP_MS / 2 {
        BACKOFF_CAP_MS
    } else {
        prev * 2
    }
}

/// Mutation: the wait doubles for ever.
#[cfg(feature = "mut_backoff_unbounded")]
pub fn backoff_ms(prev: u64) -> (r: u64)
    ensures
        r <= BACKOFF_CAP_MS,
        r >= BACKOFF_BASE_MS,
        prev < BACKOFF_CAP_MS ==> r > prev,
{
    if prev < BACKOFF_BASE_MS {
        BACKOFF_BASE_MS
    } else if prev >= u64::MAX / 2 {
        u64::MAX
    } else {
        prev * 2
    }
}

pub const NEG_ENOENT: i32 = -2;
pub const NEG_ENODEV: i32 = -19;

/// A control command's result that says the kernel device does not exist (already deleted): a repeat of a delete is a success.
#[cfg(not(feature = "mut_any_error_is_gone"))]
pub fn gone_errno(res: i32) -> (r: bool)
    ensures
        r == (res == NEG_ENOENT || res == NEG_ENODEV),
{
    res == NEG_ENOENT || res == NEG_ENODEV
}

/// Mutation: every error counts as the device being gone.
#[cfg(feature = "mut_any_error_is_gone")]
pub fn gone_errno(res: i32) -> (r: bool)
    ensures
        r == (res == NEG_ENOENT || res == NEG_ENODEV),
{
    res < 0
}

/// How the delete is issued.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum DelMode {
    /// `UBLK_CMD_DEL_DEV`: returns after the device is released; every handle must already be closed.
    Sync,
    /// `UBLK_U_CMD_DEL_DEV_ASYNC`: returns once the device is out of the namespace; released with its last handle.
    Async,
}

pub open spec fn del_mode_spec(async_supported: bool) -> DelMode {
    if async_supported {
        DelMode::Async
    } else {
        DelMode::Sync
    }
}

/// The delete mode for a kernel that does (`true`) or does not (`false`) have `DEL_DEV_ASYNC`.
#[cfg(not(feature = "mut_del_mode_ignores_support"))]
pub fn del_mode(async_supported: bool) -> (r: DelMode)
    ensures
        r == del_mode_spec(async_supported),
{
    if async_supported {
        DelMode::Async
    } else {
        DelMode::Sync
    }
}

/// Mutation: the asynchronous delete is asked of every kernel.
#[cfg(feature = "mut_del_mode_ignores_support")]
pub fn del_mode(async_supported: bool) -> (r: DelMode)
    ensures
        r == del_mode_spec(async_supported),
{
    DelMode::Async
}

/// The delete command the kernel chose: the one thing `CtrlOps::delete` sends. Its mode is private and only [`del_command`] builds it, so no code can
/// send a mode the kernel did not pick for this kernel's support.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub struct DelCommand {
    mode: DelMode,
}

impl DelCommand {
    pub closed spec fn mode_spec(self) -> DelMode {
        self.mode
    }

    /// The mode this command deletes in.
    pub fn mode(&self) -> (r: DelMode)
        ensures
            r == self.mode_spec(),
    {
        self.mode
    }
}

/// The command for a kernel that does (`true`) or does not (`false`) have `DEL_DEV_ASYNC`: the only constructor of [`DelCommand`].
pub fn del_command(async_supported: bool) -> (r: DelCommand)
    ensures
        r.mode_spec() == del_mode_spec(async_supported),
{
    DelCommand { mode: del_mode(async_supported) }
}

pub open spec fn close_before_delete_spec(mode: DelMode) -> bool {
    mode == DelMode::Sync
}

/// Whether the daemon closes its char-device handle before the delete: a synchronous delete waits for the last handle, an asynchronous one runs while
/// the handle is open so the release happens in the daemon's own `close(2)`, outside the kernel's global mutex.
#[cfg(not(feature = "mut_teardown_closes_before_delete"))]
pub fn close_before_delete(mode: DelMode) -> (r: bool)
    ensures
        r == close_before_delete_spec(mode),
{
    match mode {
        DelMode::Sync => true,
        DelMode::Async => false,
    }
}

/// Mutation: the handle closes before every delete, so the kernel's put inside an asynchronous delete is the last one and the release runs under its mutex.
#[cfg(feature = "mut_teardown_closes_before_delete")]
pub fn close_before_delete(mode: DelMode) -> (r: bool)
    ensures
        r == close_before_delete_spec(mode),
{
    true
}

/// What a delete command's answer means.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum DelVerdict {
    /// The kernel took the delete (or the device was already gone).
    Issued,
    /// The kernel does not know the asynchronous opcode: ask with the synchronous one, counted.
    Unsupported,
    /// The wait for the release was interrupted (`-EINTR`): the kernel may have removed the device, so it is not deleted again; the release is polled.
    Interrupted,
    /// Any other failure: counted, retried by the teardown.
    Failed,
}

/// `-EOPNOTSUPP`: `ublk_drv.c`'s `default:` arm for an opcode it does not know.
pub const NEG_EOPNOTSUPP: i32 = -95;
pub const NEG_EINTR: i32 = -4;

pub open spec fn del_verdict_spec(mode: DelMode, res: i32) -> DelVerdict {
    if res >= 0 || res == NEG_ENOENT || res == NEG_ENODEV {
        DelVerdict::Issued
    } else if res == NEG_EINTR {
        DelVerdict::Interrupted
    } else if mode == DelMode::Async && res == NEG_EOPNOTSUPP {
        DelVerdict::Unsupported
    } else {
        DelVerdict::Failed
    }
}

#[cfg(not(feature = "mut_any_error_is_unsupported"))]
pub fn del_verdict(mode: DelMode, res: i32) -> (r: DelVerdict)
    ensures
        r == del_verdict_spec(mode, res),
{
    if res >= 0 || res == NEG_ENOENT || res == NEG_ENODEV {
        DelVerdict::Issued
    } else if res == NEG_EINTR {
        DelVerdict::Interrupted
    } else {
        match mode {
            DelMode::Async => {
                if res == NEG_EOPNOTSUPP {
                    DelVerdict::Unsupported
                } else {
                    DelVerdict::Failed
                }
            },
            DelMode::Sync => DelVerdict::Failed,
        }
    }
}

/// Mutation: every failed asynchronous delete falls back to the synchronous one.
#[cfg(feature = "mut_any_error_is_unsupported")]
pub fn del_verdict(mode: DelMode, res: i32) -> (r: DelVerdict)
    ensures
        r == del_verdict_spec(mode, res),
{
    if res >= 0 || res == NEG_ENOENT || res == NEG_ENODEV {
        DelVerdict::Issued
    } else if res == NEG_EINTR {
        DelVerdict::Interrupted
    } else {
        match mode {
            DelMode::Async => DelVerdict::Unsupported,
            DelMode::Sync => DelVerdict::Failed,
        }
    }
}

pub open spec fn deleted_spec(mode: DelMode, released: bool) -> bool {
    match mode {
        DelMode::Sync => true,
        DelMode::Async => released,
    }
}

/// Whether the device is deleted after its delete command was taken: a synchronous delete returns after the release; an asynchronous one is done
/// only once the kernel reports the device released (`released`), and only then are its slots and number reusable.
#[cfg(not(feature = "mut_async_delete_counts_as_deleted"))]
pub fn deleted(mode: DelMode, released: bool) -> (r: bool)
    ensures
        r == deleted_spec(mode, released),
{
    match mode {
        DelMode::Sync => true,
        DelMode::Async => released,
    }
}

/// Mutation: an asynchronous delete that was only issued counts as deleted.
#[cfg(feature = "mut_async_delete_counts_as_deleted")]
pub fn deleted(mode: DelMode, released: bool) -> (r: bool)
    ensures
        r == deleted_spec(mode, released),
{
    true
}

pub open spec fn issue_delete_spec(taken: bool) -> bool {
    !taken
}

/// Whether the teardown sends the delete command: only while the kernel has not taken one. The kernel frees a device's number at its release, so a
/// retry that sent the command again after the number was reused would delete the new device on it.
#[cfg(not(feature = "mut_reissue_delete_on_retry"))]
pub fn issue_delete(taken: bool) -> (r: bool)
    ensures
        r == issue_delete_spec(taken),
{
    !taken
}

/// Mutation: every retry sends the delete again.
#[cfg(feature = "mut_reissue_delete_on_retry")]
pub fn issue_delete(taken: bool) -> (r: bool)
    ensures
        r == issue_delete_spec(taken),
{
    true
}

pub proof fn thm_a_delete_the_kernel_took_is_never_issued_again(taken: bool, mode: DelMode, res: i32)
    ensures
        issue_delete_spec(taken) ==> !taken,
        // Liveness partner: the first delete is issued. An interrupted wait is its own verdict, in either mode.
        issue_delete_spec(false),
        res == NEG_EINTR ==> del_verdict_spec(mode, res) == DelVerdict::Interrupted,
{
}

pub proof fn thm_the_delete_mode_follows_the_kernel_and_the_handle_outlives_only_an_async_delete(supported: bool, mode: DelMode)
    ensures
        (del_mode_spec(supported) == DelMode::Async) <==> supported,
        close_before_delete_spec(mode) <==> (mode == DelMode::Sync),
        // Liveness partners: a kernel with the opcode deletes asynchronously with the handle open; one without deletes synchronously, handle closed first.
        del_mode_spec(true) == DelMode::Async && !close_before_delete_spec(DelMode::Async),
        del_mode_spec(false) == DelMode::Sync && close_before_delete_spec(DelMode::Sync),
{
}

pub proof fn thm_only_an_unknown_opcode_falls_back_to_the_synchronous_delete(mode: DelMode, res: i32)
    ensures
        del_verdict_spec(mode, res) == DelVerdict::Unsupported ==> mode == DelMode::Async && res == NEG_EOPNOTSUPP,
        (res >= 0 || res == NEG_ENOENT || res == NEG_ENODEV) ==> del_verdict_spec(mode, res) == DelVerdict::Issued,
        // Liveness partners: an asynchronous delete the kernel does not know falls back; any other failure is a failure.
        del_verdict_spec(DelMode::Async, NEG_EOPNOTSUPP) == DelVerdict::Unsupported,
        del_verdict_spec(DelMode::Sync, NEG_EOPNOTSUPP) == DelVerdict::Failed,
        (res < 0 && res != NEG_ENOENT && res != NEG_ENODEV && res != NEG_EOPNOTSUPP && res != NEG_EINTR) ==> del_verdict_spec(mode, res) == DelVerdict::Failed,
{
}

pub proof fn thm_an_async_delete_is_done_only_once_the_kernel_released_the_device(mode: DelMode, released: bool)
    ensures
        (deleted_spec(mode, released) && mode == DelMode::Async) ==> released,
        deleted_spec(DelMode::Sync, released),
        // Liveness partner: a released device is deleted whatever the mode.
        released ==> deleted_spec(mode, released),
{
}

pub const MAX_DEVICE_QUEUES: u16 = 4;

pub open spec fn queues_request_ok_spec(q: u16) -> bool {
    1 <= q && q <= MAX_DEVICE_QUEUES
}

/// Whether an export may ask for `q` ublk queues.
#[cfg(not(feature = "mut_queues_unbounded"))]
#[allow(clippy::manual_range_contains)] // verus! exec code: Verus does not reason about Range::contains
pub fn queues_request_ok(q: u16) -> (r: bool)
    ensures
        r == queues_request_ok_spec(q),
{
    1 <= q && q <= MAX_DEVICE_QUEUES
}

/// Mutation: any positive count is valid.
#[cfg(feature = "mut_queues_unbounded")]
pub fn queues_request_ok(q: u16) -> (r: bool)
    ensures
        r == queues_request_ok_spec(q),
{
    q >= 1
}

pub proof fn thm_a_queue_request_is_valid_only_between_one_and_the_cap(q: u16)
    ensures
        queues_request_ok_spec(q) <==> (1 <= q && q <= 4),
        // Liveness partner: every count from one to the cap is accepted.
        (q == 1 || q == 2 || q == 3 || q == 4) ==> queues_request_ok_spec(q),
{
}

pub proof fn thm_a_background_teardown_deletes_only_a_stopped_device_with_every_queue_removed(
    stopped: bool,
    dispatched: u64,
    removed: u64,
)
    ensures
        teardown_step_spec(stopped, dispatched, removed) == TeardownStep::Delete ==> stopped && removed >= dispatched,
        // Liveness partners: unstopped, it stops; stopped with every queue removed, it deletes.
        !stopped ==> teardown_step_spec(stopped, dispatched, removed) == TeardownStep::Stop,
        (stopped && removed >= dispatched) ==> teardown_step_spec(stopped, dispatched, removed) == TeardownStep::Delete,
{
}

pub proof fn thm_a_device_in_teardown_holds_its_slots_until_deleted(deleted: bool)
    ensures
        teardown_holds_slots_spec(deleted) <==> !deleted,
{
}

pub proof fn thm_the_teardown_wait_is_bounded_and_grows_to_its_cap(prev: u64)
    ensures
        BACKOFF_BASE_MS <= BACKOFF_CAP_MS,
{
}

pub proof fn thm_only_a_missing_device_counts_as_deleted(res: i32)
    ensures
        (res == NEG_ENOENT || res == NEG_ENODEV) <==> (res == -2 || res == -19),
{
}

} // verus!
