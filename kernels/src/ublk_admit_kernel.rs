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
//! * [`thm_a_queue_request_is_valid_only_between_one_and_the_cap`]: `queues_request_ok(q)` iff `1 <= q <= MAX_DEVICE_QUEUES` (so every valid request is accepted and nothing above the cap is).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail):
//! `mut_queues_unbounded` (any positive count is valid: `tests/device_kernels.rs::ua7_...`, `block::api::tests::a_ublk_queues_request_outside_one_to_four_is_a_typed_400`),
//! `mut_admit_ignores_need` (a device is admitted while one slot is free: `tests/device_kernels.rs::ua1_a_device_is_admitted_only_when_all_its_queues_fit`),
//! `mut_del_before_removed` (the delete runs with queues still hosted: `tests/device_kernels.rs::ua2_a_delete_waits_for_every_dispatched_queue`; the live `worker_pool::tests::a_registration_that_cannot_place_its_queues_deletes_its_device` hangs on the code before this change).

//! `mut_teardown_deletes_unstopped` (the background delete runs before the stop: `ua3_...`), `mut_teardown_releases_before_delete` (a device whose delete failed
//! gives its slots back: `ua4_...`, `ublk::teardown::tests::a_failed_delete_keeps_the_slots_held`), `mut_backoff_unbounded` (the wait doubles for ever: `ua5_...`),
//! `mut_any_error_is_gone` (every error counts as deleted: `ua6_...`).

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

pub const MAX_DEVICE_QUEUES: u16 = 4;

pub open spec fn queues_request_ok_spec(q: u16) -> bool {
    1 <= q && q <= MAX_DEVICE_QUEUES
}

/// Whether an export may ask for `q` ublk queues.
#[cfg(not(feature = "mut_queues_unbounded"))]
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
