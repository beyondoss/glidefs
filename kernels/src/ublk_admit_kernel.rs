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
//! Theorems (the rows' whole text, no bound on the counters):
//! * [`thm_an_admitted_device_fits_the_pool`]: `admit` implies `held + need <= capacity`; liveness: whenever it fits, it is admitted.
//! * [`thm_a_device_is_deleted_only_after_every_dispatched_queue_is_removed`]: `del_may_run` implies `removed >= dispatched`; liveness: once
//!   every dispatched queue is removed the delete runs.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail):
//! `mut_admit_ignores_need` (a device is admitted while one slot is free: `tests/device_kernels.rs::ua1_a_device_is_admitted_only_when_all_its_queues_fit`),
//! `mut_del_before_removed` (the delete runs with queues still hosted: `tests/device_kernels.rs::ua2_a_delete_waits_for_every_dispatched_queue`; the live `worker_pool::tests::a_registration_that_cannot_place_its_last_queue_deletes_its_device` hangs on the code before this change).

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

} // verus!
