//! Which block-queue parameters an NBD device is tuned with, as a pure decision proven with Verus. Called by `glidefs`'s `block/nbd/mod.rs`
//! (`add_device`, through `tune_queue`).
//!
//! * [`queue_tuning`]: the two sysfs parameters written under `/sys/block/nbdN/queue` once after the device registers: [`WBT_LAT_USEC`] (writeback
//!   throttling off: its default 2 ms target is too aggressive for a userspace block device) and [`SCHEDULER`] (`none`: glidefs orders its own I/O).
//!   A [`QueueParam`] has a private field and only `queue_tuning` builds one, so the sysfs write takes a parameter the kernel named and no other.
//!
//! Theorem (the row's whole text): [`thm_the_tuning_set_is_exactly_the_throttle_and_the_scheduler`]: the set is two distinct parameters, `WBT_LAT_USEC`
//! and `SCHEDULER`, so a write is never to a third file, never twice to one, and neither is skipped (liveness partner in the same theorem).
//! It does NOT say the kernel accepts the write (a refused one is counted by `tune_queue`) nor what the file names are: `name`/`value` are the
//! unverified table the tests pin.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_nbd_tuning_set_drops_scheduler` must go red, and glidefs
//! `nbd::tests::an_nbd_device_is_tuned_with_the_throttle_off_and_no_scheduler` fail): the scheduler is not tuned.

use vstd::prelude::*;

verus! {

pub const WBT_LAT_USEC: u8 = 0;
pub const SCHEDULER: u8 = 1;

/// One parameter of the tuning set; built only by [`queue_tuning`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct QueueParam {
    id: u8,
}

impl QueueParam {
    pub closed spec fn id_spec(self) -> u8 {
        self.id
    }

    pub fn id(&self) -> (r: u8)
        ensures
            r == self.id_spec(),
    {
        self.id
    }
}

#[cfg(not(feature = "mut_nbd_tuning_set_drops_scheduler"))]
pub fn queue_tuning() -> (r: [QueueParam; 2])
    ensures
        r[0].id_spec() == WBT_LAT_USEC,
        r[1].id_spec() == SCHEDULER,
{
    [QueueParam { id: WBT_LAT_USEC }, QueueParam { id: SCHEDULER }]
}

/// Mutation: the throttle is written twice and the scheduler never.
#[cfg(feature = "mut_nbd_tuning_set_drops_scheduler")]
pub fn queue_tuning() -> (r: [QueueParam; 2])
    ensures
        r[0].id_spec() == WBT_LAT_USEC,
        r[1].id_spec() == SCHEDULER,
{
    [QueueParam { id: WBT_LAT_USEC }, QueueParam { id: WBT_LAT_USEC }]
}

pub proof fn thm_the_tuning_set_is_exactly_the_throttle_and_the_scheduler(r: [QueueParam; 2])
    requires
        r[0].id_spec() == WBT_LAT_USEC,
        r[1].id_spec() == SCHEDULER,
    ensures
        r[0].id_spec() != r[1].id_spec(),
        forall|i: int| 0 <= i < 2 ==> r[i].id_spec() == WBT_LAT_USEC || r[i].id_spec() == SCHEDULER,
        exists|i: int| 0 <= i < 2 && r[i].id_spec() == WBT_LAT_USEC,
        exists|i: int| 0 <= i < 2 && r[i].id_spec() == SCHEDULER,
{
    assert(r[0].id_spec() == WBT_LAT_USEC);
    assert(r[1].id_spec() == SCHEDULER);
}

} // verus!

/// The sysfs file name and the value written for a parameter.
pub fn param_file(p: &QueueParam) -> (&'static str, &'static str) {
    if p.id() == WBT_LAT_USEC {
        ("wbt_lat_usec", "0")
    } else {
        ("scheduler", "none")
    }
}
