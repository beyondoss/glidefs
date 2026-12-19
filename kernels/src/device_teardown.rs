//! When an export may leave the router's map, as a pure decision proven with Verus.
//! Called by `glidefs`'s `block/router.rs` (`remove_export`).
//!
//! * [`leaves_after_device`] (`ExportRouter::remove_export`): an export leaves the map (its handler closes, the teardown runs) only once the kernel
//!   block device that serves it is gone. A device that could not be removed keeps the export in the map: the guest still has a device, a
//!   closed handler would fail its I/O, and a retry removes the device again. [`thm_an_export_leaves_only_with_its_device_gone`] states it;
//!   [`lemma_a_retry_that_removes_the_device_lets_the_export_leave`] is the liveness partner.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail): `mut_device_removal_forgiven`
//! (a failed device removal lets the export leave: `router::tests::an_export_whose_device_cannot_be_removed_stays_and_the_retry_removes_it`).

use vstd::prelude::*;

verus! {

#[cfg(not(feature = "mut_device_removal_forgiven"))]
pub open spec fn leaves_spec(device_gone: bool) -> bool {
    device_gone
}

/// Mutation (today's behaviour): the export leaves whatever became of its device.
#[cfg(feature = "mut_device_removal_forgiven")]
pub open spec fn leaves_spec(device_gone: bool) -> bool {
    true
}

pub fn leaves_after_device(device_gone: bool) -> (leave: bool)
    ensures
        leave == leaves_spec(device_gone),
        leave ==> device_gone,
        device_gone ==> leave,
{
    if cfg!(feature = "mut_device_removal_forgiven") {
        return true;
    }
    device_gone
}

pub proof fn thm_an_export_leaves_only_with_its_device_gone(device_gone: bool)
    ensures
        leaves_spec(device_gone) ==> device_gone,
{
}

pub proof fn lemma_a_retry_that_removes_the_device_lets_the_export_leave()
    ensures
        leaves_spec(true),
{
}

} // verus!
