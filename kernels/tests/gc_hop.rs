//! `gc_hop` (Theorem H): a pass trusts its second scan only if no copy moved the epoch while it ran. Red under `mut_hop_today` (a pass
//! that trusts its scan whatever landed: the collector that deleted a pack the last fork of a chain named).
use glidefs_kernels::gc_hop::{epoch_stable, epoch_token};

#[test]
fn a_pass_is_trusted_only_if_the_epoch_stood_still() {
    assert!(epoch_stable(0, 0), "no copy ever landed");
    assert!(epoch_stable(7, 7), "none landed during the scan");
    assert!(!epoch_stable(7, 8), "a copy landed during the scan");
    assert!(!epoch_stable(0, 5), "the first copy landed during the scan");
}

#[test]
fn a_copy_never_writes_the_untouched_token() {
    assert_ne!(
        epoch_token(0),
        0,
        "0 is what a pool no copy touched reads: a first copy writing it would not move the epoch"
    );
    assert_eq!(epoch_token(42), 42);
}

use glidefs_kernels::gc_hop::{Fence, publish_fence, unfenced_after_cut, unfenced_on_open};

#[test]
fn a_cut_whose_bump_failed_owes_the_epoch_whatever_its_take_back_did() {
    assert!(
        unfenced_after_cut(false),
        "a failed bump leaves a root the epoch never covered (the take-back delete may not be confirmed)"
    );
    assert!(!unfenced_after_cut(true));
}

#[test]
fn a_store_opened_on_an_existing_head_owes_the_epoch() {
    assert!(
        unfenced_on_open(true),
        "the process that held the head may have died between a landing and its bump"
    );
    assert!(
        !unfenced_on_open(false),
        "a new head has no root of its own"
    );
}

#[test]
fn a_head_that_owes_a_bump_moves_the_epoch_before_it_publishes_and_publishes_nothing_if_it_cannot()
{
    assert_eq!(publish_fence(false, None), Fence::Publish);
    assert_eq!(publish_fence(true, None), Fence::BumpFirst);
    assert_eq!(publish_fence(true, Some(true)), Fence::Publish);
    assert_eq!(publish_fence(true, Some(false)), Fence::Refuse);
}

#[test]
fn a_snapshot_whose_take_back_is_owed_is_not_visible() {
    use glidefs_kernels::gc_hop::snapshot_visible;
    assert!(
        !snapshot_visible(true),
        "a refused snapshot is listed or forkable while its delete is owed"
    );
    assert!(snapshot_visible(false));
}
