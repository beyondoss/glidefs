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
    assert_ne!(epoch_token(0), 0, "0 is what a pool no copy touched reads: a first copy writing it would not move the epoch");
    assert_eq!(epoch_token(42), 42);
}
