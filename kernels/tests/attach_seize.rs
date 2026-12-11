//! `fence_kernel::attach_seize`: a granted attach stamps its own token as the volume's holder (never the lower stored one), and a newer stored
//! token rejects it leaving the holder alone. Red under `mut_seize_stamps_the_lower`.
use glidefs_kernels::fence_kernel::{attach_seize, Fence, PutMode};

#[test]
fn a_seizing_attach_stamps_its_own_token() {
    let a = attach_seize(1, 4, 2, 0, true);
    assert_eq!(a.fence, Fence::Grant);
    assert_eq!((a.holder_generation, a.holder_lease_revision), (2, 0), "the holder is the new token, not the one it took from");
    assert!(a.seize);
    assert_eq!(a.stamp, PutMode::IfMatch);
    let b = attach_seize(3, 1, 3, 2, false);
    assert_eq!((b.fence, b.holder_generation, b.holder_lease_revision, b.seize, b.stamp), (Fence::Grant, 3, 2, true, PutMode::Create));
}

#[test]
fn a_re_attach_with_the_same_token_is_granted_without_a_seize() {
    let a = attach_seize(5, 7, 5, 7, true);
    assert_eq!((a.fence, a.holder_generation, a.holder_lease_revision, a.seize), (Fence::Grant, 5, 7, false));
}

#[test]
fn a_newer_stored_token_rejects_and_stays_the_holder() {
    let a = attach_seize(4, 0, 3, 9, true);
    assert_eq!((a.fence, a.holder_generation, a.holder_lease_revision, a.seize), (Fence::Reject, 4, 0, false));
}
