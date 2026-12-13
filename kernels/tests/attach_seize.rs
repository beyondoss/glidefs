//! `fence_kernel::attach_seize`: a granted attach stamps its own token as the volume's holder (never the lower stored one), and a newer stored
//! token rejects it leaving the holder alone. Red under `mut_seize_stamps_the_lower`.
use glidefs_kernels::fence_kernel::{Fence, PutMode, attach_seize};

#[test]
fn a_seizing_attach_stamps_its_own_token() {
    let a = attach_seize(1, 4, 7, 2, 0, 7, true);
    assert_eq!(a.fence, Fence::Grant);
    assert_eq!(
        (a.holder_generation, a.holder_lease_revision),
        (2, 0),
        "the holder is the new token, not the one it took from"
    );
    assert!(a.seize);
    assert_eq!(a.stamp, PutMode::IfMatch);
    let b = attach_seize(3, 1, 7, 3, 2, 7, false);
    assert_eq!(
        (
            b.fence,
            b.holder_generation,
            b.holder_lease_revision,
            b.seize,
            b.stamp
        ),
        (Fence::Grant, 3, 2, true, PutMode::Create)
    );
}

#[test]
fn a_re_attach_with_the_same_token_is_granted_without_a_seize() {
    let a = attach_seize(5, 7, 7, 5, 7, 7, true);
    assert_eq!(
        (
            a.fence,
            a.holder_generation,
            a.holder_lease_revision,
            a.seize
        ),
        (Fence::Grant, 5, 7, false)
    );
}

#[test]
fn a_newer_stored_token_rejects_and_stays_the_holder() {
    let a = attach_seize(4, 0, 7, 3, 9, 7, true);
    assert_eq!(
        (
            a.fence,
            a.holder_generation,
            a.holder_lease_revision,
            a.seize
        ),
        (Fence::Reject, 4, 0, false)
    );
}

/// An equal token writes nothing from the same holder and writes from another: every holder change moves `ver` (T4.14 (b)). Red under
/// `mut_attach_skips_holder_change`.
#[test]
fn an_equal_token_from_another_holder_writes_and_from_the_same_holder_does_not() {
    let same = attach_seize(5, 7, 7, 5, 7, 7, true);
    assert_eq!(
        (same.fence, same.seize, same.write),
        (Fence::Grant, false, false)
    );
    let other = attach_seize(5, 7, 7, 5, 7, 8, true);
    assert_eq!(
        (other.fence, other.seize, other.write),
        (Fence::Grant, false, true)
    );
    let rose = attach_seize(5, 7, 7, 5, 8, 7, true);
    assert_eq!((rose.seize, rose.write), (true, true));
    let refused = attach_seize(5, 7, 7, 4, 0, 8, true);
    assert_eq!((refused.fence, refused.write), (Fence::Reject, false));
}
