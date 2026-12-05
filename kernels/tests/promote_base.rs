//! `glidefs_kernels::promote_base::promote_verdict` as `promote_snapshot_to_base` calls it. Red under `mut_oci10_today`.

use glidefs_kernels::promote_base::{Promote, promote_verdict};

/// OCI-10 (`mut_oci10_today`): a base that holds another manifest is a conflict; the same bytes are already there; no base is published.
#[test]
fn a_base_holding_another_manifest_is_a_conflict() {
    assert_eq!(promote_verdict(None, b"snap"), Promote::Publish);
    assert_eq!(promote_verdict(Some(b"snap"), b"snap"), Promote::AlreadyThere);
    assert_eq!(promote_verdict(Some(b"other"), b"snap"), Promote::Conflict);
    assert_eq!(promote_verdict(Some(b"sna"), b"snap"), Promote::Conflict);
    assert_eq!(promote_verdict(Some(b""), b"snap"), Promote::Conflict);
}

/// OCI-8 (`mut_oci8_today`): a bless publishes into a free name, is a no-op for identical bytes and never replaces another base.
#[test]
fn a_bless_never_replaces_another_base() {
    use glidefs_kernels::promote_base::bless_verdict;
    assert_eq!(bless_verdict(None, b"ours"), Promote::Publish);
    assert_eq!(bless_verdict(Some(b"ours"), b"ours"), Promote::AlreadyThere);
    assert_eq!(bless_verdict(Some(b"theirs"), b"ours"), Promote::Conflict);
    assert_eq!(bless_verdict(Some(b""), b"ours"), Promote::Conflict);
}
