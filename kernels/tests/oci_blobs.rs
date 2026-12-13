//! `glidefs_kernels::oci_blobs` as the collector (`cli::gc::reconcile_oci_blobs`) calls it. Red under `mut_oci11_today` and `mut_oci11_ignores_config`.

use glidefs_kernels::gc_liveness::{FinalAction, GcAction};
use glidefs_kernels::oci_blobs::{blob_action, blob_delete, blob_named, manifest_digests};

/// OCI-11 (`mut_oci11_ignores_config`): a manifest names its config and every layer, in that order.
#[test]
fn a_manifest_names_its_config_and_every_layer() {
    let mut all = vec![b"old".to_vec()];
    manifest_digests(
        &mut all,
        b"cfg".to_vec(),
        &mut vec![b"l1".to_vec(), b"l2".to_vec()],
    );
    assert_eq!(
        all,
        vec![
            b"old".to_vec(),
            b"cfg".to_vec(),
            b"l1".to_vec(),
            b"l2".to_vec()
        ]
    );
}

/// OCI-11 (`mut_oci11_today`): a listed blob is named exactly when a manifest lists its digest; a named one is neither claimed nor deleted,
/// an unnamed one with nothing blocking is claimed and deleted, and an incomplete scan holds everything.
#[test]
fn an_unnamed_blob_is_reclaimed_and_a_named_one_is_kept() {
    let all = vec![b"cfg".to_vec(), b"l1".to_vec()];
    assert!(blob_named(&all, b"cfg"));
    assert!(blob_named(&all, b"l1"));
    assert!(!blob_named(&all, b"l2"));
    assert!(!blob_named(&all, b"cf"));
    assert!(!blob_named(&[], b"l1"));

    assert_eq!(blob_action(true, true, false, true, true), GcAction::Keep);
    assert_eq!(blob_action(false, true, false, true, true), GcAction::Claim);
    assert_eq!(
        blob_action(false, true, false, false, false),
        GcAction::Mark
    );
    assert_eq!(blob_action(false, true, true, true, true), GcAction::Wait);
    assert_eq!(blob_action(false, false, false, true, true), GcAction::Hold);
    assert_eq!(blob_delete(true, false, true, true), FinalAction::Release);
    assert_eq!(blob_delete(true, false, false, true), FinalAction::Delete);
    assert_eq!(blob_delete(true, true, false, true), FinalAction::Release);
    assert_eq!(blob_delete(true, false, false, false), FinalAction::Release);
}

/// OCI-11 (`mut_oci11_blob_scan_skips_manifests`): a collector pass over an `oci/` blob reads the OCI manifests (theorem G's root scan, with
/// a blob's one root class), then is done; a pack pass reads snapshots then manifests.
#[test]
fn a_blob_pass_scans_the_oci_manifests() {
    use glidefs_kernels::gc_liveness::{Kind, Root, scan_after};
    assert_eq!(scan_after(Kind::Blob, None), Some(Root::Manifests));
    assert_eq!(scan_after(Kind::Blob, Some(Root::Manifests)), None);
    assert_eq!(scan_after(Kind::Pack, None), Some(Root::Snapshots));
}
