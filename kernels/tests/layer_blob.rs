//! `glidefs_kernels::layer_blob` as `oci::pull` calls it. Red under `mut_oci12_today`.

use glidefs_kernels::layer_blob::{Blob, blob_verdict};

/// OCI-12: only the blob the manifest names, read to its end, is accepted; and it always is.
#[test]
fn only_the_blob_the_manifest_names_is_accepted() {
    assert_eq!(blob_verdict(true, 3, 3, b"sha256:aa", b"sha256:aa"), Blob::Accept);
    assert_eq!(blob_verdict(true, 0, 0, b"sha256:aa", b"sha256:aa"), Blob::Accept);
    assert_eq!(blob_verdict(false, 3, 3, b"sha256:aa", b"sha256:aa"), Blob::Unread);
    assert_eq!(blob_verdict(true, 2, 3, b"sha256:aa", b"sha256:aa"), Blob::WrongSize);
    assert_eq!(blob_verdict(true, 4, 3, b"sha256:aa", b"sha256:aa"), Blob::WrongSize);
    assert_eq!(blob_verdict(true, u64::MAX, -1, b"sha256:aa", b"sha256:aa"), Blob::WrongSize);
    assert_eq!(blob_verdict(true, 3, 3, b"sha256:ab", b"sha256:aa"), Blob::WrongDigest);
    assert_eq!(blob_verdict(true, 3, 3, b"sha256:aa", b"sha256:aaa"), Blob::WrongDigest);
}
