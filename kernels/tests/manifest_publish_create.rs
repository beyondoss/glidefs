//! `manifest_publish::absent_after_refusal` (P1 gfs-create-409-manifest-gone). Red under `mut_create_conflict_is_gone`.
use glidefs_kernels::manifest_publish::{AbsentVerdict, Mode, absent_after_refusal};

/// S3 can refuse a create-only PUT with 409 while the key is absent. With no tomb that is a retryable conflict, never a purge; a real purge (a
/// tomb, or a conditional PUT whose version was deleted) still abandons.
#[test]
fn a_create_only_conflict_with_an_absent_object_is_retried_not_a_purge() {
    assert_eq!(absent_after_refusal(Mode::CreateOnly, false), AbsentVerdict::Retry);
    assert_eq!(absent_after_refusal(Mode::CreateOnly, true), AbsentVerdict::Purged, "a tomb names the purge");
    assert_eq!(absent_after_refusal(Mode::Conditional, false), AbsentVerdict::Purged, "a version existed and is gone");
    assert_eq!(absent_after_refusal(Mode::Conditional, true), AbsentVerdict::Purged);
}
