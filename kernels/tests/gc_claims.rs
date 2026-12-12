//! `gc_liveness`: a collector removes only its own claim (a newer collector never clears an older one's, even after its own delete: a paused
//! collector still holds an unchecked decision to delete), and a marker whose holder cannot publish is reclaimed when a newer holder took the
//! volume or the store answered the volume's definition absent. Red under `mut_clears_stale_claim` and `mut_marker_never_reclaimed`.
use glidefs_kernels::gc_liveness::{claim_removable, marker_reclaimable, Def};

#[test]
fn a_collector_removes_only_its_own_claim() {
    for after_own_delete in [false, true] {
        assert!(claim_removable(7, 7, after_own_delete));
        assert!(!claim_removable(7, 9, after_own_delete), "a newer collector does not clear an older one's claim (after_own_delete={after_own_delete})");
        assert!(!claim_removable(9, 7, after_own_delete), "an older collector does not clear a newer one's claim");
    }
}

#[test]
fn a_marker_under_a_newer_holder_is_reclaimed() {
    for def in [Def::Found, Def::Absent, Def::Unknown] {
        assert!(marker_reclaimable(Some((2, 0)), def, (1, 5)), "a newer generation");
        assert!(marker_reclaimable(Some((1, 6)), def, (1, 5)), "the same generation, a newer lease");
        assert!(!marker_reclaimable(Some((1, 5)), def, (1, 5)), "the holder's own stamp");
        assert!(!marker_reclaimable(Some((1, 4)), def, (1, 5)), "an older stamp");
        assert!(!marker_reclaimable(Some((0, 9)), def, (1, 5)));
    }
}

#[test]
fn a_marker_on_a_volume_with_no_manifest_is_reclaimed_only_when_the_definition_is_absent() {
    assert!(marker_reclaimable(None, Def::Absent, (1, 0)), "the volume is gone");
    assert!(!marker_reclaimable(None, Def::Found, (1, 0)), "the volume exists: its holder may yet publish");
    assert!(!marker_reclaimable(None, Def::Unknown, (1, 0)), "a store that did not answer is never 'gone'");
}

/// The writer's HEAD after a free claims listing: a pack that is there commits; one that is gone is uploaded again until
/// `attempts::Site::PackReupload` is spent, then the writer gives up. Red under `mut_skip_post_claim_head` (an absent pack commits).
#[test]
fn a_pack_gone_after_the_claims_listing_is_uploaded_again_then_fails_loud() {
    use glidefs_kernels::attempts::{bound, Site};
    use glidefs_kernels::gc_liveness::{head_verdict, HeadVerdict};
    for failed in 0..=bound(Site::PackReupload) + 1 {
        assert_eq!(head_verdict(true, failed), HeadVerdict::Commit, "present, failed={failed}");
    }
    for failed in 1..bound(Site::PackReupload) {
        assert_eq!(head_verdict(false, failed), HeadVerdict::Reupload, "absent, failed={failed}");
    }
    assert_eq!(head_verdict(false, bound(Site::PackReupload)), HeadVerdict::GiveUp);
    assert_eq!(head_verdict(false, bound(Site::PackReupload) + 1), HeadVerdict::GiveUp);
}
