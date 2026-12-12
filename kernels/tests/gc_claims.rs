//! `gc_liveness`: a collector removes only its own claim (a newer collector never clears an older one's, even after its own delete: a paused
//! collector still holds an unchecked decision to delete), and a marker whose holder cannot publish is reclaimed when a newer holder took the
//! volume or the store answered the volume's definition absent. Red under `mut_clears_stale_claim` and `mut_marker_never_reclaimed`.
use glidefs_kernels::gc_liveness::{claim_removable, holder_of, marker_reclaimable, Def, Holder};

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
        assert!(marker_reclaimable(Some((2, 0)), Holder::Volume, def, (1, 5)), "a newer generation");
        assert!(marker_reclaimable(Some((1, 6)), Holder::Volume, def, (1, 5)), "the same generation, a newer lease");
        assert!(!marker_reclaimable(Some((1, 5)), Holder::Volume, def, (1, 5)), "the holder's own stamp");
        assert!(!marker_reclaimable(Some((1, 4)), Holder::Volume, def, (1, 5)), "an older stamp");
        assert!(!marker_reclaimable(Some((0, 9)), Holder::Volume, def, (1, 5)));
    }
}

#[test]
fn a_marker_on_a_volume_with_no_manifest_is_reclaimed_only_when_the_definition_is_absent() {
    assert!(marker_reclaimable(None, Holder::Volume, Def::Absent, (1, 0)), "the volume is gone");
    assert!(!marker_reclaimable(None, Holder::Volume, Def::Found, (1, 0)), "the volume exists: its holder may yet publish");
    assert!(!marker_reclaimable(None, Holder::Volume, Def::Unknown, (1, 0)), "a store that did not answer is never 'gone'");
}

/// Red under `mut_scratch_marker_reclaimable`: a base or a bless scratch cache has no definition, so no manifest is "not published yet"
/// whatever the definition read says; an unknown shape blocks always.
#[test]
fn a_holder_with_no_definition_keeps_its_marker_until_it_is_superseded() {
    for def in [Def::Found, Def::Absent, Def::Unknown] {
        for holder in [Holder::Base, Holder::Scratch] {
            assert!(!marker_reclaimable(None, holder, def, (0, 0)), "{holder:?}: not published yet, not gone");
            assert!(marker_reclaimable(Some((1, 0)), holder, def, (0, 0)), "{holder:?}: superseded");
        }
        assert!(!marker_reclaimable(None, Holder::Unknown, def, (0, 0)));
        assert!(!marker_reclaimable(Some((9, 9)), Holder::Unknown, def, (0, 0)));
    }
}

#[test]
fn every_name_a_writer_puts_markers_under_has_a_kind() {
    assert_eq!(holder_of(b"vm1"), Holder::Volume);
    assert_eq!(holder_of(b"bases/img"), Holder::Base);
    assert_eq!(holder_of(b"bless-oci-img"), Holder::Scratch);
    assert_eq!(holder_of(b"bless-erofs-img"), Holder::Scratch);
    for bad in [&b""[..], b"bases/", b"bases/a/b", b"bless-oci-", b"a/b", b"/a", b"a b"] {
        assert_eq!(holder_of(bad), Holder::Unknown, "{:?}", String::from_utf8_lossy(bad));
    }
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
