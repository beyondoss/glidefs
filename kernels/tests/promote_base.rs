//! `glidefs_kernels::promote_base::promote_verdict` as `promote_snapshot_to_base` calls it. Red under `mut_oci10_today`.

use glidefs_kernels::promote_base::{Promote, promote_verdict};

/// OCI-10 (`mut_oci10_today`): a base that holds another manifest is a conflict; the same bytes are already there; no base is published.
#[test]
fn a_base_holding_another_manifest_is_a_conflict() {
    assert_eq!(promote_verdict(None, b"snap"), Promote::Publish);
    assert_eq!(
        promote_verdict(Some(b"snap"), b"snap"),
        Promote::AlreadyThere
    );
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

/// A scratch bless claims its base name, publishes only `If-Match` on its own claim, and a collector deletes only that claim. Red under
/// `mut_bless_put_plain` (the publish is a plain PUT, which lands over a name the collector already reaped).
mod claim {
    use glidefs_kernels::promote_base::{
        Claim, Put, Reap, Slot, bless_put, claim_verdict, reap_verdict,
    };

    fn writes(p: Put) -> bool {
        matches!(p, Put::CreateOnly | Put::IfMatchClaim | Put::Overwrite)
    }

    #[test]
    fn a_scratch_publishes_only_over_its_own_claim_and_conditionally() {
        assert_eq!(
            bless_put(Slot::Claimed(7), Some(7)),
            Put::IfMatchClaim,
            "a plain PUT lands over a reaped name"
        );
        assert_eq!(bless_put(Slot::Claimed(8), Some(7)), Put::Conflict);
        assert_eq!(
            bless_put(Slot::Free, Some(7)),
            Put::Refused,
            "the claim is gone: nothing is written, whenever the bless woke"
        );
        assert_eq!(
            bless_put(Slot::Base { same: true }, Some(7)),
            Put::AlreadyThere
        );
        assert_eq!(
            bless_put(Slot::Base { same: false }, Some(7)),
            Put::Conflict
        );
        for slot in [
            Slot::Free,
            Slot::Claimed(7),
            Slot::Claimed(8),
            Slot::Base { same: true },
            Slot::Base { same: false },
        ] {
            let v = bless_put(slot, Some(7));
            assert!(
                !writes(v) || (v == Put::IfMatchClaim && slot == Slot::Claimed(7)),
                "{slot:?} -> {v:?}"
            );
        }
    }

    #[test]
    fn a_bless_with_no_scratch_still_creates_only_into_a_free_name() {
        assert_eq!(bless_put(Slot::Free, None), Put::CreateOnly);
        for slot in [
            Slot::Claimed(7),
            Slot::Base { same: true },
            Slot::Base { same: false },
        ] {
            assert!(!writes(bless_put(slot, None)), "{slot:?}");
        }
    }

    #[test]
    fn a_name_holding_another_blesss_claim_is_taken_and_a_base_needs_no_claim() {
        assert_eq!(claim_verdict(Slot::Free, 7), Claim::Create);
        assert_eq!(claim_verdict(Slot::Claimed(7), 7), Claim::Resume);
        assert_eq!(claim_verdict(Slot::Claimed(8), 7), Claim::Taken);
        assert_eq!(claim_verdict(Slot::Base { same: false }, 7), Claim::Settled);
    }

    #[test]
    fn the_reaper_deletes_only_the_claim_of_the_token_it_is_given() {
        assert_eq!(reap_verdict(Slot::Claimed(7), 7), Reap::Delete);
        assert_eq!(reap_verdict(Slot::Claimed(8), 7), Reap::Leave);
        assert_eq!(reap_verdict(Slot::Free, 7), Reap::Leave);
        assert_eq!(reap_verdict(Slot::Base { same: true }, 7), Reap::Leave);
    }

    #[test]
    fn a_claim_is_reapable_exactly_when_its_scratch_markers_are() {
        use glidefs_kernels::gc_liveness::{
            Def, Holder, REAP_MARGIN_MS, SCRATCH_MARKER_TTL_MS, claim_reapable,
            marker_reclaimable_at,
        };
        let born = 1_000_000_000u64;
        let token = born << 16 | 1;
        let dead = born + SCRATCH_MARKER_TTL_MS + REAP_MARGIN_MS;
        for now in [born, born + SCRATCH_MARKER_TTL_MS, dead - 1, dead, dead + 1] {
            assert_eq!(
                claim_reapable(token, now),
                marker_reclaimable_at(None, Holder::Scratch, Def::Found, (token, 0), now),
                "now = {now}"
            );
        }
        assert!(!claim_reapable(token, dead - 1) && claim_reapable(token, dead));
    }
}
