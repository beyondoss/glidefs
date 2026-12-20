//! `gc_liveness`: a collector removes only its own claim (a newer collector never clears an older one's, even after its own delete: a paused
//! collector still holds an unchecked decision to delete), and a marker whose holder cannot publish is reclaimed when a newer holder took the
//! volume or the store answered the volume's definition absent. Red under `mut_clears_stale_claim` and `mut_marker_never_reclaimed`.
use glidefs_kernels::gc_liveness::{
    claim_removable, creating_age, creating_first_seen, creating_head_reapable, holder_of, marker_reclaimable, marker_reclaimable_at, scratch_marker_expired, stamp_source, Def, Holder, StampSource, REAP_MARGIN_MS,
    SCRATCH_MARKER_TTL_MS, CREATING_REAP_MS,
};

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

/// Red under `mut_scratch_reclaim_unexpired`: a scratch cache's marker with no manifest is reclaimed only once its bless token is older than the
/// TTL plus the clock margin; a younger one (its bless may still publish) blocks, whatever the definition read says.
#[test]
fn a_scratch_marker_is_reclaimed_only_after_its_bless_is_dead() {
    let born_ms = 1_000_000_000u64;
    let token = (born_ms << 16 | 3, 0);
    let dead_at = born_ms + SCRATCH_MARKER_TTL_MS + REAP_MARGIN_MS;
    for def in [Def::Found, Def::Absent, Def::Unknown] {
        assert!(!marker_reclaimable_at(None, Holder::Scratch, def, token, born_ms), "just born");
        assert!(!marker_reclaimable_at(None, Holder::Scratch, def, token, born_ms + SCRATCH_MARKER_TTL_MS), "past the TTL but inside the margin");
        assert!(!marker_reclaimable_at(None, Holder::Scratch, def, token, dead_at - 1));
        assert!(marker_reclaimable_at(None, Holder::Scratch, def, token, dead_at), "dead: its crashed bless's pack stops being pinned");
        // Only a scratch with no manifest: a base, a volume with a definition and an unknown shape keep their rules.
        assert!(!marker_reclaimable_at(None, Holder::Base, Def::Found, token, dead_at + 1));
        assert!(!marker_reclaimable_at(None, Holder::Unknown, def, token, dead_at + 1));
        assert!(!marker_reclaimable_at(None, Holder::Volume, Def::Found, token, dead_at + 1));
    }
    assert!(scratch_marker_expired(token.0, born_ms + SCRATCH_MARKER_TTL_MS) && !scratch_marker_expired(token.0, born_ms + SCRATCH_MARKER_TTL_MS - 1));
    assert!(!marker_reclaimable_at(None, Holder::Scratch, Def::Found, token, 5), "a clock before the margin never reclaims");
    // The rules of `marker_reclaimable` stand: a newer stamp reclaims at any time.
    assert!(marker_reclaimable_at(Some((9, 9)), Holder::Volume, Def::Found, (1, 0), 0) == marker_reclaimable(Some((9, 9)), Holder::Volume, Def::Found, (1, 0)));
}

/// Red under `mut_holder_stamp_all_heads`: a volume's stamp is its head, a base's its manifest object, a scratch cache and an unknown shape have none.
#[test]
fn a_holders_stamp_is_read_where_it_is_kept() {
    assert_eq!(stamp_source(holder_of(b"vol1")), StampSource::Head);
    assert_eq!(stamp_source(holder_of(b"bases/img")), StampSource::Manifest);
    assert_eq!(stamp_source(holder_of(b"bless-oci-img")), StampSource::Nowhere);
    assert_eq!(stamp_source(holder_of(b"bless-erofs-img")), StampSource::Nowhere);
    assert_eq!(stamp_source(holder_of(b"layers/x/y")), StampSource::Nowhere);
}

/// Red under `mut_creating_reaped_early`: only a `Creating` head older than a lease plus the margin is reaped; a `Live` one never.
#[test]
fn only_a_stale_creating_head_is_reaped() {
    assert!(!creating_head_reapable(true, 0));
    assert!(!creating_head_reapable(true, CREATING_REAP_MS - 1));
    assert!(creating_head_reapable(true, CREATING_REAP_MS));
    assert!(!creating_head_reapable(false, CREATING_REAP_MS * 100), "a Live or Purging head is never reaped");
}

/// Red under `mut_creating_seen_forgotten`: a head a run first saw at `t` is first seen at `t` by every later run, so its age grows across runs
/// and it is reaped at `t + CREATING_REAP_MS`, never before; a head no run recorded is first seen now (age 0, not reaped on first sight).
#[test]
fn a_creating_head_first_seen_by_one_run_ages_in_the_next() {
    let t = 1_000_000;
    for now in [t, t + 1, t + CREATING_REAP_MS - 1, t + CREATING_REAP_MS, t + CREATING_REAP_MS * 10] {
        let first = creating_first_seen(Some(t), now);
        assert_eq!(first, t, "the recorded first sight stands at {now}");
        assert_eq!(creating_head_reapable(true, creating_age(first, now)), now >= t + CREATING_REAP_MS, "at {now}");
    }
    let unseen = creating_first_seen(None, t);
    assert_eq!(unseen, t);
    assert!(!creating_head_reapable(true, creating_age(unseen, t)), "no head is reaped on first sight");
    assert_eq!(creating_age(t + 5, t), 0, "a clock that stepped back reads as just seen");
}

/// The upload's pack-id retry is the attempts kernel's: a writer that finds every id it tries claimed uploads exactly `bound(PackId)` ids and then
/// gives up (never more), and at each step `upload_verdict` and `next_try` say the same. Red under `mut_attempts_off_by_one` and
/// `mut_attempts_unbounded` (the loop's end is the kernel's).
#[test]
fn a_writer_whose_every_pack_id_is_claimed_tries_the_bound_and_gives_up() {
    use glidefs_kernels::attempts::{bound, next_try, Next, Site};
    use glidefs_kernels::gc_liveness::{upload_verdict, Slot, UploadVerdict};
    let max = bound(Site::PackId);
    let mut ids = 0;
    let mut attempt = 0;
    loop {
        ids += 1;
        let verdict = upload_verdict(Slot::Claimed, attempt, max);
        assert_eq!(verdict == UploadVerdict::FreshId, next_try(Site::PackId, attempt + 1, true) == Next::Again, "attempt {attempt}");
        match verdict {
            UploadVerdict::FreshId => attempt += 1,
            UploadVerdict::GiveUp => break,
            UploadVerdict::Proceed => panic!("a claimed key is never proceeded on"),
        }
        assert!(ids <= max + 2, "the loop must end");
    }
    assert_eq!(ids, max, "one upload per id the kernel allows");
    assert_eq!(upload_verdict(Slot::Free, 0, max), UploadVerdict::Proceed);
}

/// Every licence to delete is minted only on the kernel's verdict on its key: a pack decided `Release`, a claim whose DELETE may still land, a
/// claim of a pass that can still act, a marker whose holder can still publish and a layer decided `Release` get none. Red under
/// `mut_reclaim_unjudged` (each mint licenses whatever it is asked about).
#[test]
fn a_licence_to_delete_is_minted_only_on_the_kernels_verdict() {
    use glidefs_kernels::gc_liveness::{DeleteOutcome, PackVerdict, Reclaim};
    let decide = |c, p, claimed, blocking| PackVerdict::decide(c, p, claimed, blocking, false, false, true);
    let packs = Reclaim::packs(&[decide(0, 1, true, false), decide(0, 2, true, true), decide(3, 4, true, false)]).unwrap();
    assert_eq!(packs.iter().map(|r| *r.key()).collect::<Vec<_>>(), vec![(0, 1), (3, 4)], "only the packs decided Delete");
    assert!(Reclaim::packs(&[decide(0, 2, false, false)]).is_none(), "no pack decided Delete: no licence");
    assert!(Reclaim::own_claim(0, 1, DeleteOutcome::Confirmed).is_some());
    assert!(Reclaim::own_claim(0, 1, DeleteOutcome::NotSent).is_some(), "nothing was sent: the claim goes");
    assert!(Reclaim::own_claim(0, 1, DeleteOutcome::Unconfirmed).is_none(), "a DELETE that may still land keeps the claim");
    let (gone, now) = (true, 10_000_000_000_000u64);
    let (old, fresh) = (1u64 << 16, now << 16); // a token is its issue time in ms, shifted
    assert!(Reclaim::stale_claim(0, 1, old, !gone, now).is_none(), "the pack still stands");
    assert!(Reclaim::stale_claim(0, 1, fresh, gone, now).is_none(), "its pass can still act");
    assert!(Reclaim::stale_claim(0, 1, old, gone, now).is_some());
    assert!(Reclaim::marker("m", None, Holder::Volume, Def::Found, (1, 0), 0).is_none(), "the volume exists: its holder may yet publish");
    assert!(Reclaim::marker("m", None, Holder::Volume, Def::Absent, (1, 0), 0).is_some(), "the volume is gone");
    assert!(Reclaim::layer("l", true, true, false, false, true).is_none(), "a marker blocks");
    assert!(Reclaim::layer("l", false, false, false, false, true).is_none(), "no claim of its own");
    assert!(Reclaim::layer("l", true, false, true, false, true).is_none(), "a manifest names it");
    assert!(Reclaim::layer("l", true, false, false, false, false).is_none(), "a root was unreadable");
    assert_eq!(Reclaim::layer("l", true, false, false, false, true).map(|r| *r.key()), Some("l"));
}

/// The operator's abandon is licensed only when no collector pass can still act: a lease that has not expired by the margin refuses it (and so does
/// an implausible expiry); no lease at all, or only expired ones, license it. Red under `mut_abandon_ignores_lease`.
#[test]
fn an_abandon_is_licensed_only_when_no_lease_can_still_be_acted_on() {
    use glidefs_kernels::gc_liveness::{LeaseSet, Quiet};
    let now = 10_000_000_000_000u64;
    fn packs(l: &[u64]) -> LeaseSet<'_> {
        LeaseSet { pack: l, blob: &[], layer: &[], bless: &[] }
    }
    assert!(Quiet::after_leases(packs(&[]), now).is_some(), "no lease: no collector holds one");
    assert!(Quiet::after_leases(packs(&[now - REAP_MARGIN_MS, 1]), now).is_some(), "expired by the margin");
    assert!(Quiet::after_leases(packs(&[now - REAP_MARGIN_MS + 1]), now).is_none(), "expired, but a step may have started before it");
    assert!(Quiet::after_leases(packs(&[1, now + 60_000]), now).is_none(), "one live lease refuses");
    assert!(Quiet::after_leases(packs(&[u64::MAX]), now).is_none(), "a lease that never expires");
    // BUG 30 / 31b: a live lease of ANY kind refuses (blob and layer collectors, a bless). Red under `mut_quiet_skips_bless` for the bless kind.
    let live = [now + 60_000];
    let none: [u64; 0] = [];
    for (i, set) in [
        LeaseSet { pack: &none, blob: &live, layer: &none, bless: &none },
        LeaseSet { pack: &none, blob: &none, layer: &live, bless: &none },
        LeaseSet { pack: &none, blob: &none, layer: &none, bless: &live },
    ]
    .into_iter()
    .enumerate()
    {
        assert!(Quiet::after_leases(set, now).is_none(), "kind {i}: a live lease refuses");
    }
}
