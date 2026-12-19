use glidefs_kernels::object_owner::{owed_backoff, OWED_BACKOFF_CAP_MS, OWED_BACKOFF_START_MS, owed_attempts, owed_fate, Owed, OwedFate, child_rollback, claim_fate, ClaimFate, ClaimPut, marker_fate, marker_put_fate, MarkerPut, MarkerPutFate, orphan_purge, ChildRead, OrphanPurge, OrphanRead, MarkerDelete, MarkerFate, Rollback};

#[test]
fn oo1_a_rollback_deletes_only_the_bytes_the_fork_sent() {
    assert_eq!(child_rollback(ChildRead::Sent), Rollback::Delete, "the fork's own manifest goes (no GC root is left)");
    assert_eq!(child_rollback(ChildRead::Other), Rollback::Keep, "another writer's volume at the name is never deleted");
    assert_eq!(child_rollback(ChildRead::Absent), Rollback::Keep, "nothing to delete: the rollback is idempotent");
}

#[test]
fn oo2_a_child_that_cannot_be_read_is_reported_not_forgiven() {
    assert_eq!(child_rollback(ChildRead::Failed), Rollback::Report);
}

#[test]
fn oo3_a_marker_leaves_the_list_only_when_the_store_confirmed_it_gone() {
    assert_eq!(marker_fate(MarkerDelete::Gone), MarkerFate::Released);
    assert_eq!(marker_fate(MarkerDelete::Failed), MarkerFate::Owed, "a failed delete is owed again, not forgotten");
}

#[test]
fn oo4_a_purge_of_a_name_with_no_definition_sweeps_the_manifest_a_failed_create_left() {
    assert_eq!(orphan_purge(OrphanRead::Manifest), OrphanPurge::SweepPool, "a manifest with no definition is a GC root: it goes");
    assert_eq!(orphan_purge(OrphanRead::Nothing), OrphanPurge::IndexOnly);
    assert_eq!(orphan_purge(OrphanRead::Unreadable), OrphanPurge::Refuse, "an unreadable pool is never 'nothing there'");
}

#[test]
fn oo5_a_claim_is_held_only_when_it_is_ours_and_taken_back_only_when_the_put_failed() {
    assert_eq!(claim_fate(ClaimPut::Created), ClaimFate::Hold);
    assert_eq!(claim_fate(ClaimPut::StandingOurs), ClaimFate::Hold, "our PUT landed and its retry was refused: the claim is ours");
    assert_eq!(claim_fate(ClaimPut::StandingOther), ClaimFate::Refuse, "a claim that stood under this token is not ours to delete");
    assert_eq!(claim_fate(ClaimPut::StandingUnread), ClaimFate::Refuse, "whose it is is unknown: refused and left, never deleted");
    assert_eq!(claim_fate(ClaimPut::Failed), ClaimFate::TakeBack, "a PUT that errored may have landed: it is retracted");
}

#[test]
fn oo6_a_failed_cleanup_stays_owed_and_a_live_name_is_never_attempted() {
    assert_eq!(owed_fate(Owed::Failed), OwedFate::Keep, "a cleanup that failed is tried again by the next pass, never forgotten");
    assert_eq!(owed_fate(Owed::Settled), OwedFate::Retire);
    assert_eq!(owed_fate(Owed::Live), OwedFate::Retire, "a live name is its owner's: the entry leaves the books");
    assert!(!owed_attempts(true), "a live export is never purged by the pass");
    assert!(owed_attempts(false), "a name that is not live is attempted every pass");
}

#[test]
fn oo7_an_owed_wait_doubles_and_never_passes_the_cap() {
    let mut w = OWED_BACKOFF_START_MS;
    for _ in 0..40 {
        let n = owed_backoff(w);
        assert!(n >= w && n <= OWED_BACKOFF_CAP_MS);
        w = n;
    }
    assert_eq!(w, OWED_BACKOFF_CAP_MS);
}

/// Red under `mut_marker_put_failed_forgotten` (a failed marker PUT, which may have landed, is never deleted) and `mut_marker_exists_taken_back`
/// (a marker already standing under the owner's key is deleted).
#[test]
fn oo_a_marker_put_that_failed_is_taken_back_and_one_that_stands_is_held() {
    assert_eq!(marker_put_fate(MarkerPut::Failed), MarkerPutFate::TakeBack, "it may have landed and no list names it");
    assert_eq!(marker_put_fate(MarkerPut::Created), MarkerPutFate::Hold);
    assert_eq!(marker_put_fate(MarkerPut::Exists), MarkerPutFate::Hold, "the key names the owner: it is this upload's own marker");
}
