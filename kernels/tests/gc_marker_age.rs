//! `gc_liveness::{marker_stale, publish_in_time, marker_reclaimable_aged}`: the age rule that frees a live holder's stranded marker, and the
//! writer's deadline that makes it safe. Red under `mut_marker_stale_never`, `mut_stale_ignores_margin`, `mut_publish_ignores_deadline`, `mut_refresh_skipped`, `mut_refresh_failure_ignored`, `mut_refresh_resets_despite_claim`, `mut_reclaim_without_claim`, `mut_delete_without_reread`.

use glidefs_kernels::gc_liveness::{Def, MAX_PUBLISH_SECS, REAP_MARGIN_SECS, REFRESH_SECS, marker_reclaimable_aged, marker_stale, publish_in_time, refresh_age_after, refresh_due, final_blocking, reclaim_allowed};

const BOUND: u64 = MAX_PUBLISH_SECS + REAP_MARGIN_SECS;

#[test]
fn a_marker_is_stale_only_past_the_deadline_and_the_margin() {
    assert!(!marker_stale(0));
    assert!(!marker_stale(MAX_PUBLISH_SECS + 1), "past the writer's deadline but inside the margin: its commit may still be landing");
    assert!(!marker_stale(BOUND));
    assert!(marker_stale(BOUND + 1));
    assert!(marker_stale(u64::MAX));
}

#[test]
fn the_writers_deadline_admits_the_bound_and_refuses_past_it() {
    assert!(publish_in_time(0));
    assert!(publish_in_time(MAX_PUBLISH_SECS));
    assert!(!publish_in_time(MAX_PUBLISH_SECS + 1));
    assert!(!publish_in_time(u64::MAX));
}

#[test]
fn a_live_holders_marker_is_reclaimed_only_when_stale() {
    let token = (3, 7);
    assert!(!marker_reclaimable_aged(Some(token), Def::Found, token, BOUND), "the holder is live and the marker is not stale");
    assert!(marker_reclaimable_aged(Some(token), Def::Found, token, BOUND + 1), "stranded past the bound: reclaimed");
    // The fence rule still decides on its own at any age, and an unanswered definition keeps a young marker.
    assert!(marker_reclaimable_aged(Some((4, 0)), Def::Found, token, 0));
    assert!(!marker_reclaimable_aged(None, Def::Unknown, token, 0));
}

#[test]
fn a_marker_is_due_a_refresh_past_half_its_lease() {
    assert!(!refresh_due(0));
    assert!(!refresh_due(REFRESH_SECS));
    assert!(refresh_due(REFRESH_SECS + 1));
    assert!(REFRESH_SECS * 2 <= MAX_PUBLISH_SECS, "a refresh has half a lease to land in");
}

#[test]
fn a_refresh_restarts_the_age_only_when_acknowledged_and_unclaimed() {
    assert_eq!(refresh_age_after(REFRESH_SECS + 5, false, false), REFRESH_SECS + 5, "not acknowledged: the age stays");
    assert_eq!(refresh_age_after(REFRESH_SECS + 5, true, true), REFRESH_SECS + 5, "a claim stands: the age stays");
    assert_eq!(refresh_age_after(REFRESH_SECS + 5, true, false), 0);
}

#[test]
fn a_collector_reclaims_only_with_its_claim_and_a_new_marker_blocks_the_delete() {
    assert!(reclaim_allowed(true));
    assert!(!reclaim_allowed(false));
    assert!(final_blocking(false, true), "a marker that appeared since the listing blocks");
    assert!(final_blocking(true, false));
    assert!(!final_blocking(false, false));
}
