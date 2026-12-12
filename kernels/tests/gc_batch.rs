//! `gc_liveness::batch_keys`: the bulk DELETE of a pass carries exactly the packs decided `Delete`, none decided `Release`, none dropped.
//! `claim_fate`: a claim whose DELETE may still land stays.
//! Red under `mut_batch_includes_released`, `mut_batch_drops_a_decision` and `mut_clear_claim_after_failed_delete`.
use glidefs_kernels::gc_liveness::{batch_keys, claim_fate, ClaimFate, DeleteOutcome, FinalAction::{Delete, Release}};

#[test]
fn a_batch_is_exactly_the_packs_decided_delete() {
    let decisions = [(0, 1, Delete), (1, 2, Release), (2, 3, Delete), (3, 4, Release), (0, 5, Delete)];
    assert_eq!(batch_keys(&decisions), vec![(0, 1), (2, 3), (0, 5)]);
}

#[test]
fn a_batch_of_released_packs_sends_nothing() {
    assert!(batch_keys(&[(0, 1, Release), (1, 2, Release)]).is_empty(), "a pack a marker or a root holds is never in a DELETE");
    assert!(batch_keys(&[]).is_empty());
}

#[test]
fn every_decided_delete_is_in_the_batch() {
    let decisions: Vec<_> = (0..2500u64).map(|p| ((p % 4) as u32, p, Delete)).collect();
    let keys = batch_keys(&decisions);
    assert_eq!(keys.len(), 2500, "no decision dropped");
    assert_eq!(keys[0], (0, 0), "the first decision is sent");
}

#[test]
fn a_claim_stays_while_its_delete_may_still_land() {
    assert_eq!(claim_fate(DeleteOutcome::Unconfirmed), ClaimFate::Keep, "sent and not confirmed: the request may apply later");
    assert_eq!(claim_fate(DeleteOutcome::Confirmed), ClaimFate::Clear);
    assert_eq!(claim_fate(DeleteOutcome::NotSent), ClaimFate::Clear, "nothing in flight");
}
