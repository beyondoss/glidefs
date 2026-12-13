//! `glidefs_kernels::promote_plan` as the router's promote and its index writes call it. Each test is red under the mutant it names.

use glidefs_kernels::copy_verdict::{Head, SObs, Sameness, SourceRead, Why};
use glidefs_kernels::promote_plan::*;

const INC: u128 = 4;

fn live() -> SourceRead {
    SourceRead {
        s_inc: INC,
        s: SObs::Present {
            sameness: Sameness::Same,
        },
        tomb: false,
        head: Head::Present {
            inc: INC,
            purging: false,
        },
    }
}
fn tombed() -> SourceRead {
    SourceRead {
        tomb: true,
        ..live()
    }
}

/// Walk the plan to the recheck and return the phase after the base PUT.
fn based() -> Ph {
    let (ph, act) = step(start(), Ev::Put(PutOut::Landed));
    assert_eq!(act, Act::ReadSource);
    ph
}

#[test]
fn a_promote_of_a_live_source_is_indexed() {
    assert_eq!(step(start(), Ev::Source(live())), (start(), Act::PutBase));
    let (ph, act) = step(based(), Ev::Recheck(live()));
    assert_eq!(act, Act::IndexCas);
    assert_eq!(
        step(ph, Ev::Ix(IxOut::Created)),
        (Ph::Finished, Act::Done(Outcome::Promoted))
    );
    // An ambiguous index write is resolved by a read of the entry: it names this base.
    let (ph, act) = step(ph, Ev::Ix(IxOut::Ambiguous));
    assert_eq!(act, Act::ReadIndex);
    assert_eq!(
        step(ph, Ev::IxRead(Idx::Base)).1,
        Act::Done(Outcome::Promoted)
    );
}

/// `mut_promote_indexes_before_recheck`: the index is not written before the recheck committed.
#[test]
fn a_base_is_not_indexed_before_its_recheck() {
    assert_ne!(step(start(), Ev::Put(PutOut::Landed)).1, Act::IndexCas);
    // An index outcome before the recheck takes nothing.
    assert_eq!(step(based(), Ev::Ix(IxOut::Created)).1, Act::Stay);
    // A refused recheck deletes the base this attempt wrote and reports the source.
    let (ph, act) = step(based(), Ev::Recheck(tombed()));
    assert_eq!(
        act,
        Act::Delete(Outcome::SourceRefused(Why::SourceTombed), Guard::IfEtag)
    );
    assert_eq!(ph, Ph::Finished);
}

/// `mut_promote_rollback_ignores_etag`: a rollback deletes at the ETag of this attempt's PUT, never the name.
#[test]
fn a_rollback_deletes_only_at_the_etag_of_its_own_put() {
    let (_, act) = step(
        based(),
        Ev::Recheck(SourceRead {
            s: SObs::Absent,
            ..live()
        }),
    );
    assert_eq!(
        act,
        Act::Delete(Outcome::SourceRefused(Why::SourceGone), Guard::IfEtag)
    );
    let (ph, _) = step(based(), Ev::Recheck(live()));
    assert_eq!(
        step(ph, Ev::Ix(IxOut::Held(Idx::Other))).1,
        Act::Delete(Outcome::IndexHeld, Guard::IfEtag)
    );
}

/// `mut_existing_base_indexed_unchecked`: an unindexed base of ours is rechecked before it is indexed (today it was indexed unconditionally).
#[test]
fn an_unindexed_base_found_is_rechecked_before_it_is_indexed() {
    let ours = Found {
        same_manifest: true,
        nonce: Nonce::Ours,
        idx: Idx::Absent,
    };
    let (ph, act) = step(start(), Ev::Read(Some(ours)));
    assert_eq!(act, Act::ReadSource);
    assert_eq!(step(ph, Ev::Recheck(live())).1, Act::IndexCas);
    let held = Found {
        idx: Idx::Other,
        ..ours
    };
    assert_eq!(step(start(), Ev::Read(Some(held))).1, Act::ReadSource);
    assert_eq!(
        step(
            start(),
            Ev::Read(Some(Found {
                nonce: Nonce::Foreign,
                ..ours
            }))
        )
        .1,
        Act::Done(Outcome::Held)
    );
    assert_eq!(
        step(
            start(),
            Ev::Read(Some(Found {
                idx: Idx::Base,
                ..ours
            }))
        )
        .1,
        Act::Done(Outcome::AlreadyThere)
    );
    assert_eq!(
        step(
            start(),
            Ev::Read(Some(Found {
                same_manifest: false,
                ..ours
            }))
        )
        .1,
        Act::Done(Outcome::Conflict)
    );
}

/// `mut_index_refusal_keeps_base`: an index entry held by another kind refuses and removes the base this attempt wrote.
#[test]
fn a_refused_index_write_leaves_no_creating_base() {
    let (ph, _) = step(based(), Ev::Recheck(live()));
    let (end, act) = step(ph, Ev::Ix(IxOut::Held(Idx::Other)));
    assert!(matches!(act, Act::Delete(Outcome::IndexHeld, _)), "{act:?}");
    assert_eq!(end, Ph::Finished);
    assert!(matches!(
        step(ph, Ev::IxRead(Idx::Other)).1,
        Act::Delete(Outcome::IndexHeld, _)
    ));
    // Liveness: an entry that already names this base is the promote having landed.
    assert_eq!(
        step(ph, Ev::Ix(IxOut::Held(Idx::Base))).1,
        Act::Done(Outcome::Promoted)
    );
}

/// `mut_tag_replaces_base_entry`: an index entry never changes kind; a base entry is never replaced.
#[test]
fn an_index_entry_never_changes_kind() {
    assert_eq!(
        index_plan(Kind::Tag, false, Some(Kind::Base)),
        IxPlan::Refuse
    );
    assert_eq!(
        index_plan(Kind::Base, false, Some(Kind::Tag)),
        IxPlan::Refuse
    );
    assert_eq!(
        index_plan(Kind::Base, false, Some(Kind::Base)),
        IxPlan::Refuse
    );
    assert_eq!(index_plan(Kind::Base, true, Some(Kind::Base)), IxPlan::Same);
    assert_eq!(
        index_plan(Kind::Tag, false, Some(Kind::Tag)),
        IxPlan::Replace
    );
    assert_eq!(index_plan(Kind::Base, false, None), IxPlan::Create);
    assert_eq!(index_plan(Kind::Tag, false, None), IxPlan::Create);
}

/// `mut_promote_nonce_random` (liveness): a retry with the same request id derives the nonce its first attempt wrote, and so finds its own base.
#[test]
fn a_retry_with_the_same_request_id_has_the_same_nonce() {
    let first = pick_nonce(Some(7), 0xabc, 111);
    let retry = pick_nonce(Some(7), 0xabc, 222);
    assert_eq!(first, retry);
    assert_eq!(owner_of(first, retry), Nonce::Ours);
    // No stable request id: a fresh nonce per attempt.
    assert_eq!(pick_nonce(None, 0xabc, 111), 111);
    assert_eq!(owner_of(111, 222), Nonce::Foreign);
}

/// `mut_promote_retries_forever` (liveness, `thm_a_every_retry_spends_a_try`): each of the four retry loops ends with `Done(Exhausted)` after `TRIES` rounds.
#[test]
fn every_retry_loop_gives_up_after_its_tries() {
    // put -> (refused | ambiguous) -> read -> absent -> put ...
    for first in [PutOut::Refused, PutOut::Ambiguous] {
        let (mut ph, mut act) = step(start(), Ev::Put(first));
        let mut rounds = 0;
        while !matches!(act, Act::Done(_)) {
            assert!(
                rounds <= 2 * TRIES as usize + 2,
                "the put/read loop never gave up"
            );
            (ph, act) = match act {
                Act::ReadBase => step(ph, Ev::Read(None)),
                Act::PutBase => step(ph, Ev::Put(first)),
                other => panic!("{other:?}"),
            };
            rounds += 1;
        }
        assert_eq!(act, Act::Done(Outcome::Exhausted));
        assert_eq!(ph, Ph::Finished);
    }
    // index write -> ambiguous -> read -> absent -> index write ...
    let (committed, _) = step(based(), Ev::Recheck(live()));
    for first in [
        Ev::Ix(IxOut::Ambiguous),
        Ev::Ix(IxOut::Held(Idx::Absent)),
        Ev::IxRead(Idx::Absent),
    ] {
        let (mut ph, mut act) = step(committed, first);
        let mut rounds = 0;
        while !matches!(act, Act::Done(_)) {
            assert!(
                rounds <= 2 * TRIES as usize + 2,
                "the index loop never gave up"
            );
            (ph, act) = match act {
                Act::ReadIndex => step(ph, Ev::IxRead(Idx::Absent)),
                Act::IndexCas => step(ph, Ev::Ix(IxOut::Ambiguous)),
                other => panic!("{other:?}"),
            };
            rounds += 1;
        }
        assert_eq!(act, Act::Done(Outcome::Exhausted));
        assert_eq!(ph, Ph::Finished);
    }
    // One ambiguous answer does not end the attempt: a landed PUT after it goes on to the recheck.
    let (ph, act) = step(start(), Ev::Put(PutOut::Ambiguous));
    assert_eq!(act, Act::ReadBase);
    assert_eq!(step(ph, Ev::Put(PutOut::Landed)).1, Act::ReadSource);
}

/// `mut_promote_trailer_source_inc_zero`, `mut_promote_trailer_source_ignores_move`: a trailer names the snapshot that was read, and nothing when the
/// volume's incarnation moved since (a re-created volume's manifest is not the one in hand).
#[test]
fn a_trailer_names_the_snapshot_that_was_read() {
    let read = SnapId { inc: INC, seq: 9 };
    assert_eq!(trailer_source(read, INC), Some(read));
    assert_eq!(trailer_source(read, INC + 1), None);
}
