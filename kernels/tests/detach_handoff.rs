//! The detach-vs-handoff kernels (`glidefs_kernels::detach_handoff`) as the router calls them. Each test is red under the `mut_c2_*` feature named
//! in its doc (`cargo test -p glidefs-kernels --features mut_c2_x --test detach_handoff`). Every test is a pure call: nothing waits, nothing hangs.

use glidefs_kernels::detach_handoff::{Act, DrainErr, Loc, Op, claim_action, claim_loc, drain_err, entry, hold, may_close, teardown_end};
use glidefs_kernels::detach_kernel::DrainEnd;

/// `mut_c2_today`: a teardown that owes (a clone of the cache still held after the wait, or the drain refused) leaves the export recorded
/// `Stranded` so the retry resumes it; only a teardown that owes nothing leaves nothing. A process shutdown (`retain` false) keeps nothing.
#[test]
fn a_teardown_that_owes_keeps_its_cache_for_the_retry() {
    let held = teardown_end(0, true, true, 2, true);
    assert_eq!((held.loc, held.owed), (Loc::Stranded, 1), "a handoff clone still holds the cache after the wait");
    let refused = teardown_end(7, false, false, 1, true);
    assert_eq!((refused.loc, refused.owed), (Loc::Stranded, 7), "the drain was refused: blocks owed, cache not closed");
    let closed = teardown_end(0, true, true, 0, true);
    assert_eq!((closed.loc, closed.owed), (Loc::Absent, 0));
    let process_exit = teardown_end(0, true, true, 2, false);
    assert_eq!(process_exit.loc, Loc::Absent, "a shutdown keeps no record");
}

/// `mut_c2_closed_stays_stranded` (liveness): a cache that closed owes nothing and its record is gone, so the retry has nothing left to do.
#[test]
fn a_closed_cache_leaves_no_record() {
    assert_eq!(teardown_end(0, true, true, 0, true).loc, Loc::Absent);
}

/// `mut_c2_close_owed`: a cache that owes blocks is never closed (closing consumes it); a process shutdown closes whatever it holds.
#[test]
fn a_cache_that_owes_blocks_is_not_closed() {
    assert!(!may_close(3, true), "a detach with blocks owed retains the cache");
    assert!(may_close(0, true));
    assert!(may_close(3, false), "a process shutdown closes it");
}

/// `mut_c2_resume_done`, `mut_c2_never_resumes`: a retry against a stranded cache closes it (never reports without closing, never refuses forever).
#[test]
fn a_retry_against_a_stranded_cache_resumes_its_close() {
    assert_eq!(entry(Op::Detach, Loc::Stranded), Act::Resume);
    assert_eq!(entry(Op::Detach, Loc::Serving), Act::Drain);
    assert_eq!(entry(Op::Detach, Loc::Absent), Act::Done);
}

/// `mut_c2_closing_done`: a detach that arrives while another's teardown runs is refused; it never answers `Ok` for a teardown that has not ended.
#[test]
fn a_detach_during_a_teardown_is_refused() {
    assert_eq!(entry(Op::Detach, Loc::Closing), Act::Refuse);
}

/// `mut_c2_create_over_strand`: a create or attach is refused while the name's cache is open (closing or stranded).
#[test]
fn a_create_is_refused_while_the_cache_is_open() {
    assert_eq!(entry(Op::Create, Loc::Closing), Act::Refuse);
    assert_eq!(entry(Op::Create, Loc::Stranded), Act::Refuse);
    assert_eq!(entry(Op::Create, Loc::Absent), Act::Proceed);
    assert_eq!(entry(Op::Create, Loc::Serving), Act::Proceed);
}

/// `mut_c2_purge_keeps_strand`: a purge drops a stranded record; it is refused while a teardown runs.
#[test]
fn a_purge_drops_the_stranded_record() {
    assert_eq!(entry(Op::Purge, Loc::Stranded), Act::DropStrand);
    assert_eq!(entry(Op::Purge, Loc::Closing), Act::Refuse);
    assert_eq!(entry(Op::Purge, Loc::Serving), Act::Proceed);
}

/// `mut_c2_held_retries` (liveness): a drain pass a handoff refused ends the drain at once, owed; a fenced one ends fenced; a store error retries.
#[test]
fn a_drain_pass_refused_by_a_handoff_ends_the_drain() {
    assert_eq!(drain_err(DrainErr::Held), Some(DrainEnd::Held));
    assert_eq!(drain_err(DrainErr::Fenced), Some(DrainEnd::Fenced));
    assert_eq!(drain_err(DrainErr::Other), None);
    assert_eq!(drain_err(DrainErr::Latched), Some(DrainEnd::Exhausted), "a pass no cache can lift is not retried");
}

/// `mut_c2_claim_skipped`: a create or a purge of an absent name holds it `Closing`; every other admitted request leaves the location alone.
#[test]
fn a_create_or_a_purge_of_an_absent_name_holds_it() {
    assert_eq!(claim_loc(Op::Create, Loc::Absent), Loc::Closing);
    assert_eq!(claim_loc(Op::Purge, Loc::Absent), Loc::Closing);
    assert_eq!(claim_loc(Op::Create, Loc::Serving), Loc::Serving, "a create of a served export is the idempotent Ok: nothing is held");
    assert_eq!(claim_loc(Op::Purge, Loc::Serving), Loc::Serving);
    assert_eq!(claim_loc(Op::Detach, Loc::Absent), Loc::Absent);
    // And the held name refuses the others.
    for op in [Op::Create, Op::Purge, Op::Detach] {
        assert_eq!(entry(op, Loc::Closing), Act::Refuse);
    }
}

#[test]
fn purge_retries_a_stranded_cache_only_after_the_last_holder_drops() {
    assert_eq!(claim_action(Op::Purge, Loc::Stranded, true), Act::Refuse);
    assert_eq!(claim_action(Op::Purge, Loc::Stranded, false), Act::DropStrand);
    assert_eq!(claim_action(Op::Detach, Loc::Stranded, true), Act::Resume);
    assert_eq!(claim_action(Op::Create, Loc::Stranded, false), Act::Refuse);
}

/// `mut_c2_hold_any` (and `mut_c2_claim_skipped` for the purge row): the claim's go-ahead for the sweep is minted only when the claim holds the name
/// `Closing`: a refusal, a `Done` and a detach of an absent name hold nothing; a resume, a dropped strand, a drain and a purge of an absent name do.
#[test]
fn only_a_claim_that_holds_the_name_yields_a_held() {
    for loc in [Loc::Absent, Loc::Serving, Loc::Closing, Loc::Stranded] {
        for op in [Op::Detach, Op::Purge, Op::Create] {
            for in_use in [false, true] {
                let act = claim_action(op, loc, in_use);
                if matches!(act, Act::Refuse | Act::Done) {
                    assert!(hold(op, act, false).is_none() && hold(op, act, true).is_none(), "{op:?} {loc:?}: {act:?} holds nothing");
                }
            }
        }
    }
    assert!(hold(Op::Detach, Act::Proceed, false).is_none(), "a detach of an absent name holds nothing");
    assert!(hold(Op::Purge, claim_action(Op::Purge, Loc::Absent, false), false).is_some(), "a purge of an absent name holds it for its sweep");
    assert!(hold(Op::Purge, claim_action(Op::Purge, Loc::Stranded, false), false).is_some(), "a dropped strand is held");
    assert!(hold(Op::Detach, claim_action(Op::Detach, Loc::Stranded, true), false).is_some(), "a resumed strand is held");
    assert!(hold(Op::Detach, claim_action(Op::Detach, Loc::Serving, false), true).is_some(), "a drained export is held");
}
