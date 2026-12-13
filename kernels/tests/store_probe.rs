//! `store_probe`: the probe passes only when the store rejected a create-only write over an existing object, rejected an update at a stale ETag
//! and applied an update at the current one; a store with a conditional DELETE also rejected a stale delete and applied a current one; a store
//! with multipart packs also applied a create-only multipart completion over an absent key and rejected a second over the present key. A
//! store that does not answer is waited out, never called unsupported. Each clause has its mutant, red here and in Verus
//! (`mut_s11_probe_create_only`, `mut_probe_skips_stale_update`, `mut_probe_skips_conditional_delete`, `mut_probe_skips_c1mp`,
//! `mut_probe_c1mp_duplicate_unprobed`, `mut_probe_unreachable_is_unsupported`).
use glidefs_kernels::store_probe::{ProbeState, Reply, Step, probe_step};

const STATES: [ProbeState; 7] = [
    ProbeState::NeedCreate,
    ProbeState::NeedStale,
    ProbeState::NeedMatch,
    ProbeState::NeedDeleteStale,
    ProbeState::NeedDeleteMatch,
    ProbeState::NeedMpCreate,
    ProbeState::NeedMpDuplicate,
];

/// The probe over `replies` from the start: the first terminal step, or the state the replies ran out in.
fn run(replies: &[Reply], delete: bool, multipart: bool) -> Step {
    let mut s = ProbeState::NeedCreate;
    for r in replies {
        match probe_step(s, *r, delete, multipart) {
            Step::Continue(n) => s = n,
            t => return t,
        }
    }
    Step::Continue(s)
}

const UPDATE: [Reply; 3] = [Reply::Rejected, Reply::Rejected, Reply::Accepted];
const DELETE: [Reply; 2] = [Reply::Rejected, Reply::Accepted];
const MP: [Reply; 2] = [Reply::Accepted, Reply::Rejected];

fn replies(delete: bool, multipart: bool) -> Vec<Reply> {
    let mut v = UPDATE.to_vec();
    if delete {
        v.extend(DELETE);
    }
    if multipart {
        v.extend(MP);
    }
    v
}

#[test]
fn an_unreachable_store_is_retried_from_every_state() {
    for s in STATES {
        assert_eq!(
            probe_step(s, Reply::Unreachable, true, true),
            Step::Retry,
            "{s:?}"
        );
    }
}

/// Every store shape passes on exactly the replies it is owed (the liveness partner of the refusals below).
#[test]
fn an_enforcing_store_passes() {
    for (delete, multipart) in [(false, false), (true, false), (false, true), (true, true)] {
        assert_eq!(
            run(&replies(delete, multipart), delete, multipart),
            Step::Pass,
            "delete={delete} multipart={multipart}"
        );
    }
    assert_eq!(
        probe_step(ProbeState::NeedCreate, Reply::Rejected, false, false),
        Step::Continue(ProbeState::NeedStale),
        "one rejected create is not a pass"
    );
}

/// C1: a create-only write that was applied over an existing object is a store that does not enforce create-only.
#[test]
fn a_store_that_applies_a_create_over_an_existing_object_is_refused() {
    assert_eq!(
        probe_step(ProbeState::NeedCreate, Reply::Accepted, true, true),
        Step::Unsupported
    );
    assert_eq!(
        probe_step(ProbeState::NeedCreate, Reply::NotImplemented, true, true),
        Step::Unsupported
    );
}

/// C2: the update at a stale ETag is asked: after the rejected create the next state is the stale update, and a store that applies it is refused.
#[test]
fn a_store_is_not_passed_without_the_stale_update_probe() {
    assert_eq!(
        probe_step(ProbeState::NeedCreate, Reply::Rejected, true, true),
        Step::Continue(ProbeState::NeedStale)
    );
    assert_eq!(
        probe_step(ProbeState::NeedStale, Reply::Accepted, true, true),
        Step::Unsupported,
        "an update that ignores If-Match"
    );
}

/// C3: a store with a conditional DELETE is not passed until a stale delete was rejected and a current one applied.
#[test]
fn a_store_with_a_conditional_delete_is_probed_for_it() {
    assert_eq!(
        probe_step(ProbeState::NeedMatch, Reply::Accepted, true, false),
        Step::Continue(ProbeState::NeedDeleteStale)
    );
    assert_eq!(
        probe_step(ProbeState::NeedDeleteStale, Reply::Rejected, true, false),
        Step::Continue(ProbeState::NeedDeleteMatch)
    );
    assert_eq!(
        probe_step(ProbeState::NeedDeleteMatch, Reply::Accepted, true, false),
        Step::Pass
    );
    assert_eq!(
        probe_step(ProbeState::NeedDeleteStale, Reply::Accepted, true, false),
        Step::Unsupported,
        "a delete that ignores If-Match"
    );
}

/// C1-mp: a store with multipart packs is not passed after the update or the delete; the create-only completion is asked next.
#[test]
fn a_multipart_store_is_probed_for_c1mp() {
    assert_eq!(
        probe_step(ProbeState::NeedMatch, Reply::Accepted, false, true),
        Step::Continue(ProbeState::NeedMpCreate),
        "no conditional DELETE"
    );
    assert_eq!(
        probe_step(ProbeState::NeedDeleteMatch, Reply::Accepted, true, true),
        Step::Continue(ProbeState::NeedMpCreate)
    );
    assert_eq!(
        probe_step(ProbeState::NeedMpCreate, Reply::Accepted, true, true),
        Step::Continue(ProbeState::NeedMpDuplicate)
    );
}

/// C1-mp: the duplicate completion is asked, and a store that applies it (a header taken and ignored) is refused, as is one that refuses
/// the first completion or does not implement the header.
#[test]
fn a_multipart_store_is_not_passed_without_the_duplicate_completion() {
    assert_eq!(
        probe_step(ProbeState::NeedMpDuplicate, Reply::Rejected, true, true),
        Step::Pass
    );
    assert_eq!(
        probe_step(ProbeState::NeedMpDuplicate, Reply::Accepted, true, true),
        Step::Unsupported,
        "a completion that ignores If-None-Match"
    );
    assert_eq!(
        probe_step(ProbeState::NeedMpCreate, Reply::Rejected, true, true),
        Step::Unsupported,
        "a completion refused over an absent key"
    );
    assert_eq!(
        probe_step(ProbeState::NeedMpCreate, Reply::NotImplemented, true, true),
        Step::Unsupported
    );
    assert_eq!(
        run(
            &[
                Reply::Rejected,
                Reply::Rejected,
                Reply::Accepted,
                Reply::Accepted,
                Reply::Accepted
            ],
            false,
            true
        ),
        Step::Unsupported
    );
}

/// A store without the shape is not asked about it: no multipart probe without `multipart`, no delete probe without `delete`.
#[test]
fn a_store_is_asked_only_what_it_serves() {
    assert_eq!(
        probe_step(ProbeState::NeedMatch, Reply::Accepted, false, false),
        Step::Pass
    );
    assert_eq!(
        probe_step(ProbeState::NeedDeleteMatch, Reply::Accepted, true, false),
        Step::Pass
    );
}

#[test]
fn a_store_that_answers_wrongly_is_unsupported() {
    for (s, r) in [
        (ProbeState::NeedCreate, Reply::Accepted),
        (ProbeState::NeedCreate, Reply::NotImplemented),
        (ProbeState::NeedStale, Reply::Accepted),
        (ProbeState::NeedStale, Reply::NotImplemented),
        (ProbeState::NeedMatch, Reply::Rejected),
        (ProbeState::NeedMatch, Reply::NotImplemented),
    ] {
        assert_eq!(
            probe_step(s, r, false, false),
            Step::Unsupported,
            "{s:?} {r:?}"
        );
    }
}

use glidefs_kernels::attempts::{Next, Site, bound};
use glidefs_kernels::store_probe::{Scratch, after_rejection, reads_back, reread_verdict};

/// A matching update whose first attempt landed and whose re-send was rejected (red under `mut_probe_landed_match_rejected`).
#[test]
fn a_landed_matching_update_passes() {
    assert_eq!(
        probe_step(
            ProbeState::NeedMatch,
            after_rejection(ProbeState::NeedMatch, Scratch::Updated),
            false,
            false
        ),
        Step::Pass
    );
}

/// A store that applies a create-only or stale write and answers 412 is unsupported (red under `mut_probe_applied_write_rejected`).
#[test]
fn a_store_that_applies_a_rejected_write_is_unsupported() {
    for s in [ProbeState::NeedCreate, ProbeState::NeedStale] {
        assert_eq!(
            probe_step(s, after_rejection(s, Scratch::ShouldFail), false, false),
            Step::Unsupported,
            "{s:?}"
        );
        assert_eq!(
            probe_step(s, after_rejection(s, Scratch::Initial), false, false),
            Step::Continue(if s == ProbeState::NeedCreate {
                ProbeState::NeedStale
            } else {
                ProbeState::NeedMatch
            })
        );
    }
}

/// A rejection over unchanged or other bytes stays a rejection at the match step (red under `mut_probe_foreign_match_accepted`).
#[test]
fn a_foreign_key_after_a_rejection_is_not_accepted() {
    for k in [Scratch::Initial, Scratch::ShouldFail, Scratch::Foreign] {
        assert_eq!(
            probe_step(
                ProbeState::NeedMatch,
                after_rejection(ProbeState::NeedMatch, k),
                false,
                false
            ),
            Step::Unsupported,
            "{k:?}"
        );
    }
}

/// A key refused for good is refused at once (red under `mut_probe_unreadable_retries`); a key that is gone or failed once is retried.
#[test]
fn an_unreadable_scratch_key_refuses_at_once() {
    for s in STATES.into_iter().filter(|s| reads_back(*s)) {
        assert_eq!(
            probe_step(s, after_rejection(s, Scratch::Unreadable), false, false),
            Step::Unverifiable,
            "{s:?}"
        );
        assert_eq!(
            probe_step(s, after_rejection(s, Scratch::Gone), false, false),
            Step::Retry
        );
        assert_eq!(
            probe_step(s, after_rejection(s, Scratch::Transient), false, false),
            Step::Retry
        );
    }
}

/// A read that fails every time is read `bound` times, then given up on (red under `mut_probe_reread_unbounded`).
#[test]
fn a_failing_reread_gives_up() {
    let b = bound(Site::ProbeReread);
    for failed in 1..b {
        assert_eq!(reread_verdict(failed), Next::Again, "{failed}");
    }
    assert_eq!(reread_verdict(b), Next::GiveUp);
    assert_eq!(reread_verdict(b + 5), Next::GiveUp);
}

/// A rejected conditional DELETE or multipart completion reads nothing back: the key it leaves (gone after the matching delete, or another key)
/// is never read as a retry (`thm_a_rejected_delete_or_completion_needs_no_readback`).
#[test]
fn a_rejected_delete_or_completion_is_believed() {
    for s in [
        ProbeState::NeedDeleteStale,
        ProbeState::NeedDeleteMatch,
        ProbeState::NeedMpCreate,
        ProbeState::NeedMpDuplicate,
    ] {
        assert!(!reads_back(s), "{s:?}");
        for k in [
            Scratch::Initial,
            Scratch::ShouldFail,
            Scratch::Updated,
            Scratch::Foreign,
            Scratch::Gone,
            Scratch::Transient,
            Scratch::Unreadable,
        ] {
            assert_eq!(after_rejection(s, k), Reply::Rejected, "{s:?} {k:?}");
        }
    }
}
