//! `store_probe`: the probe passes only when the store rejected a create-only write over an existing object, rejected an update at a stale ETag
//! and applied an update at the current one; a store that does not answer is waited out, never called unsupported. Red under
//! `mut_probe_unreachable_is_unsupported` (and `mut_s11_probe_create_only`).
use glidefs_kernels::store_probe::{probe_step, ProbeState, Reply, Step};

const STATES: [ProbeState; 3] = [ProbeState::NeedCreate, ProbeState::NeedStale, ProbeState::NeedMatch];

#[test]
fn an_unreachable_store_is_retried_from_every_state() {
    for s in STATES {
        assert_eq!(probe_step(s, Reply::Unreachable), Step::Retry, "{s:?}");
    }
}

#[test]
fn an_enforcing_store_passes_in_three_steps() {
    assert_eq!(probe_step(ProbeState::NeedCreate, Reply::Rejected), Step::Continue(ProbeState::NeedStale), "one rejected create is not a pass");
    assert_eq!(probe_step(ProbeState::NeedStale, Reply::Rejected), Step::Continue(ProbeState::NeedMatch));
    assert_eq!(probe_step(ProbeState::NeedMatch, Reply::Accepted), Step::Pass);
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
        assert_eq!(probe_step(s, r), Step::Unsupported, "{s:?} {r:?}");
    }
}

use glidefs_kernels::attempts::{bound, Next, Site};
use glidefs_kernels::store_probe::{after_rejection, reread_verdict, Scratch};

/// A matching update whose first attempt landed and whose re-send was rejected (red under `mut_probe_landed_match_rejected`).
#[test]
fn a_landed_matching_update_passes() {
    assert_eq!(probe_step(ProbeState::NeedMatch, after_rejection(ProbeState::NeedMatch, Scratch::Updated)), Step::Pass);
}

/// A store that applies a create-only or stale write and answers 412 is unsupported (red under `mut_probe_applied_write_rejected`).
#[test]
fn a_store_that_applies_a_rejected_write_is_unsupported() {
    for s in [ProbeState::NeedCreate, ProbeState::NeedStale] {
        assert_eq!(probe_step(s, after_rejection(s, Scratch::ShouldFail)), Step::Unsupported, "{s:?}");
        assert_eq!(probe_step(s, after_rejection(s, Scratch::Initial)), Step::Continue(if s == ProbeState::NeedCreate { ProbeState::NeedStale } else { ProbeState::NeedMatch }));
    }
}

/// A rejection over unchanged or other bytes stays a rejection at the match step (red under `mut_probe_foreign_match_accepted`).
#[test]
fn a_foreign_key_after_a_rejection_is_not_accepted() {
    for k in [Scratch::Initial, Scratch::ShouldFail, Scratch::Foreign] {
        assert_eq!(probe_step(ProbeState::NeedMatch, after_rejection(ProbeState::NeedMatch, k)), Step::Unsupported, "{k:?}");
    }
}

/// A key refused for good is refused at once (red under `mut_probe_unreadable_retries`); a key that is gone or failed once is retried.
#[test]
fn an_unreadable_scratch_key_refuses_at_once() {
    for s in STATES {
        assert_eq!(probe_step(s, after_rejection(s, Scratch::Unreadable)), Step::Unverifiable, "{s:?}");
        assert_eq!(probe_step(s, after_rejection(s, Scratch::Gone)), Step::Retry);
        assert_eq!(probe_step(s, after_rejection(s, Scratch::Transient)), Step::Retry);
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
