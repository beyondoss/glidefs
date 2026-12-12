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

use glidefs_kernels::store_probe::{match_rejected, Scratch};

/// A matching update whose first attempt landed and whose re-send was rejected (red under `mut_probe_landed_match_rejected`).
#[test]
fn a_landed_matching_update_passes() {
    assert_eq!(probe_step(ProbeState::NeedMatch, match_rejected(Scratch::Ours)), Step::Pass);
}

/// A rejection over other bytes stays a rejection, and an unreadable key is retried (red under `mut_probe_foreign_match_accepted`).
#[test]
fn a_foreign_key_after_a_rejection_is_not_accepted() {
    assert_eq!(probe_step(ProbeState::NeedMatch, match_rejected(Scratch::Other)), Step::Unsupported);
    assert_eq!(probe_step(ProbeState::NeedMatch, match_rejected(Scratch::Unread)), Step::Retry);
}
