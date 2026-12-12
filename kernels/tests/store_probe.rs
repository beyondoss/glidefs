//! `store_probe`: the probe passes only when the store rejected a create-only write over an existing object, rejected an update at a stale ETag
//! and applied an update at the current one; a store that does not answer is waited out, never called unsupported. Red under
//! `mut_probe_unreachable_is_unsupported` (and `mut_s11_probe_create_only`).
use glidefs_kernels::store_probe::{probe_step, ProbeState, Reply, Step};

const STATES: [ProbeState; 5] =
    [ProbeState::NeedCreate, ProbeState::NeedStale, ProbeState::NeedMatch, ProbeState::NeedDeleteStale, ProbeState::NeedDeleteMatch];

#[test]
fn an_unreachable_store_is_retried_from_every_state() {
    for s in STATES {
        assert_eq!(probe_step(s, Reply::Unreachable, true), Step::Retry, "{s:?}");
    }
}

#[test]
fn an_enforcing_store_passes_in_three_steps() {
    assert_eq!(probe_step(ProbeState::NeedCreate, Reply::Rejected, false), Step::Continue(ProbeState::NeedStale), "one rejected create is not a pass");
    assert_eq!(probe_step(ProbeState::NeedStale, Reply::Rejected, false), Step::Continue(ProbeState::NeedMatch));
    assert_eq!(probe_step(ProbeState::NeedMatch, Reply::Accepted, false), Step::Pass);
}

/// A store with a conditional DELETE is not passed until a stale delete was rejected and a current one applied.
#[test]
fn a_store_with_a_conditional_delete_is_probed_for_it() {
    assert_eq!(probe_step(ProbeState::NeedMatch, Reply::Accepted, true), Step::Continue(ProbeState::NeedDeleteStale));
    assert_eq!(probe_step(ProbeState::NeedDeleteStale, Reply::Rejected, true), Step::Continue(ProbeState::NeedDeleteMatch));
    assert_eq!(probe_step(ProbeState::NeedDeleteMatch, Reply::Accepted, true), Step::Pass);
    assert_eq!(probe_step(ProbeState::NeedDeleteStale, Reply::Accepted, true), Step::Unsupported, "a delete that ignores If-Match");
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
        assert_eq!(probe_step(s, r, false), Step::Unsupported, "{s:?} {r:?}");
    }
}
