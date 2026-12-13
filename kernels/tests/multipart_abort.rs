//! `glidefs_kernels::multipart_abort` as `block::pack::BoundedMultipart` calls it. Red under `mut_mp_open_not_aborted`,
//! `mut_mp_completing_not_aborted`, `mut_mp_failed_abort_is_done`, `mut_mp_abort_never_gives_up`.

use glidefs_kernels::multipart_abort::{
    MAX_ABORT_ATTEMPTS, Next, Phase, Reply, abort_next, needs_abort,
};

/// An upload holds billed parts in every phase but the two that ended it: `complete` answered `Ok`, or an abort was acknowledged.
#[test]
fn an_upload_that_ended_is_aborted_unless_completed_or_already_aborted() {
    assert!(
        needs_abort(Phase::Open),
        "a failed stream or a dropped future leaves an open upload"
    );
    assert!(
        needs_abort(Phase::Completing),
        "a failed or cancelled complete may not have landed"
    );
    assert!(!needs_abort(Phase::Completed));
    assert!(!needs_abort(Phase::Aborted));
}

/// A failed abort is never done, and the retries are bounded: attempt `MAX - 1` is the last.
#[test]
fn a_failed_abort_is_retried_within_the_bound_then_given_up() {
    for attempt in 0..MAX_ABORT_ATTEMPTS - 1 {
        assert_eq!(
            abort_next(attempt, Reply::Failed),
            Next::Retry,
            "attempt {attempt}"
        );
    }
    assert_eq!(
        abort_next(MAX_ABORT_ATTEMPTS - 1, Reply::Failed),
        Next::GiveUp
    );
    assert_eq!(
        abort_next(MAX_ABORT_ATTEMPTS + 7, Reply::Failed),
        Next::GiveUp,
        "past the bound is still given up"
    );
}

/// An acknowledged abort, or a store that says the upload is gone, ends the work at any attempt.
#[test]
fn an_acknowledged_or_gone_abort_is_done() {
    for attempt in 0..MAX_ABORT_ATTEMPTS + 2 {
        assert_eq!(abort_next(attempt, Reply::Aborted), Next::Done);
        assert_eq!(abort_next(attempt, Reply::Gone), Next::Done);
    }
}
