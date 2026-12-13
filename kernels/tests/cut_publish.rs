//! `cut_publish::pass_verdict`: a cut publishes its manifest only from a pass that rotated and skipped nothing, retries a skip a concurrent
//! write explains, and fails the rest. Red under `mut_cut_publishes_with_skips`, `mut_cut_refuses_a_clean_pass` (and `mut_cut_ignores_blocked_flush`).
use glidefs_kernels::cut_publish::{Verdict, pass_verdict};

#[test]
fn a_clean_pass_publishes() {
    for pass in [1usize, 2, 8] {
        assert_eq!(
            pass_verdict(0, 0, false, pass, 8),
            Verdict::Publish,
            "pass {pass}: nothing skipped, so the manifest is serialised"
        );
    }
    assert_eq!(
        pass_verdict(0, 0, false, 8, 8),
        Verdict::Publish,
        "the last pass may publish"
    );
}

#[test]
fn a_skip_a_write_explains_is_flushed_again_never_published() {
    assert_eq!(
        pass_verdict(3, 3, false, 1, 8),
        Verdict::Retry,
        "every skip raced: flush again, do not publish the skipped blocks' old data"
    );
    assert_eq!(pass_verdict(1, 1, false, 7, 8), Verdict::Retry);
}

#[test]
fn an_unexplained_skip_or_spent_budget_fails() {
    assert_eq!(
        pass_verdict(3, 2, false, 1, 8),
        Verdict::Fail,
        "a skip no write explains"
    );
    assert_eq!(pass_verdict(1, 0, false, 1, 8), Verdict::Fail);
    assert_eq!(
        pass_verdict(3, 3, false, 8, 8),
        Verdict::Fail,
        "no passes left"
    );
}

#[test]
fn a_pass_that_never_rotated_fails_even_with_nothing_skipped() {
    assert_eq!(pass_verdict(0, 0, true, 1, 8), Verdict::Fail);
    assert_eq!(pass_verdict(2, 2, true, 1, 8), Verdict::Fail);
}
