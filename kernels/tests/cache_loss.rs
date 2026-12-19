//! `glidefs_kernels::cache_loss` (bug 22): the attach's verdict over the head's writer mark and the cache directory's own attach id, called as the
//! router calls it. Each test states a theorem of the module; `mut_cache_loss_today` turns the first three red.

use glidefs_kernels::cache_loss::{Local, Verdict, attach_verdict, mark_to_set};

#[test]
fn a_fresh_cache_over_an_undrained_head_is_refused_not_opened() {
    // main's behaviour (`mut_cache_loss_today`) is Proceed here: the acknowledged writes the mark stands for are silently dropped.
    assert_eq!(attach_verdict(7, Local::Absent), Verdict::CacheLost);
}

#[test]
fn a_cache_of_another_attach_is_refused() {
    assert_eq!(attach_verdict(7, Local::Attached(8)), Verdict::CacheLost);
}

#[test]
fn no_cache_proceeds_over_a_mark() {
    for mark in [1u128, 7, u128::MAX] {
        for local in [Local::Absent, Local::Attached(1), Local::Attached(7), Local::Attached(u128::MAX)] {
            assert_ne!(attach_verdict(mark, local), Verdict::Proceed, "mark {mark} local {local:?}");
        }
    }
}

#[test]
fn a_cache_replays_only_its_own_mark() {
    assert_eq!(attach_verdict(7, Local::Attached(7)), Verdict::Replay);
}

#[test]
fn a_clear_head_proceeds_whatever_the_cache_holds() {
    for local in [Local::Absent, Local::Attached(3)] {
        assert_eq!(attach_verdict(0, local), Verdict::Proceed);
    }
}

#[test]
fn only_a_proceeding_attach_sets_a_mark() {
    assert_eq!(mark_to_set(Verdict::Proceed, 9), 9);
    assert_eq!(mark_to_set(Verdict::Replay, 9), 0);
    assert_eq!(mark_to_set(Verdict::CacheLost, 9), 0);
}
