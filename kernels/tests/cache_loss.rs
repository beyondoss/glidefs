//! `glidefs_kernels::cache_loss` (bug 22): the attach's verdict over the head's writer mark and the cache directory's own attach id, called as the
//! router calls it. Each test states a theorem of the module; `mut_cache_loss_today` turns the first three red.

use glidefs_kernels::cache_loss::{Local, Verdict, attach_verdict, clear_go, clear_go_failed_create, mark_to_set, may_clear_failed_create, may_clear_mark, may_make_head, resident_on_create, OnCreate, map_still_current, superseded};
use glidefs_kernels::handoff_phase::{Gate, Phase, WritesEnded, writes_ended};
use glidefs_kernels::head_kernel::{Class, Head, Life, Manifest, create};

/// The proof a clear takes: a closed gate with nothing in flight.
fn ended() -> WritesEnded {
    writes_ended(Gate { phase: Phase::Closed, inflight: 0 }).expect("a closed idle gate")
}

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

/// Bug 26: the go-ahead to seize a head is decided over the head's mark and the cache's own id (never a verdict a caller hands in), and carries the mark
/// that verdict decides. A mark the directory does not own mints none, so no seize is written over it.
#[test]
fn only_a_head_the_cache_may_attach_mints_the_go_ahead() {
    use glidefs_kernels::cache_loss::attach_go;
    assert!(attach_go(5, Local::Absent, 7).is_none(), "a lost cache: a mark and an absent directory");
    assert!(attach_go(5, Local::Attached(6), 7).is_none(), "a mark the directory does not own");
    assert_eq!(attach_go(0, Local::Absent, 7).expect("no mark mints one").mark(), mark_to_set(Verdict::Proceed, 7));
    assert_eq!(attach_go(5, Local::Attached(5), 7).expect("the cache's own mark mints one").mark(), 0, "a replay leaves the head's mark");
}

#[test]
fn a_drain_of_a_writable_export_never_clears_the_mark() {
    // `mut_drain_alone_clears_mark` clears here: a write acked after the drain would be covered by no mark.
    for remaining in [0u64, 1] {
        for (skip, fenced, drained, ahead) in [(false, false, true, false), (true, false, true, false), (false, true, true, false), (false, false, false, false), (false, false, true, true)] {
            assert!(!may_clear_mark(false, remaining, skip, fenced, drained, ahead));
        }
    }
}

#[test]
fn a_quiesced_clean_drain_clears_the_mark_and_every_other_state_keeps_it() {
    assert!(may_clear_mark(true, 0, false, false, true, false));
    assert!(!may_clear_mark(true, 1, false, false, true, false), "blocks still owed");
    assert!(!may_clear_mark(true, 0, true, false, true, false), "a purge discards");
    assert!(!may_clear_mark(true, 0, false, true, true, false), "a superseded writer's mark is the new owner's");
    assert!(!may_clear_mark(true, 0, false, false, false, false), "dirty or syncing");
    assert!(!may_clear_mark(true, 0, false, false, true, true), "manifest ahead of the store");
}

#[test]
fn a_failed_create_clears_only_when_quiesced_drained_unsuperseded_and_published() {
    // `mut_failed_create_clears_ahead` clears with the manifest ahead of the store: the mark is the only record of the unpublished pack.
    for q in [false, true] {
        for drained in [false, true] {
            for fenced in [false, true] {
                for ahead in [false, true] {
                    let want = q && drained && !fenced && !ahead;
                    assert_eq!(may_clear_failed_create(q, drained, fenced, ahead), want, "{q} {drained} {fenced} {ahead}");
                    if q {
                        assert_eq!(clear_go_failed_create(&ended(), drained, fenced, ahead).is_some(), want);
                    }
                }
            }
        }
    }
}

#[test]
fn the_go_ahead_to_clear_follows_the_teardown_decision() {
    assert!(clear_go(&ended(), 0, false, false, true, false).is_some());
    assert!(clear_go(&ended(), 0, false, false, true, true).is_none(), "manifest ahead");
}

/// No proof, so no clear, from a gate that still admits or still runs a write. Red under `mut_writes_ended_ignores_inflight`.
#[test]
fn a_clear_needs_a_closed_gate_with_nothing_in_flight() {
    for phase in [Phase::Serving, Phase::Frozen, Phase::Cut, Phase::Closed] {
        for inflight in [0, 1] {
            assert_eq!(writes_ended(Gate { phase, inflight }).is_some(), phase == Phase::Closed && inflight == 0, "{phase:?} {inflight}");
        }
    }
}

/// A head of incarnation `inc` last seized by `holder`, holding `mark`.
fn head(inc: u128, holder: u128, mark: u128) -> Head {
    *create(1, inc, 0, 5, Life::Live, 0, Manifest::Inline(0), holder, Class::Instance, mark).expect("a create").head()
}

/// `mut_attach_keeps_superseded_cache` (main): the head another node attached, drained and detached holds no mark, and the kept cache goes on.
#[test]
fn a_cache_another_node_attached_over_is_superseded() {
    let (me, other) = (1u128, 2u128);
    assert!(superseded(head(9, other, 0), Some(9), Local::Attached(7), Some(me), 5), "another node attached, drained and detached");
    assert!(superseded(head(9, other, 8), Some(9), Local::Attached(7), Some(me), 5), "another node is attached");
    assert!(superseded(head(10, me, 0), Some(9), Local::Attached(7), Some(me), 5), "purged and created again");
}

/// `mut_rollback_leaves_cache`: a rollback keeps the holder; its token is what says the cache was given up.
#[test]
fn a_cache_the_token_has_passed_is_superseded() {
    let me = 1u128;
    assert!(superseded(head(9, me, 0), Some(9), Local::Attached(7), Some(me), 4), "rolled back on its own node");
    assert!(superseded(head(9, me, 0), None, Local::Attached(7), None, 4), "with no recorded identity too");
    assert!(!superseded(head(9, me, 7), Some(9), Local::Attached(7), Some(me), 4), "its own mark stands");
}

#[test]
fn the_same_node_coming_back_is_not_superseded() {
    let (me, other) = (1u128, 2u128);
    assert!(!superseded(head(9, me, 7), Some(9), Local::Attached(7), Some(me), 5), "its own mark");
    assert!(!superseded(head(9, me, 0), Some(9), Local::Attached(7), Some(me), 5), "a clean detach, nobody since");
    assert!(!superseded(head(9, me, 8), Some(9), Local::Attached(7), Some(me), 5), "a lost directory is the verdict's `CacheLost`, not this");
    assert!(!superseded(head(9, other, 7), Some(9), Local::Attached(7), Some(me), 5), "its own mark stands, whatever the node calls itself now");
    assert!(!superseded(head(9, other, 0), None, Local::Attached(7), None, 5), "a node that does not know its identity judges no holder");
}

/// `mut_absent_head_makes_blank`: a directory that has served may hold the only copy of acknowledged writes.
#[test]
fn no_head_is_made_over_a_directory_that_served() {
    for owed in [None, Some(0), Some(3)] {
        assert!(!may_make_head(true, false, false, owed), "a boot, a retry or an attach over a directory that has served");
        assert!(may_make_head(false, false, false, owed) && may_make_head(false, false, true, owed));
    }
    assert!(may_make_head(true, false, true, Some(0)), "an explicit create over a directory that owes nothing");
}

/// `mut_reread_not_judged`: the head a lost CAS reads again is not seized over when it was written since the map was read.
#[test]
fn a_head_written_since_the_map_was_read_is_not_current() {
    let basis = head(9, 1, 0);
    assert!(map_still_current(&basis, &basis));
    assert!(!map_still_current(&basis, &head(9, 2, 0)), "another holder");
    assert!(!map_still_current(&basis, &head(10, 1, 0)), "another incarnation");
    assert!(!map_still_current(&basis, &Head { published: basis.published + 1, ..basis }), "a commit");
    assert!(!map_still_current(&basis, &Head { tok: basis.tok + 1, ..basis }), "a rollback");
}

/// `mut_create_ignores_what_is_owed`: writes that exist only in this directory are not an explicit create's to remove.
#[test]
fn a_create_over_a_directory_that_owes_is_refused() {
    assert!(!may_make_head(true, false, true, Some(1)));
    assert!(!may_make_head(true, false, true, None));
}

/// `mut_recovery_makes_head`: a volume that is recovered had a head, record or no record.
#[test]
fn a_recovery_makes_no_head() {
    for served in [false, true] {
        assert!(!may_make_head(served, true, false, None));
    }
}

/// `mut_resident_answers_any_create`: an export of a volume that is gone answers no create.
#[test]
fn only_the_heads_incarnation_answers_a_create() {
    assert_eq!(resident_on_create(Some(7), 7, 3), OnCreate::Answers);
    assert_eq!(resident_on_create(Some(8), 7, 3), OnCreate::Close);
    assert_eq!(resident_on_create(None, 7, 0), OnCreate::Close);
    assert_eq!(resident_on_create(None, 7, 1), OnCreate::Refuse);
}

// ---- a publish of bytes the local files may lose ------------------------------------------------------------------------------------

/// Red under `mut_publish_ahead_unmarked` and `mut_behind_files_replayed`.
#[test]
fn files_the_store_has_passed_are_discarded_once_the_page_cache_is_gone() {
    use glidefs_kernels::cache_loss::{Opener, attach_id, discard_go};
    use glidefs_kernels::durability::Trust;
    let id = attach_id(0);
    let marked = glidefs_kernels::head_kernel::behind_mark(id);
    let local = Local::Attached(id);
    assert!(marked != id && marked != 0);
    assert_eq!(attach_verdict(marked, local), Verdict::Replay, "still its owner's");
    assert_eq!(attach_verdict(marked, Local::Attached(attach_id(8))), Verdict::CacheLost);
    assert!(discard_go(marked, local, Opener::Sole, Trust::DurableOnly).is_some());
    assert!(discard_go(marked, local, Opener::Sole, Trust::PageCache).is_some());
    assert!(discard_go(marked, local, Opener::Sole, Trust::PageCacheSyncFailed).is_none(), "the page cache is newer than the store");
    assert!(discard_go(marked, local, Opener::Successor, Trust::PageCache).is_none(), "a successor removes nothing");
    assert!(discard_go(id, local, Opener::Sole, Trust::DurableOnly).is_none());
}

/// Red under `mut_renewed_dir_stays_behind`.
#[test]
fn the_attach_after_a_discard_takes_the_plain_mark_again() {
    use glidefs_kernels::cache_loss::{attach_go, attach_id};
    let id = attach_id(40);
    let local = Local::Attached(id);
    let marked = glidefs_kernels::head_kernel::behind_mark(id);
    let go = attach_go(marked, local, attach_id(99)).expect("the owner attaches");
    assert_eq!(go.mark(), 0, "a plain replay leaves the mark");
    assert_eq!(go.renewed(marked, local).mark(), id);
    assert_eq!(attach_go(id, local, 1).unwrap().renewed(id, local).mark(), 0);
}

/// Red under `mut_ahead_publishes_past_skips`.
#[test]
fn a_pass_ahead_of_the_disk_skips_nothing() {
    use glidefs_kernels::cache_loss::may_publish_pass;
    assert!(!may_publish_pass(true, 1));
    assert!(may_publish_pass(true, 0) && may_publish_pass(false, 1));
}
