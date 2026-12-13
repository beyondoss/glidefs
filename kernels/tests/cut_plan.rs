//! `cut_plan::step`: a snapshot cut's writes, driven the way `WriteCache::snapshot_owned` drives them. Red under `mut_cut_plan_snapshot_before_cut_commit`,
//! `mut_cut_plan_accepts_a_non_cut_commit`, `mut_cut_plan_slot_is_wal`, `mut_cut_plan_expired_cut_writes`, `mut_cut_plan_retries_forever`,
//! `mut_cut_plan_unfenced_is_persisted`, and the liveness partners `mut_cut_plan_refuses_a_cut_commit`, `mut_cut_plan_expires_early`,
//! `mut_cut_plan_gives_up_at_once`.
use glidefs_kernels::cut_plan::{retry_plan, start, step, Cut, Fail, Next, Obs, Req, Retry2};
use glidefs_kernels::copy_verdict::{cut_recheck, CutCommit, CutHead, Verdict, Why};

const INC: u128 = 7;
const MAN: u128 = 11;

fn committed_obs(published: u64, cut_hw: u64) -> Obs {
    Obs::Committed { published, cut_hw }
}

const OWNED: Req = Req { owned: true };
const PLAIN: Req = Req { owned: false };

/// Start a cut and feed it the flush and the commit: the state and the first write it asks for.
fn committed(req: Req, wal: u64, published: u64, cut_hw: u64, may_write: bool) -> (Cut, Next) {
    let (c, n) = start(req);
    assert_eq!(n, Next::Flush, "a cut flushes first");
    let (c, n) = step(c, Obs::Flushed { wal }, may_write);
    assert_eq!(n, Next::Commit, "the W-cut follows the flush, always: no object is put before it");
    step(c, committed_obs(published, cut_hw), may_write)
}

#[test]
fn a_cut_commits_its_own_w_cut_before_any_object() {
    // Both an owned and an unowned cut: the flush's end asks for the commit, never for a PUT (red: mut_cut_plan_snapshot_before_cut_commit).
    for req in [OWNED, PLAIN] {
        let (c, n) = start(req);
        assert_eq!(n, Next::Flush);
        let (_, n) = step(c, Obs::Flushed { wal: 7 }, true);
        assert_eq!(n, Next::Commit);
    }
}

#[test]
fn an_owned_cut_puts_its_marker_then_its_snapshot_at_the_commits_slot() {
    let (c, n) = committed(OWNED, 3, 9, 9, true);
    assert_eq!(n, Next::PutMarker { slot: 9 });
    let (c, n) = step(c, Obs::Put, true);
    assert_eq!(n, Next::PutSnapshot { slot: 9 });
    let (_, n) = step(c, Obs::Put, true);
    assert_eq!(n, Next::Recheck, "a landed snapshot is rechecked before it is indexed (red: mut_cut_plan_index_without_recheck)");
}

#[test]
fn an_unowned_cut_puts_no_marker() {
    let (c, n) = committed(PLAIN, 3, 4, 4, true);
    assert_eq!(n, Next::PutSnapshot { slot: 4 });
    let (_, n) = step(c, Obs::Put, true);
    assert_eq!(n, Next::Recheck);
}

#[test]
fn the_slot_is_the_commits_published_never_the_wal_counter() {
    // A relocated volume's WAL counter restarts below every earlier slot (red: mut_cut_plan_slot_is_wal, mut_cut_names_by_wal_counter).
    for wal in [0u64, 1, 9, 1000] {
        let (_, n) = committed(PLAIN, wal, 9, 9, true);
        assert_eq!(n, Next::PutSnapshot { slot: 9 }, "wal {wal}");
    }
}

#[test]
fn a_commit_that_is_not_a_cut_writes_nothing() {
    // `cut_hw` below the slot, and slot 0: the head did not apply this cut's W-cut (red: mut_cut_plan_accepts_a_non_cut_commit).
    for (published, cut_hw) in [(5u64, 4u64), (5, 0), (0, 0)] {
        let (_, n) = committed(OWNED, 1, published, cut_hw, true);
        assert_eq!(n, Next::Fail(Fail::NotACut), "published {published} cut_hw {cut_hw}");
    }
}

#[test]
fn a_commit_that_is_a_cut_proceeds() {
    // Partner of the refusal above (red: mut_cut_plan_refuses_a_cut_commit): cut_hw at or above the slot goes on.
    for (published, cut_hw) in [(1u64, 1u64), (5, 5), (5, 8)] {
        let (_, n) = committed(PLAIN, 1, published, cut_hw, true);
        assert_eq!(n, Next::PutSnapshot { slot: published });
    }
}

#[test]
fn a_refused_flush_or_commit_or_marker_ends_the_cut_without_a_later_write() {
    let (c, _) = start(OWNED);
    assert_eq!(step(c, Obs::Err, true).1, Next::Fail(Fail::Flush));
    let (c, _) = start(OWNED);
    let (c, _) = step(c, Obs::Flushed { wal: 1 }, true);
    assert_eq!(step(c, Obs::Err, true).1, Next::Fail(Fail::Commit));
    let (c, _) = committed(OWNED, 1, 2, 2, true);
    let (c, n) = step(c, Obs::Err, true);
    assert_eq!(n, Next::Fail(Fail::Marker));
    assert_eq!(step(c, Obs::Put, true).1, Next::Fail(Fail::Ended), "an ended cut writes nothing more");
}

#[test]
fn an_expired_owned_cut_writes_no_object() {
    // Past the bound (`may_write` false): no marker, no snapshot, on any step (red: mut_cut_plan_expired_cut_writes).
    let (_, n) = committed(OWNED, 1, 2, 2, false);
    assert_eq!(n, Next::Fail(Fail::Expired));
    let (c, _) = committed(OWNED, 1, 2, 2, true);
    assert_eq!(step(c, Obs::Put, false).1, Next::Fail(Fail::Expired), "expired between the marker and the snapshot");
    let (c, _) = committed(PLAIN, 1, 2, 2, true);
    assert_eq!(step(c, Obs::Err, false).1, Next::PutSnapshot { slot: 2 }, "an unowned cut has no bound");
}

#[test]
fn a_cut_inside_the_bound_is_never_expired() {
    // Partner (red: mut_cut_plan_expires_early): an owned cut with `may_write` writes; an unowned cut writes whatever `may_write` says.
    let (c, n) = committed(OWNED, 1, 2, 2, true);
    assert_eq!(n, Next::PutMarker { slot: 2 });
    assert_eq!(step(c, Obs::Put, true).1, Next::PutSnapshot { slot: 2 });
    let (_, n) = committed(PLAIN, 1, 2, 2, false);
    assert_eq!(n, Next::PutSnapshot { slot: 2 });
}

/// The snapshot PUTs a cut makes when every one fails, capped so a mutant that never gives up fails the test instead of hanging it.
fn puts_until_done(req: Req) -> (u32, Next) {
    let (mut c, mut n) = committed(req, 1, 2, 2, true);
    if req.owned {
        (c, n) = step(c, Obs::Put, true);
    }
    let mut puts = 0;
    while matches!(n, Next::PutSnapshot { .. }) && puts < 20 {
        puts += 1;
        (c, n) = step(c, Obs::Err, true);
    }
    (puts, n)
}

#[test]
fn a_failing_snapshot_put_is_tried_exactly_its_bound_then_reported_not_persisted() {
    // `attempts::Site::CutSnapshotPut` = 3 (red: mut_cut_plan_retries_forever, and mut_cut_plan_gives_up_at_once as the partner).
    for req in [OWNED, PLAIN] {
        let (puts, n) = puts_until_done(req);
        assert_eq!((puts, n), (3, Next::PutTomb { slot: 2 }), "the give-up asks for the slot's tomb, not for the end (red: mut_cut_plan_gives_up_untombed)");
    }
}

/// The late landing: the abandoned snapshot PUT may still land, so the cut ends only after the slot's tomb landed (a snapshot under a tomb is no root and
/// is hidden). Red under `mut_cut_plan_gives_up_untombed` (the cut ends `Done` at the give-up, the PUT free to land unhidden).
#[test]
fn a_snapshot_put_given_up_on_is_tombed_before_the_cut_ends() {
    for req in [OWNED, PLAIN] {
        let (mut c, mut n) = committed(req, 1, 2, 2, true);
        if req.owned {
            (c, n) = step(c, Obs::Put, true);
        }
        for _ in 0..3 {
            assert!(matches!(n, Next::PutSnapshot { slot: 2 }), "{n:?}");
            (c, n) = step(c, Obs::Err, true);
        }
        assert_eq!(n, Next::PutTomb { slot: 2 });
        // The tomb is tried its bound, as every take-back is; one that lands ends the cut not persisted.
        let (c2, n2) = step(c, Obs::Err, true);
        assert_eq!(n2, Next::PutTomb { slot: 2 });
        assert_eq!(step(c2, Obs::Put, true).1, Next::Done { slot: 2, persisted: false });
        // A tomb that cannot be written is owed loudly, never a clean end.
        let (mut cc, mut nn) = (c, n);
        for _ in 0..10 {
            if !matches!(nn, Next::PutTomb { .. }) {
                break;
            }
            (cc, nn) = step(cc, Obs::Err, true);
        }
        assert_eq!(nn, Next::Fail(Fail::TombOwed));
    }
}

/// An owned cut past its bound whose snapshot PUT failed once may not write again, but that PUT may have landed: it is tombed, then the cut is expired.
#[test]
fn an_expired_cut_tombs_its_failed_snapshot_put() {
    let (mut c, mut n) = committed(OWNED, 1, 2, 2, true);
    (c, n) = step(c, Obs::Put, true);
    assert_eq!(n, Next::PutSnapshot { slot: 2 });
    let (c, n) = step(c, Obs::Err, false);
    assert_eq!(n, Next::PutTomb { slot: 2 }, "a failed PUT of an expired cut is tombed, not left");
    assert_eq!(step(c, Obs::Put, false).1, Next::Fail(Fail::Expired));
}

#[test]
fn a_snapshot_put_that_lands_after_failures_is_persisted() {
    let (c, _) = committed(PLAIN, 1, 2, 2, true);
    let (c, n) = step(c, Obs::Err, true);
    assert_eq!(n, Next::PutSnapshot { slot: 2 }, "one failure: sent again");
    assert_eq!(step(c, Obs::Put, true).1, Next::Recheck);
}

#[test]
fn a_refused_cut_with_its_take_back_owed_is_an_error_and_one_taken_back_is_not_persisted() {
    // red: mut_cut_plan_unfenced_is_persisted
    let (c, _) = committed(PLAIN, 1, 2, 2, true);
    assert_eq!(step(c, Obs::Unfenced { owed: true }, true).1, Next::Fail(Fail::Unfenced));
    assert_eq!(step(c, Obs::Unfenced { owed: false }, true).1, Next::Done { slot: 2, persisted: false });
}

#[test]
fn a_reply_the_machine_did_not_ask_for_ends_the_cut() {
    let (c, _) = start(PLAIN);
    assert_eq!(step(c, Obs::Put, true).1, Next::Fail(Fail::Protocol));
}

/// A plain cut driven to its snapshot PUT and past it: the state that waits for the recheck's verdict.
fn rechecking() -> Cut {
    let (c, _) = committed(PLAIN, 1, 2, 2, true);
    let (c, n) = step(c, Obs::Put, true);
    assert_eq!(n, Next::Recheck);
    c
}

/// The verdict production feeds back: `copy_verdict::cut_recheck` of the cut's commit (slot 2) against the head the recheck read.
fn verdict_of(head: CutHead) -> Obs {
    Obs::Rechecked(cut_recheck(CutCommit { inc: INC, published: 2, man: MAN, ver: 2 }, head))
}

fn head(published: u64) -> CutHead {
    CutHead::Present { inc: INC, purging: false, published, man: MAN, ver: 3 }
}

#[test]
fn a_head_that_still_names_the_cut_is_indexed_and_the_indexed_cut_is_persisted() {
    // Partner of the refusal below (red: mut_cut_plan_recheck_tombs_a_clean_cut).
    for req in [OWNED, PLAIN] {
        let (mut c, mut n) = committed(req, 1, 2, 2, true);
        if req.owned {
            (c, n) = step(c, Obs::Put, true);
        }
        assert_eq!(n, Next::PutSnapshot { slot: 2 });
        let (c, n) = step(c, Obs::Put, true);
        assert_eq!(n, Next::Recheck);
        let (c, n) = step(c, verdict_of(head(2)), true);
        assert_eq!(n, Next::PutIx { slot: 2 });
        assert_eq!(step(c, Obs::Put, true).1, Next::Done { slot: 2, persisted: true });
    }
}

#[test]
fn a_head_that_moved_gone_or_purging_tombs_the_snapshot_and_fails_the_cut() {
    // red: mut_cut_plan_refused_cut_indexed, mut_cut_plan_index_without_recheck, and `copy_verdict`'s mut_cut_reports_without_recheck
    let moved = [
        (head(3), Why::CutHeadMoved),
        (CutHead::Present { inc: INC, purging: false, published: 2, man: MAN + 1, ver: 3 }, Why::CutHeadMoved),
        (CutHead::Present { inc: INC + 1, purging: false, published: 2, man: MAN, ver: 3 }, Why::HeadOfAnotherInc),
        (CutHead::Present { inc: INC, purging: true, published: 2, man: MAN, ver: 3 }, Why::HeadPurging),
        (CutHead::Absent, Why::CutHeadGone),
    ];
    for (h, why) in moved {
        let obs = verdict_of(h);
        assert_eq!(obs, Obs::Rechecked(Verdict::Refuse(why)), "{h:?}");
        let (c, n) = step(rechecking(), obs, true);
        assert_eq!(n, Next::PutTomb { slot: 2 }, "{h:?}");
        assert_eq!(step(c, Obs::Put, true).1, Next::Fail(Fail::CutRefused), "{h:?}");
    }
    // A head that cannot be read proves nothing: tombed too.
    assert_eq!(step(rechecking(), Obs::Err, true).1, Next::PutTomb { slot: 2 });
}

#[test]
fn a_promote_flag_that_moves_the_head_version_does_not_refuse_the_cut() {
    let h = CutHead::Present { inc: INC, purging: false, published: 2, man: MAN, ver: 99 };
    assert_eq!(step(rechecking(), verdict_of(h), true).1, Next::PutIx { slot: 2 });
}

#[test]
fn an_index_put_that_keeps_failing_is_tried_its_bound_then_tombed() {
    let (mut c, mut n) = step(rechecking(), verdict_of(head(2)), true);
    let mut puts = 0;
    while matches!(n, Next::PutIx { .. }) && puts < 20 {
        puts += 1;
        (c, n) = step(c, Obs::Err, true);
    }
    assert_eq!(puts, 3);
    assert_eq!(n, Next::PutTomb { slot: 2 }, "an entry that cannot land takes its snapshot back");
}

#[test]
fn a_tomb_that_cannot_be_written_is_owed_loudly_after_its_bound() {
    let (mut c, mut n) = step(rechecking(), Obs::Err, true);
    let mut puts = 0;
    while matches!(n, Next::PutTomb { .. }) && puts < 20 {
        puts += 1;
        (c, n) = step(c, Obs::Err, true);
    }
    assert_eq!(puts, 3);
    assert_eq!(n, Next::Fail(Fail::TombOwed));
}

/// An owned retry answers a snapshot with no index entry (its cut gave up and the PUT landed late, or its cut crashed before the entry) only after its
/// recheck committed; a refused one is tombed and cut again; an indexed one is answered as it stands. Red under `mut_cut_plan_retry_answers_unchecked`,
/// and `mut_cut_plan_retry_never_answers` as the liveness partner.
#[test]
fn an_unindexed_snapshot_is_answered_only_after_a_committing_recheck() {
    let refused = [Why::CutHeadMoved, Why::CutHeadGone, Why::HeadPurging, Why::HeadOfAnotherInc];
    for why in refused {
        assert_eq!(retry_plan(false, Verdict::Refuse(why)), Retry2::TombAndCut, "{why:?}");
        assert_eq!(retry_plan(true, Verdict::Refuse(why)), Retry2::Answer, "an indexed snapshot passed its recheck when its entry was written");
    }
    assert_eq!(retry_plan(false, Verdict::Commit), Retry2::Answer);
    assert_eq!(retry_plan(true, Verdict::Commit), Retry2::Answer);
}
