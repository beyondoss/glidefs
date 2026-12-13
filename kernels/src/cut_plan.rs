//! The decision of a snapshot cut's writes (DESIGN-v5.2-delta T2.2, work order P7a): a pure step machine, `step(Cut, Obs, may_write) -> (Cut, Next)`,
//! called verbatim by `glidefs`'s `WriteCache::snapshot_owned` (its perform loop issues each [`Next`] and feeds the reply back as an [`Obs`]) and by
//! the v5.1 model's cutter.
//!
//! The order, which nothing else decides: flush passes (`cut_publish::pass_verdict` inside the flush) -> the W-cut commit (its own, always: CE-11)
//! -> [owned] the owner marker -> the snapshot PUT (create-only; tried at most `attempts::Site::CutSnapshotPut` times) -> report. The owner check
//! that precedes it (`snapshot_owner::owned_cut_plan`) is its own kernel and ends an owned retry before a cut starts.
//!
//! * Every object a cut names is keyed by the slot of its own W-cut (`head_kernel::cut_slot`, T2.2a) and nothing else: the marker and the
//!   snapshot are emitted only after a commit the head applied with `cut_hw >= slot >= 1` ([`thm_no_guarded_put_before_its_cut_commit`]).
//! * Exactly one W-cut per cut ([`thm_every_cut_has_its_own_commit`]); a cut that was refused, ambiguous or a non-cut commit writes no object.
//! * An owned cut writes only while its request is younger than the bound (`may_write`, `snapshot_owner::cut_may_write`).
//! * Every refusal has a liveness partner ([`lemma_a_cut_ends`], [`lemma_a_cut_commit_proceeds`], [`lemma_an_unexpired_cut_is_never_expired`],
//!   [`lemma_a_snapshot_put_retries_until_its_bound`]).
//!
//! After the snapshot lands (T2.2 (5)-(6)): the fresh head is read (`Recheck`), judged by `copy_verdict::cut_recheck` (the performer calls it, as the model
//! does) and its verdict fed back: Commit -> the index entry
//! (`PutIx`, then `Done { persisted: true }`: only an indexed snapshot is reported); Refuse, or a head that cannot be read -> the tomb (`PutTomb`) and a
//! loud `Fail::CutRefused`. An entry that cannot be written in its tries is tombed likewise; a tomb that cannot be written is `Fail::TombOwed`.
//!
//! A snapshot PUT that is given up on (its tries ran out, or an owned cut expired after one failed) may still land later: the request is abandoned, not
//! cancelled. It is closed by a tomb of its slot first (`Abandon`, `AbandonExpired`): a snapshot under a tomb is hidden from list, fork and an owned retry's answer
//! (`owned_cut_view`), so what lands later is never reported or indexed. Only the landed tomb ends the cut (`Done { persisted: false }`, or `Fail::Expired`); a tomb that
//! cannot be written in its tries is `Fail::TombOwed`, counted and alerted ([`thm_a_given_up_snapshot_put_is_tombed_before_the_cut_ends`]). The tomb holds while it stands; the collector may remove a tomb whose snapshot is not listed (`gc_pass::tomb_f`) and an abandoned request still in flight can then land. So
//! an owned retry answers a snapshot with no index entry (a late landing, or a cut that crashed before its entry) only after its recheck commits ([`retry_plan`]); a refused one is tombed and cut again
//! ([`thm_an_unindexed_snapshot_is_answered_only_after_a_committing_recheck`]).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and `kernels/tests/cut_plan.rs` calls the real kernel red):
//! `mut_cut_plan_snapshot_before_cut_commit`, `mut_cut_plan_accepts_a_non_cut_commit`, `mut_cut_plan_slot_is_wal`, `mut_cut_plan_expired_cut_writes`,
//! `mut_cut_plan_retries_forever`, `mut_cut_plan_unfenced_is_persisted`, `mut_cut_plan_index_without_recheck`, `mut_cut_plan_refused_cut_indexed`, `mut_cut_plan_gives_up_untombed`, `mut_cut_plan_retry_answers_unchecked`; liveness partners `mut_cut_plan_recheck_tombs_a_clean_cut`, `mut_cut_plan_refuses_a_cut_commit`,
//! `mut_cut_plan_expires_early`, `mut_cut_plan_gives_up_at_once`, `mut_cut_plan_retry_never_answers`.

use crate::attempts::{next_try, Next as Retry, Site};
#[cfg(verus_only)]
use crate::attempts::next_spec;
use crate::copy_verdict::Verdict;
use crate::head_kernel::cut_slot;
#[cfg(verus_only)]
use crate::head_kernel::cut_slot_spec;
use vstd::prelude::*;

verus! {

/// What the caller asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Req {
    /// The cut has an owner: its marker is written before the snapshot, and its writes stop at the request bound.
    pub owned: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    /// Flushing until a pass skips nothing.
    Flush,
    /// The W-cut commit is in flight.
    Commit,
    /// The owner marker PUT is in flight (an owned cut only).
    Marker,
    /// The snapshot PUT is in flight.
    Snapshot,
    /// The fresh head read (`copy_verdict::cut_recheck`) is in flight.
    Recheck,
    /// The index entry PUT is in flight (the recheck committed).
    Index,
    /// The tomb PUT is in flight (the recheck refused, or the entry could not be written).
    Tomb,
    /// The snapshot PUT was given up on (its tries ran out) and its tomb is in flight: the abandoned request may still land, and a snapshot under
    /// a tomb hides it, so an owned retry does not answer it. Ends `Done { persisted: false }`.
    Abandon,
    /// The same, for an owned cut that expired after a failed snapshot PUT. Ends `Fail::Expired`.
    AbandonExpired,
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Cut {
    pub req: Req,
    pub phase: Phase,
    /// The local WAL's write counter at the cut: orders this node's writes and names no store object (T2.2a).
    pub wal: u64,
    /// The cut's slot: its W-cut's `published`. Valid from `Marker` on.
    pub slot: u64,
    /// The `cut_hw` the applied W-cut commit left in the head. Valid from `Marker` on.
    pub hw: u64,
    /// Snapshot PUTs that failed so far (the tries of the object in flight: the snapshot, then the entry or the tomb).
    pub failed: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fail {
    /// The flush failed (an unexplained skip, a blocked pass, a store error): nothing was written.
    Flush,
    /// The W-cut commit was refused, fenced, ambiguous or the head is gone: nothing was written.
    Commit,
    /// The head answered a commit that is not this cut's (`cut_hw < slot`, or slot 0): nothing was written.
    NotACut,
    /// The owner marker PUT failed.
    Marker,
    /// An owned cut's request is older than the bound: no further object is written.
    Expired,
    /// The snapshot PUT was refused, and the take-back of it is owed (`gc_hop`): the cut is not acknowledged.
    Unfenced,
    /// The recheck refused (the head moved, was purged or is gone) or the index entry could not be written; the snapshot is tombed and the cut is not acknowledged.
    CutRefused,
    /// The tomb of a refused snapshot could not be written: the unindexed snapshot object stays, counted.
    TombOwed,
    /// A reply the machine did not ask for.
    Protocol,
    /// A step after the cut ended.
    Ended,
}

/// The request the production performs next; its reply is fed back as an [`Obs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// Flush until no pass skips a block (`cut_publish`). Reply `Flushed { wal }` or `Err`.
    Flush,
    /// The W-cut: commit the live manifest with `cut: true`, even with nothing dirty. Reply `Committed` or `Err` (refused, fenced, ambiguous).
    Commit,
    /// PUT the owner marker for `slot`. Reply `Put` or `Err`.
    PutMarker { slot: u64 },
    /// PUT the snapshot for `slot`, create-only. Reply `Put`, `Err` or `Unfenced`.
    PutSnapshot { slot: u64 },
    /// GET the head, fresh, and judge it with `copy_verdict::cut_recheck` against the cut's own commit. Reply `Rechecked` or `Err` (the head could not be read).
    Recheck,
    /// PUT the index entry `D/ix/{vol}/{inc}/{slot}` (the recheck committed). Reply `Put` or `Err`.
    PutIx { slot: u64 },
    /// PUT the tomb `s/{h}/{vol}/{inc}/{slot}.tomb` (the recheck refused). Reply `Put` or `Err`.
    PutTomb { slot: u64 },
    /// The cut is over: `persisted` says whether the snapshot is in the store and indexed.
    Done { slot: u64, persisted: bool },
    /// The cut ends loudly (an error to the caller).
    Fail(Fail),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Obs {
    /// The flush finished clean; `wal` is the WAL counter its last pass rotated at.
    Flushed { wal: u64 },
    /// The head applied the W-cut: its `published` and `cut_hw` after the commit.
    Committed { published: u64, cut_hw: u64 },
    /// `copy_verdict::cut_recheck`'s verdict on the fresh head and the cut's commit: `Commit` iff the head is the cut's incarnation, not Purging, with the
    /// cut's published and manifest.
    Rechecked(Verdict),
    /// The PUT landed.
    Put,
    /// The step failed (the store refused or did not answer, or the commit was not applied).
    Err,
    /// The snapshot PUT landed and was refused after: `owed` says its take-back did not land (`gc_hop`).
    Unfenced { owed: bool },
}

/// The snapshot PUT's tries: `attempts::bound(Site::CutSnapshotPut)`.
pub open spec fn put_bound() -> u32 {
    crate::attempts::bound_spec(Site::CutSnapshotPut)
}

pub open spec fn start_spec(req: Req) -> Cut {
    Cut { req, phase: Phase::Flush, wal: 0, slot: 0, hw: 0, failed: 0 }
}

pub fn start(req: Req) -> (r: (Cut, Next))
    ensures
        r.0 == start_spec(req),
        r.1 == Next::Flush,
{
    (Cut { req, phase: Phase::Flush, wal: 0, slot: 0, hw: 0, failed: 0 }, Next::Flush)
}

pub open spec fn ended(c: Cut) -> Cut {
    Cut { phase: Phase::Ended, ..c }
}

/// An unowned cut never expires; an owned one writes while `may_write` (`snapshot_owner::cut_may_write`).
pub open spec fn writes_ok(c: Cut, may_write: bool) -> bool {
    if cfg!(feature = "mut_cut_plan_expired_cut_writes") {
        true
    } else if cfg!(feature = "mut_cut_plan_expires_early") {
        !c.req.owned
    } else {
        !c.req.owned || may_write
    }
}

pub open spec fn bumped(failed: u32) -> u32 {
    if failed < u32::MAX { (failed + 1) as u32 } else { failed }
}

pub open spec fn retry_spec(failed: u32) -> Retry {
    if cfg!(feature = "mut_cut_plan_retries_forever") {
        Retry::Again
    } else if cfg!(feature = "mut_cut_plan_gives_up_at_once") {
        Retry::GiveUp
    } else {
        next_spec(Site::CutSnapshotPut, failed, true)
    }
}

pub open spec fn commit_is_ours(slot: u64, cut_hw: u64) -> bool {
    if cfg!(feature = "mut_cut_plan_accepts_a_non_cut_commit") {
        true
    } else if cfg!(feature = "mut_cut_plan_refuses_a_cut_commit") {
        false
    } else {
        slot >= 1 && cut_hw >= slot
    }
}

pub open spec fn slot_of(published: u64, wal: u64) -> u64 {
    if cfg!(feature = "mut_cut_plan_slot_is_wal") { wal } else { cut_slot_spec(published, wal) }
}

pub open spec fn step_spec(c: Cut, o: Obs, may_write: bool) -> (Cut, Next) {
    let ok = writes_ok(c, may_write);
    match (c.phase, o) {
        (Phase::Ended, _) => (c, Next::Fail(Fail::Ended)),
        (Phase::Flush, Obs::Flushed { wal }) => if cfg!(feature = "mut_cut_plan_snapshot_before_cut_commit") {
            (Cut { phase: Phase::Snapshot, wal, slot: wal, hw: 0, failed: 0, ..c }, Next::PutSnapshot { slot: wal })
        } else {
            (Cut { phase: Phase::Commit, wal, ..c }, Next::Commit)
        },
        (Phase::Flush, Obs::Err) => (ended(c), Next::Fail(Fail::Flush)),
        (Phase::Commit, Obs::Committed { published, cut_hw }) => {
            let slot = slot_of(published, c.wal);
            if !commit_is_ours(slot, cut_hw) {
                (ended(c), Next::Fail(Fail::NotACut))
            } else if !ok {
                (ended(c), Next::Fail(Fail::Expired))
            } else if c.req.owned {
                (Cut { phase: Phase::Marker, slot, hw: cut_hw, failed: 0, ..c }, Next::PutMarker { slot })
            } else {
                (Cut { phase: Phase::Snapshot, slot, hw: cut_hw, failed: 0, ..c }, Next::PutSnapshot { slot })
            }
        },
        (Phase::Commit, Obs::Err) => (ended(c), Next::Fail(Fail::Commit)),
        (Phase::Marker, Obs::Put) => if !ok {
            (ended(c), Next::Fail(Fail::Expired))
        } else {
            (Cut { phase: Phase::Snapshot, failed: 0, ..c }, Next::PutSnapshot { slot: c.slot })
        },
        (Phase::Marker, Obs::Err) => (ended(c), Next::Fail(Fail::Marker)),
        (Phase::Snapshot, Obs::Put) => if cfg!(feature = "mut_cut_plan_index_without_recheck") {
            (Cut { phase: Phase::Index, failed: 0, ..c }, Next::PutIx { slot: c.slot })
        } else {
            (Cut { phase: Phase::Recheck, failed: 0, ..c }, Next::Recheck)
        },
        (Phase::Snapshot, Obs::Err) => {
            let failed = bumped(c.failed);
            match retry_spec(failed) {
                Retry::Again => if !ok {
                    (Cut { phase: Phase::AbandonExpired, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
                } else {
                    (Cut { failed, ..c }, Next::PutSnapshot { slot: c.slot })
                },
                Retry::GiveUp => if cfg!(feature = "mut_cut_plan_gives_up_untombed") {
                    (ended(c), Next::Done { slot: c.slot, persisted: false })
                } else {
                    (Cut { phase: Phase::Abandon, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
                },
            }
        },
        (Phase::Snapshot, Obs::Unfenced { owed }) => if owed && !cfg!(feature = "mut_cut_plan_unfenced_is_persisted") {
            (ended(c), Next::Fail(Fail::Unfenced))
        } else if owed {
            (ended(c), Next::Done { slot: c.slot, persisted: true })
        } else {
            (ended(c), Next::Done { slot: c.slot, persisted: false })
        },
        (Phase::Recheck, Obs::Rechecked(v)) => {
            let committed = if cfg!(feature = "mut_cut_plan_refused_cut_indexed") {
                true
            } else if cfg!(feature = "mut_cut_plan_recheck_tombs_a_clean_cut") {
                false
            } else {
                v == Verdict::Commit
            };
            if committed {
                if !ok {
                    (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
                } else {
                    (Cut { phase: Phase::Index, failed: 0, ..c }, Next::PutIx { slot: c.slot })
                }
            } else {
                (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
            }
        },
        // A head that cannot be read proves nothing: the snapshot is tombed (fail closed).
        (Phase::Recheck, Obs::Err) => (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot }),
        (Phase::Index, Obs::Put) => (ended(c), Next::Done { slot: c.slot, persisted: true }),
        // An entry that cannot be written in its tries is taken back: the snapshot is tombed, the cut is not acknowledged.
        (Phase::Index, Obs::Err) => {
            let failed = bumped(c.failed);
            match retry_spec(failed) {
                Retry::Again => if !ok {
                    (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
                } else {
                    (Cut { failed, ..c }, Next::PutIx { slot: c.slot })
                },
                Retry::GiveUp => (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot }),
            }
        },
        (Phase::Tomb, Obs::Put) => (ended(c), Next::Fail(Fail::CutRefused)),
        // A take-back is not bound by the request's age: it is retried to its tries, then owed loudly.
        (Phase::Tomb, Obs::Err) => {
            let failed = bumped(c.failed);
            match retry_spec(failed) {
                Retry::Again => (Cut { failed, ..c }, Next::PutTomb { slot: c.slot }),
                Retry::GiveUp => (ended(c), Next::Fail(Fail::TombOwed)),
            }
        },
        // An abandoned snapshot PUT is closed by its tomb: the request may still land, hidden while the tomb stands. The tomb is retried to its tries, then owed loudly.
        (Phase::Abandon, Obs::Put) => (ended(c), Next::Done { slot: c.slot, persisted: false }),
        (Phase::AbandonExpired, Obs::Put) => (ended(c), Next::Fail(Fail::Expired)),
        (Phase::Abandon, Obs::Err) | (Phase::AbandonExpired, Obs::Err) => {
            let failed = bumped(c.failed);
            match retry_spec(failed) {
                Retry::Again => (Cut { failed, ..c }, Next::PutTomb { slot: c.slot }),
                Retry::GiveUp => (ended(c), Next::Fail(Fail::TombOwed)),
            }
        },
        _ => (ended(c), Next::Fail(Fail::Protocol)),
    }
}

fn ended_exec(c: Cut) -> (r: Cut)
    ensures
        r == ended(c),
{
    Cut { phase: Phase::Ended, ..c }
}

pub fn step(c: Cut, o: Obs, may_write: bool) -> (r: (Cut, Next))
    ensures
        r == step_spec(c, o, may_write),
{
    let ok = if cfg!(feature = "mut_cut_plan_expired_cut_writes") {
        true
    } else if cfg!(feature = "mut_cut_plan_expires_early") {
        !c.req.owned
    } else {
        !c.req.owned || may_write
    };
    match (c.phase, o) {
        (Phase::Ended, _) => (c, Next::Fail(Fail::Ended)),
        (Phase::Flush, Obs::Flushed { wal }) => if cfg!(feature = "mut_cut_plan_snapshot_before_cut_commit") {
            (Cut { phase: Phase::Snapshot, wal, slot: wal, hw: 0, failed: 0, ..c }, Next::PutSnapshot { slot: wal })
        } else {
            (Cut { phase: Phase::Commit, wal, ..c }, Next::Commit)
        },
        (Phase::Flush, Obs::Err) => (ended_exec(c), Next::Fail(Fail::Flush)),
        (Phase::Commit, Obs::Committed { published, cut_hw }) => {
            let slot = if cfg!(feature = "mut_cut_plan_slot_is_wal") { c.wal } else { cut_slot(published, c.wal) };
            let ours = if cfg!(feature = "mut_cut_plan_accepts_a_non_cut_commit") {
                true
            } else if cfg!(feature = "mut_cut_plan_refuses_a_cut_commit") {
                false
            } else {
                slot >= 1 && cut_hw >= slot
            };
            if !ours {
                (ended_exec(c), Next::Fail(Fail::NotACut))
            } else if !ok {
                (ended_exec(c), Next::Fail(Fail::Expired))
            } else if c.req.owned {
                (Cut { phase: Phase::Marker, slot, hw: cut_hw, failed: 0, ..c }, Next::PutMarker { slot })
            } else {
                (Cut { phase: Phase::Snapshot, slot, hw: cut_hw, failed: 0, ..c }, Next::PutSnapshot { slot })
            }
        },
        (Phase::Commit, Obs::Err) => (ended_exec(c), Next::Fail(Fail::Commit)),
        (Phase::Marker, Obs::Put) => if !ok {
            (ended_exec(c), Next::Fail(Fail::Expired))
        } else {
            (Cut { phase: Phase::Snapshot, failed: 0, ..c }, Next::PutSnapshot { slot: c.slot })
        },
        (Phase::Marker, Obs::Err) => (ended_exec(c), Next::Fail(Fail::Marker)),
        (Phase::Snapshot, Obs::Put) => if cfg!(feature = "mut_cut_plan_index_without_recheck") {
            (Cut { phase: Phase::Index, failed: 0, ..c }, Next::PutIx { slot: c.slot })
        } else {
            (Cut { phase: Phase::Recheck, failed: 0, ..c }, Next::Recheck)
        },
        (Phase::Snapshot, Obs::Err) => {
            let failed = if c.failed < u32::MAX { c.failed + 1 } else { c.failed };
            let again = if cfg!(feature = "mut_cut_plan_retries_forever") {
                true
            } else if cfg!(feature = "mut_cut_plan_gives_up_at_once") {
                false
            } else {
                match next_try(Site::CutSnapshotPut, failed, true) {
                    Retry::Again => true,
                    Retry::GiveUp => false,
                }
            };
            if again {
                if !ok {
                    (Cut { phase: Phase::AbandonExpired, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
                } else {
                    (Cut { failed, ..c }, Next::PutSnapshot { slot: c.slot })
                }
            } else if cfg!(feature = "mut_cut_plan_gives_up_untombed") {
                (ended_exec(c), Next::Done { slot: c.slot, persisted: false })
            } else {
                (Cut { phase: Phase::Abandon, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
            }
        },
        (Phase::Snapshot, Obs::Unfenced { owed }) => if owed && !cfg!(feature = "mut_cut_plan_unfenced_is_persisted") {
            (ended_exec(c), Next::Fail(Fail::Unfenced))
        } else if owed {
            (ended_exec(c), Next::Done { slot: c.slot, persisted: true })
        } else {
            (ended_exec(c), Next::Done { slot: c.slot, persisted: false })
        },
        (Phase::Recheck, Obs::Rechecked(v)) => {
            let committed = if cfg!(feature = "mut_cut_plan_refused_cut_indexed") {
                true
            } else if cfg!(feature = "mut_cut_plan_recheck_tombs_a_clean_cut") {
                false
            } else {
                matches!(v, Verdict::Commit)
            };
            if committed {
                if !ok {
                    (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
                } else {
                    (Cut { phase: Phase::Index, failed: 0, ..c }, Next::PutIx { slot: c.slot })
                }
            } else {
                (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
            }
        },
        // A head that cannot be read proves nothing: the snapshot is tombed (fail closed).
        (Phase::Recheck, Obs::Err) => (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot }),
        (Phase::Index, Obs::Put) => (ended_exec(c), Next::Done { slot: c.slot, persisted: true }),
        // An entry that cannot be written in its tries is taken back: the snapshot is tombed, the cut is not acknowledged.
        (Phase::Index, Obs::Err) => {
            let failed = if c.failed < u32::MAX { c.failed + 1 } else { c.failed };
            match (if cfg!(feature = "mut_cut_plan_retries_forever") { Retry::Again } else if cfg!(feature = "mut_cut_plan_gives_up_at_once") { Retry::GiveUp } else { next_try(Site::CutSnapshotPut, failed, true) }) {
                Retry::Again => if !ok {
                    (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot })
                } else {
                    (Cut { failed, ..c }, Next::PutIx { slot: c.slot })
                },
                Retry::GiveUp => (Cut { phase: Phase::Tomb, failed: 0, ..c }, Next::PutTomb { slot: c.slot }),
            }
        },
        (Phase::Tomb, Obs::Put) => (ended_exec(c), Next::Fail(Fail::CutRefused)),
        // A take-back is not bound by the request's age: it is retried to its tries, then owed loudly.
        (Phase::Tomb, Obs::Err) => {
            let failed = if c.failed < u32::MAX { c.failed + 1 } else { c.failed };
            match (if cfg!(feature = "mut_cut_plan_retries_forever") { Retry::Again } else if cfg!(feature = "mut_cut_plan_gives_up_at_once") { Retry::GiveUp } else { next_try(Site::CutSnapshotPut, failed, true) }) {
                Retry::Again => (Cut { failed, ..c }, Next::PutTomb { slot: c.slot }),
                Retry::GiveUp => (ended_exec(c), Next::Fail(Fail::TombOwed)),
            }
        },
        (Phase::Abandon, Obs::Put) => (ended_exec(c), Next::Done { slot: c.slot, persisted: false }),
        (Phase::AbandonExpired, Obs::Put) => (ended_exec(c), Next::Fail(Fail::Expired)),
        (Phase::Abandon, Obs::Err) | (Phase::AbandonExpired, Obs::Err) => {
            let failed = if c.failed < u32::MAX { c.failed + 1 } else { c.failed };
            match (if cfg!(feature = "mut_cut_plan_retries_forever") { Retry::Again } else if cfg!(feature = "mut_cut_plan_gives_up_at_once") { Retry::GiveUp } else { next_try(Site::CutSnapshotPut, failed, true) }) {
                Retry::Again => (Cut { failed, ..c }, Next::PutTomb { slot: c.slot }),
                Retry::GiveUp => (ended_exec(c), Next::Fail(Fail::TombOwed)),
            }
        },
        _ => (ended_exec(c), Next::Fail(Fail::Protocol)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Proofs (no bound: each is over every state, every observation and every WAL counter)
// ---------------------------------------------------------------------------------------------------------------------------------

/// A cut in a phase that has put, or may put, an object holds the commit that licenses it.
pub open spec fn inv(c: Cut) -> bool {
    (c.phase is Marker || c.phase is Snapshot || c.phase is Recheck || c.phase is Index || c.phase is Tomb || c.phase is Abandon || c.phase is AbandonExpired) ==> (c.slot >= 1 && c.hw >= c.slot)
}

/// Safety: no marker and no snapshot is ever emitted before the cut's own W-cut was applied with `cut_hw >= slot >= 1`, and a step keeps that.
/// The slot of the object is the slot the commit licensed.
pub proof fn thm_no_guarded_put_before_its_cut_commit(c: Cut, o: Obs, may_write: bool)
    requires
        inv(c),
    ensures
        inv(step_spec(c, o, may_write).0),
        step_spec(c, o, may_write).1 is PutMarker ==> (
            step_spec(c, o, may_write).0.phase is Marker
                && step_spec(c, o, may_write).1->PutMarker_slot == step_spec(c, o, may_write).0.slot
                && step_spec(c, o, may_write).0.slot >= 1
                && step_spec(c, o, may_write).0.hw >= step_spec(c, o, may_write).0.slot
                && c.phase is Commit && o is Committed),
        step_spec(c, o, may_write).1 is PutSnapshot ==> (
            step_spec(c, o, may_write).0.phase is Snapshot
                && step_spec(c, o, may_write).1->PutSnapshot_slot == step_spec(c, o, may_write).0.slot
                && step_spec(c, o, may_write).0.slot >= 1
                && step_spec(c, o, may_write).0.hw >= step_spec(c, o, may_write).0.slot),
{
}

/// CE-11: the W-cut is requested exactly once per cut, from the flush's end, and no step re-enters the flush: a cut that PUTs a snapshot emitted
/// one `Commit`, its own, and the flush's last commit is never reused.
pub proof fn thm_every_cut_has_its_own_commit(c: Cut, o: Obs, may_write: bool)
    ensures
        step_spec(c, o, may_write).1 is Commit ==> (c.phase is Flush && step_spec(c, o, may_write).0.phase is Commit),
        !(step_spec(c, o, may_write).0.phase is Flush),
        (c.phase is Flush && (step_spec(c, o, may_write).1 is PutMarker || step_spec(c, o, may_write).1 is PutSnapshot)) ==> false,
{
}

/// T2.2a: the slot a cut names is its commit's `published`, whatever the WAL counter reads, and sits at or below the head's `cut_hw`.
pub proof fn thm_a_cuts_slot_is_its_commits_published(c: Cut, published: u64, cut_hw: u64, may_write: bool)
    requires
        c.phase is Commit,
    ensures
        (step_spec(c, Obs::Committed { published, cut_hw }, may_write).1 is PutMarker
            || step_spec(c, Obs::Committed { published, cut_hw }, may_write).1 is PutSnapshot) ==> (
            step_spec(c, Obs::Committed { published, cut_hw }, may_write).0.slot == published && published >= 1 && cut_hw >= published),
{
}

/// An owned cut whose request is past the bound writes no object (a closed tag's marker may already be gone).
pub proof fn thm_an_expired_cut_writes_nothing(c: Cut, o: Obs)
    requires
        c.req.owned,
    ensures
        step_spec(c, o, false).1 is PutMarker ==> false,
        step_spec(c, o, false).1 is PutSnapshot ==> false,
{
}

/// A take-back that is still owed is an error, never a persisted snapshot.
pub proof fn thm_an_owed_take_back_is_never_reported_persisted(c: Cut, may_write: bool)
    requires
        c.phase is Snapshot,
    ensures
        step_spec(c, Obs::Unfenced { owed: true }, may_write).1 == Next::Fail(Fail::Unfenced),
{
}

/// `persisted` is true only for an index entry PUT that landed (after the snapshot's, and the recheck's commit).
pub proof fn thm_persisted_only_after_the_snapshot_lands(c: Cut, o: Obs, may_write: bool)
    ensures
        (step_spec(c, o, may_write).1 is Done && step_spec(c, o, may_write).1->Done_persisted) ==> (c.phase is Index && o is Put),
{
}

/// The ranking that ends every cut: phase order, then the snapshot PUT's tries left.
pub open spec fn rank(c: Cut) -> int {
    match c.phase {
        Phase::Flush => 1000,
        Phase::Commit => 900,
        Phase::Marker => 800,
        Phase::Snapshot => 700 + (put_bound() as int - c.failed as int),
        Phase::Recheck => 600,
        Phase::Index => 500 + (put_bound() as int - c.failed as int),
        Phase::Tomb => 300 + (put_bound() as int - c.failed as int),
        Phase::Abandon => 300 + (put_bound() as int - c.failed as int),
        Phase::AbandonExpired => 300 + (put_bound() as int - c.failed as int),
        Phase::Ended => 0,
    }
}

/// Liveness: every observation of a running cut advances it or ends it, and the snapshot PUT is tried at most its bound.
pub proof fn lemma_a_cut_ends(c: Cut, o: Obs, may_write: bool)
    requires
        !(c.phase is Ended),
        c.failed <= put_bound(),
        put_bound() >= 1,
    ensures
        rank(step_spec(c, o, may_write).0) < rank(c),
        step_spec(c, o, may_write).0.failed <= put_bound(),
{
}

/// Partner of `NotACut`: the commit of a cut (its `published >= 1`, its `cut_hw` at least that) proceeds to the first object, whatever the WAL counter reads,
/// as long as the request may write.
pub proof fn lemma_a_cut_commit_proceeds(c: Cut, published: u64, cut_hw: u64, may_write: bool)
    requires
        c.phase is Commit,
        published >= 1,
        cut_hw >= published,
        may_write,
    ensures
        step_spec(c, Obs::Committed { published, cut_hw }, may_write).1 == (if c.req.owned {
            Next::PutMarker { slot: published }
        } else {
            Next::PutSnapshot { slot: published }
        }),
{
}

/// Partner of `Expired`: a request inside the bound never ends as expired, and an unowned cut never does.
pub proof fn lemma_an_unexpired_cut_is_never_expired(c: Cut, o: Obs, may_write: bool)
    requires
        !(c.phase is AbandonExpired), // reached only from an expired write
        may_write || !c.req.owned,
    ensures
        step_spec(c, o, may_write).1 != Next::Fail(Fail::Expired),
{
}

/// Partner of the give-up: a snapshot PUT that failed fewer times than its bound is sent again; one that landed is rechecked.
pub proof fn lemma_a_snapshot_put_retries_until_its_bound(c: Cut, may_write: bool)
    requires
        c.phase is Snapshot,
        c.failed + 1 < put_bound(),
        may_write || !c.req.owned,
    ensures
        step_spec(c, Obs::Err, may_write).1 == (Next::PutSnapshot { slot: c.slot }),
        step_spec(c, Obs::Put, may_write).1 == (Next::Recheck),
{
}

/// The recheck is the only way to an index entry: a `PutIx` is emitted only on `copy_verdict::cut_recheck`'s `Commit` (the head is the cut's incarnation, not
/// Purging, with the cut's published and manifest) or from its own retry, and the entry carries the cut's slot, which the commit licensed.
pub proof fn thm_an_index_entry_follows_a_committing_recheck(c: Cut, o: Obs, may_write: bool)
    requires
        inv(c),
    ensures
        step_spec(c, o, may_write).1 is PutIx ==> (
            step_spec(c, o, may_write).1->PutIx_slot == c.slot
                && c.slot >= 1
                && c.hw >= c.slot
                && ((c.phase is Recheck && o == Obs::Rechecked(Verdict::Commit))
                    || (c.phase is Index && o is Err))),
{
}

/// A refused recheck, or a head that could not be read, tombs the snapshot and acknowledges nothing: the cut ends in an error (`CutRefused`) after the tomb lands.
pub proof fn thm_a_refused_recheck_tombs_and_fails(c: Cut, v: Verdict, may_write: bool)
    requires
        c.phase is Recheck,
        v != Verdict::Commit,
    ensures
        step_spec(c, Obs::Rechecked(v), may_write).1 == (Next::PutTomb { slot: c.slot }),
        step_spec(step_spec(c, Obs::Rechecked(v), may_write).0, Obs::Put, may_write).1 == Next::Fail(Fail::CutRefused),
        step_spec(c, Obs::Err, may_write).1 == (Next::PutTomb { slot: c.slot }),
{
}

/// Partner of the refusal: a recheck that committed is indexed, as long as
/// the request may write; and the entry that lands is reported persisted.
pub proof fn lemma_a_head_that_still_names_the_cut_is_indexed(c: Cut, may_write: bool)
    requires
        c.phase is Recheck,
        may_write || !c.req.owned,
    ensures
        step_spec(c, Obs::Rechecked(Verdict::Commit), may_write).1 == (Next::PutIx { slot: c.slot }),
        step_spec(step_spec(c, Obs::Rechecked(Verdict::Commit), may_write).0, Obs::Put, may_write).1 == (Next::Done { slot: c.slot, persisted: true }),
{
}

/// Partner of the entry's give-up: an entry PUT that failed fewer times than its bound is sent again; a tomb PUT likewise, and one that landed ends the cut.
pub proof fn lemma_an_index_put_retries_until_its_bound(c: Cut, may_write: bool)
    requires
        c.phase is Index,
        c.failed + 1 < put_bound(),
        may_write || !c.req.owned,
    ensures
        step_spec(c, Obs::Err, may_write).1 == (Next::PutIx { slot: c.slot }),
{
}

pub proof fn lemma_a_tomb_put_retries_until_its_bound(c: Cut, may_write: bool)
    requires
        c.phase is Tomb,
        c.failed + 1 < put_bound(),
    ensures
        step_spec(c, Obs::Err, may_write).1 == (Next::PutTomb { slot: c.slot }),
{
}

/// Safety (the late landing): a snapshot PUT is never given up on, nor left behind by an expired cut, without its tomb first. The step that gives up
/// asks for the tomb of the slot, and only that tomb landing ends the cut (`Done { persisted: false }`, or `Fail::Expired` for an expired cut); a tomb
/// that cannot be written is `Fail::TombOwed`, loud. So no cut ends having abandoned a snapshot PUT that may still land and is not tombed: whatever lands
/// later, while the tomb stands, is hidden: no owned retry answers it.
pub proof fn thm_a_given_up_snapshot_put_is_tombed_before_the_cut_ends(c: Cut, may_write: bool)
    requires
        c.phase is Snapshot,
        c.failed + 1 >= put_bound(),
        may_write || !c.req.owned,
    ensures
        step_spec(c, Obs::Err, may_write).1 == (Next::PutTomb { slot: c.slot }),
        step_spec(step_spec(c, Obs::Err, may_write).0, Obs::Put, may_write).1 == (Next::Done { slot: c.slot, persisted: false }),
{
}

/// The same for an owned cut past its bound: a failed snapshot PUT is tombed, and the cut then ends expired.
pub proof fn thm_an_expired_cut_tombs_its_failed_snapshot_put(c: Cut)
    requires
        c.phase is Snapshot,
        c.req.owned,
        c.failed + 1 < put_bound(),
    ensures
        step_spec(c, Obs::Err, false).1 == (Next::PutTomb { slot: c.slot }),
        step_spec(step_spec(c, Obs::Err, false).0, Obs::Put, false).1 == Next::Fail(Fail::Expired),
{
}

/// Every step that ends a snapshot PUT's tries or the cut's right to write, from the PUT in flight, asks for a tomb, never `Done` or `Fail` at once.
pub proof fn thm_no_failed_snapshot_put_ends_the_cut_untombed(c: Cut, may_write: bool)
    requires
        c.phase is Snapshot,
    ensures
        !(step_spec(c, Obs::Err, may_write).1 is Done),
        step_spec(c, Obs::Err, may_write).1 != Next::Fail(Fail::Expired),
{
}

/// Partner (liveness): the tomb of an abandoned PUT is retried to its bound, and one that lands ends the cut.
pub proof fn lemma_an_abandon_tomb_retries_until_its_bound(c: Cut, may_write: bool)
    requires
        c.phase is Abandon,
        c.failed + 1 < put_bound(),
    ensures
        step_spec(c, Obs::Err, may_write).1 == (Next::PutTomb { slot: c.slot }),
        step_spec(c, Obs::Put, may_write).1 == (Next::Done { slot: c.slot, persisted: false }),
{
}

/// What an owned retry does with the snapshot an earlier cut left (its manifest is there, no tomb).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry2 {
    /// Answer it: the router saves its index entry and reports it persisted.
    Answer,
    /// Tomb it and cut again above its slot: the snapshot may name packs the head dropped since.
    TombAndCut,
}

/// A snapshot with an index entry passed its recheck when its cut wrote the entry: answered as is. One without (its cut gave up, or crashed before the entry)
/// may have landed late or after the head moved on: answered only if the recheck of its manifest against the fresh head commits (`copy_verdict::cut_recheck`).
pub open spec fn retry_plan_spec(indexed: bool, v: Verdict) -> Retry2 {
    if cfg!(feature = "mut_cut_plan_retry_answers_unchecked") {
        Retry2::Answer
    } else if cfg!(feature = "mut_cut_plan_retry_never_answers") {
        if indexed { Retry2::Answer } else { Retry2::TombAndCut }
    } else if indexed || v == Verdict::Commit {
        Retry2::Answer
    } else {
        Retry2::TombAndCut
    }
}

pub fn retry_plan(indexed: bool, v: Verdict) -> (r: Retry2)
    ensures
        r == retry_plan_spec(indexed, v),
{
    if cfg!(feature = "mut_cut_plan_retry_answers_unchecked") {
        Retry2::Answer
    } else if cfg!(feature = "mut_cut_plan_retry_never_answers") {
        if indexed { Retry2::Answer } else { Retry2::TombAndCut }
    } else if indexed || matches!(v, Verdict::Commit) {
        Retry2::Answer
    } else {
        Retry2::TombAndCut
    }
}

/// Safety (the late landing, the crash before the index entry): an owned retry answers a snapshot with no index entry only if its recheck committed.
pub proof fn thm_an_unindexed_snapshot_is_answered_only_after_a_committing_recheck(v: Verdict)
    ensures
        retry_plan_spec(false, v) == Retry2::Answer ==> v == Verdict::Commit,
{
}

/// Partners (liveness): an indexed snapshot, and one whose recheck committed, are answered; a refused one is tombed and cut again.
pub proof fn lemma_a_committed_or_indexed_snapshot_is_answered(indexed: bool, v: Verdict)
    requires
        indexed || v == Verdict::Commit,
    ensures
        retry_plan_spec(indexed, v) == Retry2::Answer,
{
}

pub proof fn lemma_a_refused_unindexed_snapshot_is_cut_again(v: Verdict)
    requires
        v != Verdict::Commit,
    ensures
        retry_plan_spec(false, v) == Retry2::TombAndCut,
{
}

} // verus!
