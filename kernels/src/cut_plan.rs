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
//! The recheck, the index entry and the tomb of T2.2 (5)-(6) land with the key layout (P7b); keys and purge are unchanged here.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and `kernels/tests/cut_plan.rs` calls the real kernel red):
//! `mut_cut_plan_snapshot_before_cut_commit`, `mut_cut_plan_accepts_a_non_cut_commit`, `mut_cut_plan_slot_is_wal`, `mut_cut_plan_expired_cut_writes`,
//! `mut_cut_plan_retries_forever`, `mut_cut_plan_unfenced_is_persisted`; liveness partners `mut_cut_plan_refuses_a_cut_commit`,
//! `mut_cut_plan_expires_early`, `mut_cut_plan_gives_up_at_once`.

use crate::attempts::{next_try, Next as Retry, Site};
#[cfg(verus_only)]
use crate::attempts::next_spec;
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
    /// Snapshot PUTs that failed so far.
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
    /// The cut is over: `persisted` says whether the snapshot is in the store.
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
        (Phase::Snapshot, Obs::Put) => (ended(c), Next::Done { slot: c.slot, persisted: true }),
        (Phase::Snapshot, Obs::Err) => {
            let failed = bumped(c.failed);
            match retry_spec(failed) {
                Retry::Again => if !ok {
                    (ended(c), Next::Fail(Fail::Expired))
                } else {
                    (Cut { failed, ..c }, Next::PutSnapshot { slot: c.slot })
                },
                Retry::GiveUp => (ended(c), Next::Done { slot: c.slot, persisted: false }),
            }
        },
        (Phase::Snapshot, Obs::Unfenced { owed }) => if owed && !cfg!(feature = "mut_cut_plan_unfenced_is_persisted") {
            (ended(c), Next::Fail(Fail::Unfenced))
        } else if owed {
            (ended(c), Next::Done { slot: c.slot, persisted: true })
        } else {
            (ended(c), Next::Done { slot: c.slot, persisted: false })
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
        (Phase::Snapshot, Obs::Put) => (ended_exec(c), Next::Done { slot: c.slot, persisted: true }),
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
                    (ended_exec(c), Next::Fail(Fail::Expired))
                } else {
                    (Cut { failed, ..c }, Next::PutSnapshot { slot: c.slot })
                }
            } else {
                (ended_exec(c), Next::Done { slot: c.slot, persisted: false })
            }
        },
        (Phase::Snapshot, Obs::Unfenced { owed }) => if owed && !cfg!(feature = "mut_cut_plan_unfenced_is_persisted") {
            (ended_exec(c), Next::Fail(Fail::Unfenced))
        } else if owed {
            (ended_exec(c), Next::Done { slot: c.slot, persisted: true })
        } else {
            (ended_exec(c), Next::Done { slot: c.slot, persisted: false })
        },
        _ => (ended_exec(c), Next::Fail(Fail::Protocol)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Proofs (no bound: each is over every state, every observation and every WAL counter)
// ---------------------------------------------------------------------------------------------------------------------------------

/// A cut in a phase that has put, or may put, an object holds the commit that licenses it.
pub open spec fn inv(c: Cut) -> bool {
    (c.phase is Marker || c.phase is Snapshot) ==> (c.slot >= 1 && c.hw >= c.slot)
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

/// `persisted` is true only for a snapshot PUT that landed.
pub proof fn thm_persisted_only_after_the_snapshot_lands(c: Cut, o: Obs, may_write: bool)
    ensures
        (step_spec(c, o, may_write).1 is Done && step_spec(c, o, may_write).1->Done_persisted) ==> (c.phase is Snapshot && o is Put),
{
}

/// The ranking that ends every cut: phase order, then the snapshot PUT's tries left.
pub open spec fn rank(c: Cut) -> int {
    match c.phase {
        Phase::Flush => 1000,
        Phase::Commit => 900,
        Phase::Marker => 800,
        Phase::Snapshot => 700 + (put_bound() as int - c.failed as int),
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
        may_write || !c.req.owned,
    ensures
        step_spec(c, o, may_write).1 != Next::Fail(Fail::Expired),
{
}

/// Partner of the give-up: a snapshot PUT that failed fewer times than its bound is sent again; one that landed is reported persisted.
pub proof fn lemma_a_snapshot_put_retries_until_its_bound(c: Cut, may_write: bool)
    requires
        c.phase is Snapshot,
        c.failed + 1 < put_bound(),
        may_write || !c.req.owned,
    ensures
        step_spec(c, Obs::Err, may_write).1 == (Next::PutSnapshot { slot: c.slot }),
        step_spec(c, Obs::Put, may_write).1 == (Next::Done { slot: c.slot, persisted: true }),
{
}

} // verus!
