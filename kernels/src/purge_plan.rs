//! A volume's purge as a step machine (design v5.1 s8, F4), proven with Verus. The production purge feeds each reply back and performs the
//! request [`Next`] names; every decision (admission, fast or slow path, step order, what a refusal or a failure does) is here.
//!
//! A purge names the incarnation it destroys (`expected inc`, required: CE-G) and holds a token. [`start`] gives the plan and its first request
//! (`ReadHead`); [`step`] takes the reply ([`Obs`]) and returns the next plan and request:
//!
//! * Admission: no head, or a head of another incarnation, is `AlreadyGone` and writes nothing. A head already Purging (`tok == u128::MAX`,
//!   the retry handle of a crashed purge) resumes at the incarnation tomb for any token (the claim was admitted, and it fenced every holder).
//!   Otherwise the token must be at or above the head's (`Stale` writes nothing: the token catches up and the purge is admitted).
//! * Fast path (`cut_hw == 0` and not indexed): one conditional delete of the head at the version read, no inc tomb.
//! * Slow path, in order: claim CAS (Purging, tok MAX), PUT the incarnation tomb (create-only), LIST + delete `ix/{vol}/{inc}/`, LIST + delete
//!   `so/{vol}/{inc}/`, delete the image entry when indexed, conditional delete of the head, LAST. The index entries are deleted by LIST, never
//!   by a `cut_hw` range (O(live entries)).
//! * Every failure or ambiguous reply (`Obs::Err`) ends the attempt loudly (`Failed`) and resets the plan to admission: the retry re-reads the
//!   head and resumes. A reply the phase cannot take is `Failed` too, never a fall-through to `Done`. A version that moved (`Obs::Moved`: a CAS or
//!   conditional delete refused) re-reads.
//!
//! The model ([`World`]) is the store (one head, the inc tomb, the three delete flags, the acked cut and its snapshot), the plan and its pending
//! request, with these events: the plan's request performed (ok, or an error whose effect may or may not have landed), a crash (the plan is lost
//! and restarts), a holder's commit (a cut, or not), a promote, a snapshot PUT. `apply` is the store's reply to a request.
//!
//! * [`lemma_every_event_keeps_the_invariant`]: `inv` holds after every event, from [`initial`].
//! * [`thm_the_inc_tomb_precedes_the_head_delete`] (F4, CE-3a): a slow head delete is requested only with the tomb PUT, the ix/so/image deletes
//!   done, and the head Purging; the head is deleted last.
//! * [`thm_fast_purge_leaves_no_snapshot`]: a head deleted with no inc tomb has no acked cut, and a snapshot is PUT only after an acked cut.
//! * [`thm_done_means_every_item_was_removed`] (kept, new items): a deleted head of a volume that was cut or promoted has its tomb, ix and so
//!   entries (and its image entry) gone.
//! * [`thm_a_purge_destroys_only_its_expected_incarnation`] (CE-G): admission of another incarnation writes nothing, and no request changes a
//!   head of another incarnation.
//! * [`thm_purge_of_absent_writes_nothing`], [`thm_purge_is_resumable`] (a Purging head of the expected inc resumes at the tomb, and a
//!   crash resumes: `inv` holds across `Crash`), [`thm_no_attach_after_a_purge_claim`] (kept: the claim writes tok MAX, no holder commits on it).
//! * Liveness partners: [`lemma_a_stale_purge_is_admitted_once_its_token_catches_up`], [`lemma_a_moved_version_re_reads`], [`lemma_a_failed_attempt_restarts_at_admission`],
//!   [`lemma_a_clean_run_completes`] (every phase advances on its ok reply: a ranking, no fairness beyond the store answering).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and `kernels/tests/purge_plan.rs`): `mut_head_deleted_first`,
//! `mut_head_deleted_before_inc_tomb`, `mut_purge_absent_creates_head`, `mut_fast_path_with_cut_hw`, `mut_purge_ignores_inc`,
//! `mut_ix_deleted_by_cut_hw_range`.

use vstd::prelude::*;

verus! {

/// The Purging token: the claim stamps it and nothing is at or above it but a Purging head.
pub const PURGING: u128 = 0xFFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFFu128;

/// What the purge asks for: the incarnation it destroys (required) and the caller's token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Req {
    pub inc: u128,
    pub token: u128,
}

/// The head as a read returned it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeadRead {
    pub inc: u128,
    pub tok: u128,
    pub ver: u64,
    pub cut_hw: u64,
    pub indexed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Waiting for the head read.
    Admit,
    /// The claim CAS is out.
    Claim,
    /// The incarnation tomb PUT is out.
    Tomb,
    /// The LIST + delete of `ix/{vol}/{inc}/` is out.
    Ix,
    /// The LIST + delete of `so/{vol}/{inc}/` is out.
    So,
    /// The image-index entry delete is out.
    Img,
    /// The fast path's conditional head delete is out.
    DeleteFast,
    /// The slow path's conditional head delete is out.
    DeleteSlow,
    /// Done, AlreadyGone or Stale was returned.
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Plan {
    pub req: Req,
    pub phase: Phase,
    /// The head version the pending claim or delete is conditioned on.
    pub ver: u64,
    /// The head read says an image entry may name this volume.
    pub indexed: bool,
    /// The head read's `cut_hw` (only a mutant reads it, to range-delete the index).
    pub hw: u64,
}

/// The request the production performs next, and its reply is fed back as an [`Obs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// GET the head. Reply `Obs::Head`.
    ReadHead,
    /// CAS the head at `(inc, ver)` to Purging (tok MAX). Reply `Applied(new ver)`, or `Moved` when the head is not that version.
    Claim { inc: u128, ver: u64 },
    /// PUT `P/s/{h}/{vol}/{inc}.purged` create-only (an existing one is Ok; an ambiguous one is HEADed). Reply `Ok`.
    PutIncTomb { inc: u128 },
    /// LIST `ix/{vol}/{inc}/` and delete every entry listed. Reply `Ok` only when every list and delete was clean (`purge_tally` Done).
    DeleteIx { inc: u128 },
    /// A range delete of the index by `cut_hw` (O(lifetime), D11). No decision returns it; the model has it so a mutant can.
    DeleteIxRange { inc: u128, hw: u64 },
    /// LIST `so/{vol}/{inc}/` and delete the owner markers. Reply `Ok` as above.
    DeleteSo { inc: u128 },
    /// Delete the volume's own image-index entry (`image_entry_goes`). Reply `Ok` (absent is Ok).
    DeleteImage { inc: u128 },
    /// Delete the head at `(inc, ver)` if it is that version. Reply `Ok` or `Moved`.
    DeleteHead { inc: u128, ver: u64 },
    /// The purge is complete.
    Done,
    /// Nothing to purge (no head, or another incarnation's): nothing was written.
    AlreadyGone,
    /// The token is below the head's: nothing was written; it is admitted once the token catches up.
    Stale,
    /// An error or an unexpected reply: the attempt ends loudly (error, metric, alert) and the retry starts again.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Obs {
    Head(Option<HeadRead>),
    /// The claim landed; the new head version.
    Applied(u64),
    /// The step's request succeeded.
    Ok,
    /// A CAS or conditional delete was refused: the version moved.
    Moved,
    /// The request failed or its outcome is unknown.
    Err,
}

pub open spec fn start_spec(req: Req) -> Plan {
    Plan { req, phase: Phase::Admit, ver: 0, indexed: false, hw: 0 }
}

pub fn start(req: Req) -> (r: (Plan, Next))
    ensures
        r.0 == start_spec(req),
        r.1 == Next::ReadHead,
{
    (Plan { req, phase: Phase::Admit, ver: 0, indexed: false, hw: 0 }, Next::ReadHead)
}

pub open spec fn ended(p: Plan) -> Plan {
    Plan { phase: Phase::Ended, ..p }
}

pub open spec fn restarted(p: Plan) -> Plan {
    Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, ..p }
}

pub open spec fn fast_ok(h: HeadRead) -> bool {
    if cfg!(feature = "mut_fast_path_with_cut_hw") {
        !h.indexed
    } else {
        h.cut_hw == 0 && !h.indexed
    }
}

/// Admission: the head read, against the request.
pub open spec fn admit_spec(p: Plan, h: HeadRead) -> (Plan, Next) {
    let inc = p.req.inc;
    if h.inc != inc && !cfg!(feature = "mut_purge_ignores_inc") {
        (ended(p), Next::AlreadyGone)
    } else if h.tok == PURGING {
        (Plan { phase: Phase::Tomb, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::PutIncTomb { inc })
    } else if p.req.token < h.tok {
        (ended(p), Next::Stale)
    } else if fast_ok(h) {
        (Plan { phase: Phase::DeleteFast, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::DeleteHead { inc, ver: h.ver })
    } else {
        (Plan { phase: Phase::Claim, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::Claim { inc, ver: h.ver })
    }
}

pub open spec fn step_spec(p: Plan, o: Obs) -> (Plan, Next) {
    let inc = p.req.inc;
    match (p.phase, o) {
        (Phase::Ended, _) => (p, Next::Failed),
        (_, Obs::Err) => (restarted(p), Next::Failed),
        (Phase::Admit, Obs::Head(None)) => if cfg!(feature = "mut_purge_absent_creates_head") {
            (Plan { phase: Phase::Claim, ver: 0, ..p }, Next::Claim { inc, ver: 0 })
        } else {
            (ended(p), Next::AlreadyGone)
        },
        (Phase::Admit, Obs::Head(Some(h))) => admit_spec(p, h),
        (Phase::Claim, Obs::Applied(v)) => if cfg!(feature = "mut_head_deleted_first") {
            (Plan { phase: Phase::DeleteSlow, ver: v, ..p }, Next::DeleteHead { inc, ver: v })
        } else if cfg!(feature = "mut_head_deleted_before_inc_tomb") {
            (Plan { phase: Phase::Ix, ver: v, ..p }, Next::DeleteIx { inc })
        } else {
            (Plan { phase: Phase::Tomb, ver: v, ..p }, Next::PutIncTomb { inc })
        },
        (Phase::Claim, Obs::Moved) => (restarted(p), Next::ReadHead),
        (Phase::Tomb, Obs::Ok) => if cfg!(feature = "mut_ix_deleted_by_cut_hw_range") {
            (Plan { phase: Phase::Ix, ..p }, Next::DeleteIxRange { inc, hw: p.hw })
        } else {
            (Plan { phase: Phase::Ix, ..p }, Next::DeleteIx { inc })
        },
        (Phase::Ix, Obs::Ok) => (Plan { phase: Phase::So, ..p }, Next::DeleteSo { inc }),
        (Phase::So, Obs::Ok) => if p.indexed {
            (Plan { phase: Phase::Img, ..p }, Next::DeleteImage { inc })
        } else {
            (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver })
        },
        (Phase::Img, Obs::Ok) => (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver }),
        (Phase::DeleteFast, Obs::Ok) | (Phase::DeleteSlow, Obs::Ok) => (ended(p), Next::Done),
        (Phase::DeleteFast, Obs::Moved) | (Phase::DeleteSlow, Obs::Moved) => (restarted(p), Next::ReadHead),
        _ => (restarted(p), Next::Failed),
    }
}

pub fn step(p: Plan, o: Obs) -> (r: (Plan, Next))
    ensures
        r == step_spec(p, o),
{
    let inc = p.req.inc;
    match (p.phase, o) {
        (Phase::Ended, _) => (p, Next::Failed),
        (_, Obs::Err) => (Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, ..p }, Next::Failed),
        (Phase::Admit, Obs::Head(None)) => if cfg!(feature = "mut_purge_absent_creates_head") {
            (Plan { phase: Phase::Claim, ver: 0, ..p }, Next::Claim { inc, ver: 0 })
        } else {
            (Plan { phase: Phase::Ended, ..p }, Next::AlreadyGone)
        },
        (Phase::Admit, Obs::Head(Some(h))) => {
            if h.inc != inc && !cfg!(feature = "mut_purge_ignores_inc") {
                (Plan { phase: Phase::Ended, ..p }, Next::AlreadyGone)
            } else if h.tok == PURGING {
                (Plan { phase: Phase::Tomb, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::PutIncTomb { inc })
            } else if p.req.token < h.tok {
                (Plan { phase: Phase::Ended, ..p }, Next::Stale)
            } else if if cfg!(feature = "mut_fast_path_with_cut_hw") {
                !h.indexed
            } else {
                h.cut_hw == 0 && !h.indexed
            } {
                (Plan { phase: Phase::DeleteFast, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::DeleteHead { inc, ver: h.ver })
            } else {
                (Plan { phase: Phase::Claim, ver: h.ver, indexed: h.indexed, hw: h.cut_hw, ..p }, Next::Claim { inc, ver: h.ver })
            }
        },
        (Phase::Claim, Obs::Applied(v)) => if cfg!(feature = "mut_head_deleted_first") {
            (Plan { phase: Phase::DeleteSlow, ver: v, ..p }, Next::DeleteHead { inc, ver: v })
        } else if cfg!(feature = "mut_head_deleted_before_inc_tomb") {
            (Plan { phase: Phase::Ix, ver: v, ..p }, Next::DeleteIx { inc })
        } else {
            (Plan { phase: Phase::Tomb, ver: v, ..p }, Next::PutIncTomb { inc })
        },
        (Phase::Claim, Obs::Moved) => (Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, ..p }, Next::ReadHead),
        (Phase::Tomb, Obs::Ok) => if cfg!(feature = "mut_ix_deleted_by_cut_hw_range") {
            (Plan { phase: Phase::Ix, ..p }, Next::DeleteIxRange { inc, hw: p.hw })
        } else {
            (Plan { phase: Phase::Ix, ..p }, Next::DeleteIx { inc })
        },
        (Phase::Ix, Obs::Ok) => (Plan { phase: Phase::So, ..p }, Next::DeleteSo { inc }),
        (Phase::So, Obs::Ok) => if p.indexed {
            (Plan { phase: Phase::Img, ..p }, Next::DeleteImage { inc })
        } else {
            (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver })
        },
        (Phase::Img, Obs::Ok) => (Plan { phase: Phase::DeleteSlow, ..p }, Next::DeleteHead { inc, ver: p.ver }),
        (Phase::DeleteFast, Obs::Ok) | (Phase::DeleteSlow, Obs::Ok) => (Plan { phase: Phase::Ended, ..p }, Next::Done),
        (Phase::DeleteFast, Obs::Moved) | (Phase::DeleteSlow, Obs::Moved) => {
            (Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, ..p }, Next::ReadHead)
        },
        _ => (Plan { phase: Phase::Admit, ver: 0, indexed: false, hw: 0, ..p }, Next::Failed),
    }
}

// ---- The model ----

/// The head in the store (one incarnation at a time; another's is only a head of another `inc`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct H {
    pub inc: u128,
    pub tok: u128,
    pub ver: u64,
    pub cut_hw: u64,
    pub indexed: bool,
}

pub struct Store {
    pub head: Option<H>,
    /// The incarnation tomb of `req.inc` exists.
    pub tomb: bool,
    pub ix_gone: bool,
    pub so_gone: bool,
    pub img_gone: bool,
    /// A W-cut commit was acked (a snapshot of `req.inc` may now be PUT).
    pub cut_acked: bool,
    pub snap_put: bool,
    /// A W-promote was acked (an image entry may name the volume).
    pub indexed_ever: bool,
}

pub struct World {
    pub store: Store,
    pub plan: Plan,
    pub next: Next,
}

pub open spec fn read_of(h: H) -> HeadRead {
    HeadRead { inc: h.inc, tok: h.tok, ver: h.ver, cut_hw: h.cut_hw, indexed: h.indexed }
}

/// The store's reply to a request, and the store after it.
pub open spec fn apply(s: Store, n: Next) -> (Store, Obs) {
    match n {
        Next::ReadHead => (s, Obs::Head(match s.head { Some(h) => Some(read_of(h)), None => None })),
        Next::Claim { inc, ver } => match s.head {
            Some(h) => if h.inc == inc && h.ver == ver && h.tok != PURGING && ver < 0xFFFF_FFFF_FFFF_FFFFu64 {
                (Store { head: Some(H { tok: PURGING, ver: (ver + 1) as u64, ..h }), ..s }, Obs::Applied((ver + 1) as u64))
            } else {
                (s, Obs::Moved)
            },
            None => (s, Obs::Moved),
        },
        Next::PutIncTomb { inc } => (Store { tomb: true, ..s }, Obs::Ok),
        Next::DeleteIx { inc } => (Store { ix_gone: true, ..s }, Obs::Ok),
        Next::DeleteIxRange { inc, hw } => (Store { ix_gone: true, ..s }, Obs::Ok),
        Next::DeleteSo { inc } => (Store { so_gone: true, ..s }, Obs::Ok),
        Next::DeleteImage { inc } => (Store { img_gone: true, ..s }, Obs::Ok),
        Next::DeleteHead { inc, ver } => match s.head {
            Some(h) => if h.inc == inc && h.ver == ver {
                (Store { head: None, ..s }, Obs::Ok)
            } else {
                (s, Obs::Moved)
            },
            None => (s, Obs::Moved),
        },
        Next::Done | Next::AlreadyGone | Next::Stale | Next::Failed => (s, Obs::Ok),
    }
}

pub open spec fn terminal(n: Next) -> bool {
    n is Done || n is AlreadyGone || n is Stale || n is Failed
}

pub enum Event {
    /// The pending request is performed, and the reply fed to the plan.
    Perform,
    /// The pending request errors; it landed (the reply was lost) or not.
    PerformErr { landed: bool },
    /// The process dies: the plan is lost and restarts.
    Crash,
    /// A holder's commit on the head (a cut or not). Only a head that is not Purging takes one (the claim fences every holder).
    Commit { cut: bool },
    /// A promote's flag commit.
    Promote,
    /// A snapshot PUT (only after an acked cut).
    PutSnapshot,
}

pub open spec fn step_world(w: World, e: Event) -> World {
    match e {
        Event::Perform => if terminal(w.next) {
            w
        } else {
            let (s2, o) = apply(w.store, w.next);
            let (p2, n2) = step_spec(w.plan, o);
            World { store: s2, plan: p2, next: n2 }
        },
        Event::PerformErr { landed } => if terminal(w.next) {
            w
        } else {
            let s2 = if landed { apply(w.store, w.next).0 } else { w.store };
            let (p2, n2) = step_spec(w.plan, Obs::Err);
            World { store: s2, plan: p2, next: n2 }
        },
        Event::Crash => World { plan: start_spec(w.plan.req), next: Next::ReadHead, ..w },
        Event::Commit { cut } => match w.store.head {
            Some(h) => if h.tok != PURGING && h.inc == w.plan.req.inc && h.ver < 0xFFFF_FFFF_FFFF_FFFFu64 {
                World {
                    store: Store {
                        head: Some(H { ver: (h.ver + 1) as u64, cut_hw: if cut && h.cut_hw == 0 { 1 } else { h.cut_hw }, ..h }),
                        cut_acked: w.store.cut_acked || cut,
                        ..w.store
                    },
                    ..w
                }
            } else {
                w
            },
            None => w,
        },
        Event::Promote => match w.store.head {
            Some(h) => if h.tok != PURGING && h.inc == w.plan.req.inc && h.ver < 0xFFFF_FFFF_FFFF_FFFFu64 {
                World {
                    store: Store { head: Some(H { ver: (h.ver + 1) as u64, indexed: true, ..h }), indexed_ever: true, ..w.store },
                    ..w
                }
            } else {
                w
            },
            None => w,
        },
        Event::PutSnapshot => if w.store.cut_acked {
            World { store: Store { snap_put: true, ..w.store }, ..w }
        } else {
            w
        },
    }
}

/// What the pending request is for each phase.
pub open spec fn pending_matches(p: Plan, n: Next) -> bool {
    let inc = p.req.inc;
    match p.phase {
        Phase::Admit => n == Next::ReadHead || n is Failed,
        Phase::Claim => n == Next::Claim { inc, ver: p.ver },
        Phase::Tomb => n == Next::PutIncTomb { inc },
        Phase::Ix => n == Next::DeleteIx { inc },
        Phase::So => n == Next::DeleteSo { inc },
        Phase::Img => n == Next::DeleteImage { inc },
        Phase::DeleteFast | Phase::DeleteSlow => n == Next::DeleteHead { inc, ver: p.ver },
        Phase::Ended => terminal(n),
    }
}

pub open spec fn purging_at(s: Store, p: Plan) -> bool {
    s.head is Some && s.head->0.inc == p.req.inc && s.head->0.tok == PURGING && s.head->0.ver == p.ver && s.head->0.indexed == p.indexed
}

pub open spec fn inv(w: World) -> bool {
    let s = w.store;
    let p = w.plan;
    &&& pending_matches(p, w.next)
    // A head of this purge's incarnation, if any.
    &&& s.head is Some ==> s.head->0.inc == p.req.inc
    // An acked cut means the head carries cut_hw >= 1; a promote means indexed.
    &&& s.head is Some ==> (s.cut_acked <==> s.head->0.cut_hw >= 1)
    &&& s.head is Some ==> (s.indexed_ever <==> s.head->0.indexed)
    &&& w.next is Done ==> s.head is None
    &&& s.snap_put ==> s.cut_acked
    // A head that is gone: a deleted volume that was cut or promoted had every item removed, tomb first.
    &&& s.head is None && (s.cut_acked || s.indexed_ever) ==> s.tomb && s.ix_gone && s.so_gone && (s.indexed_ever ==> s.img_gone)
    // What each phase has already done in the store.
    &&& (p.phase == Phase::Tomb || p.phase == Phase::Ix || p.phase == Phase::So || p.phase == Phase::Img || p.phase == Phase::DeleteSlow)
        ==> purging_at(s, p)
    &&& (p.phase == Phase::Ix || p.phase == Phase::So || p.phase == Phase::Img || p.phase == Phase::DeleteSlow) ==> s.tomb
    &&& (p.phase == Phase::So || p.phase == Phase::Img || p.phase == Phase::DeleteSlow) ==> s.ix_gone
    &&& (p.phase == Phase::Img || p.phase == Phase::DeleteSlow) ==> s.so_gone
    &&& p.phase == Phase::Img ==> p.indexed
    &&& p.phase == Phase::DeleteSlow ==> (p.indexed ==> s.img_gone)
    // The claim waits on a head at least as new as the version read, which is not Purging at that version.
    &&& p.phase == Phase::Claim ==> s.head is Some && s.head->0.ver >= p.ver && (s.head->0.ver == p.ver ==> s.head->0.tok != PURGING
        && s.head->0.indexed == p.indexed)
    // The fast delete waits on a head at least as new as the read; at that version it is uncut and unindexed.
    &&& p.phase == Phase::DeleteFast ==> s.head is Some && s.head->0.ver >= p.ver && (s.head->0.ver == p.ver ==> s.head->0.cut_hw == 0
        && !s.head->0.indexed && s.head->0.tok != PURGING)
}

pub open spec fn initial(w: World) -> bool {
    &&& w.store.head is None || (w.store.head->0.inc == w.plan.req.inc && w.store.head->0.tok != PURGING && (w.store.cut_acked
        <==> w.store.head->0.cut_hw >= 1) && (w.store.indexed_ever <==> w.store.head->0.indexed))
    &&& !w.store.tomb && !w.store.ix_gone && !w.store.so_gone && !w.store.img_gone
    &&& !w.store.cut_acked && !w.store.snap_put && !w.store.indexed_ever
    &&& w.plan == start_spec(w.plan.req)
    &&& w.next == Next::ReadHead
}

pub proof fn lemma_the_start_is_in_the_invariant(w: World)
    requires
        initial(w),
    ensures
        inv(w),
{
}

pub proof fn lemma_crash_keeps_the_invariant(w: World)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Crash)),
{
}

pub proof fn lemma_commit_keeps_the_invariant(w: World, cut: bool)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Commit { cut })),
{
}

pub proof fn lemma_promote_keeps_the_invariant(w: World)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Promote)),
{
}

pub proof fn lemma_put_snapshot_keeps_the_invariant(w: World)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::PutSnapshot)),
{
}

pub proof fn lemma_perform_err_keeps_the_invariant(w: World, landed: bool)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::PerformErr { landed })),
{
}

pub proof fn lemma_perform_keeps_the_invariant(w: World)
    requires
        inv(w),
    ensures
        inv(step_world(w, Event::Perform)),
{
    if !terminal(w.next) {
        let (s2, o) = apply(w.store, w.next);
        let (p2, n2) = step_spec(w.plan, o);
        match w.plan.phase {
            Phase::Admit => {
                assert(w.next == Next::ReadHead);
                assert(s2 == w.store);
            },
            Phase::Claim => {},
            Phase::Tomb => {},
            Phase::Ix => {},
            Phase::So => {},
            Phase::Img => {},
            Phase::DeleteFast => {},
            Phase::DeleteSlow => {},
            Phase::Ended => {},
        }
    }
}

pub proof fn lemma_every_event_keeps_the_invariant(w: World, e: Event)
    requires
        inv(w),
    ensures
        inv(step_world(w, e)),
{
    match e {
        Event::Perform => lemma_perform_keeps_the_invariant(w),
        Event::PerformErr { landed } => lemma_perform_err_keeps_the_invariant(w, landed),
        Event::Crash => lemma_crash_keeps_the_invariant(w),
        Event::Commit { cut } => lemma_commit_keeps_the_invariant(w, cut),
        Event::Promote => lemma_promote_keeps_the_invariant(w),
        Event::PutSnapshot => lemma_put_snapshot_keeps_the_invariant(w),
    }
}

// ---- Theorems ----

/// F4, CE-3a: the slow head delete is requested only from the phase after the tomb PUT, the ix and so deletes (and the image entry when
/// indexed). The head is deleted last, and the tomb precedes it.
pub proof fn thm_the_inc_tomb_precedes_the_head_delete(p: Plan, o: Obs)
    ensures
        ({
            let r = step_spec(p, o);
            r.1 is DeleteHead && r.0.phase == Phase::DeleteSlow ==> (p.phase == Phase::So && !p.indexed) || p.phase == Phase::Img
        }),
{
}

/// The same over the store: a slow head delete is pending only with the tomb PUT, the ix and so deletes done and the head Purging.
pub proof fn thm_a_slow_head_delete_waits_on_every_item(w: World)
    requires
        inv(w),
        w.plan.phase == Phase::DeleteSlow,
    ensures
        w.store.tomb && w.store.ix_gone && w.store.so_gone && purging_at(w.store, w.plan) && (w.plan.indexed ==> w.store.img_gone),
{
}

/// A head that is gone with no incarnation tomb had no acked cut, no promote and no snapshot: the fast path (no tomb) leaves none behind,
/// because a snapshot is PUT only after its W-cut commit is acked, which sets cut_hw >= 1, and the fast delete lands only on an uncut head.
pub proof fn thm_fast_purge_leaves_no_snapshot(w: World)
    requires
        inv(w),
        w.store.head is None,
        !w.store.tomb,
    ensures
        !w.store.cut_acked && !w.store.indexed_ever && !w.store.snap_put,
{
}

/// A purge reports Done only with the head deleted, and a deleted head of a volume that was cut or promoted has its tomb, ix and so entries (and
/// its image entry) removed.
pub proof fn thm_done_means_every_item_was_removed(w: World)
    requires
        inv(w),
        w.next is Done,
    ensures
        w.store.head is None,
        w.store.cut_acked || w.store.indexed_ever ==> w.store.tomb && w.store.ix_gone && w.store.so_gone && (w.store.indexed_ever
            ==> w.store.img_gone),
{
}

/// CE-G: a head of another incarnation (or none) is `AlreadyGone` and the purge writes nothing; and no request changes a head of another
/// incarnation.
pub proof fn thm_a_purge_destroys_only_its_expected_incarnation(p: Plan, h: HeadRead, s: Store, inc: u128, ver: u64, hw: u64)
    requires
        p.phase == Phase::Admit,
        h.inc != p.req.inc,
    ensures
        step_spec(p, Obs::Head(Some(h))).1 == Next::AlreadyGone,
        s.head is Some && s.head->0.inc != inc ==> apply(s, Next::Claim { inc, ver }).0.head == s.head && apply(
            s,
            Next::DeleteHead { inc, ver },
        ).0.head == s.head,
        apply(s, Next::PutIncTomb { inc }).0.head == s.head && apply(s, Next::DeleteIx { inc }).0.head == s.head && apply(
            s,
            Next::DeleteSo { inc },
        ).0.head == s.head && apply(s, Next::DeleteImage { inc }).0.head == s.head,
{
}

/// No head, no writes: an absent head is `AlreadyGone`, and `AlreadyGone`, `Stale` and `Failed` change nothing.
pub proof fn thm_purge_of_absent_writes_nothing(p: Plan, s: Store)
    requires
        p.phase == Phase::Admit,
    ensures
        step_spec(p, Obs::Head(None)).1 == Next::AlreadyGone,
        apply(s, Next::AlreadyGone).0 == s,
        apply(s, Next::Stale).0 == s,
        apply(s, Next::Failed).0 == s,
{
}

/// A crashed purge resumes: a Purging head of the expected incarnation re-enters at the tomb PUT (every step after it is idempotent), whatever
/// the token; and the invariant holds across a crash at every point.
pub proof fn thm_purge_is_resumable(w: World, h: HeadRead)
    requires
        inv(w),
        h.inc == w.plan.req.inc,
        h.tok == PURGING,
    ensures
        inv(step_world(w, Event::Crash)),
        step_spec(start_spec(w.plan.req), Obs::Head(Some(h))).1 == (Next::PutIncTomb { inc: w.plan.req.inc }),
        step_spec(start_spec(w.plan.req), Obs::Head(Some(h))).0.phase == Phase::Tomb,
{
}

/// Kept: the claim stamps Purging (tok MAX), and no holder commits on a Purging head.
pub proof fn thm_no_attach_after_a_purge_claim(w: World, inc: u128, ver: u64, cut: bool)
    requires
        w.store.head is Some,
        w.store.head->0.inc == inc,
        w.store.head->0.ver == ver,
        w.store.head->0.tok != PURGING,
        ver < 0xFFFF_FFFF_FFFF_FFFFu64,
    ensures
        ({
            let claimed = World { store: apply(w.store, Next::Claim { inc, ver }).0, ..w };
            claimed.store.head is Some && claimed.store.head->0.tok == PURGING && step_world(claimed, Event::Commit { cut }) == claimed
                && step_world(claimed, Event::Promote) == claimed
        }),
{
}

/// The index is deleted by LIST: no step requests a range delete by `cut_hw` (D11, O(live entries)).
pub proof fn thm_ix_is_deleted_by_list(p: Plan, o: Obs)
    ensures
        !(step_spec(p, o).1 is DeleteIxRange),
{
}

/// The fast path is taken only for an uncut, unindexed head.
pub proof fn thm_the_fast_path_is_only_for_an_uncut_head(p: Plan, h: HeadRead)
    requires
        p.phase == Phase::Admit,
    ensures
        step_spec(p, Obs::Head(Some(h))).0.phase == Phase::DeleteFast ==> h.cut_hw == 0 && !h.indexed,
{
}

// ---- Liveness partners ----

/// `Stale` is refused only below the head's token: once the token catches up the purge is admitted (fast or claim).
pub proof fn lemma_a_stale_purge_is_admitted_once_its_token_catches_up(p: Plan, h: HeadRead)
    requires
        p.phase == Phase::Admit,
        h.inc == p.req.inc,
        h.tok != PURGING,
        p.req.token >= h.tok,
    ensures
        step_spec(p, Obs::Head(Some(h))).0.phase == Phase::DeleteFast || step_spec(p, Obs::Head(Some(h))).0.phase == Phase::Claim,
{
}

/// A refused CAS or conditional delete (the version moved) re-reads, and a re-read of the head decides again.
pub proof fn lemma_a_moved_version_re_reads(p: Plan)
    requires
        p.phase == Phase::Claim || p.phase == Phase::DeleteFast || p.phase == Phase::DeleteSlow,
    ensures
        step_spec(p, Obs::Moved).1 == Next::ReadHead,
        step_spec(p, Obs::Moved).0.phase == Phase::Admit,
{
}

/// A failed attempt ends loudly and the retry starts at admission, which resumes from the head.
pub proof fn lemma_a_failed_attempt_restarts_at_admission(p: Plan)
    requires
        p.phase != Phase::Ended,
    ensures
        step_spec(p, Obs::Err).1 == Next::Failed,
        step_spec(p, Obs::Err).0.phase == Phase::Admit,
{
}

pub open spec fn rank(ph: Phase) -> int {
    match ph {
        Phase::Admit => 7,
        Phase::Claim => 6,
        Phase::Tomb => 5,
        Phase::Ix => 4,
        Phase::So => 3,
        Phase::Img => 2,
        Phase::DeleteFast | Phase::DeleteSlow => 1,
        Phase::Ended => 0,
    }
}

/// A clean run completes: every phase past admission advances on its ok reply, strictly lowering the rank to Ended (no fairness beyond the
/// store answering).
pub proof fn lemma_a_clean_run_completes(p: Plan, v: u64)
    requires
        p.phase != Phase::Admit,
        p.phase != Phase::Ended,
    ensures
        ({
            let o = if p.phase == Phase::Claim { Obs::Applied(v) } else { Obs::Ok };
            rank(step_spec(p, o).0.phase) < rank(p.phase)
        }),
{
}

// ---- The refusal's own re-read: a head read always decides ----

/// Admission is total: every head read (or none) is decided, so a re-entered purge always moves.
pub proof fn lemma_admission_is_total(p: Plan, h: Option<HeadRead>)
    requires
        p.phase == Phase::Admit,
    ensures
        step_spec(p, Obs::Head(h)).0.phase != Phase::Admit,
{
}

} // verus!
