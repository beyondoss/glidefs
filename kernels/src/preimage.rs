//! A block's materialization from the store, and the guest writes that race it, as pure functions proven with Verus, called by `glidefs`'s
//! `write_cache` (`inner.rs` the claim map, `write.rs::write_materialized`, `flush.rs` the eviction): a pre-image fetched from the store never
//! lands over a write that was acknowledged, whatever the number of writers, backfills and flushes.
//!
//! * [`claim_step`]: the promote-claim map's slot of one block (`PromoteClaimBitmap`), as a step: a claim is granted only to a free slot and
//!   gets a fresh live token; a guest write that makes the block present invalidates the token (the slot stays held); a release removes the
//!   slot only when the token is its own; a steal replaces a materialization's token. Production's map applies exactly the slot this returns.
//! * [`slot_live`]: whether a token is the slot's live one (`with_claim`).
//! * [`mat_step`]: the order of one materialization, claim then fetch then land (`MaterializationClaim::advance` applies it at the claim, at the
//!   fetch under it and at the landing, and refuses a step out of order; the model takes the same table).
//! * The model ([`Sys`], [`step`]): any number of blocks and actors (each a full-block write or a sub-block write that materializes first), the
//!   guest write's gate entry, data landing and commit, and the flush's rotation, upload, eviction and finish. `step` calls `claim_after_spec`
//!   for every slot change, `preimage_lands_spec` for every landing decision, `mat_step_spec` for every materialization phase and
//!   `flush_kernel::step_spec` for every block phase.
//!
//! Premises (named axioms, not claims about our code):
//! * AX-rwlock: the data-file write lock is granted only when no read-lock holder remains, and a holder releases. A writer holds the read lock
//!   from its gate entry to its commit; a pre-image's landing (`write_materialized`), the flush's rotation and its eviction batch each hold the
//!   write lock, so each is enabled only with every writer outside the gate.
//! * FA-rwlock-fair: once a write lock waits (a landing, a rotation, an eviction batch), no new writer enters the gate.
//! * FA-writer-progress: a writer inside the gate takes its next step.
//! * AX-token-width: a claim token (a `fetch_add` of one) does not wrap.
//!
//! Theorems (no bound on blocks, actors or events):
//! * [`thm_x_a_committed_write_is_never_lost`]: whatever the interleaving, a block's content (the store's for NOT_PRESENT or CLEAN, the active
//!   file's for DIRTY, the flushing file's for SYNCING) is at least every version a guest write acknowledged.
//! * [`thm_x_a_stale_preimage_never_lands`]: a pre-image lands only if it is the store's content of the block and no acknowledged write is newer.
//!
//! NOT proved here (still checked only by the Stateright model in `stateright-model/`): the promote of a SYNCING block from the flushing file
//! (`promote_syncing_blocks`: the stale-zero, waiter and stale-state-claim races) and the eviction drain's necessity. Both need a block of pages and
//! a promote that is not one atomic step; a write here is one version of a whole block, and its promote is atomic, so an eviction under a writer
//! is not observable and `Evict`'s gate on `quiet` (the production `Drained` token) is an enabling condition, not a theorem.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_x9_fetch_before_claim` (a fetch is admitted before the claim; glidefs
//! `write_cache::tests::a_materialization_takes_its_steps_in_the_kernels_order`),
//! `mut_x4_preimage_ignores_token` (see `write_guard`).

#[cfg_attr(not(verus_only), allow(unused_imports))]
use crate::flush_kernel::{Event, Phase};
#[cfg(verus_only)]
use crate::flush_kernel::step_spec;
#[cfg(verus_only)]
use crate::write_guard::preimage_lands_spec;
use vstd::prelude::*;

verus! {

/// One block's slot in the promote-claim map.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot {
    pub token: u64,
    /// No guest write has made the block present since the claim.
    pub valid: bool,
    /// An S3 materialization holds it (it can be stolen); otherwise a promote does.
    pub materializing: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CEv {
    /// A claim with a fresh token: granted only to a free slot.
    Claim { token: u64, materializing: bool },
    /// A guest write makes the block present (`NOT_PRESENT` to `CLEAN`): the live token is invalidated, the slot stays held.
    Invalidate,
    /// The holder of `token` releases.
    Release { token: u64 },
    /// A guest write found the block SYNCING under a materialization: its slot is replaced by a fresh, valid, non-materializing one.
    Steal { token: u64 },
}

pub open spec fn claim_after_spec(slot: Option<Slot>, e: CEv) -> Option<Slot> {
    match e {
        CEv::Claim { token, materializing } => match slot {
            None => Some(Slot { token, valid: true, materializing }),
            Some(_) => slot,
        },
        CEv::Invalidate => match slot {
            Some(s) => Some(Slot { valid: false, ..s }),
            None => None,
        },
        CEv::Release { token } => match slot {
            Some(s) => if s.token == token { None } else { slot },
            None => None,
        },
        CEv::Steal { token } => match slot {
            Some(s) => if s.materializing { Some(Slot { token, valid: true, materializing: false }) } else { slot },
            None => None,
        },
    }
}

/// Whether the event took effect (a claim was granted, a release removed the slot, a steal replaced it, an invalidation found a slot).
pub open spec fn claim_took_spec(slot: Option<Slot>, e: CEv) -> bool {
    match e {
        CEv::Claim { .. } => slot.is_none(),
        CEv::Invalidate => slot.is_some(),
        CEv::Release { token } => slot.is_some() && slot.unwrap().token == token,
        CEv::Steal { .. } => slot.is_some() && slot.unwrap().materializing,
    }
}

/// The slot after `e`, and whether `e` took effect. Production's claim map stores exactly the slot returned.
pub fn claim_step(slot: Option<Slot>, e: CEv) -> (r: (Option<Slot>, bool))
    ensures
        r.0 == claim_after_spec(slot, e),
        r.1 == claim_took_spec(slot, e),
        // A held slot is never granted to a second claim.
        (e is Claim && slot.is_some()) ==> (r.0 == slot && !r.1),
{
    match e {
        CEv::Claim { token, materializing } => match slot {
            None => (Some(Slot { token, valid: true, materializing }), true),
            Some(_) => (slot, false),
        },
        CEv::Invalidate => match slot {
            Some(s) => (Some(Slot { valid: false, ..s }), true),
            None => (None, false),
        },
        CEv::Release { token } => match slot {
            Some(s) => if s.token == token { (None, true) } else { (slot, false) },
            None => (None, false),
        },
        CEv::Steal { token } => match slot {
            Some(s) => if s.materializing { (Some(Slot { token, valid: true, materializing: false }), true) } else { (slot, false) },
            None => (None, false),
        },
    }
}

pub open spec fn live_spec(slot: Option<Slot>, token: u64) -> bool {
    match slot {
        Some(s) => s.valid && s.token == token,
        None => false,
    }
}

/// `token` is the slot's live (held, un-invalidated) token.
pub fn slot_live(slot: Option<Slot>, token: u64) -> (r: bool)
    ensures
        r == live_spec(slot, token),
{
    match slot {
        Some(s) => s.valid && s.token == token,
        None => false,
    }
}

/// Where one actor is. Idle, then a sub-block write's materialization (Claimed, Fetched), then Ready (holds a block it may write), then the
/// guest write inside the rotation gate (In: gate held; Landed: data in the active file).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Aph {
    Idle,
    Claimed,
    Fetched,
    Ready,
    In,
    Landed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MEv {
    Claim,
    Fetch,
    Land,
}

pub open spec fn mat_step_spec(p: Aph, e: MEv) -> Option<Aph> {
    match (p, e) {
        (Aph::Idle, MEv::Claim) => Some(Aph::Claimed),
        (Aph::Claimed, MEv::Fetch) => Some(Aph::Fetched),
        (Aph::Fetched, MEv::Land) => Some(Aph::Ready),
        _ => None,
    }
}

/// The phase after `e`, or none when `e` is out of order: the claim comes first, then the fetch under it, then the landing.
#[cfg(not(feature = "mut_x9_fetch_before_claim"))]
pub fn mat_step(p: Aph, e: MEv) -> (r: Option<Aph>)
    ensures
        r == mat_step_spec(p, e),
        // A fetch happens only under a claim.
        (e == MEv::Fetch && r.is_some()) ==> p == Aph::Claimed,
{
    match (p, e) {
        (Aph::Idle, MEv::Claim) => Some(Aph::Claimed),
        (Aph::Claimed, MEv::Fetch) => Some(Aph::Fetched),
        (Aph::Fetched, MEv::Land) => Some(Aph::Ready),
        _ => None,
    }
}

/// Mutation (fetch-before-claim: the fetch races the flush's eviction and a sibling's newer write, and the block is claimed after).
#[cfg(feature = "mut_x9_fetch_before_claim")]
pub fn mat_step(p: Aph, e: MEv) -> (r: Option<Aph>)
    ensures
        r == mat_step_spec(p, e),
        (e == MEv::Fetch && r.is_some()) ==> p == Aph::Claimed,
{
    match (p, e) {
        (Aph::Idle, MEv::Fetch) => Some(Aph::Fetched),
        (Aph::Fetched, MEv::Claim) => Some(Aph::Fetched),
        (Aph::Idle, MEv::Claim) => Some(Aph::Claimed),
        (Aph::Claimed, MEv::Fetch) => Some(Aph::Fetched),
        (Aph::Fetched, MEv::Land) => Some(Aph::Ready),
        _ => None,
    }
}

// ---- the model ----

#[derive(Clone, Copy)]
pub struct A {
    pub ph: Aph,
    pub b: int,
    pub full: bool,
    /// The version of the write (fresh at gate entry).
    pub v: int,
    pub tok: u64,
    /// The version fetched from the store.
    pub fv: int,
}

pub struct Sys {
    pub a: spec_fn(int) -> A,
    pub phase: spec_fn(int) -> Phase,
    /// The version the store holds.
    pub s3: spec_fn(int) -> int,
    pub act: spec_fn(int) -> int,
    pub flu: spec_fn(int) -> int,
    /// The newest version a guest write acknowledged.
    pub acked: spec_fn(int) -> int,
    pub slot: spec_fn(int) -> Option<Slot>,
    /// The actor that made a CLEAN block so.
    pub cown: spec_fn(int) -> int,
    /// The block is CLEAN because its pre-image was zeros (nothing to land).
    pub zc: spec_fn(int) -> bool,
    /// The flush's snapshot claimed the block; `up`: its upload is done.
    pub snap: spec_fn(int) -> bool,
    pub up: spec_fn(int) -> bool,
    pub next_ver: int,
    pub next_tok: u64,
}

pub enum Ev {
    Claim { i: int, b: int },
    Fetch { i: int, b: int },
    Land { i: int },
    FullClaim { i: int, b: int },
    Enter { i: int, b: int, full: bool },
    WLand { i: int },
    Commit { i: int },
    Rotate,
    Upload { b: int },
    Evict { b: int },
    Finish { b: int },
    Steal { b: int },
    PRelease { b: int },
}

pub open spec fn inside(p: Aph) -> bool {
    p == Aph::In || p == Aph::Landed
}

pub open spec fn quiet(s: Sys) -> bool {
    forall|i: int| !inside(#[trigger] (s.a)(i).ph)
}

pub open spec fn content(s: Sys, b: int) -> int {
    match (s.phase)(b) {
        Phase::Dirty => (s.act)(b),
        Phase::Syncing => (s.flu)(b),
        _ => (s.s3)(b),
    }
}

/// The eviction of a SYNCING block that the flush uploaded: its batch holds the data-file write lock (AX-rwlock).
pub open spec fn evict_ok(s: Sys, b: int) -> bool {
    quiet(s) && (s.phase)(b) == Phase::Syncing && (s.snap)(b) && (s.up)(b)
}

/// A writer may enter the gate on block `b`: it is present (a SYNCING block is promoted), or CLEAN and the writer is a full-block write, or the
/// sub-block writer's own zero pre-image.
pub open spec fn enter_ok(s: Sys, i: int, b: int, full: bool) -> bool {
    (s.phase)(b) == Phase::Dirty || (s.phase)(b) == Phase::Syncing
        || ((s.phase)(b) == Phase::Clean && (full || ((s.cown)(b) == i && (s.zc)(b))))
}

pub open spec fn enabled(s: Sys, e: Ev) -> bool {
    match e {
        Ev::Claim { i, b } => {
            let x = (s.a)(i);
            mat_step_spec(x.ph, MEv::Claim).is_some() && (x.ph == Aph::Idle || x.b == b) && (s.phase)(b) == Phase::NotPresent
                && (s.slot)(b).is_none() && s.next_tok < u64::MAX
        },
        Ev::Fetch { i, b } => {
            let x = (s.a)(i);
            mat_step_spec(x.ph, MEv::Fetch).is_some() && (x.ph == Aph::Idle || x.b == b)
        },
        Ev::Land { i } => mat_step_spec((s.a)(i).ph, MEv::Land).is_some() && quiet(s),
        Ev::FullClaim { i, b } => (s.a)(i).ph == Aph::Idle && (s.phase)(b) == Phase::NotPresent,
        Ev::Enter { i, b, full } => {
            let x = (s.a)(i);
            (x.ph == Aph::Idle || (x.ph == Aph::Ready && x.b == b)) && enter_ok(s, i, b, full)
        },
        Ev::WLand { i } => (s.a)(i).ph == Aph::In,
        Ev::Commit { i } => (s.a)(i).ph == Aph::Landed,
        Ev::Rotate => quiet(s) && forall|b: int| !(#[trigger] (s.snap)(b)),
        Ev::Upload { b } => (s.snap)(b) && !(s.up)(b),
        Ev::Evict { b } => evict_ok(s, b),
        Ev::Finish { b } => (s.snap)(b) && (s.up)(b) && (s.phase)(b) != Phase::Syncing,
        Ev::Steal { b } => (s.slot)(b).is_some() && (s.slot)(b).unwrap().materializing && s.next_tok < u64::MAX,
        Ev::PRelease { b } => (s.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing,
    }
}

pub open spec fn put<T>(f: spec_fn(int) -> T, k: int, v: T) -> spec_fn(int) -> T {
    |i: int| if i == k { v } else { f(i) }
}

pub open spec fn step(s: Sys, e: Ev) -> Sys {
    match e {
        Ev::Claim { i, b } => {
            let x = (s.a)(i);
            Sys {
                a: put(s.a, i, A { ph: mat_step_spec(x.ph, MEv::Claim).unwrap(), b: b, tok: s.next_tok, ..x }),
                phase: put(s.phase, b, Phase::Clean),
                slot: put(s.slot, b, claim_after_spec((s.slot)(b), CEv::Claim { token: s.next_tok, materializing: true })),
                cown: put(s.cown, b, i),
                zc: put(s.zc, b, false),
                next_tok: (s.next_tok + 1) as u64,
                ..s
            }
        },
        Ev::Fetch { i, b } => {
            let x = (s.a)(i);
            Sys { a: put(s.a, i, A { ph: mat_step_spec(x.ph, MEv::Fetch).unwrap(), b: b, fv: (s.s3)(b), ..x }), ..s }
        },
        Ev::Land { i } => {
            let x = (s.a)(i);
            let b = x.b;
            let lands = preimage_lands_spec(live_spec((s.slot)(b), x.tok), (s.phase)(b) == Phase::Clean);
            let slot2 = claim_after_spec((s.slot)(b), CEv::Release { token: x.tok });
            if lands && x.fv > 0 {
                Sys {
                    a: put(s.a, i, A { ph: mat_step_spec(x.ph, MEv::Land).unwrap(), ..x }),
                    act: put(s.act, b, x.fv),
                    phase: put(s.phase, b, Phase::Dirty),
                    slot: put(s.slot, b, slot2),
                    ..s
                }
            } else if lands {
                // The pre-image is zeros: nothing to land, the block stays CLEAN for its owner's write.
                Sys {
                    a: put(s.a, i, A { ph: mat_step_spec(x.ph, MEv::Land).unwrap(), ..x }),
                    zc: put(s.zc, b, true),
                    slot: put(s.slot, b, slot2),
                    ..s
                }
            } else {
                Sys { a: put(s.a, i, A { ph: Aph::Idle, ..x }), slot: put(s.slot, b, slot2), ..s }
            }
        },
        Ev::FullClaim { i, b } => Sys {
            a: put(s.a, i, A { ph: Aph::Ready, b: b, ..(s.a)(i) }),
            phase: put(s.phase, b, Phase::Clean),
            slot: put(s.slot, b, claim_after_spec((s.slot)(b), CEv::Invalidate)),
            cown: put(s.cown, b, i),
            zc: put(s.zc, b, false),
            ..s
        },
        Ev::Enter { i, b, full } => {
            let promoted = (s.phase)(b) == Phase::Syncing;
            Sys {
                a: put(s.a, i, A { ph: Aph::In, b: b, full: full, v: s.next_ver, tok: 0, fv: 0 }),
                // A SYNCING block is promoted: the flushing file's copy goes to the active file and the block is DIRTY.
                act: if promoted { put(s.act, b, (s.flu)(b)) } else { s.act },
                phase: if promoted { put(s.phase, b, step_spec(Phase::Syncing, Event::Write)) } else { s.phase },
                next_ver: s.next_ver + 1,
                ..s
            }
        },
        Ev::WLand { i } => {
            let x = (s.a)(i);
            Sys {
                a: put(s.a, i, A { ph: Aph::Landed, ..x }),
                act: put(s.act, x.b, if (s.act)(x.b) > x.v { (s.act)(x.b) } else { x.v }),
                ..s
            }
        },
        Ev::Commit { i } => {
            let x = (s.a)(i);
            Sys {
                a: put(s.a, i, A { ph: Aph::Idle, ..x }),
                phase: put(s.phase, x.b, step_spec((s.phase)(x.b), Event::Write)),
                acked: put(s.acked, x.b, if (s.acked)(x.b) > x.v { (s.acked)(x.b) } else { x.v }),
                ..s
            }
        },
        Ev::Rotate => Sys {
            phase: |b: int| step_spec((s.phase)(b), Event::Claim),
            flu: |b: int| if (s.phase)(b) == Phase::Dirty { (s.act)(b) } else { (s.flu)(b) },
            snap: |b: int| (s.snap)(b) || (s.phase)(b) == Phase::Dirty,
            act: |b: int| 0,
            ..s
        },
        Ev::Upload { b } => Sys { s3: put(s.s3, b, (s.flu)(b)), up: put(s.up, b, true), ..s },
        Ev::Evict { b } => Sys { phase: put(s.phase, b, step_spec((s.phase)(b), Event::Evict { covered: true })), ..s },
        Ev::Finish { b } => Sys { snap: put(s.snap, b, false), up: put(s.up, b, false), ..s },
        Ev::Steal { b } => Sys {
            slot: put(s.slot, b, claim_after_spec((s.slot)(b), CEv::Steal { token: s.next_tok })),
            next_tok: (s.next_tok + 1) as u64,
            ..s
        },
        Ev::PRelease { b } => Sys {
            slot: put(s.slot, b, claim_after_spec((s.slot)(b), CEv::Release { token: (s.slot)(b).unwrap().token })),
            ..s
        },
    }
}

// ---- the invariant ----

/// A committed write is never lost.
pub open spec fn j1(s: Sys) -> bool {
    forall|b: int| #[trigger] content(s, b) >= (s.acked)(b)
}

/// A live token on a CLEAN block was claimed over the store's current content.
pub open spec fn j2(s: Sys) -> bool {
    forall|i: int| (#[trigger] (s.a)(i).ph == Aph::Claimed || (s.a)(i).ph == Aph::Fetched)
        && live_spec((s.slot)((s.a)(i).b), (s.a)(i).tok) && (s.phase)((s.a)(i).b) == Phase::Clean
        ==> ((s.a)(i).ph == Aph::Fetched ==> (s.a)(i).fv == (s.s3)((s.a)(i).b))
}

/// Tokens and versions are below their counters.
pub open spec fn j3(s: Sys) -> bool {
    &&& s.next_tok >= 1
    &&& s.next_ver >= 1
    &&& forall|b: int| (#[trigger] (s.slot)(b)).is_some() ==> (s.slot)(b).unwrap().token < s.next_tok
    &&& forall|i: int| (#[trigger] (s.a)(i).ph == Aph::Claimed || (s.a)(i).ph == Aph::Fetched) ==> (s.a)(i).tok < s.next_tok
    &&& forall|b: int| #[trigger] (s.acked)(b) < s.next_ver
    &&& forall|b: int| #[trigger] (s.s3)(b) < s.next_ver
    &&& forall|b: int| #[trigger] (s.act)(b) < s.next_ver
    &&& forall|b: int| #[trigger] (s.flu)(b) < s.next_ver
    &&& forall|i: int| #[trigger] (s.a)(i).v < s.next_ver
    &&& forall|i: int| #[trigger] (s.a)(i).fv < s.next_ver
}

/// A writer inside the gate is on a DIRTY block, or a CLEAN block no newer write has been acknowledged on.
pub open spec fn j4(s: Sys) -> bool {
    forall|i: int| inside(#[trigger] (s.a)(i).ph) ==> {
        let x = (s.a)(i);
        (s.phase)(x.b) == Phase::Dirty || ((s.phase)(x.b) == Phase::Clean && (s.acked)(x.b) < x.v)
    }
}

/// The flush's marks: a block is claimed for upload only while SYNCING or promoted back to DIRTY.
pub open spec fn j5(s: Sys) -> bool {
    forall|b: int| {
        &&& (#[trigger] (s.snap)(b) && !(s.up)(b)) ==> ((s.phase)(b) == Phase::Syncing || (s.phase)(b) == Phase::Dirty)
        &&& (!(s.snap)(b)) ==> !(s.up)(b)
        &&& (s.phase)(b) == Phase::Syncing ==> (s.snap)(b)
        &&& ((s.snap)(b) && (s.up)(b) && (s.phase)(b) == Phase::Syncing) ==> (s.s3)(b) == (s.flu)(b)
    }
}

/// A CLEAN block that is CLEAN for its owner's zero pre-image is zeros in the store.
pub open spec fn j6(s: Sys) -> bool {
    forall|b: int| #[trigger] (s.phase)(b) == Phase::Clean && (s.zc)(b) ==> (s.s3)(b) == 0
}

/// A writer whose data landed has its version in the active file.
pub open spec fn j7(s: Sys) -> bool {
    forall|i: int| #[trigger] (s.a)(i).ph == Aph::Landed ==> (s.act)((s.a)(i).b) >= (s.a)(i).v
}

/// Versions are not negative (zero is the zero block).
pub open spec fn j8(s: Sys) -> bool {
    &&& forall|b: int| #[trigger] (s.s3)(b) >= 0
    &&& forall|b: int| #[trigger] (s.act)(b) >= 0
    &&& forall|b: int| #[trigger] (s.flu)(b) >= 0
    &&& forall|b: int| #[trigger] (s.acked)(b) >= 0
    &&& forall|i: int| #[trigger] (s.a)(i).v >= 0
    &&& forall|i: int| #[trigger] (s.a)(i).fv >= 0
    &&& s.next_ver >= 0
}

pub open spec fn inv(s: Sys) -> bool {
    j1(s) && j2(s) && j3(s) && j4(s) && j5(s) && j6(s) && j7(s) && j8(s)
}

pub open spec fn fresh(s: Sys) -> bool {
    &&& forall|i: int| (#[trigger] (s.a)(i)).ph == Aph::Idle && (s.a)(i).v == 0 && (s.a)(i).fv == 0
    &&& forall|b: int| (#[trigger] (s.phase)(b)) == Phase::NotPresent && (s.s3)(b) == 0 && (s.act)(b) == 0 && (s.flu)(b) == 0
        && (s.acked)(b) == 0 && (s.slot)(b).is_none() && !(s.snap)(b) && !(s.up)(b) && !(s.zc)(b)
    &&& s.next_ver >= 1
    &&& s.next_tok >= 1
}

pub proof fn lemma_x_a_fresh_system_is_in_the_invariant(s: Sys)
    requires
        fresh(s),
    ensures
        inv(s),
{
    assert(j1(s)) by { assert forall|b: int| content(s, b) >= (s.acked)(b) by { assert((s.phase)(b) == Phase::NotPresent); } }
    assert(j2(s)) by { assert forall|i: int| (#[trigger] (s.a)(i).ph == Aph::Claimed || (s.a)(i).ph == Aph::Fetched) implies true by {} }
    assert forall|b: int| (#[trigger] (s.slot)(b)).is_some() implies (s.slot)(b).unwrap().token < s.next_tok by { assert((s.phase)(b) == Phase::NotPresent); assert((s.slot)(b).is_none()); }
    assert forall|i: int| (#[trigger] (s.a)(i).ph == Aph::Claimed || (s.a)(i).ph == Aph::Fetched) implies (s.a)(i).tok < s.next_tok by {}
    assert forall|b: int| #[trigger] (s.acked)(b) < s.next_ver by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|b: int| #[trigger] (s.s3)(b) < s.next_ver by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|b: int| #[trigger] (s.act)(b) < s.next_ver by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|b: int| #[trigger] (s.flu)(b) < s.next_ver by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|i: int| #[trigger] (s.a)(i).v < s.next_ver by {}
    assert forall|i: int| #[trigger] (s.a)(i).fv < s.next_ver by {}
    assert(j3(s));
    assert(j4(s)) by { assert forall|i: int| inside(#[trigger] (s.a)(i).ph) implies true by {} }
    assert(j5(s)) by { assert forall|b: int| #[trigger] (s.snap)(b) implies true by {} }
    assert forall|b: int| #[trigger] (s.s3)(b) >= 0 by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|b: int| #[trigger] (s.act)(b) >= 0 by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|b: int| #[trigger] (s.flu)(b) >= 0 by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|b: int| #[trigger] (s.acked)(b) >= 0 by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|i: int| #[trigger] (s.a)(i).v >= 0 by {}
    assert forall|i: int| #[trigger] (s.a)(i).fv >= 0 by {}
    assert(j8(s));
    assert(j7(s)) by { assert forall|i: int| #[trigger] (s.a)(i).ph == Aph::Landed implies true by {} }
    assert(j6(s)) by { assert forall|b: int| #[trigger] (s.phase)(b) == Phase::Clean implies true by {} }
}


/// A slot's token after `claim_after_spec` is its old token or the claim's.
proof fn lemma_slot_token(slot: Option<Slot>, e: CEv, bound: u64)
    requires
        slot.is_some() ==> slot.unwrap().token < bound,
        e is Claim ==> e->Claim_token < bound,
        e is Steal ==> e->Steal_token < bound,
    ensures
        claim_after_spec(slot, e).is_some() ==> claim_after_spec(slot, e).unwrap().token < bound,
{
}

pub proof fn lemma_j3(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        j3(step(s, e)),
{
    let t = step(s, e);
    assert forall|b: int| (#[trigger] (t.slot)(b)).is_some() implies (t.slot)(b).unwrap().token < t.next_tok by {
        match e {
            Ev::Claim { i, b: b0 } => {
                if b == b0 { lemma_slot_token((s.slot)(b0), CEv::Claim { token: s.next_tok, materializing: true }, t.next_tok); }
            },
            Ev::Land { i } => {
                let x = (s.a)(i);
                if b == x.b { lemma_slot_token((s.slot)(b), CEv::Release { token: x.tok }, s.next_tok); }
            },
            Ev::FullClaim { i, b: b0 } => {
                if b == b0 { lemma_slot_token((s.slot)(b0), CEv::Invalidate, s.next_tok); }
            },
            Ev::Steal { b: b0 } => {
                if b == b0 { lemma_slot_token((s.slot)(b0), CEv::Steal { token: s.next_tok }, t.next_tok); }
            },
            Ev::PRelease { b: b0 } => {
                if b == b0 { lemma_slot_token((s.slot)(b0), CEv::Release { token: (s.slot)(b0).unwrap().token }, s.next_tok); }
            },
            _ => {},
        }
    }
    assert forall|i: int| (#[trigger] (t.a)(i).ph == Aph::Claimed || (t.a)(i).ph == Aph::Fetched) implies (t.a)(i).tok < t.next_tok by {
        match e {
            Ev::Claim { i: i0, b: b0 } => {
                if i == i0 { assert((t.a)(i).tok == s.next_tok); }
            },
            _ => {},
        }
    }
    assert forall|b: int| #[trigger] (t.acked)(b) < t.next_ver by {
        match e { Ev::Commit { i } => { let x = (s.a)(i); assert(x.v < s.next_ver); }, _ => {} }
    }
    assert forall|b: int| #[trigger] (t.s3)(b) < t.next_ver by {
        match e { Ev::Upload { b: b0 } => { assert((s.flu)(b0) < s.next_ver); }, _ => {} }
    }
    assert forall|b: int| #[trigger] (t.act)(b) < t.next_ver by {
        match e {
            Ev::Land { i } => { let x = (s.a)(i); assert(x.fv < s.next_ver); },
            Ev::WLand { i } => { let x = (s.a)(i); assert(x.v < s.next_ver); },
            Ev::Enter { i, b: b0, full } => { assert((s.flu)(b0) < s.next_ver); },
            _ => {},
        }
    }
    assert forall|b: int| #[trigger] (t.flu)(b) < t.next_ver by {
        match e { Ev::Rotate => { assert((s.act)(b) < s.next_ver); }, _ => {} }
    }
    assert forall|i: int| #[trigger] (t.a)(i).v < t.next_ver by {}
    assert forall|i: int| #[trigger] (t.a)(i).fv < t.next_ver by {
        match e { Ev::Fetch { i: i0, b: b0 } => { assert((s.s3)(b0) < s.next_ver); }, _ => {} }
    }
}


pub proof fn lemma_j2(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        j2(step(s, e)),
{
}

pub proof fn lemma_j4(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        j4(step(s, e)),
{
}

pub proof fn lemma_j5(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        j5(step(s, e)),
{
}

pub proof fn lemma_j8(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        j8(step(s, e)),
{
}

pub proof fn lemma_j7(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        j7(step(s, e)),
{
}

pub proof fn lemma_j6(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        j6(step(s, e)),
{
    let t = step(s, e);
    match e {
        Ev::Land { i } => {
            let x = (s.a)(i);
            assert(x.ph == Aph::Fetched);
            let lands = preimage_lands_spec(live_spec((s.slot)(x.b), x.tok), (s.phase)(x.b) == Phase::Clean);
            if lands {
                assert(live_spec((s.slot)(x.b), x.tok) && (s.phase)(x.b) == Phase::Clean);
                assert((s.a)(i).ph == Aph::Claimed || (s.a)(i).ph == Aph::Fetched);
                assert(x.fv == (s.s3)(x.b));
            }
            assert forall|b: int| #[trigger] (t.phase)(b) == Phase::Clean && (t.zc)(b) implies (t.s3)(b) == 0 by {
                assert((t.s3)(b) == (s.s3)(b));
                if b == x.b && lands && x.fv == 0 {
                    assert((s.s3)(b) == 0);
                } else if b == x.b && lands {
                    assert((t.phase)(b) == Phase::Dirty);
                } else {
                    assert((t.phase)(b) == (s.phase)(b));
                    assert((t.zc)(b) == (s.zc)(b));
                }
            }
        },
        Ev::Upload { b: b0 } => {
            assert((s.snap)(b0) && !(s.up)(b0));
            assert((s.phase)(b0) == Phase::Syncing || (s.phase)(b0) == Phase::Dirty);
            assert forall|b: int| #[trigger] (t.phase)(b) == Phase::Clean && (t.zc)(b) implies (t.s3)(b) == 0 by {
                if b != b0 { assert((t.s3)(b) == (s.s3)(b)); }
            }
        },
        _ => {
            assert forall|b: int| #[trigger] (t.phase)(b) == Phase::Clean && (t.zc)(b) implies (t.s3)(b) == 0 by {
                assert((t.s3)(b) == (s.s3)(b));
            }
        },
    }
}

pub proof fn lemma_j1(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        j1(step(s, e)),
{
    let t = step(s, e);
    assert forall|b: int| #[trigger] content(t, b) >= (t.acked)(b) by {
        assert(content(s, b) >= (s.acked)(b));
        match e {
            Ev::Land { i } => {
                let x = (s.a)(i);
                if b == x.b {
                    assert(x.ph == Aph::Fetched);
                    let lands = preimage_lands_spec(live_spec((s.slot)(b), x.tok), (s.phase)(b) == Phase::Clean);
                    if lands { assert(x.fv == (s.s3)(b)); }
                }
            },
            Ev::Enter { i, b: b0, full } => {
                if b == b0 && (s.phase)(b) == Phase::Syncing { assert((t.phase)(b) == Phase::Dirty); }
            },
            Ev::Commit { i } => {
                let x = (s.a)(i);
                if b == x.b {
                    assert(x.ph == Aph::Landed);
                    assert((s.act)(b) >= x.v);
                    assert((t.phase)(b) == Phase::Dirty);
                }
            },
            Ev::Evict { b: b0 } => {
                if b == b0 { assert((s.s3)(b) == (s.flu)(b)); }
            },
            _ => {},
        }
    }
}


pub proof fn lemma_x_a_step_keeps_the_invariant(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        inv(step(s, e)),
{
    lemma_j1(s, e); lemma_j2(s, e); lemma_j3(s, e); lemma_j4(s, e); lemma_j5(s, e); lemma_j6(s, e); lemma_j7(s, e); lemma_j8(s, e);
}

/// A COMMITTED WRITE IS NEVER LOST. In every state reached from a fresh system by enabled events, whatever the number of blocks, writers,
/// backfills and flushes, a block's content is at least every version a guest write acknowledged on it.
pub proof fn thm_x_a_committed_write_is_never_lost(s: Sys, b: int)
    requires
        inv(s),
    ensures
        content(s, b) >= (s.acked)(b),
{
}

/// A STALE PRE-IMAGE NEVER LANDS. A materialization's landing (enabled, deciding to land) is of the store's current content of the block, which
/// is no older than any acknowledged write: nothing newer is overwritten.
pub proof fn thm_x_a_stale_preimage_never_lands(s: Sys, i: int)
    requires
        inv(s),
        enabled(s, Ev::Land { i }),
        preimage_lands_spec(live_spec((s.slot)((s.a)(i).b), (s.a)(i).tok), (s.phase)((s.a)(i).b) == Phase::Clean),
    ensures
        (s.a)(i).fv == (s.s3)((s.a)(i).b),
        (s.a)(i).fv >= (s.acked)((s.a)(i).b),
{
    let x = (s.a)(i);
    assert(x.ph == Aph::Fetched);
    assert(x.ph == Aph::Claimed || x.ph == Aph::Fetched);
    assert(content(s, x.b) == (s.s3)(x.b));
}

/// Steps a writer inside the gate still has to take to leave it.
pub open spec fn steps_left(p: Aph) -> nat {
    match p {
        Aph::In => 2,
        Aph::Landed => 1,
        _ => 0,
    }
}

/// The steps the writers `ws` still have to take.
pub open spec fn remaining(s: Sys, ws: Seq<int>) -> nat
    decreases ws.len(),
{
    if ws.len() == 0 {
        0
    } else {
        steps_left((s.a)(ws[0]).ph) + remaining(s, ws.drop_first())
    }
}

/// `ws` lists, once each, every writer inside the gate.
pub open spec fn lists_the_inside(s: Sys, ws: Seq<int>) -> bool {
    ws.no_duplicates() && forall|i: int| inside(#[trigger] (s.a)(i).ph) ==> ws.contains(i)
}

/// A writer's step that leaves every other actor as it was lowers `remaining` by what that writer gave up.
proof fn lemma_remaining_after_a_writer_step(s: Sys, t: Sys, ws: Seq<int>, i: int)
    requires
        ws.no_duplicates(),
        ws.contains(i),
        forall|j: int| j != i ==> (#[trigger] (t.a)(j)) == (s.a)(j),
    ensures
        remaining(t, ws) + steps_left((s.a)(i).ph) == remaining(s, ws) + steps_left((t.a)(i).ph),
    decreases ws.len(),
{
    if ws[0] == i {
        assert forall|j: int| ws.drop_first().contains(j) implies j != i by {
            assert(ws.no_duplicates());
        }
        lemma_remaining_unchanged(s, t, ws.drop_first());
    } else {
        lemma_drop_contains(ws, i);
        assert(ws.drop_first().no_duplicates());
        lemma_remaining_after_a_writer_step(s, t, ws.drop_first(), i);
        assert((t.a)(ws[0]) == (s.a)(ws[0]));
    }
}

proof fn lemma_remaining_unchanged(s: Sys, t: Sys, ws: Seq<int>)
    requires
        forall|j: int| ws.contains(j) ==> (#[trigger] (t.a)(j)) == (s.a)(j),
    ensures
        remaining(t, ws) == remaining(s, ws),
    decreases ws.len(),
{
    if ws.len() > 0 {
        assert(ws.contains(ws[0]));
        assert forall|j: int| ws.drop_first().contains(j) implies (t.a)(j) == (s.a)(j) by {
            assert(ws.contains(j));
        }
        lemma_remaining_unchanged(s, t, ws.drop_first());
    }
}

/// LIVENESS of the gate waits (the landing, the rotation, the eviction), a ranking. Premises: FA-rwlock-fair (once a write lock waits, no new
/// writer enters, so the writers inside are `ws`, fixed) and FA-writer-progress (a writer inside takes its next step). Then:
/// * the gate is empty exactly when `remaining` is zero;
/// * while it is not, some writer inside has an enabled step, and every such step strictly lowers `remaining`, by one, and changes no other
///   writer; so after at most `remaining` fair steps the gate is empty and the waiting write lock is granted.
pub proof fn lemma_x_a_the_gate_empties_in_remaining_steps(s: Sys, ws: Seq<int>)
    requires
        lists_the_inside(s, ws),
    ensures
        remaining(s, ws) == 0 <==> quiet(s),
        remaining(s, ws) > 0 ==> exists|i: int| ws.contains(i) && (enabled(s, Ev::WLand { i }) || enabled(s, Ev::Commit { i })),
        forall|i: int| ws.contains(i) && (enabled(s, Ev::WLand { i }) || enabled(s, Ev::Commit { i })) ==> {
            let e = if enabled(s, Ev::WLand { i }) { Ev::WLand { i } } else { Ev::Commit { i } };
            remaining(step(s, e), ws) + 1 == remaining(s, ws)
        },
{
    lemma_remaining_zero_iff_quiet(s, ws);
    if remaining(s, ws) > 0 {
        lemma_some_writer_has_steps(s, ws);
    }
    assert forall|i: int| ws.contains(i) && (enabled(s, Ev::WLand { i }) || enabled(s, Ev::Commit { i })) implies {
        let e = if enabled(s, Ev::WLand { i }) { Ev::WLand { i } } else { Ev::Commit { i } };
        remaining(step(s, e), ws) + 1 == remaining(s, ws)
    } by {
        let e = if enabled(s, Ev::WLand { i }) { Ev::WLand { i } } else { Ev::Commit { i } };
        let t = step(s, e);
        assert forall|j: int| j != i implies (#[trigger] (t.a)(j)) == (s.a)(j) by {}
        lemma_remaining_after_a_writer_step(s, t, ws, i);
    }
}

proof fn lemma_remaining_zero_iff_quiet(s: Sys, ws: Seq<int>)
    requires
        lists_the_inside(s, ws),
    ensures
        remaining(s, ws) == 0 <==> quiet(s),
{
    lemma_rem_sum_zero(s, ws);
    if quiet(s) {
        assert forall|i: int| ws.contains(i) implies !inside((s.a)(i).ph) by {}
    }
    if remaining(s, ws) == 0 {
        assert forall|i: int| !inside(#[trigger] (s.a)(i).ph) by {
            if inside((s.a)(i).ph) { assert(ws.contains(i)); }
        }
    }
}

proof fn lemma_drop_contains(ws: Seq<int>, i: int)
    requires
        ws.contains(i),
        ws[0] != i,
    ensures
        ws.drop_first().contains(i),
{
    let k = choose|k: int| 0 <= k < ws.len() && ws[k] == i;
    assert(k > 0);
    assert(ws.drop_first()[k - 1] == i);
}

/// The sum over `ws` is zero iff no writer of `ws` is inside.
proof fn lemma_rem_sum_zero(s: Sys, ws: Seq<int>)
    ensures
        (remaining(s, ws) == 0) <==> (forall|i: int| ws.contains(i) ==> !inside((s.a)(i).ph)),
    decreases ws.len(),
{
    if ws.len() > 0 {
        let rest = ws.drop_first();
        lemma_rem_sum_zero(s, rest);
        assert(ws.contains(ws[0]));
        assert forall|i: int| rest.contains(i) implies ws.contains(i) by {}
        assert(forall|i: int| ws.contains(i) ==> i == ws[0] || rest.contains(i)) by {
            assert forall|i: int| ws.contains(i) implies i == ws[0] || rest.contains(i) by {
                let k = choose|k: int| 0 <= k < ws.len() && ws[k] == i;
                if k > 0 { assert(rest[k - 1] == i); }
            }
        }
    }
}

proof fn lemma_some_writer_has_steps(s: Sys, ws: Seq<int>)
    requires
        remaining(s, ws) > 0,
    ensures
        exists|i: int| ws.contains(i) && (enabled(s, Ev::WLand { i }) || enabled(s, Ev::Commit { i })),
    decreases ws.len(),
{
    if steps_left((s.a)(ws[0]).ph) == 0 {
        lemma_some_writer_has_steps(s, ws.drop_first());
        let i = choose|i: int| ws.drop_first().contains(i) && (enabled(s, Ev::WLand { i }) || enabled(s, Ev::Commit { i }));
        assert(ws.contains(i));
    } else {
        assert(ws.contains(ws[0]));
    }
}

} // verus!
