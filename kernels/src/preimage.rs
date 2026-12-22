//! A block's materialization from the store, its promote from the flushing file, and the guest writes that race them, as pure functions proven
//! with Verus, called by `glidefs`'s `write_cache` (`inner.rs` the claim map and the promote loop, `write.rs::write_materialized`, `flush.rs` the
//! eviction): a pre-image fetched from the store or copied from the flushing file never lands over a write that was acknowledged, whatever the
//! number of blocks, pages, writers, backfills, promotes and flushes.
//!
//! * [`claim_step`]: the promote-claim map's slot of one block (`PromoteClaimBitmap`), as a step: a claim is granted only to a free slot and
//!   gets a fresh live token; a guest write that makes the block present invalidates the token (the slot stays held); a release removes the
//!   slot only when the token is its own; a steal replaces a materialization's token. Production's map applies exactly the slot this returns.
//! * [`slot_live`]: whether a token is the slot's live one (`with_claim`).
//! * [`mat_step`]: the order of one materialization, claim then fetch then land (`MaterializationClaim::advance` applies it at the claim, at the
//!   fetch under it and at the landing, and refuses a step out of order; the model takes the same table).
//! * `promote` (the decisions of a promote: `read_verdict`, `claim_attempt`, `after_wait`, `recheck_verdict`, `copy_verdict`, `evict_admitted`):
//!   `promote_syncing_blocks` takes one block's promote as the model does, not as one atomic step: read the state, claim the slot, re-read the
//!   state under the claim, read the flushing file, land the copy and the CAS (`PrRead`, `PrClaim`, `PrWake`, `PrTimeout`, `PrRecheck`, `PrCopy`).
//! * The model ([`Sys`], [`step`]): any number of blocks, pages and actors (each a full-block write, or a sub-block write of one page that
//!   materializes first), the materialization's steps, the guest write's gate entry, promote, data landing and commit, and the flush's rotation
//!   (the whole file moves, the active one is empty), upload, eviction and finish. A block's versions are per page (`s3`, `act`, `flu`, `acked`), so
//!   a sub-block write lands one page and relies on the promote or the backfill for the others. `step` calls `claim_after_spec` for every slot
//!   change, `preimage_lands_spec` for every landing decision, `mat_step_spec` for every materialization phase, `read_spec`, `attempt_spec`,
//!   `wait_spec`, `recheck_spec`, `copy_spec` and `evict_spec` for every promote decision and `flush_kernel::step_spec` for every block phase.
//!
//! Premises (named axioms, not claims about our code):
//! * AX-rwlock: the data-file write lock is granted only when no read-lock holder remains, and a holder releases. A writer (a promoter included)
//!   holds the read lock from its gate entry to its commit; a pre-image's landing (`write_materialized`), the flush's rotation and its eviction
//!   batch each hold the write lock, so each is enabled only with every writer outside the gate.
//! * AX-mutex: the claim map's lock excludes every other step on it; a `with_claim` closure (the verdict and a `CopyLocked` landing) is one step.
//! * FA-rwlock-fair: once a write lock waits (a landing, a rotation, an eviction batch), no new writer enters the gate.
//! * FA-writer-progress: a writer inside the gate takes its next step.
//! * AX-token-width: a claim token (a `fetch_add` of one) does not wrap.
//! * A same-page overlap of two writes is the guest's race: the later version wins (`newer`). A write finds its block present (DIRTY or
//!   SYNCING) at its gate, or is a full-block one, or backfilled it first; a sub-block write on a CLEAN block it does not own waits for the commit
//!   before the gate (production's only way past such a block is `backfill_kernel::fill_verdict`; the wait is `clean_wait`).
//!
//! Theorems (no bound on blocks, pages, actors or events):
//! * [`thm_x_a_committed_write_is_never_lost`]: whatever the interleaving, a page's content (the store's for NOT_PRESENT or CLEAN, the active
//!   file's for DIRTY, the flushing file's for SYNCING) is at least every version a guest write acknowledged on it. Needs, each proved by the
//!   invariant (`inv`: `p1` to `p17`) and each red under its mutation: a promote copies no stale zero of a NOT_PRESENT block (`p9`; `copy_verdict`
//!   with `mut_x10_stale_zero_copied`), a waiter reads the state again (`p13`; `after_wait` with `mut_x11_waiter_skips_recheck`), a claim that won
//!   a stale state does not copy (`p12`; `recheck_verdict` with `mut_x12_claim_without_recheck`), a NOT_PRESENT copy lands only under its live
//!   claim (`p12`; `copy_verdict` with `mut_x13_copy_ignores_token`), the eviction takes the drain (`p12`: a SYNCING block stays SYNCING under a
//!   promoter's claim; `evict_admitted` with `mut_x14_evict_without_drain`) and a promoter that finds another writer's CLEAN block on a re-read
//!   refuses it (`p13`; `read_verdict` with `mut_x15_reread_clean_proceeds`).
//! * [`thm_x_a_stale_preimage_never_lands`]: a pre-image lands only if it is the store's content of the page and no acknowledged write is newer.
//! * [`lemma_x_a_the_gate_empties_in_remaining_steps`] (FA-rwlock-fair, FA-writer-progress): a ranking of the steps the writers inside still owe
//!   (a promoter included: a failed claim parks behind a holder that is inside, `p17`, and descends) empties the gate, so the landing's,
//!   rotation's and eviction's waits for it end.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_x9_fetch_before_claim` (a fetch is admitted before the claim; glidefs
//! `write_cache::tests::a_materialization_takes_its_steps_in_the_kernels_order`), `mut_x4_preimage_ignores_token` (see `write_guard`), and the six
//! of `promote` (`kernels/tests/promote.rs`).

#[cfg_attr(not(verus_only), allow(unused_imports))]
use crate::flush_kernel::{Event, Phase};
#[cfg(verus_only)]
use crate::flush_kernel::step_spec;
#[cfg(verus_only)]
use crate::write_guard::preimage_lands_spec;
#[cfg(verus_only)]
use crate::promote::{attempt_spec, copy_spec, evict_spec, pin_down_spec, pin_up_spec, pinned_spec, read_spec, recheck_spec, wait_spec, CopyV, ReadV, WaitV};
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
    /// A promoter inside the gate: about to read the block's state again.
    Pr,
    /// Parked on the block's promote slot.
    PrW,
    /// Read the state (`seen`), about to claim the slot.
    PrC,
    /// Holds the claim, about to re-read the state under it.
    PrR,
    /// Holds the claim on the state it claimed, about to read the flushing file and land the copy.
    PrK,
    /// The promote returned: about to make the block present.
    Mp,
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

/// One actor: a guest write (a full-block one, or a sub-block one of page `p` that materializes its block first) and where it is.
pub struct A {
    pub ph: Aph,
    pub b: int,
    pub full: bool,
    /// The page a sub-block write writes.
    pub p: int,
    /// The version of the write (fresh at gate entry).
    pub v: nat,
    /// The claim token of a materialization or a promote.
    pub tok: u64,
    /// The version of every page fetched from the store.
    pub fv: spec_fn(int) -> nat,
    /// The state a promoter read before it claimed.
    pub seen: Phase,
    /// The promoter cloned the flushing file at entry.
    pub ffp: bool,
}

pub struct Sys {
    pub a: spec_fn(int) -> A,
    pub phase: spec_fn(int) -> Phase,
    /// The version the store holds of page `q` of block `b`.
    pub s3: spec_fn(int, int) -> nat,
    /// The active file's.
    pub act: spec_fn(int, int) -> nat,
    /// The flushing file's.
    pub flu: spec_fn(int, int) -> nat,
    /// The newest version a guest write acknowledged on the page.
    pub acked: spec_fn(int, int) -> nat,
    pub slot: spec_fn(int) -> Option<Slot>,
    /// The actor that made a CLEAN block so.
    pub cown: spec_fn(int) -> int,
    /// The block is CLEAN because its pre-image was zeros (nothing to land).
    pub zc: spec_fn(int) -> bool,
    /// The flush's snapshot claimed the block; `up`: its upload is done.
    pub snap: spec_fn(int) -> bool,
    pub up: spec_fn(int) -> bool,
    /// A flushing file exists.
    pub flu_present: bool,
    pub next_ver: nat,
    pub next_tok: u64,
    /// How many zero-copy writes are preparing the block (`CacheInner::zc_pins`, a count): the flush may not evict it while the count is above
    /// zero. A write may pin any block at any step and drop a pin it holds, so the model's pins over-approximate the code's.
    pub pin: spec_fn(int) -> u32,
}

pub enum Ev {
    /// A materialization (a sub-block write's backfill) claims a NOT_PRESENT block.
    Claim { i: int, b: int, p: int },
    Fetch { i: int, b: int },
    Land { i: int },
    /// A full-block write makes a NOT_PRESENT block present without the claim (`mark_present`, the zero-copy `pre_write`).
    FullClaim { i: int, b: int },
    /// A write takes the rotation gate and reads its block's state: a write that found the block present, or a full-block one.
    EnterI { i: int, b: int, full: bool, p: int },
    /// A write whose backfill made its block present takes the gate.
    EnterR { i: int },
    /// A promoter reads the state again (after a re-check or a wake).
    PrRead { i: int },
    /// A promoter claims the block's slot (or takes it over from a materialization of a SYNCING block).
    PrClaim { i: int },
    /// A parked promoter's wait ended: the slot is free.
    PrWake { i: int },
    /// A parked promoter's wait timed out.
    PrTimeout { i: int },
    /// A promoter re-reads the state under its claim.
    PrRecheck { i: int },
    /// A promoter reads the flushing file and lands the copy.
    PrCopy { i: int },
    /// A write whose promote returned makes its block present.
    SetPresent { i: int },
    WLand { i: int },
    Commit { i: int },
    Rotate,
    Upload { b: int },
    Evict { b: int },
    Finish { b: int },
    Cleanup,
    /// A zero-copy write begins preparing the block, or ends (`zc_pin` taken, dropped).
    Pin { b: int },
    Unpin { b: int },
}

pub open spec fn inside(p: Aph) -> bool {
    p == Aph::Pr || p == Aph::PrW || p == Aph::PrC || p == Aph::PrR || p == Aph::PrK || p == Aph::Mp || p == Aph::In || p == Aph::Landed
}

/// A promoter holds its claim.
pub open spec fn pholder(p: Aph) -> bool {
    p == Aph::PrR || p == Aph::PrK
}

/// A claim token is held: a materialization's or a promoter's.
pub open spec fn holder(p: Aph) -> bool {
    p == Aph::Claimed || p == Aph::Fetched || pholder(p)
}

pub open spec fn quiet(s: Sys) -> bool {
    forall|i: int| !inside(#[trigger] (s.a)(i).ph)
}

/// The page `q` of a block is one the write writes.
pub open spec fn covered(x: A, q: int) -> bool {
    x.full || q == x.p
}

pub open spec fn content(s: Sys, b: int, q: int) -> nat {
    match (s.phase)(b) {
        Phase::Dirty => (s.act)(b, q),
        Phase::Syncing => (s.flu)(b, q),
        _ => (s.s3)(b, q),
    }
}

/// Every page of the block's flushing bytes is zero.
pub open spec fn flu_zero(s: Sys, b: int) -> bool {
    forall|q: int| #[trigger] (s.flu)(b, q) == 0
}

/// Some page of the fetched block is not zero.
pub open spec fn fv_nonzero(x: A) -> bool {
    exists|q: int| #[trigger] (x.fv)(q) != 0
}

/// The version after a write of `v` over `old`: the newer.
pub open spec fn newer(old: nat, v: nat) -> nat {
    if old > v { old } else { v }
}

/// The eviction of a SYNCING block that the flush uploaded: its batch holds the data-file write lock, granted only when no writer is inside
/// (AX-rwlock); `evict_spec` is the kernel's decision.
pub open spec fn evict_ok(s: Sys, b: int) -> bool {
    (s.phase)(b) == Phase::Syncing && (s.snap)(b) && (s.up)(b) && evict_spec(quiet(s), (s.up)(b), pinned_spec((s.pin)(b)))
}

/// A write may take the gate on block `b`: a present block, or a full-block write over a CLEAN or NOT_PRESENT one (it covers every byte).
pub open spec fn enter_i_ok(s: Sys, b: int, full: bool) -> bool {
    (s.phase)(b) == Phase::Dirty || (s.phase)(b) == Phase::Syncing || (full && ((s.phase)(b) == Phase::Clean || (s.phase)(b) == Phase::NotPresent))
}

/// A write whose backfill made its block present takes the gate: the block may have been evicted since (the gap between the backfill and the
/// gate); a CLEAN block is its own zero-prior one or its full-block claim (every other write waits for the commit: `backfill_kernel::clean_wait`).
pub open spec fn enter_r_ok(s: Sys, i: int) -> bool {
    let x = (s.a)(i);
    x.ph == Aph::Ready && ((s.phase)(x.b) != Phase::Clean || ((s.cown)(x.b) == i && (x.full || (s.zc)(x.b))))
}

/// The verdict of a promoter's read of the state of `x.b`.
pub open spec fn rdv(s: Sys, x: A, reread: bool) -> ReadV {
    read_spec(x.ffp, (s.phase)(x.b), (s.slot)(x.b).is_some(), !x.full, reread)
}

pub open spec fn ph_after(v: ReadV) -> Aph {
    match v {
        ReadV::Done => Aph::Mp,
        ReadV::Bail => Aph::Idle,
        ReadV::Claim => Aph::PrC,
    }
}

pub open spec fn put<T>(f: spec_fn(int) -> T, k: int, v: T) -> spec_fn(int) -> T {
    |i: int| if i == k { v } else { f(i) }
}

/// `f` with block `b`'s pages replaced by `g`.
pub open spec fn put_block(f: spec_fn(int, int) -> nat, b: int, g: spec_fn(int, int) -> nat) -> spec_fn(int, int) -> nat {
    |b2: int, q: int| if b2 == b { g(b, q) } else { f(b2, q) }
}

/// The claim map's slot of block `b` after the promoter `x` releases (its guard drops).
pub open spec fn released(s: Sys, x: A) -> Option<Slot> {
    claim_after_spec((s.slot)(x.b), CEv::Release { token: x.tok })
}

/// The actor `x` after a gate entry on `b` reading the state (`first` read, so not a re-read).
pub open spec fn entered(s: Sys, x: A, b: int, full: bool, p: int) -> A {
    let tmp = A { ph: Aph::Idle, b: b, full: full, p: p, v: s.next_ver, tok: 0, fv: x.fv, seen: (s.phase)(b), ffp: s.flu_present };
    A { ph: ph_after(rdv(s, tmp, false)), ..tmp }
}

pub open spec fn enabled(s: Sys, e: Ev) -> bool {
    match e {
        Ev::Claim { i, b, p } => {
            let x = (s.a)(i);
            mat_step_spec(x.ph, MEv::Claim).is_some() && (s.phase)(b) == Phase::NotPresent && (s.slot)(b).is_none() && s.next_tok < u64::MAX
        },
        Ev::Fetch { i, b } => {
            let x = (s.a)(i);
            mat_step_spec(x.ph, MEv::Fetch).is_some() && x.b == b
        },
        Ev::Land { i } => mat_step_spec((s.a)(i).ph, MEv::Land).is_some() && quiet(s),
        Ev::FullClaim { i, b } => (s.a)(i).ph == Aph::Idle && (s.phase)(b) == Phase::NotPresent,
        Ev::EnterI { i, b, full, p } => (s.a)(i).ph == Aph::Idle && enter_i_ok(s, b, full),
        Ev::EnterR { i } => enter_r_ok(s, i),
        Ev::PrRead { i } => (s.a)(i).ph == Aph::Pr,
        Ev::PrClaim { i } => (s.a)(i).ph == Aph::PrC && s.next_tok < u64::MAX,
        Ev::PrWake { i } => (s.a)(i).ph == Aph::PrW && (s.slot)((s.a)(i).b).is_none(),
        Ev::PrTimeout { i } => (s.a)(i).ph == Aph::PrW,
        Ev::PrRecheck { i } => (s.a)(i).ph == Aph::PrR,
        Ev::PrCopy { i } => (s.a)(i).ph == Aph::PrK,
        Ev::SetPresent { i } => (s.a)(i).ph == Aph::Mp,
        Ev::WLand { i } => (s.a)(i).ph == Aph::In,
        Ev::Commit { i } => (s.a)(i).ph == Aph::Landed,
        Ev::Rotate => quiet(s) && forall|b: int| !(#[trigger] (s.snap)(b)),
        Ev::Upload { b } => (s.snap)(b) && !(s.up)(b),
        Ev::Evict { b } => evict_ok(s, b),
        Ev::Finish { b } => (s.snap)(b) && (s.up)(b) && (s.phase)(b) != Phase::Syncing,
        Ev::Cleanup => s.flu_present && forall|b: int| !(#[trigger] (s.snap)(b)),
        Ev::Pin { b } => true,
        Ev::Unpin { b } => pinned_spec((s.pin)(b)),
    }
}

pub open spec fn st_claim(s: Sys, i: int, b: int, p: int) -> Sys {
    let x = (s.a)(i);
    Sys {
        a: put(s.a, i, A { ph: mat_step_spec(x.ph, MEv::Claim).unwrap(), b: b, full: false, p: p, tok: s.next_tok, ..x }),
        phase: put(s.phase, b, Phase::Clean),
        slot: put(s.slot, b, claim_after_spec((s.slot)(b), CEv::Claim { token: s.next_tok, materializing: true })),
        cown: put(s.cown, b, i),
        zc: put(s.zc, b, false),
        next_tok: (s.next_tok + 1) as u64,
        ..s
    }
}

pub open spec fn st_fetch(s: Sys, i: int, b: int) -> Sys {
    let x = (s.a)(i);
    Sys { a: put(s.a, i, A { ph: mat_step_spec(x.ph, MEv::Fetch).unwrap(), fv: |q: int| (s.s3)(b, q), ..x }), ..s }
}

pub open spec fn st_land(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    let b = x.b;
    let lands = preimage_lands_spec(live_spec((s.slot)(b), x.tok), (s.phase)(b) == Phase::Clean);
    let slot2 = claim_after_spec((s.slot)(b), CEv::Release { token: x.tok });
    if lands && fv_nonzero(x) {
        Sys {
            a: put(s.a, i, A { ph: mat_step_spec(x.ph, MEv::Land).unwrap(), ..x }),
            act: put_block(s.act, b, |b2: int, q: int| (x.fv)(q)),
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
}

pub open spec fn st_full_claim(s: Sys, i: int, b: int) -> Sys {
    Sys {
        a: put(s.a, i, A { ph: Aph::Ready, b: b, full: true, ..(s.a)(i) }),
        phase: put(s.phase, b, Phase::Clean),
        slot: put(s.slot, b, claim_after_spec((s.slot)(b), CEv::Invalidate)),
        cown: put(s.cown, b, i),
        zc: put(s.zc, b, false),
        ..s
    }
}

pub open spec fn st_enter(s: Sys, i: int, x: A, b: int, full: bool, p: int) -> Sys {
    Sys { a: put(s.a, i, entered(s, x, b, full, p)), next_ver: s.next_ver + 1, ..s }
}

pub open spec fn st_pr_read(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    Sys { a: put(s.a, i, A { ph: ph_after(rdv(s, x, true)), seen: (s.phase)(x.b), ..x }), ..s }
}

pub open spec fn st_pr_claim(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    let r = attempt_spec((s.slot)(x.b), s.next_tok);
    if r.1 {
        Sys {
            a: put(s.a, i, A { ph: Aph::PrR, tok: s.next_tok, ..x }),
            slot: put(s.slot, x.b, r.0),
            next_tok: (s.next_tok + 1) as u64,
            ..s
        }
    } else {
        Sys { a: put(s.a, i, A { ph: Aph::PrW, ..x }), ..s }
    }
}

pub open spec fn st_pr_wake(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    Sys { a: put(s.a, i, A { ph: if wait_spec(true, !x.full) == WaitV::Proceed { Aph::Mp } else { Aph::Pr }, ..x }), ..s }
}

pub open spec fn st_pr_timeout(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    Sys { a: put(s.a, i, A { ph: if wait_spec(false, !x.full) == WaitV::Bail { Aph::Idle } else { Aph::Pr }, ..x }), ..s }
}

pub open spec fn st_pr_recheck(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    if recheck_spec(x.seen, (s.phase)(x.b)) {
        Sys { a: put(s.a, i, A { ph: Aph::PrK, ..x }), ..s }
    } else {
        Sys { a: put(s.a, i, A { ph: Aph::Pr, ..x }), slot: put(s.slot, x.b, released(s, x)), ..s }
    }
}

pub open spec fn st_pr_copy(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    let b = x.b;
    match copy_spec(x.seen, flu_zero(s, b), !x.full, live_spec((s.slot)(b), x.tok)) {
        CopyV::Bail => Sys { a: put(s.a, i, A { ph: Aph::Idle, ..x }), slot: put(s.slot, b, released(s, x)), ..s },
        CopyV::Skip => Sys { a: put(s.a, i, A { ph: Aph::Mp, ..x }), slot: put(s.slot, b, released(s, x)), ..s },
        CopyV::Retry => Sys { a: put(s.a, i, A { ph: Aph::Pr, ..x }), slot: put(s.slot, b, released(s, x)), ..s },
        _ => Sys {
            a: put(s.a, i, A { ph: Aph::Mp, ..x }),
            act: put_block(s.act, b, |b2: int, q: int| (s.flu)(b, q)),
            phase: put(s.phase, b, if (s.phase)(b) == x.seen { Phase::Dirty } else { (s.phase)(b) }),
            slot: put(s.slot, b, released(s, x)),
            ..s
        },
    }
}

pub open spec fn st_set_present(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    let b = x.b;
    if (s.phase)(b) == Phase::NotPresent {
        Sys {
            a: put(s.a, i, A { ph: Aph::In, ..x }),
            phase: put(s.phase, b, Phase::Clean),
            slot: put(s.slot, b, claim_after_spec((s.slot)(b), CEv::Invalidate)),
            cown: put(s.cown, b, i),
            zc: put(s.zc, b, false),
            ..s
        }
    } else {
        Sys { a: put(s.a, i, A { ph: Aph::In, ..x }), ..s }
    }
}

pub open spec fn st_wland(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    Sys {
        a: put(s.a, i, A { ph: Aph::Landed, ..x }),
        act: |b2: int, q: int| if b2 == x.b && covered(x, q) { newer((s.act)(b2, q), x.v) } else { (s.act)(b2, q) },
        ..s
    }
}

pub open spec fn st_commit(s: Sys, i: int) -> Sys {
    let x = (s.a)(i);
    Sys {
        a: put(s.a, i, A { ph: Aph::Idle, ..x }),
        phase: put(s.phase, x.b, step_spec((s.phase)(x.b), Event::Write)),
        acked: |b2: int, q: int| if b2 == x.b && covered(x, q) { newer((s.acked)(b2, q), x.v) } else { (s.acked)(b2, q) },
        ..s
    }
}

pub open spec fn st_rotate(s: Sys) -> Sys {
    Sys {
        phase: |b: int| step_spec((s.phase)(b), Event::Claim),
        flu: |b: int, q: int| (s.act)(b, q),
        snap: |b: int| (s.snap)(b) || (s.phase)(b) == Phase::Dirty,
        act: |b: int, q: int| 0,
        flu_present: true,
        ..s
    }
}

pub open spec fn st_upload(s: Sys, b: int) -> Sys {
    Sys { s3: put_block(s.s3, b, |b2: int, q: int| (s.flu)(b, q)), up: put(s.up, b, true), ..s }
}

pub open spec fn st_evict(s: Sys, b: int) -> Sys {
    Sys { phase: put(s.phase, b, step_spec((s.phase)(b), Event::Evict { covered: (s.up)(b) })), ..s }
}

pub open spec fn st_finish(s: Sys, b: int) -> Sys {
    Sys { snap: put(s.snap, b, false), up: put(s.up, b, false), ..s }
}

pub open spec fn st_cleanup(s: Sys) -> Sys {
    Sys { flu_present: false, ..s }
}

pub open spec fn step(s: Sys, e: Ev) -> Sys {
    match e {
        Ev::Claim { i, b, p } => st_claim(s, i, b, p),
        Ev::Fetch { i, b } => st_fetch(s, i, b),
        Ev::Land { i } => st_land(s, i),
        Ev::FullClaim { i, b } => st_full_claim(s, i, b),
        Ev::EnterI { i, b, full, p } => st_enter(s, i, (s.a)(i), b, full, p),
        Ev::EnterR { i } => st_enter(s, i, (s.a)(i), (s.a)(i).b, (s.a)(i).full, (s.a)(i).p),
        Ev::PrRead { i } => st_pr_read(s, i),
        Ev::PrClaim { i } => st_pr_claim(s, i),
        Ev::PrWake { i } => st_pr_wake(s, i),
        Ev::PrTimeout { i } => st_pr_timeout(s, i),
        Ev::PrRecheck { i } => st_pr_recheck(s, i),
        Ev::PrCopy { i } => st_pr_copy(s, i),
        Ev::SetPresent { i } => st_set_present(s, i),
        Ev::WLand { i } => st_wland(s, i),
        Ev::Commit { i } => st_commit(s, i),
        Ev::Rotate => st_rotate(s),
        Ev::Upload { b } => st_upload(s, b),
        Ev::Evict { b } => st_evict(s, b),
        Ev::Finish { b } => st_finish(s, b),
        Ev::Cleanup => st_cleanup(s),
        Ev::Pin { b } => Sys { pin: put(s.pin, b, pin_up_spec((s.pin)(b))), ..s },
        Ev::Unpin { b } => Sys { pin: put(s.pin, b, pin_down_spec((s.pin)(b))), ..s },
    }
}

// ---- the invariant ----

/// A COMMITTED WRITE IS NEVER LOST: a page's content (the store's for NOT_PRESENT or CLEAN, the active file's for DIRTY, the flushing file's for
/// SYNCING) is at least every version a guest write acknowledged on it.
pub open spec fn p1(s: Sys, b: int, q: int) -> bool {
    content(s, b, q) >= (s.acked)(b, q)
}

/// A materialization whose token is live over a CLEAN block fetched the store's current pages.
pub open spec fn p2(s: Sys, i: int) -> bool {
    let x = (s.a)(i);
    x.ph == Aph::Fetched && live_spec((s.slot)(x.b), x.tok) && (s.phase)(x.b) == Phase::Clean ==> forall|q: int| #[trigger] (x.fv)(q) == (s.s3)(x.b, q)
}

/// Tokens and versions are below their counters; the holders of a token hold distinct ones.
pub open spec fn p3a(s: Sys, b: int) -> bool {
    (s.slot)(b).is_some() ==> (s.slot)(b).unwrap().token < s.next_tok
}

pub open spec fn p3b(s: Sys, i: int) -> bool {
    holder((s.a)(i).ph) ==> (s.a)(i).tok < s.next_tok
}

pub open spec fn p3c(s: Sys, i: int, j: int) -> bool {
    i != j && holder((s.a)(i).ph) && holder((s.a)(j).ph) ==> (s.a)(i).tok != (s.a)(j).tok
}

pub open spec fn p3d(s: Sys, b: int, q: int) -> bool {
    (s.acked)(b, q) < s.next_ver
}

pub open spec fn p3e(s: Sys, i: int) -> bool {
    inside((s.a)(i).ph) ==> (s.a)(i).v < s.next_ver
}

/// A writer on the data landing (In, Landed) is on a DIRTY block, or on a CLEAN one nothing newer than its write was acknowledged on (a sub-block
/// writer: nothing at all, the block is its zero pre-image).
pub open spec fn p4(s: Sys, i: int) -> bool {
    let x = (s.a)(i);
    (x.ph == Aph::In || x.ph == Aph::Landed) ==>
        ((s.phase)(x.b) == Phase::Dirty || ((s.phase)(x.b) == Phase::Clean && forall|q: int| #[trigger] (s.acked)(x.b, q) < x.v && (covered(x, q) || (s.acked)(x.b, q) == 0)))
}

/// A landed write's pages are in the active file.
pub open spec fn p5(s: Sys, i: int, q: int) -> bool {
    (s.a)(i).ph == Aph::Landed && covered((s.a)(i), q) ==> (s.act)((s.a)(i).b, q) >= (s.a)(i).v
}

/// The flush's marks.
pub open spec fn p6(s: Sys, b: int) -> bool {
    &&& ((s.snap)(b) && !(s.up)(b)) ==> ((s.phase)(b) == Phase::Syncing || (s.phase)(b) == Phase::Dirty)
    &&& (!(s.snap)(b)) ==> !(s.up)(b)
    &&& (s.phase)(b) == Phase::Syncing ==> (s.snap)(b)
    &&& (s.snap)(b) ==> s.flu_present
    &&& ((s.snap)(b) && (s.up)(b) && (s.phase)(b) == Phase::Syncing) ==> forall|q: int| #[trigger] (s.s3)(b, q) == (s.flu)(b, q)
}

/// A CLEAN block that is CLEAN for its owner's zero pre-image is zeros in the store.
pub open spec fn p7(s: Sys, b: int, q: int) -> bool {
    (s.phase)(b) == Phase::Clean && (s.zc)(b) ==> (s.s3)(b, q) == 0
}

/// A write whose data landed on block `b` has not committed.
pub open spec fn landed_on(s: Sys, b: int) -> bool {
    exists|i: int| #[trigger] (s.a)(i).ph == Aph::Landed && (s.a)(i).b == b
}

/// No write landed on `b` in `t`, and `t` differs from `s` only in actor `i0`, who was not landed on `b` in `s`: none was in `s`.
pub proof fn lemma_landed_back(s: Sys, t: Sys, i0: int, b: int)
    requires
        forall|j: int| j != i0 ==> (#[trigger] (t.a)(j)) == (s.a)(j),
        !((s.a)(i0).ph == Aph::Landed && (s.a)(i0).b == b),
        !landed_on(t, b),
    ensures
        !landed_on(s, b),
{
    assert forall|j: int| !(#[trigger] (s.a)(j).ph == Aph::Landed && (s.a)(j).b == b) by {
        if j != i0 { assert((t.a)(j) == (s.a)(j)); }
    }
}

/// The active file holds nothing of a SYNCING or NOT_PRESENT block, nor of a CLEAN one no write has landed on.
pub open spec fn p8(s: Sys, b: int, q: int) -> bool {
    &&& ((s.phase)(b) == Phase::Syncing || (s.phase)(b) == Phase::NotPresent) ==> (s.act)(b, q) == 0
    &&& ((s.phase)(b) == Phase::Clean && !landed_on(s, b)) ==> (s.act)(b, q) == 0
}

/// The flushing file's bytes of a NOT_PRESENT block are zeros, or the store's.
pub open spec fn p9(s: Sys, b: int, q: int) -> bool {
    (s.phase)(b) == Phase::NotPresent && !flu_zero(s, b) ==> (s.flu)(b, q) == (s.s3)(b, q)
}

/// A promoter holds its own slot.
pub open spec fn p10(s: Sys, i: int) -> bool {
    let x = (s.a)(i);
    pholder(x.ph) ==> ((s.slot)(x.b).is_some() && (s.slot)(x.b).unwrap().token == x.tok && !(s.slot)(x.b).unwrap().materializing)
}

/// A promoter that re-read the state under its claim is on the state it claimed, while the claim stands.
pub open spec fn p12(s: Sys, i: int) -> bool {
    let x = (s.a)(i);
    (x.ph == Aph::PrC || x.ph == Aph::PrR || x.ph == Aph::PrK) ==> {
        (x.seen == Phase::Syncing || x.seen == Phase::NotPresent) && x.ffp
            && (x.seen == Phase::NotPresent ==> (s.phase)(x.b) != Phase::Syncing)
            && (x.seen == Phase::Syncing ==> (s.phase)(x.b) != Phase::NotPresent)
            && (x.ph == Aph::PrK ==> {
                &&& (x.seen == Phase::Syncing ==> (s.phase)(x.b) == Phase::Syncing)
                &&& (x.seen == Phase::NotPresent && live_spec((s.slot)(x.b), x.tok) ==> (s.phase)(x.b) == Phase::NotPresent)
            })
    }
}

/// A write whose promote returned (Mp) is on a DIRTY block, a CLEAN one it owns (or that a full-block write covers), or a NOT_PRESENT one that a
/// full-block write covers.
pub open spec fn p13(s: Sys, i: int) -> bool {
    let x = (s.a)(i);
    (x.ph == Aph::Mp || x.ph == Aph::In || x.ph == Aph::Landed) ==> {
        &&& (s.phase)(x.b) != Phase::Syncing
        &&& (s.phase)(x.b) == Phase::NotPresent ==> (x.full && x.ph == Aph::Mp)
        &&& ((s.phase)(x.b) == Phase::Clean && !x.full) ==> ((s.cown)(x.b) == i && (s.zc)(x.b))
    }
}

/// A write inside the gate on a block that is not DIRTY: nothing newer than it was acknowledged on any page.
pub open spec fn p14(s: Sys, i: int, q: int) -> bool {
    inside((s.a)(i).ph) && (s.phase)((s.a)(i).b) != Phase::Dirty ==> (s.acked)((s.a)(i).b, q) < (s.a)(i).v
}

/// A promoter whose claim was invalidated (a bypassing write made the block present) is not on a NOT_PRESENT block.
pub open spec fn p16(s: Sys, i: int) -> bool {
    let x = (s.a)(i);
    pholder(x.ph) && (s.slot)(x.b).is_some() && !(s.slot)(x.b).unwrap().valid ==> (s.phase)(x.b) != Phase::NotPresent
}

/// A promoter holds the slot `b` has (its token is the slot's).
pub open spec fn holds_slot(s: Sys, i: int, b: int) -> bool {
    pholder((s.a)(i).ph) && (s.a)(i).b == b && (s.slot)(b).is_some() && (s.a)(i).tok == (s.slot)(b).unwrap().token
}

/// A held slot that is not a materialization's is a promoter's, and that promoter is inside the gate.
pub open spec fn p17(s: Sys, b: int) -> bool {
    (s.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing ==> exists|i: int| #[trigger] holds_slot(s, i, b)
}

/// A write that entered without a flushing file finds no SYNCING block.
pub open spec fn p15(s: Sys, i: int, b: int) -> bool {
    inside((s.a)(i).ph) && !(s.a)(i).ffp ==> (s.phase)(b) != Phase::Syncing
}

pub open spec fn inv(s: Sys) -> bool {
    &&& forall|b: int, q: int| #[trigger] p1(s, b, q)
    &&& forall|i: int| #[trigger] p2(s, i)
    &&& forall|b: int| #[trigger] p3a(s, b)
    &&& forall|i: int| #[trigger] p3b(s, i)
    &&& forall|i: int, j: int| #[trigger] p3c(s, i, j)
    &&& forall|b: int, q: int| #[trigger] p3d(s, b, q)
    &&& forall|i: int| #[trigger] p3e(s, i)
    &&& s.next_tok >= 1
    &&& s.next_ver >= 1
    &&& forall|i: int| #[trigger] p4(s, i)
    &&& forall|i: int, q: int| #[trigger] p5(s, i, q)
    &&& forall|b: int| #[trigger] p6(s, b)
    &&& forall|b: int, q: int| #[trigger] p7(s, b, q)
    &&& forall|b: int, q: int| #[trigger] p8(s, b, q)
    &&& forall|b: int, q: int| #[trigger] p9(s, b, q)
    &&& forall|i: int| #[trigger] p10(s, i)
    &&& forall|i: int| #[trigger] p12(s, i)
    &&& forall|i: int| #[trigger] p13(s, i)
    &&& forall|i: int, q: int| #[trigger] p14(s, i, q)
    &&& forall|i: int, b: int| #[trigger] p15(s, i, b)
    &&& forall|i: int| #[trigger] p16(s, i)
    &&& forall|b: int| #[trigger] p17(s, b)
}

pub open spec fn fresh(s: Sys) -> bool {
    &&& forall|i: int| (#[trigger] (s.a)(i)).ph == Aph::Idle
    &&& forall|b: int| (#[trigger] (s.phase)(b)) == Phase::NotPresent && (s.slot)(b).is_none() && !(s.snap)(b) && !(s.up)(b) && !(s.zc)(b)
    &&& forall|b: int, q: int| (#[trigger] (s.s3)(b, q)) == 0 && (s.act)(b, q) == 0 && (s.flu)(b, q) == 0 && (s.acked)(b, q) == 0
    &&& !s.flu_present
    &&& s.next_tok >= 1
    &&& s.next_ver >= 1
}

pub proof fn lemma_x_a_fresh_system_is_in_the_invariant(s: Sys)
    requires
        fresh(s),
    ensures
        inv(s),
{
    assert forall|b: int, q: int| #[trigger] p1(s, b, q) by { assert((s.phase)(b) == Phase::NotPresent); assert((s.s3)(b, q) == 0); assert((s.acked)(b, q) == 0); }
    assert forall|i: int| #[trigger] p2(s, i) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|b: int| #[trigger] p3a(s, b) by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|i: int| #[trigger] p3b(s, i) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|i: int, j: int| #[trigger] p3c(s, i, j) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|b: int, q: int| #[trigger] p3d(s, b, q) by { assert((s.s3)(b, q) == 0); }
    assert forall|i: int| #[trigger] p3e(s, i) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|i: int| #[trigger] p4(s, i) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|i: int, q: int| #[trigger] p5(s, i, q) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|b: int| #[trigger] p6(s, b) by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|b: int, q: int| #[trigger] p7(s, b, q) by { assert((s.phase)(b) == Phase::NotPresent); }
    assert forall|b: int, q: int| #[trigger] p8(s, b, q) by { assert((s.phase)(b) == Phase::NotPresent); assert((s.s3)(b, q) == 0); }
    assert forall|b: int, q: int| #[trigger] p9(s, b, q) by {
        assert((s.phase)(b) == Phase::NotPresent);
        assert forall|q2: int| #[trigger] (s.flu)(b, q2) == 0 by { assert((s.s3)(b, q2) == 0); }
        assert(flu_zero(s, b));
    }
    assert forall|i: int| #[trigger] p10(s, i) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|i: int| #[trigger] p12(s, i) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|i: int| #[trigger] p13(s, i) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|i: int, q: int| #[trigger] p14(s, i, q) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|i: int, b: int| #[trigger] p15(s, i, b) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|i: int| #[trigger] p16(s, i) by { assert((s.a)(i).ph == Aph::Idle); }
    assert forall|b: int| #[trigger] p17(s, b) by { assert((s.phase)(b) == Phase::NotPresent); }
}
// ---- generated: per-event lemmas ----

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_claim(s: Sys, a0: int, b0: int, p0: int)
    requires
        inv(s),
        enabled(s, Ev::Claim { i: a0, b: b0, p: p0 }),
    ensures
        inv(st_claim(s, a0, b0, p0)),
{
    let t = st_claim(s, a0, b0, p0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        if i != a0 { assert(p3b(s, i)); assert(p2(s, i)); }
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3b(s, i)); assert(p3b(s, j)); assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p10(s, i)); assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_fetch(s: Sys, a0: int, b0: int)
    requires
        inv(s),
        enabled(s, Ev::Fetch { i: a0, b: b0 }),
    ensures
        inv(st_fetch(s, a0, b0)),
{
    let t = st_fetch(s, a0, b0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_land(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::Land { i: a0 }),
    ensures
        inv(st_land(s, a0)),
{
    let t = st_land(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        let x = (s.a)(a0);
        assert(p2(s, a0)); assert(p1(s, b, q));
        if b == x.b { assert(((s.a)(a0).fv)(q) == (s.s3)(b, q) || !(live_spec((s.slot)(b), x.tok) && (s.phase)(b) == Phase::Clean)); }
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        let x = (s.a)(a0);
        assert(p2(s, a0)); assert(p7(s, b, q));
        if b == x.b { assert(((s.a)(a0).fv)(q) == (s.s3)(b, q) || !(live_spec((s.slot)(b), x.tok) && (s.phase)(b) == Phase::Clean)); assert(((s.a)(a0).fv)(q) == 0 || fv_nonzero(x)); }
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_full_claim(s: Sys, a0: int, b0: int)
    requires
        inv(s),
        enabled(s, Ev::FullClaim { i: a0, b: b0 }),
    ensures
        inv(st_full_claim(s, a0, b0)),
{
    let t = st_full_claim(s, a0, b0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_enter_i(s: Sys, a0: int, b0: int, full: bool, p0: int)
    requires
        inv(s),
        enabled(s, Ev::EnterI { i: a0, b: b0, full: full, p: p0 }),
    ensures
        inv(st_enter(s, a0, (s.a)(a0), b0, full, p0)),
{
    let t = st_enter(s, a0, (s.a)(a0), b0, full, p0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        if i == a0 { assert(p6(s, b0)); } else { assert(p13(s, i)); }
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        if i == a0 { assert(p3d(s, b0, q)); } else { assert(p14(s, i, q)); }
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        if i == a0 { assert(p6(s, b)); } else { assert(p15(s, i, b)); }
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_enter_r(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::EnterR { i: a0 }),
    ensures
        inv(st_enter(s, a0, (s.a)(a0), (s.a)(a0).b, (s.a)(a0).full, (s.a)(a0).p)),
{
    let t = st_enter(s, a0, (s.a)(a0), (s.a)(a0).b, (s.a)(a0).full, (s.a)(a0).p);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        let b0 = (s.a)(a0).b;
        if i == a0 { assert(p6(s, b0)); } else { assert(p13(s, i)); }
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        let b0 = (s.a)(a0).b;
        if i == a0 { assert(p3d(s, b0, q)); } else { assert(p14(s, i, q)); }
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        if i == a0 { assert(p6(s, b)); } else { assert(p15(s, i, b)); }
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_pr_read(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::PrRead { i: a0 }),
    ensures
        inv(st_pr_read(s, a0)),
{
    let t = st_pr_read(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        if i == a0 { assert(p15(s, a0, (s.a)(a0).b)); } else { assert(p13(s, i)); }
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_pr_claim(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::PrClaim { i: a0 }),
    ensures
        inv(st_pr_claim(s, a0)),
{
    let t = st_pr_claim(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p3b(s, i)); assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3b(s, i)); assert(p3b(s, j)); assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p10(s, i)); assert(p3b(s, i)); assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        let x = (s.a)(a0);
        if (t.slot)(b).is_some() && !(t.slot)(b).unwrap().materializing {
            if b == x.b && attempt_spec((s.slot)(x.b), s.next_tok).1 {
                assert(holds_slot(t, a0, b));
            } else if (s.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
                let w = choose|i: int| holds_slot(s, i, b);
                assert(holds_slot(s, w, b));
                assert(holds_slot(t, w, b));
            }
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_pr_wake(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::PrWake { i: a0 }),
    ensures
        inv(st_pr_wake(s, a0)),
{
    let t = st_pr_wake(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_pr_timeout(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::PrTimeout { i: a0 }),
    ensures
        inv(st_pr_timeout(s, a0)),
{
    let t = st_pr_timeout(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_pr_recheck(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::PrRecheck { i: a0 }),
    ensures
        inv(st_pr_recheck(s, a0)),
{
    let t = st_pr_recheck(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, a0)); assert(p10(s, i)); assert(p3c(s, a0, i)); assert(p3c(s, i, a0));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_pr_copy(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::PrCopy { i: a0 }),
    ensures
        inv(st_pr_copy(s, a0)),
{
    let t = st_pr_copy(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        let x = (s.a)(a0);
        assert(p12(s, a0)); assert(p1(s, b, q)); assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p4(s, i)); assert(p12(s, a0)); assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q)); assert(p12(s, a0));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, a0)); assert(p10(s, i)); assert(p3c(s, a0, i)); assert(p3c(s, i, a0));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p10(s, a0)); assert(p10(s, i)); assert(p3c(s, a0, i)); assert(p3c(s, i, a0)); assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p12(s, a0)); assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_set_present(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::SetPresent { i: a0 }),
    ensures
        inv(st_set_present(s, a0)),
{
    let t = st_set_present(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        let x = (s.a)(a0);
        if i == a0 {
            assert(p13(s, a0));
            if (s.phase)(x.b) != Phase::Dirty {
                assert forall|q: int| #[trigger] (s.acked)(x.b, q) < x.v by { assert(p14(s, a0, q)); }
            }
            if (s.phase)(x.b) == Phase::Clean && !x.full {
                assert forall|q: int| #[trigger] (s.acked)(x.b, q) == 0 by { assert(p7(s, x.b, q)); assert(p1(s, x.b, q)); }
            }
        } else { assert(p13(s, i)); assert(p4(s, i)); }
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_wland(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::WLand { i: a0 }),
    ensures
        inv(st_wland(s, a0)),
{
    let t = st_wland(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        let x = (s.a)(a0);
        if b == x.b { assert((t.a)(a0).ph == Aph::Landed && (t.a)(a0).b == b); assert(landed_on(t, b)); }
        else if (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q)); assert(p4(s, a0));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_commit(s: Sys, a0: int)
    requires
        inv(s),
        enabled(s, Ev::Commit { i: a0 }),
    ensures
        inv(st_commit(s, a0)),
{
    let t = st_commit(s, a0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        let x = (s.a)(a0);
        assert(p1(s, b, q)); assert(p4(s, a0)); assert(p5(s, a0, q)); assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3e(s, a0)); assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        let x = (s.a)(a0);
        if b != x.b && (t.phase)(b) == Phase::Clean && !landed_on(t, b) { lemma_landed_back(s, t, a0, b); }
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p4(s, a0)); assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_rotate(s: Sys)
    requires
        inv(s),
        enabled(s, Ev::Rotate),
    ensures
        inv(st_rotate(s)),
{
    let t = st_rotate(s);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q)); assert(p6(s, b));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        if (t.phase)(b) == Phase::NotPresent { assert forall|q2: int| #[trigger] (t.flu)(b, q2) == 0 by { assert(p8(s, b, q2)); } assert(flu_zero(t, b)); }
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_upload(s: Sys, b0: int)
    requires
        inv(s),
        enabled(s, Ev::Upload { b: b0 }),
    ensures
        inv(st_upload(s, b0)),
{
    let t = st_upload(s, b0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q)); assert(p6(s, b));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i)); assert(p6(s, (s.a)(i).b));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p6(s, b)); assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_evict(s: Sys, b0: int)
    requires
        inv(s),
        enabled(s, Ev::Evict { b: b0 }),
    ensures
        inv(st_evict(s, b0)),
{
    let t = st_evict(s, b0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q)); assert(p6(s, b));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p6(s, b)); assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_finish(s: Sys, b0: int)
    requires
        inv(s),
        enabled(s, Ev::Finish { b: b0 }),
    ensures
        inv(st_finish(s, b0)),
{
    let t = st_finish(s, b0);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_cleanup(s: Sys)
    requires
        inv(s),
        enabled(s, Ev::Cleanup),
    ensures
        inv(st_cleanup(s)),
{
    let t = st_cleanup(s);

    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}


// ---- end generated ----

pub proof fn lemma_x_a_step_keeps_the_invariant(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        inv(step(s, e)),
{
    match e {
        Ev::Claim { i, b, p } => ev_claim(s, i, b, p),
        Ev::Fetch { i, b } => ev_fetch(s, i, b),
        Ev::Land { i } => ev_land(s, i),
        Ev::FullClaim { i, b } => ev_full_claim(s, i, b),
        Ev::EnterI { i, b, full, p } => ev_enter_i(s, i, b, full, p),
        Ev::EnterR { i } => ev_enter_r(s, i),
        Ev::PrRead { i } => ev_pr_read(s, i),
        Ev::PrClaim { i } => ev_pr_claim(s, i),
        Ev::PrWake { i } => ev_pr_wake(s, i),
        Ev::PrTimeout { i } => ev_pr_timeout(s, i),
        Ev::PrRecheck { i } => ev_pr_recheck(s, i),
        Ev::PrCopy { i } => ev_pr_copy(s, i),
        Ev::SetPresent { i } => ev_set_present(s, i),
        Ev::WLand { i } => ev_wland(s, i),
        Ev::Commit { i } => ev_commit(s, i),
        Ev::Rotate => ev_rotate(s),
        Ev::Upload { b } => ev_upload(s, b),
        Ev::Evict { b } => ev_evict(s, b),
        Ev::Finish { b } => ev_finish(s, b),
        Ev::Cleanup => ev_cleanup(s),
        Ev::Pin { b } => ev_pin(s, b, pin_up_spec((s.pin)(b))),
        Ev::Unpin { b } => ev_pin(s, b, pin_down_spec((s.pin)(b))),
    }
}

/// A pin or unpin changes only `pin`, which no part of the invariant reads.
#[verifier::spinoff_prover]
#[verifier::rlimit(200)]
pub proof fn ev_pin(s: Sys, b0: int, n: u32)
    requires
        inv(s),
    ensures
        inv(Sys { pin: put(s.pin, b0, n), ..s }),
{
    let t = Sys { pin: put(s.pin, b0, n), ..s };


    assert forall|b: int, q: int| #[trigger] p1(t, b, q) by {
        assert(p1(s, b, q));
    }
    assert forall|i: int| #[trigger] p2(t, i) by {
        assert(p2(s, i));
    }
    assert forall|b: int| #[trigger] p3a(t, b) by {
        assert(p3a(s, b));
    }
    assert forall|i: int| #[trigger] p3b(t, i) by {
        assert(p3b(s, i));
    }
    assert forall|i: int, j: int| #[trigger] p3c(t, i, j) by {
        assert(p3c(s, i, j));
    }
    assert forall|b: int, q: int| #[trigger] p3d(t, b, q) by {
        assert(p3d(s, b, q));
    }
    assert forall|i: int| #[trigger] p3e(t, i) by {
        assert(p3e(s, i));
    }
    assert forall|i: int| #[trigger] p4(t, i) by {
        assert(p4(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p5(t, i, q) by {
        assert(p5(s, i, q));
    }
    assert forall|b: int| #[trigger] p6(t, b) by {
        assert(p6(s, b));
    }
    assert forall|b: int, q: int| #[trigger] p7(t, b, q) by {
        assert(p7(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p8(t, b, q) by {
        assert(p8(s, b, q));
    }
    assert forall|b: int, q: int| #[trigger] p9(t, b, q) by {
        assert(p9(s, b, q));
    }
    assert forall|i: int| #[trigger] p10(t, i) by {
        assert(p10(s, i));
    }
    assert forall|i: int| #[trigger] p12(t, i) by {
        assert(p12(s, i));
    }
    assert forall|i: int| #[trigger] p13(t, i) by {
        assert(p13(s, i));
    }
    assert forall|i: int, q: int| #[trigger] p14(t, i, q) by {
        assert(p14(s, i, q));
    }
    assert forall|i: int, b: int| #[trigger] p15(t, i, b) by {
        assert(p15(s, i, b));
    }
    assert forall|i: int| #[trigger] p16(t, i) by {
        assert(p16(s, i));
    }
    assert forall|b: int| #[trigger] p17(t, b) by {
        assert(p17(s, b));
        if (s.slot)(b).is_some() && (t.slot)(b).is_some() && !(s.slot)(b).unwrap().materializing && !(t.slot)(b).unwrap().materializing
            && (s.slot)(b).unwrap().token == (t.slot)(b).unwrap().token {
            let w = choose|i: int| holds_slot(s, i, b);
            assert(holds_slot(s, w, b));
            assert(holds_slot(t, w, b));
        }
    }
    assert(t.next_tok >= 1);
    assert(t.next_ver >= 1);
}

/// TWO OVERLAPPING WRITES: both pin a block, the first drops its pin, and the flush still may not evict it; once the second drops too, it may.
/// The pin is a count (as `CacheInner::zc_pins` is), so one write's drop does not unpin the other's block.
pub proof fn thm_x_a_two_overlapping_pins_hold_the_block_until_both_drop(s: Sys, b: int)
    requires
        (s.pin)(b) == 0,
    ensures
        ({
            let s1 = step(s, Ev::Pin { b });
            let s2 = step(s1, Ev::Pin { b });
            let s3 = step(s2, Ev::Unpin { b });
            let s4 = step(s3, Ev::Unpin { b });
            &&& !enabled(s3, Ev::Evict { b })
            &&& pinned_spec((s3.pin)(b))
            &&& !pinned_spec((s4.pin)(b))
        }),
{
    let s1 = step(s, Ev::Pin { b });
    let s2 = step(s1, Ev::Pin { b });
    let s3 = step(s2, Ev::Unpin { b });
    assert((s1.pin)(b) == 1);
    assert((s2.pin)(b) == 2);
    assert((s3.pin)(b) == 1);
}

/// A PINNED BLOCK IS NEVER EVICTED. An eviction enabled on a block means no zero-copy write has it pinned: the kernel's `evict_admitted` is the
/// guard of `Ev::Evict` (red under `mut_zc1_evict_ignores_pin`).
pub proof fn thm_x_a_a_pinned_block_is_never_evicted(s: Sys, b: int)
    requires
        enabled(s, Ev::Evict { b }),
    ensures
        !pinned_spec((s.pin)(b)),
{
}

/// A STALE PRE-IMAGE NEVER LANDS. A materialization's landing (enabled, deciding to land) is of the store's current content of the page, which
/// is no older than any acknowledged write: nothing newer is overwritten.
pub proof fn thm_x_a_stale_preimage_never_lands(s: Sys, i: int, q: int)
    requires
        inv(s),
        enabled(s, Ev::Land { i }),
        preimage_lands_spec(live_spec((s.slot)((s.a)(i).b), (s.a)(i).tok), (s.phase)((s.a)(i).b) == Phase::Clean),
    ensures
        ((s.a)(i).fv)(q) == (s.s3)((s.a)(i).b, q),
        ((s.a)(i).fv)(q) >= (s.acked)((s.a)(i).b, q),
{
    let x = (s.a)(i);
    assert(x.ph == Aph::Fetched);
    assert(p2(s, i));
    assert(p1(s, x.b, q));
}

/// A COMMITTED WRITE IS NEVER LOST. In every state reached from a fresh system by enabled events, whatever the number of blocks, writers,
/// backfills, promotes and flushes, a page's content is at least every version a guest write acknowledged on it.
pub proof fn thm_x_a_committed_write_is_never_lost(s: Sys, b: int, q: int)
    requires
        inv(s),
    ensures
        content(s, b, q) >= (s.acked)(b, q),
{
    assert(p1(s, b, q));
}

// ---- liveness of the waits for the gate ----

/// The promoter's block is still SYNCING or NOT_PRESENT with a flushing file: its next read claims it.
pub open spec fn pending(s: Sys, x: A) -> bool {
    x.ffp && ((s.phase)(x.b) == Phase::Syncing || (s.phase)(x.b) == Phase::NotPresent)
}

/// Steps a writer inside the gate still has to take to leave it. A promoter whose block is no longer pending reads, and leaves the promote;
/// one whose block is pending claims, re-checks, copies (and a failed claim parks it behind the holder, who is inside and descends).
pub open spec fn steps_left(s: Sys, x: A) -> nat {
    match x.ph {
        Aph::Landed => 1,
        Aph::In => 2,
        Aph::Mp => 3,
        Aph::Pr => if pending(s, x) { 8 } else { 4 },
        Aph::PrK => 5,
        Aph::PrR => 6,
        Aph::PrC => 7,
        Aph::PrW => 9,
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
        steps_left(s, (s.a)(ws[0])) + remaining(s, ws.drop_first())
    }
}

/// `ws` lists, once each, every writer inside the gate.
pub open spec fn lists_the_inside(s: Sys, ws: Seq<int>) -> bool {
    ws.no_duplicates() && forall|i: int| inside(#[trigger] (s.a)(i).ph) ==> ws.contains(i)
}

/// The next step of the writer `i` inside the gate.
pub open spec fn descent(s: Sys, i: int) -> Ev {
    match (s.a)(i).ph {
        Aph::Landed => Ev::Commit { i },
        Aph::In => Ev::WLand { i },
        Aph::Mp => Ev::SetPresent { i },
        Aph::PrK => Ev::PrCopy { i },
        Aph::PrR => Ev::PrRecheck { i },
        Aph::PrC => Ev::PrClaim { i },
        Aph::PrW => Ev::PrTimeout { i },
        _ => Ev::PrRead { i },
    }
}

/// A claim attempt that fails (the slot is a promoter's): the one step that does not lower the writer's steps.
pub open spec fn claim_parks(s: Sys, i: int) -> bool {
    (s.a)(i).ph == Aph::PrC && !attempt_spec((s.slot)((s.a)(i).b), s.next_tok).1
}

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

proof fn lemma_remaining_unchanged(s: Sys, t: Sys, ws: Seq<int>)
    requires
        forall|j: int| ws.contains(j) ==> (#[trigger] (t.a)(j)) == (s.a)(j) && (t.phase)((s.a)(j).b) == (s.phase)((s.a)(j).b),
    ensures
        remaining(t, ws) == remaining(s, ws),
    decreases ws.len(),
{
    if ws.len() > 0 {
        assert(ws.contains(ws[0]));
        assert forall|j: int| ws.drop_first().contains(j) implies (t.a)(j) == (s.a)(j) && (t.phase)((s.a)(j).b) == (s.phase)((s.a)(j).b) by {
            assert(ws.contains(j));
        }
        lemma_remaining_unchanged(s, t, ws.drop_first());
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

/// A step of the writer `i0` that leaves every other writer as it was and never makes a block pending: the writers' remaining steps change by
/// what `i0` changed.
proof fn lemma_remaining_after_a_step(s: Sys, t: Sys, ws: Seq<int>, i0: int)
    requires
        ws.no_duplicates(),
        ws.contains(i0),
        forall|j: int| ws.contains(j) && j != i0 ==> (#[trigger] (t.a)(j)) == (s.a)(j) && steps_left(t, (t.a)(j)) <= steps_left(s, (s.a)(j)),
    ensures
        remaining(t, ws) + steps_left(s, (s.a)(i0)) <= remaining(s, ws) + steps_left(t, (t.a)(i0)),
    decreases ws.len(),
{
    if ws[0] == i0 {
        assert forall|j: int| ws.drop_first().contains(j) implies (t.a)(j) == (s.a)(j) && steps_left(t, (t.a)(j)) <= steps_left(s, (s.a)(j)) by {
            assert(ws.contains(j)); assert(j != i0);
        }
        lemma_remaining_le(s, t, ws.drop_first());
    } else {
        lemma_drop_contains(ws, i0);
        assert(ws.drop_first().no_duplicates());
        assert forall|j: int| ws.drop_first().contains(j) && j != i0 implies (t.a)(j) == (s.a)(j) && steps_left(t, (t.a)(j)) <= steps_left(s, (s.a)(j)) by {
            assert(ws.contains(j));
        }
        lemma_remaining_after_a_step(s, t, ws.drop_first(), i0);
        assert(ws.contains(ws[0]));
        assert(ws[0] != i0);
        assert(steps_left(t, (t.a)(ws[0])) <= steps_left(s, (s.a)(ws[0])));
    }
}

proof fn lemma_remaining_le(s: Sys, t: Sys, ws: Seq<int>)
    requires
        forall|j: int| ws.contains(j) ==> (#[trigger] (t.a)(j)) == (s.a)(j) && steps_left(t, (t.a)(j)) <= steps_left(s, (s.a)(j)),
    ensures
        remaining(t, ws) <= remaining(s, ws),
    decreases ws.len(),
{
    if ws.len() > 0 {
        assert(ws.contains(ws[0]));
        assert forall|j: int| ws.drop_first().contains(j) implies (t.a)(j) == (s.a)(j) && steps_left(t, (t.a)(j)) <= steps_left(s, (s.a)(j)) by {
            assert(ws.contains(j));
        }
        lemma_remaining_le(s, t, ws.drop_first());
    }
}

/// The step `descent(s, i)` of an inside writer, when it is enabled and not a parked claim: that writer's steps strictly fall, and no other
/// writer's rise (no step makes a block pending).
proof fn lemma_a_descent_lowers(s: Sys, i: int)
    requires
        inv(s),
        s.next_tok < u64::MAX,
        inside((s.a)(i).ph),
        !claim_parks(s, i),
    ensures
        enabled(s, descent(s, i)),
        ({
            let t = step(s, descent(s, i));
            &&& steps_left(t, (t.a)(i)) < steps_left(s, (s.a)(i))
            &&& forall|j: int| j != i ==> (#[trigger] (t.a)(j)) == (s.a)(j)
            &&& forall|j: int| j != i && inside(#[trigger] (s.a)(j).ph) ==> steps_left(t, (t.a)(j)) <= steps_left(s, (s.a)(j))
        }),
{
    let x = (s.a)(i);
    let e = descent(s, i);
    let t = step(s, e);
    assert(p12(s, i)); assert(p10(s, i)); assert(p16(s, i)); assert(p13(s, i));
    assert forall|j: int| j != i implies (#[trigger] (t.a)(j)) == (s.a)(j) by {}
    // No step makes a block SYNCING or NOT_PRESENT: only PrCopy and SetPresent change a phase, to DIRTY or CLEAN.
    assert forall|j: int| j != i && inside(#[trigger] (s.a)(j).ph) implies steps_left(t, (t.a)(j)) <= steps_left(s, (s.a)(j)) by {
        let y = (s.a)(j);
        if y.ph == Aph::Pr {
            assert(pending(t, y) ==> pending(s, y));
        }
    }
    match x.ph {
        Aph::PrK => {
            match copy_spec(x.seen, flu_zero(s, x.b), !x.full, live_spec((s.slot)(x.b), x.tok)) {
                CopyV::Retry => {
                    assert(!live_spec((s.slot)(x.b), x.tok));
                    assert(!(s.slot)(x.b).unwrap().valid);
                    assert((s.phase)(x.b) != Phase::NotPresent);
                    assert(!pending(t, (t.a)(i)));
                },
                _ => {},
            }
        },
        Aph::PrR => {
            if !recheck_spec(x.seen, (s.phase)(x.b)) {
                assert((s.phase)(x.b) != Phase::NotPresent && (s.phase)(x.b) != Phase::Syncing);
                assert(!pending(t, (t.a)(i)));
            }
        },
        Aph::Pr => {
            if pending(s, x) {
            } else {
                assert(rdv(s, x, true) != ReadV::Claim);
            }
        },
        _ => {},
    }
}

/// LIVENESS of the gate waits (the landing, the rotation, the eviction), a ranking. Premises: FA-rwlock-fair (once a write lock waits, no new writer
/// enters, so the writers inside are `ws`, fixed), FA-writer-progress (a writer inside takes its next step) and AX-token-width. Then:
/// * the gate is empty exactly when `remaining` is zero;
/// * while it is not, some writer inside has a next step that strictly lowers `remaining`: every writer's next step does but a parked claim's, and
///   a claim parks only behind a promoter that holds the slot, who is inside (`p17`) and not itself parked;
/// * that step changes no other writer and makes no block pending, so `remaining` falls by at least one.
/// After at most `remaining` fair steps the gate is empty and the waiting write lock is granted.
pub proof fn lemma_x_a_the_gate_empties_in_remaining_steps(s: Sys, ws: Seq<int>)
    requires
        inv(s),
        s.next_tok < u64::MAX,
        lists_the_inside(s, ws),
    ensures
        remaining(s, ws) == 0 <==> quiet(s),
        remaining(s, ws) > 0 ==> exists|i: int| ws.contains(i) && inside((s.a)(i).ph) && !claim_parks(s, i) && enabled(s, descent(s, i)),
        forall|i: int| ws.contains(i) && inside((s.a)(i).ph) && !claim_parks(s, i) ==> {
            enabled(s, descent(s, i)) && remaining(step(s, descent(s, i)), ws) < remaining(s, ws)
        },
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
    assert forall|i: int| ws.contains(i) && inside((s.a)(i).ph) && !claim_parks(s, i) implies {
        enabled(s, descent(s, i)) && remaining(step(s, descent(s, i)), ws) < remaining(s, ws)
    } by {
        lemma_a_descent_lowers(s, i);
        let t = step(s, descent(s, i));
        assert forall|j: int| ws.contains(j) && j != i implies (t.a)(j) == (s.a)(j) && steps_left(t, (t.a)(j)) <= steps_left(s, (s.a)(j)) by {
            if !inside((s.a)(j).ph) { assert(steps_left(s, (s.a)(j)) == 0); }
        }
        lemma_remaining_after_a_step(s, t, ws, i);
    }
    if remaining(s, ws) > 0 {
        let i0 = choose|i: int| ws.contains(i) && inside((s.a)(i).ph);
        assert(ws.contains(i0));
        if !claim_parks(s, i0) {
            lemma_a_descent_lowers(s, i0);
        } else {
            // i0 is parked: its slot is a promoter's, who holds it inside the gate and is not parked.
            let x = (s.a)(i0);
            assert(p17(s, x.b));
            let h = choose|h: int| holds_slot(s, h, x.b);
            assert(inside((s.a)(h).ph));
            assert(ws.contains(h));
            assert(!claim_parks(s, h));
            lemma_a_descent_lowers(s, h);
        }
    }
}

} // verus!
