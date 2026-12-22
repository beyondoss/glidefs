//! The order and the logging of one guest write inside one active file, as pure functions proven with Verus, called by `glidefs`'s `write_cache`
//! (`write.rs`, `order.rs`): Promote, then the data lands (`pwrite`, or the kernel's `WRITE_FIXED`), then the block is marked DIRTY and its WAL
//! record appended, then the write is acknowledged. The mark precedes the append on purpose (`write.rs::wal_append_and_mark_dirty`: a
//! checkpoint's snapshot must be a superset of every record it covers).
//!
//! * [`write_step`]: the phase table the model takes. `write_cache::order` makes the same order a compile-time fact (each phase's token is
//!   consumed by the next, so the table is the types' and not a runtime check).
//! * [`append_needed`]: whether a write appends its own WAL record. A write that finds its block already DIRTY skips the append only when no
//!   writer's obligation stands (`in_flight == 0`). The count is of writers that entered before the marking CAS (every writer that found the
//!   block not DIRTY, whether or not its CAS made the block DIRTY) and has not finished its append.
//! * [`obligation_after`]: the counter of obligations as a step: enter adds one, a successful append's settle releases one, a failed append's
//!   settle leaves it. Production stores exactly what it returns (`fetch_update`), and the model's counter follows it
//!   ([`lemma_x_the_counter_follows_obligation_after`]). A failed append leaves the obligation standing, so every later write that finds a DIRTY
//!   block appends its own record: a block marked DIRTY by a write whose append failed is named by the next write's record.
//! * The model ([`Sys`], [`step`]): any number of writers (each on one block), and the flush's rotation, eviction, give-back of a claimed block
//!   (SYNCING to DIRTY with its WAL record, or with a standing obligation when the append fails), checkpoint snapshot and WAL truncate. `step` calls `flush_kernel::step_spec` for every block phase and
//!   `append_needed_spec` for every mark. A write is modelled per block: a range write's one counter increment (taken at its first block that is
//!   not DIRTY) covers at least what the per-block increments of the model do.
//!
//! Premises (named axioms, not claims about our code):
//! * AX-rwlock: the data-file write lock (a rotation) is granted only when no read-lock holder remains, and a holder releases; a writer holds the
//!   read lock from promote to acknowledgement. The model's `Rotate` is enabled only with every writer idle.
//!
//! The model's `Truncate` is enabled exactly when `durability::checkpoint_spec` says `Truncate` for a saved, durable snapshot with no record appended
//! since and no handoff (`checkpoint_verdict`'s proven ensures: it truncates only then, and always then).
//!
//! Theorems (no bound on writers, blocks or events):
//! * [`thm_x_a_dirty_block_has_its_data_written`]: a block marked DIRTY has had its data written in the active file.
//! * [`thm_x_every_dirty_or_syncing_block_is_nameable`]: every DIRTY or SYNCING block is in the `.meta`, or has a WAL record appended, or has a
//!   standing obligation (a writer in flight, or one whose append failed); this includes the give-back (SYNCING to DIRTY: `flush.rs` skipped-block
//!   recovery and `Skip::MarkDirty`), made under the data-file write lock by `CacheInner::hand_back`, which appends the block's record or leaves an obligation.
//! * [`thm_x_an_acknowledged_write_is_nameable_and_every_later_write_covers_a_standing_obligation`]: a block with an acknowledged write is in the
//!   `.meta` or has a record appended, and while any obligation stands every write that marks a block appends.
//! * [`thm_x_a_rotation_never_splits_a_write`]: every writer between gate entry and acknowledgement works on the file that is active now.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_x1_today` (a write that finds its block DIRTY never appends),
//! `mut_x2_commit_before_data` (a mark is admitted before the data landed), `mut_x7_today` (a failed append's settle releases its obligation).

#[cfg_attr(not(verus_only), allow(unused_imports))]
use crate::flush_kernel::{Event, Phase};
#[cfg(verus_only)]
use crate::flush_kernel::step_spec;
#[cfg(verus_only)]
use crate::durability::{Ckpt, checkpoint_spec};
use vstd::prelude::*;

verus! {

/// Where one write is. The order is the declaration order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WPh {
    Idle,
    /// Gate held, promote done.
    Promoted,
    /// Data landed in the active file.
    Written,
    /// The writer's counter increment is taken (if it found the block not DIRTY): before the marking CAS.
    Counted,
    /// The block is DIRTY (the write took its sequence number if it made it so).
    Marked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WEv {
    Enter,
    Land,
    Count,
    Mark,
    /// The append (or the decision to skip it) is done and the write is acknowledged.
    Ack,
}

pub open spec fn step_ph_spec(p: WPh, e: WEv) -> Option<WPh> {
    match (p, e) {
        (WPh::Idle, WEv::Enter) => Some(WPh::Promoted),
        (WPh::Promoted, WEv::Land) => Some(WPh::Written),
        (WPh::Written, WEv::Count) => Some(WPh::Counted),
        (WPh::Counted, WEv::Mark) => Some(WPh::Marked),
        (WPh::Marked, WEv::Ack) => Some(WPh::Idle),
        _ => None,
    }
}

/// The phase after `e`, or none when `e` is out of order.
#[cfg(not(feature = "mut_x2_commit_before_data"))]
pub fn write_step(p: WPh, e: WEv) -> (r: Option<WPh>)
    ensures
        r == step_ph_spec(p, e),
        (e == WEv::Land && r.is_some()) ==> p == WPh::Promoted,
        (e == WEv::Mark && r.is_some()) ==> p == WPh::Counted,
{
    match (p, e) {
        (WPh::Idle, WEv::Enter) => Some(WPh::Promoted),
        (WPh::Promoted, WEv::Land) => Some(WPh::Written),
        (WPh::Written, WEv::Count) => Some(WPh::Counted),
        (WPh::Counted, WEv::Mark) => Some(WPh::Marked),
        (WPh::Marked, WEv::Ack) => Some(WPh::Idle),
        _ => None,
    }
}

/// Mutation: a mark is admitted straight after promote.
#[cfg(feature = "mut_x2_commit_before_data")]
pub fn write_step(p: WPh, e: WEv) -> (r: Option<WPh>)
    ensures
        r == step_ph_spec(p, e),
        (e == WEv::Land && r.is_some()) ==> p == WPh::Promoted,
        (e == WEv::Mark && r.is_some()) ==> p == WPh::Counted,
{
    match (p, e) {
        (WPh::Idle, WEv::Enter) => Some(WPh::Promoted),
        (WPh::Promoted, WEv::Land) => Some(WPh::Written),
        (WPh::Promoted, WEv::Mark) => Some(WPh::Marked),
        (WPh::Written, WEv::Count) => Some(WPh::Counted),
        (WPh::Counted, WEv::Mark) => Some(WPh::Marked),
        (WPh::Marked, WEv::Ack) => Some(WPh::Idle),
        _ => None,
    }
}

pub open spec fn append_needed_spec(fresh: bool, in_flight: int) -> bool {
    fresh || in_flight > 0
}

/// `fresh`: this write's CAS made its block DIRTY (the transition was not "already dirty"). `in_flight`: writers that entered before their
/// marking CAS and have not settled their append (a counter read after the state-map observation).
#[cfg(not(feature = "mut_x1_today"))]
pub fn append_needed(fresh: bool, in_flight: usize) -> (r: bool)
    ensures
        r == append_needed_spec(fresh, in_flight as int),
        fresh ==> r,
        // The skip is only for a block whose record no standing obligation owes.
        !r ==> (!fresh && in_flight == 0),
{
    fresh || in_flight > 0
}

/// Mutation (today's `write.rs:40`: only the write that made the block DIRTY appends).
#[cfg(feature = "mut_x1_today")]
pub fn append_needed(fresh: bool, in_flight: usize) -> (r: bool)
    ensures
        r == append_needed_spec(fresh, in_flight as int),
        fresh ==> r,
        !r ==> (!fresh && in_flight == 0),
{
    fresh
}

/// What happens to the counter of obligations (writers that entered before their marking CAS and have not settled their append).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObEv {
    /// A writer found its block not DIRTY and is about to try to mark it.
    Enter,
    /// A writer's append returned: `ok` is whether it succeeded.
    Settle { ok: bool },
}

pub open spec fn obligation_after_spec(owed: int, e: ObEv) -> int {
    match e {
        ObEv::Enter => if owed < usize::MAX as int { owed + 1 } else { owed },
        // Only a successful append names the block, so only it releases an obligation; a failed one leaves it standing.
        ObEv::Settle { ok } => if ok && owed > 0 { owed - 1 } else { owed },
    }
}

/// The counter after `e`. Production stores exactly this (`CacheInner::unlogged_appends`, a `fetch_update`).
#[cfg(not(feature = "mut_x7_today"))]
pub fn obligation_after(owed: usize, e: ObEv) -> (r: usize)
    ensures
        r as int == obligation_after_spec(owed as int, e),
        (e is Settle && !e->Settle_ok) ==> r == owed,
        e is Enter ==> r >= owed,
{
    match e {
        ObEv::Enter => if owed < usize::MAX { owed + 1 } else { owed },
        ObEv::Settle { ok } => if ok && owed > 0 { owed - 1 } else { owed },
    }
}

/// Mutation (today: a failed append returns with the counter released, the block DIRTY and unlogged).
#[cfg(feature = "mut_x7_today")]
pub fn obligation_after(owed: usize, e: ObEv) -> (r: usize)
    ensures
        r as int == obligation_after_spec(owed as int, e),
        (e is Settle && !e->Settle_ok) ==> r == owed,
        e is Enter ==> r >= owed,
{
    match e {
        ObEv::Enter => if owed < usize::MAX { owed + 1 } else { owed },
        ObEv::Settle { ok: _ } => if owed > 0 { owed - 1 } else { owed },
    }
}

// ---- the model ----

#[derive(Clone, Copy)]
pub struct W {
    pub ph: WPh,
    pub blk: int,
    /// The file epoch at gate entry.
    pub ep: int,
    pub owes: bool,
    /// Found the block not DIRTY before the marking CAS: incremented the counter (obligation `ob`).
    pub joined: bool,
    pub ob: int,
}

pub struct Sys {
    pub w: spec_fn(int) -> W,
    pub phase: spec_fn(int) -> Phase,
    /// The block's latest dirtying data is in the active file.
    pub landed: spec_fn(int) -> bool,
    /// A WAL record naming the block is appended (and not truncated).
    pub logged: spec_fn(int) -> bool,
    /// The `.meta` on disk lists the block.
    pub meta: spec_fn(int) -> bool,
    /// The block has an acknowledged write.
    pub ackd: spec_fn(int) -> bool,
    /// The obligations that stand: the counter. A failed append leaves its obligation here.
    pub inflight: Set<int>,
    pub ob_blk: spec_fn(int) -> int,
    pub next_ob: int,
    /// A record was appended since the last snapshot.
    pub since_snap: bool,
    pub epoch: int,
}

pub enum Ev {
    Enter { w: int, b: int },
    Land { w: int },
    Count { w: int },
    Mark { w: int },
    Append { w: int },
    Fail { w: int },
    Ack { w: int },
    /// The active file is rotated: every DIRTY block is claimed (SYNCING).
    Rotate,
    /// The flush evicts a SYNCING block whose manifest is in the store.
    Evict { b: int },
    /// A flush gives a claimed block back (SYNCING to DIRTY) under the data-file write lock (`CacheInner::hand_back`): its WAL record is
    /// appended, or the append fails and leaves an obligation standing.
    Requeue { b: int, appended: bool },
    /// A checkpoint's snapshot: the `.meta` lists every DIRTY and SYNCING block.
    Snap,
    /// The checkpoint's WAL truncate.
    Truncate,
}

pub open spec fn quiet(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph == WPh::Idle
}

pub open spec fn enabled(s: Sys, e: Ev) -> bool {
    match e {
        Ev::Enter { w, b } => (s.w)(w).ph == WPh::Idle,
        Ev::Land { w } => step_ph_spec((s.w)(w).ph, WEv::Land).is_some(),
        Ev::Count { w } => step_ph_spec((s.w)(w).ph, WEv::Count).is_some(),
        Ev::Mark { w } => step_ph_spec((s.w)(w).ph, WEv::Mark).is_some(),
        Ev::Append { w } => (s.w)(w).ph == WPh::Marked && (s.w)(w).owes,
        Ev::Fail { w } => (s.w)(w).ph == WPh::Marked && (s.w)(w).owes,
        Ev::Ack { w } => step_ph_spec((s.w)(w).ph, WEv::Ack).is_some() && !(s.w)(w).owes,
        Ev::Rotate => quiet(s),
        Ev::Evict { b } => (s.phase)(b) == Phase::Syncing,
        Ev::Requeue { b, appended } => quiet(s) && (s.phase)(b) == Phase::Syncing,
        Ev::Snap => true,
        Ev::Truncate => checkpoint_spec(true, 0, 0, !s.since_snap, false, false) == Ckpt::Truncate,
    }
}

pub open spec fn step(s: Sys, e: Ev) -> Sys {
    match e {
        Ev::Enter { w, b } => Sys {
            w: |i: int| if i == w { W { ph: WPh::Promoted, blk: b, ep: s.epoch, owes: false, joined: false, ob: 0 } } else { (s.w)(i) },
            ..s
        },
        Ev::Land { w } => {
            let x = (s.w)(w);
            Sys {
                w: |i: int| if i == w { W { ph: WPh::Written, ..x } } else { (s.w)(i) },
                landed: |b: int| if b == x.blk { true } else { (s.landed)(b) },
                ..s
            }
        },
        Ev::Count { w } => {
            let x = (s.w)(w);
            let joined = (s.phase)(x.blk) != Phase::Dirty;
            Sys {
                w: |i: int| if i == w { W { ph: WPh::Counted, joined: joined, ob: s.next_ob, ..x } } else { (s.w)(i) },
                inflight: if joined { s.inflight.insert(s.next_ob) } else { s.inflight },
                ob_blk: |o: int| if joined && o == s.next_ob { x.blk } else { (s.ob_blk)(o) },
                next_ob: if joined { s.next_ob + 1 } else { s.next_ob },
                ..s
            }
        },
        Ev::Mark { w } => {
            let x = (s.w)(w);
            let fresh = (s.phase)(x.blk) != Phase::Dirty;
            let owes = append_needed_spec(fresh, s.inflight.len() as int);
            Sys {
                w: |i: int| if i == w { W { ph: WPh::Marked, owes: owes, ..x } } else { (s.w)(i) },
                phase: |b: int| if b == x.blk { step_spec((s.phase)(b), Event::Write) } else { (s.phase)(b) },
                ..s
            }
        },
        Ev::Append { w } => {
            let x = (s.w)(w);
            Sys {
                w: |i: int| if i == w { W { owes: false, ..x } } else { (s.w)(i) },
                logged: |b: int| if b == x.blk { true } else { (s.logged)(b) },
                inflight: if x.joined { s.inflight.remove(x.ob) } else { s.inflight },
                since_snap: true,
                ..s
            }
        },
        Ev::Fail { w } => {
            let x = (s.w)(w);
            Sys { w: |i: int| if i == w { W { ph: WPh::Idle, ..x } } else { (s.w)(i) }, ..s }
        },
        Ev::Ack { w } => {
            let x = (s.w)(w);
            Sys {
                w: |i: int| if i == w { W { ph: WPh::Idle, ..x } } else { (s.w)(i) },
                ackd: |b: int| if b == x.blk { true } else { (s.ackd)(b) },
                ..s
            }
        },
        Ev::Rotate => Sys {
            phase: |b: int| step_spec((s.phase)(b), Event::Claim),
            landed: |b: int| false,
            epoch: s.epoch + 1,
            ..s
        },
        Ev::Evict { b } => Sys {
            phase: |c: int| if c == b { step_spec((s.phase)(c), Event::Evict { covered: true }) } else { (s.phase)(c) },
            ackd: |c: int| if c == b { false } else { (s.ackd)(c) },
            logged: |c: int| if c == b { false } else { (s.logged)(c) },
            ..s
        },
        Ev::Requeue { b, appended } => Sys {
            phase: |c: int| if c == b { step_spec((s.phase)(c), Event::Requeue) } else { (s.phase)(c) },
            landed: |c: int| if c == b { true } else { (s.landed)(c) },
            logged: |c: int| if c == b && appended { true } else { (s.logged)(c) },
            since_snap: s.since_snap || appended,
            inflight: if appended { s.inflight } else { s.inflight.insert(s.next_ob) },
            ob_blk: |o: int| if !appended && o == s.next_ob { b } else { (s.ob_blk)(o) },
            next_ob: if appended { s.next_ob } else { s.next_ob + 1 },
            ..s
        },
        Ev::Snap => Sys {
            meta: |b: int| (s.phase)(b) == Phase::Dirty || (s.phase)(b) == Phase::Syncing,
            since_snap: false,
            ..s
        },
        Ev::Truncate => Sys { logged: |b: int| false, ..s },
    }
}

pub open spec fn pending(p: WPh) -> bool {
    p == WPh::Counted || p == WPh::Marked
}

pub open spec fn live_phase(p: Phase) -> bool {
    p == Phase::Dirty || p == Phase::Syncing
}

pub open spec fn k1(s: Sys) -> bool { forall|b: int| #[trigger] (s.phase)(b) == Phase::Dirty ==> (s.landed)(b) }
pub open spec fn k2(s: Sys) -> bool {
    forall|b: int| #[trigger] (s.ackd)(b) ==> ((s.logged)(b) || (s.meta)(b)) && live_phase((s.phase)(b))
}
pub open spec fn k3(s: Sys) -> bool { forall|b: int| #[trigger] (s.logged)(b) ==> live_phase((s.phase)(b)) }
/// Every live block is nameable: in the `.meta`, has a record, or has a standing obligation.
pub open spec fn k4(s: Sys) -> bool {
    forall|b: int| #[trigger] live_phase((s.phase)(b)) ==> ((s.meta)(b) || (s.logged)(b) || exists|o: int|
        #[trigger] s.inflight.contains(o) && (s.ob_blk)(o) == b)
}
pub open spec fn k5(s: Sys) -> bool { forall|b: int| #[trigger] (s.logged)(b) && !(s.meta)(b) ==> s.since_snap }
pub open spec fn k6(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph == WPh::Counted && (s.w)(w).joined ==> s.inflight.contains((s.w)(w).ob)
}
pub open spec fn k6b(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph == WPh::Marked && (s.w)(w).joined && (s.w)(w).owes ==> s.inflight.contains((s.w)(w).ob)
}
pub open spec fn k7(s: Sys) -> bool { forall|o: int| #[trigger] s.inflight.contains(o) ==> o < s.next_ob }
pub open spec fn k8(s: Sys) -> bool {
    forall|w: int| #[trigger] pending((s.w)(w).ph) && (s.w)(w).joined ==> (s.w)(w).ob < s.next_ob && (s.ob_blk)((s.w)(w).ob) == (s.w)(w).blk
}
pub open spec fn k9(s: Sys) -> bool {
    forall|w1: int, w2: int| w1 != w2 && #[trigger] pending((s.w)(w1).ph) && #[trigger] pending((s.w)(w2).ph) && (s.w)(w1).joined
        && (s.w)(w2).joined ==> (s.w)(w1).ob != (s.w)(w2).ob
}
pub open spec fn k10(s: Sys) -> bool { forall|w: int| #[trigger] (s.w)(w).ph != WPh::Idle ==> (s.w)(w).ep == s.epoch }
pub open spec fn k11(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph != WPh::Idle && (s.w)(w).ph != WPh::Promoted ==> (s.landed)((s.w)(w).blk)
}
pub open spec fn k12(s: Sys) -> bool { forall|w: int| #[trigger] (s.w)(w).ph == WPh::Marked ==> (s.phase)((s.w)(w).blk) == Phase::Dirty }
pub open spec fn k13(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph == WPh::Marked && !(s.w)(w).owes ==> ((s.logged)((s.w)(w).blk) || (s.meta)((s.w)(w).blk))
}
pub open spec fn k14(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph == WPh::Counted && !(s.w)(w).joined ==> (s.phase)((s.w)(w).blk) == Phase::Dirty
}

pub open spec fn inv(s: Sys) -> bool {
    k1(s) && k2(s) && k3(s) && k4(s) && k5(s) && k6(s) && k6b(s) && k7(s) && k8(s) && k9(s) && k10(s) && k11(s) && k12(s) && k13(s) && k14(s)
}

pub open spec fn fresh_sys(s: Sys) -> bool {
    &&& forall|w: int| #[trigger] (s.w)(w).ph == WPh::Idle
    &&& forall|b: int| (#[trigger] (s.phase)(b)) == Phase::NotPresent
    &&& forall|b: int| !(#[trigger] (s.landed)(b))
    &&& forall|b: int| !(#[trigger] (s.logged)(b))
    &&& forall|b: int| !(#[trigger] (s.meta)(b))
    &&& forall|b: int| !(#[trigger] (s.ackd)(b))
    &&& s.inflight == Set::<int>::empty()
    &&& !s.since_snap
    &&& s.next_ob == 0
}

pub proof fn lemma_x_a_fresh_system_is_in_the_invariant(s: Sys)
    requires
        fresh_sys(s),
    ensures
        inv(s),
{
    broadcast use vstd::set::group_set_lemmas;
    assert(k1(s)); assert(k2(s)); assert(k3(s)); assert(k4(s)); assert(k5(s)); assert(k6(s)); assert(k6b(s)); assert(k7(s));
    assert(k8(s)); assert(k9(s)); assert(k10(s)); assert(k11(s)); assert(k12(s)); assert(k13(s)); assert(k14(s));
}

#[verifier::rlimit(100)]
proof fn naming(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        k4(step(s, e)),
        k5(step(s, e)),
{
    broadcast use vstd::set::group_set_lemmas;
    let t = step(s, e);
    assert(e is Truncate ==> !s.since_snap) by {
        reveal(checkpoint_spec);
    }
    // k4 and k5, event by event.
    assert forall|b: int| #[trigger] live_phase((t.phase)(b)) implies ((t.meta)(b) || (t.logged)(b) || exists|o: int|
        #[trigger] t.inflight.contains(o) && (t.ob_blk)(o) == b) by {
        match e {
            Ev::Count { w } => {
                let x = (s.w)(w);
                let joined = (s.phase)(x.blk) != Phase::Dirty;
                if joined && b == x.blk {
                    assert(t.inflight.contains(s.next_ob) && (t.ob_blk)(s.next_ob) == b);
                } else if !((s.meta)(b) || (s.logged)(b)) {
                    let o = choose|o: int| #[trigger] s.inflight.contains(o) && (s.ob_blk)(o) == b;
                    assert(o < s.next_ob);
                    assert(t.inflight.contains(o) && (t.ob_blk)(o) == b);
                }
            },
            Ev::Mark { w } => {
                let x = (s.w)(w);
                if b == x.blk {
                    if x.joined {
                        assert(pending((s.w)(w).ph));
                        assert(s.inflight.contains(x.ob) && (s.ob_blk)(x.ob) == b);
                        assert(t.inflight.contains(x.ob) && (t.ob_blk)(x.ob) == b);
                    } else {
                        assert(live_phase((s.phase)(b)));
                    }
                } else {
                    assert(live_phase((s.phase)(b)));
                }
            },
            Ev::Append { w } => {
                let x = (s.w)(w);
                if b != x.blk && !((s.meta)(b) || (s.logged)(b)) {
                    assert(live_phase((s.phase)(b)));
                    let o = choose|o: int| #[trigger] s.inflight.contains(o) && (s.ob_blk)(o) == b;
                    if x.joined {
                        assert(pending((s.w)(w).ph));
                        assert((s.ob_blk)(x.ob) == x.blk);
                        assert(o != x.ob);
                    }
                    assert(t.inflight.contains(o) && (t.ob_blk)(o) == b);
                }
            },
            Ev::Requeue { b: c, appended } => {
                assert(live_phase((s.phase)(b)));
                if b == c && !appended {
                    assert(t.inflight.contains(s.next_ob) && (t.ob_blk)(s.next_ob) == b);
                } else if b != c && !((s.meta)(b) || (s.logged)(b)) {
                    let o = choose|o: int| #[trigger] s.inflight.contains(o) && (s.ob_blk)(o) == b;
                    assert(o < s.next_ob);
                    assert(t.inflight.contains(o) && (t.ob_blk)(o) == b);
                } else if b == c {
                } else if !(t.meta)(b) && !(t.logged)(b) {
                    assert(false);
                }
            },
            Ev::Truncate => {
                reveal(checkpoint_spec);
                assert(!s.since_snap);
                assert(live_phase((s.phase)(b)));
                if (s.logged)(b) {
                    assert((s.meta)(b));
                }
            },
            _ => {
                assert(live_phase((s.phase)(b)));
            },
        }
    }
    assert forall|b: int| #[trigger] (t.logged)(b) && !(t.meta)(b) implies t.since_snap by {
        match e {
            Ev::Snap => {
                assert(live_phase((s.phase)(b)));
            },
            _ => {},
        }
    }
    assert(k4(t)); assert(k5(t));
}

#[verifier::rlimit(100)]
pub proof fn lemma_x_a_step_keeps_the_invariant(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        inv(step(s, e)),
{
    broadcast use vstd::set::group_set_lemmas;
    let t = step(s, e);
    assert(e is Truncate ==> !s.since_snap) by {
        reveal(checkpoint_spec);
    }
    match e {
        Ev::Mark { w } => {
            let x = (s.w)(w);
            let fresh = (s.phase)(x.blk) != Phase::Dirty;
            if x.joined {
                assert(s.inflight.contains(x.ob));
                assert(s.inflight.len() != 0);
            } else {
                assert(!fresh);
                assert(live_phase((s.phase)(x.blk)));
                if s.inflight.len() == 0 {
                    assert(!(exists|o: int| #[trigger] s.inflight.contains(o) && (s.ob_blk)(o) == x.blk)) by {
                        if exists|o: int| #[trigger] s.inflight.contains(o) && (s.ob_blk)(o) == x.blk {
                            let o = choose|o: int| #[trigger] s.inflight.contains(o) && (s.ob_blk)(o) == x.blk;
                            assert(s.inflight.len() != 0);
                        }
                    }
                }
            }
        },
        Ev::Count { w } => {
            let x = (s.w)(w);
            let joined = (s.phase)(x.blk) != Phase::Dirty;
            if joined {
                assert(!s.inflight.contains(s.next_ob));
            }
        },
        Ev::Append { w } => {
            let x = (s.w)(w);
            if x.joined {
                assert(s.inflight.contains(x.ob));
            }
        },
        _ => {},
    }
    naming(s, e);
    match e {
        Ev::Land { w } | Ev::Count { w } | Ev::Mark { w } | Ev::Append { w } | Ev::Fail { w } | Ev::Ack { w } | Ev::Enter { w, .. } => {
            assert forall|v: int| #[trigger] (t.w)(v).ph != WPh::Idle && (t.w)(v).ph != WPh::Promoted implies (t.landed)((t.w)(v).blk) by {
                if v != w {
                    assert((s.w)(v) == (t.w)(v));
                } else {
                    assert((s.w)(w).ph == WPh::Written || (s.w)(w).ph == WPh::Counted || (s.w)(w).ph == WPh::Marked
                        || (s.w)(w).ph == WPh::Promoted || (s.w)(w).ph == WPh::Idle);
                }
            }
        },
        Ev::Truncate => {
            reveal(checkpoint_spec);
            assert(!s.since_snap);
            assert forall|v: int| #[trigger] (t.w)(v).ph == WPh::Marked && !(t.w)(v).owes implies ((t.logged)((t.w)(v).blk) || (t.meta)((t.w)(v).blk)) by {
                assert((s.logged)((s.w)(v).blk) || (s.meta)((s.w)(v).blk));
                if (s.logged)((s.w)(v).blk) {
                    assert((s.meta)((s.w)(v).blk));
                }
            }
        },
        Ev::Evict { b } => {
            assert forall|v: int| #[trigger] (t.w)(v).ph == WPh::Marked && !(t.w)(v).owes implies ((t.logged)((t.w)(v).blk) || (t.meta)((t.w)(v).blk)) by {
                assert((s.phase)((s.w)(v).blk) == Phase::Dirty);
                assert((s.w)(v).blk != b);
            }
        },
        Ev::Rotate => {
            assert forall|v: int| #[trigger] (t.w)(v).ph != WPh::Idle && (t.w)(v).ph != WPh::Promoted implies (t.landed)((t.w)(v).blk) by {
                assert((s.w)(v).ph == WPh::Idle);
            }
        },
        _ => {},
    }
    if let Ev::Count { w } = e {
        assert forall|v: int| #[trigger] pending((t.w)(v).ph) && (t.w)(v).joined implies (t.w)(v).ob < t.next_ob
            && (t.ob_blk)((t.w)(v).ob) == (t.w)(v).blk by {
            if v != w {
                assert(pending((s.w)(v).ph));
                assert((s.w)(v).ob < s.next_ob);
            } else {
                let x = (s.w)(w);
                let joined = (s.phase)(x.blk) != Phase::Dirty;
                assert((t.w)(w).joined == joined);
                if joined {
                    assert((t.w)(w).ob == s.next_ob);
                    assert(t.next_ob == s.next_ob + 1);
                    assert((t.ob_blk)(s.next_ob) == x.blk);
                }
            }
        }
        assert forall|w1: int, w2: int| w1 != w2 && #[trigger] pending((t.w)(w1).ph) && #[trigger] pending((t.w)(w2).ph)
            && (t.w)(w1).joined && (t.w)(w2).joined implies (t.w)(w1).ob != (t.w)(w2).ob by {
            if w1 != w && w2 != w {
                assert(pending((s.w)(w1).ph) && pending((s.w)(w2).ph));
            } else if w1 == w {
                assert(pending((s.w)(w2).ph));
                assert((s.w)(w2).ob < s.next_ob);
                assert((t.w)(w1).ob == s.next_ob);
            } else {
                assert(pending((s.w)(w1).ph));
                assert((s.w)(w1).ob < s.next_ob);
                assert((t.w)(w2).ob == s.next_ob);
            }
        }
    }
    match e {
        Ev::Mark { w } | Ev::Append { w } => {
            assert(pending((s.w)(w).ph));
            assert forall|v: int| #[trigger] pending((t.w)(v).ph) && (t.w)(v).joined implies (t.w)(v).ob < t.next_ob
                && (t.ob_blk)((t.w)(v).ob) == (t.w)(v).blk by {
                assert(pending((s.w)(v).ph));
            }
        },
        _ => {},
    }
    if let Ev::Append { w } = e {
        let x = (s.w)(w);
        assert forall|v: int| #[trigger] (t.w)(v).ph == WPh::Counted && (t.w)(v).joined implies t.inflight.contains((t.w)(v).ob) by {
            if v != w && x.joined {
                assert(pending((s.w)(v).ph));
                assert(pending((s.w)(w).ph));
                assert((s.w)(v).joined && (s.w)(w).joined);
                assert((s.w)(v).ob != x.ob);
            }
        }
        assert forall|v: int| #[trigger] (t.w)(v).ph == WPh::Marked && (t.w)(v).joined && (t.w)(v).owes implies t.inflight.contains((t.w)(v).ob) by {
            if v != w && x.joined {
                assert(pending((s.w)(v).ph));
                assert(pending((s.w)(w).ph));
                assert((s.w)(v).joined && (s.w)(w).joined);
                assert((s.w)(v).ob != x.ob);
            }
        }
    }
    naming(s, e);
    assert(k1(t)); assert(k2(t)); assert(k3(t)); assert(k6(t)); assert(k6b(t)); assert(k7(t));
    assert(k8(t)); assert(k9(t)); assert(k10(t)); assert(k11(t)); assert(k12(t)); assert(k13(t)); assert(k14(t));
}

/// The model's counter is `obligation_after`'s: a writer's enter, a successful append's settle and a failed append's settle.
pub proof fn lemma_x_the_counter_follows_obligation_after(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
        // The counter is a machine word (the exec step saturates; the number of writers is far below it).
        s.inflight.len() < usize::MAX as int,
    ensures
        match e {
            Ev::Count { w } => (step(s, e).w)(w).joined ==> step(s, e).inflight.len() == obligation_after_spec(s.inflight.len() as int, ObEv::Enter),
            Ev::Append { w } => (s.w)(w).joined ==> step(s, e).inflight.len() == obligation_after_spec(s.inflight.len() as int, ObEv::Settle { ok: true }),
            Ev::Fail { w } => step(s, e).inflight.len() == obligation_after_spec(s.inflight.len() as int, ObEv::Settle { ok: false }),
            _ => true,
        },
{
    broadcast use vstd::set::group_set_lemmas;
    match e {
        Ev::Count { w } => {
            let x = (s.w)(w);
            if (s.phase)(x.blk) != Phase::Dirty {
                assert(!s.inflight.contains(s.next_ob)) by {
                    assert(k7(s));
                }
            }
        },
        Ev::Append { w } => {
            let x = (s.w)(w);
            if x.joined {
                assert(s.inflight.contains(x.ob)) by {
                    assert(k6b(s));
                }
                assert(s.inflight.len() > 0);
            }
        },
        _ => {},
    }
}

pub open spec fn valid_trace(s: Sys, t: Seq<Ev>) -> bool
    decreases t.len(),
{
    if t.len() == 0 {
        true
    } else {
        enabled(s, t[0]) && valid_trace(step(s, t[0]), t.drop_first())
    }
}

pub open spec fn run(s: Sys, t: Seq<Ev>) -> Sys
    decreases t.len(),
{
    if t.len() == 0 {
        s
    } else {
        run(step(s, t[0]), t.drop_first())
    }
}

pub proof fn lemma_x_every_trace_keeps_the_invariant(s: Sys, t: Seq<Ev>)
    requires
        inv(s),
        valid_trace(s, t),
    ensures
        inv(run(s, t)),
    decreases t.len(),
{
    if t.len() > 0 {
        lemma_x_a_step_keeps_the_invariant(s, t[0]);
        lemma_x_every_trace_keeps_the_invariant(step(s, t[0]), t.drop_first());
    }
}

pub proof fn thm_x_a_dirty_block_has_its_data_written(s: Sys, t: Seq<Ev>, b: int)
    requires
        fresh_sys(s),
        valid_trace(s, t),
    ensures
        (run(s, t).phase)(b) == Phase::Dirty ==> (run(s, t).landed)(b),
{
    lemma_x_a_fresh_system_is_in_the_invariant(s);
    lemma_x_every_trace_keeps_the_invariant(s, t);
}

/// Includes the give-back (`Ev::Requeue`, SYNCING to DIRTY, its append landed or failed) and the rotation's claim.
pub proof fn thm_x_every_dirty_or_syncing_block_is_nameable(s: Sys, t: Seq<Ev>, b: int)
    requires
        fresh_sys(s),
        valid_trace(s, t),
    ensures
        live_phase((run(s, t).phase)(b)) ==> ((run(s, t).meta)(b) || (run(s, t).logged)(b) || exists|o: int|
            #[trigger] run(s, t).inflight.contains(o) && (run(s, t).ob_blk)(o) == b),
{
    lemma_x_a_fresh_system_is_in_the_invariant(s);
    lemma_x_every_trace_keeps_the_invariant(s, t);
}

pub proof fn thm_x_an_acknowledged_write_is_nameable_and_every_later_write_covers_a_standing_obligation(s: Sys, t: Seq<Ev>, b: int, w: int)
    requires
        fresh_sys(s),
        valid_trace(s, t),
    ensures
        (run(s, t).ackd)(b) ==> ((run(s, t).logged)(b) || (run(s, t).meta)(b)),
        // While any obligation stands, a write's mark appends whether or not it made its block DIRTY.
        (exists|o: int| #[trigger] run(s, t).inflight.contains(o)) ==> forall|fresh: bool|
            append_needed_spec(fresh, run(s, t).inflight.len() as int),
{
    broadcast use vstd::set::group_set_lemmas;
    lemma_x_a_fresh_system_is_in_the_invariant(s);
    lemma_x_every_trace_keeps_the_invariant(s, t);
    if exists|o: int| #[trigger] run(s, t).inflight.contains(o) {
        assert(run(s, t).inflight.len() != 0);
    }
}

pub proof fn thm_x_a_rotation_never_splits_a_write(s: Sys, t: Seq<Ev>, w: int)
    requires
        fresh_sys(s),
        valid_trace(s, t),
    ensures
        (run(s, t).w)(w).ph != WPh::Idle ==> (run(s, t).w)(w).ep == run(s, t).epoch,
{
    lemma_x_a_fresh_system_is_in_the_invariant(s);
    lemma_x_every_trace_keeps_the_invariant(s, t);
}

// ---- liveness ----

/// The refusals are the wait of a rotation (it needs every writer idle), the order (an event out of turn), and an append that fails. Under
/// FA-writer-progress (a writer that holds the gate takes its next step: the data write, the mark, the append and the acknowledgement each return,
/// with success or failure), a live writer always has an enabled step, and when none is live the rotation is enabled. A failed append ends the
/// write with an error and leaves its obligation standing, which only makes later writes append.
pub proof fn lemma_x_a_live_writer_has_an_enabled_step_and_a_quiet_system_rotates(s: Sys, w: int)
    requires
        inv(s),
    ensures
        (s.w)(w).ph == WPh::Promoted ==> enabled(s, Ev::Land { w }),
        (s.w)(w).ph == WPh::Written ==> enabled(s, Ev::Count { w }),
        (s.w)(w).ph == WPh::Counted ==> enabled(s, Ev::Mark { w }),
        ((s.w)(w).ph == WPh::Marked && (s.w)(w).owes) ==> (enabled(s, Ev::Append { w }) && enabled(s, Ev::Fail { w })),
        ((s.w)(w).ph == WPh::Marked && !(s.w)(w).owes) ==> enabled(s, Ev::Ack { w }),
        quiet(s) ==> enabled(s, Ev::Rotate),
{
}

} // verus!
