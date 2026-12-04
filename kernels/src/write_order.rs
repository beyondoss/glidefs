//! The order of one guest write inside one active file, as pure functions proven with Verus, called by `glidefs`'s `write_cache`
//! (`write.rs`, `order.rs`): Promote, then the data lands (`pwrite`, or the kernel's `WRITE_FIXED`), then the block is marked DIRTY and its WAL
//! record is appended, then the write is acknowledged. The mark precedes the append on purpose (`write.rs::wal_append_and_mark_dirty`: a
//! checkpoint's snapshot must be a superset of every record it covers).
//!
//! * [`write_step`]: the phase after an event; an event out of order is refused. `write_cache::order` makes the same order a compile-time
//!   fact (each phase's token is consumed by the next).
//! * [`append_needed`]: whether a write appends its own WAL record. A write that finds its block already DIRTY may skip the append only when no
//!   writer is between its mark and its append (`in_flight == 0`): otherwise the block's record may not exist yet, and a FLUSH acknowledged after
//!   this write would cover a block recovery cannot name.
//! * The model ([`Sys`], [`step`]): any number of writers (each on one block) and rotations of the active file. A rotation is enabled only when
//!   no writer is between gate entry and acknowledgement (the rotation takes the data-file write lock; a writer holds the read lock from promote
//!   to commit). [`inv`] is its inductive invariant.
//!
//! Theorems (no bound on writers, blocks or events):
//! * [`thm_x_a_dirty_block_has_its_data_written`]: in every reachable state, a block marked DIRTY has had its data written in the active file.
//! * [`thm_x_an_acknowledged_write_has_its_record_appended`]: in every reachable state, a block with an acknowledged write has its WAL record
//!   appended.
//! * [`thm_x_a_rotation_never_splits_a_write`]: every writer between gate entry and acknowledgement works on the file that is active now.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_x1_today` (a write that finds its block DIRTY never appends),
//! `mut_x2_commit_before_data` (a mark is admitted before the data landed), `mut_x3_rotation_with_writers` (a rotation is admitted with a writer
//! between gate entry and acknowledgement).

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
    /// The block is DIRTY (the write took its sequence number if it made it so).
    Marked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WEv {
    Enter,
    Land,
    Mark,
    /// The append (or the decision to skip it) is done and the write is acknowledged.
    Ack,
}

pub open spec fn step_ph_spec(p: WPh, e: WEv) -> Option<WPh> {
    match (p, e) {
        (WPh::Idle, WEv::Enter) => Some(WPh::Promoted),
        (WPh::Promoted, WEv::Land) => Some(WPh::Written),
        (WPh::Written, WEv::Mark) => Some(WPh::Marked),
        (WPh::Marked, WEv::Ack) => Some(WPh::Idle),
        _ => None,
    }
}

/// The phase after `e`, or none when `e` is out of order.
#[cfg(not(feature = "mut_x2_commit_before_data"))]
pub fn write_step(p: WPh, e: WEv) -> (r: Option<WPh>)
    ensures
        r == step_ph_spec(p, e),
        // Data lands only after promote; the mark only after the data landed.
        (e == WEv::Land && r.is_some()) ==> p == WPh::Promoted,
        (e == WEv::Mark && r.is_some()) ==> p == WPh::Written,
{
    match (p, e) {
        (WPh::Idle, WEv::Enter) => Some(WPh::Promoted),
        (WPh::Promoted, WEv::Land) => Some(WPh::Written),
        (WPh::Written, WEv::Mark) => Some(WPh::Marked),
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
        (e == WEv::Mark && r.is_some()) ==> p == WPh::Written,
{
    match (p, e) {
        (WPh::Idle, WEv::Enter) => Some(WPh::Promoted),
        (WPh::Promoted, WEv::Land) => Some(WPh::Written),
        (WPh::Promoted, WEv::Mark) => Some(WPh::Marked),
        (WPh::Written, WEv::Mark) => Some(WPh::Marked),
        (WPh::Marked, WEv::Ack) => Some(WPh::Idle),
        _ => None,
    }
}

pub open spec fn append_needed_spec(fresh: bool, in_flight: int) -> bool {
    fresh || in_flight > 0
}

/// `fresh`: this write made its block DIRTY (the state map's transition was not "already dirty"). `in_flight`: writers that made a block DIRTY
/// and have not finished their append (a counter read after the state-map observation).
#[cfg(not(feature = "mut_x1_today"))]
pub fn append_needed(fresh: bool, in_flight: usize) -> (r: bool)
    ensures
        r == append_needed_spec(fresh, in_flight as int),
        fresh ==> r,
        // The skip is only for a block whose record no writer still owes.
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

// ---- the model ----

#[derive(Clone, Copy)]
pub struct W {
    pub ph: WPh,
    pub blk: int,
    /// The file epoch at gate entry.
    pub ep: int,
    /// This write made its block DIRTY.
    pub fresh: bool,
    /// This write appends its own record.
    pub owes: bool,
}

pub struct Sys {
    pub w: spec_fn(int) -> W,
    /// The state map says DIRTY.
    pub dirty: spec_fn(int) -> bool,
    /// The block's latest dirtying data is in the active file.
    pub landed: spec_fn(int) -> bool,
    /// A WAL record naming the block is appended.
    pub logged: spec_fn(int) -> bool,
    /// The block has an acknowledged write in this file.
    pub ackd: spec_fn(int) -> bool,
    /// Writers that made a block DIRTY and have not appended: the production counter.
    pub inflight: Set<int>,
    pub epoch: int,
}

pub enum Ev {
    Enter { w: int, b: int },
    Land { w: int },
    Mark { w: int },
    Append { w: int },
    Ack { w: int },
    /// The active file is rotated: every block is the flush's now (covered by `flushing_file`, `durability`).
    Rotate,
}

pub open spec fn quiet(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph == WPh::Idle
}

pub open spec fn enabled(s: Sys, e: Ev) -> bool {
    match e {
        Ev::Enter { w, b } => (s.w)(w).ph == WPh::Idle,
        Ev::Land { w } => step_ph_spec((s.w)(w).ph, WEv::Land).is_some(),
        Ev::Mark { w } => step_ph_spec((s.w)(w).ph, WEv::Mark).is_some(),
        Ev::Append { w } => (s.w)(w).ph == WPh::Marked && (s.w)(w).owes,
        Ev::Ack { w } => step_ph_spec((s.w)(w).ph, WEv::Ack).is_some() && !(s.w)(w).owes,
        Ev::Rotate => quiet(s) || cfg!(feature = "mut_x3_rotation_with_writers"),
    }
}

pub open spec fn step(s: Sys, e: Ev) -> Sys {
    match e {
        Ev::Enter { w, b } => Sys {
            w: |i: int| if i == w { W { ph: WPh::Promoted, blk: b, ep: s.epoch, fresh: false, owes: false } } else { (s.w)(i) },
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
        Ev::Mark { w } => {
            let x = (s.w)(w);
            let fresh = !(s.dirty)(x.blk);
            let owes = append_needed_spec(fresh, s.inflight.len() as int);
            Sys {
                w: |i: int| if i == w { W { ph: WPh::Marked, fresh: fresh, owes: owes, ..x } } else { (s.w)(i) },
                dirty: |b: int| if b == x.blk { true } else { (s.dirty)(b) },
                inflight: if fresh { s.inflight.insert(w) } else { s.inflight },
                ..s
            }
        },
        Ev::Append { w } => {
            let x = (s.w)(w);
            Sys {
                w: |i: int| if i == w { W { owes: false, ..x } } else { (s.w)(i) },
                logged: |b: int| if b == x.blk { true } else { (s.logged)(b) },
                inflight: s.inflight.remove(w),
                ..s
            }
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
            dirty: |b: int| false,
            landed: |b: int| false,
            logged: |b: int| false,
            ackd: |b: int| false,
            epoch: s.epoch + 1,
            ..s
        },
    }
}

pub open spec fn c1(s: Sys) -> bool { forall|b: int| #[trigger] (s.dirty)(b) ==> (s.landed)(b) }
pub open spec fn c2(s: Sys) -> bool { forall|b: int| #[trigger] (s.ackd)(b) ==> (s.logged)(b) && (s.landed)(b) }
pub open spec fn c3(s: Sys) -> bool { forall|b: int| #[trigger] (s.logged)(b) ==> (s.dirty)(b) }
/// A DIRTY block with no record has a writer that owes it.
pub open spec fn c4(s: Sys) -> bool {
    forall|b: int| #[trigger] (s.dirty)(b) && !(s.logged)(b) ==> exists|w: int| #[trigger] s.inflight.contains(w) && (s.w)(w).blk == b
}
pub open spec fn c5(s: Sys) -> bool {
    forall|w: int| #[trigger] s.inflight.contains(w) <==> ((s.w)(w).ph == WPh::Marked && (s.w)(w).fresh && (s.w)(w).owes)
}
pub open spec fn c6(s: Sys) -> bool { forall|w: int| #[trigger] (s.w)(w).ph != WPh::Idle ==> (s.w)(w).ep == s.epoch }
pub open spec fn c7(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph == WPh::Written || (s.w)(w).ph == WPh::Marked ==> (s.landed)((s.w)(w).blk)
}
pub open spec fn c8(s: Sys) -> bool { forall|w: int| #[trigger] (s.w)(w).ph == WPh::Marked ==> (s.dirty)((s.w)(w).blk) }
pub open spec fn c9(s: Sys) -> bool {
    forall|w: int| #[trigger] (s.w)(w).ph == WPh::Marked && !(s.w)(w).owes ==> (s.logged)((s.w)(w).blk)
}

pub open spec fn inv(s: Sys) -> bool {
    c1(s) && c2(s) && c3(s) && c4(s) && c5(s) && c6(s) && c7(s) && c8(s) && c9(s)
}

pub open spec fn fresh_sys(s: Sys) -> bool {
    &&& forall|w: int| #[trigger] (s.w)(w).ph == WPh::Idle
    &&& forall|b: int| !(#[trigger] (s.dirty)(b))
    &&& forall|b: int| !(#[trigger] (s.landed)(b))
    &&& forall|b: int| !(#[trigger] (s.logged)(b))
    &&& forall|b: int| !(#[trigger] (s.ackd)(b))
    &&& s.inflight == Set::<int>::empty()
}

pub proof fn lemma_x_a_fresh_system_is_in_the_invariant(s: Sys)
    requires
        fresh_sys(s),
    ensures
        inv(s),
{
    broadcast use vstd::set::group_set_lemmas;
    assert(c1(s)); assert(c2(s)); assert(c3(s)); assert(c4(s)); assert(c5(s)); assert(c6(s)); assert(c7(s)); assert(c8(s)); assert(c9(s));
}

pub proof fn lemma_x_a_step_keeps_the_invariant(s: Sys, e: Ev)
    requires
        inv(s),
        enabled(s, e),
    ensures
        inv(step(s, e)),
{
    broadcast use vstd::set::group_set_lemmas;
    let t = step(s, e);
    match e {
        Ev::Mark { w } => {
            let x = (s.w)(w);
            let fresh = !(s.dirty)(x.blk);
            assert(!s.inflight.contains(w));
            assert(!append_needed_spec(fresh, s.inflight.len() as int) ==> (s.logged)(x.blk)) by {
                if !fresh && s.inflight.len() == 0 && !(s.logged)(x.blk) {
                    // No writer owes a record, so the DIRTY block has its record: the skipped append is safe.
                    let v = choose|v: int| #[trigger] s.inflight.contains(v) && (s.w)(v).blk == x.blk;
                    assert(s.inflight.contains(v));
                    assert(s.inflight.len() != 0);
                }
            }
            assert forall|b: int| #[trigger] (t.dirty)(b) && !(t.logged)(b) implies exists|v: int|
                #[trigger] t.inflight.contains(v) && (t.w)(v).blk == b by {
                if b == x.blk && fresh {
                    assert(t.inflight.contains(w) && (t.w)(w).blk == b);
                } else {
                    let v = choose|v: int| #[trigger] s.inflight.contains(v) && (s.w)(v).blk == b;
                    assert(v != w);
                    assert(t.inflight.contains(v) && (t.w)(v).blk == b);
                }
            }
        },
        Ev::Append { w } => {
            let x = (s.w)(w);
            assert(s.inflight.contains(w) == (x.fresh));
            assert forall|b: int| #[trigger] (t.dirty)(b) && !(t.logged)(b) implies exists|v: int|
                #[trigger] t.inflight.contains(v) && (t.w)(v).blk == b by {
                let v = choose|v: int| #[trigger] s.inflight.contains(v) && (s.w)(v).blk == b;
                assert(b != x.blk);
                assert(v != w);
                assert(t.inflight.contains(v) && (t.w)(v).blk == b);
            }
        },
        Ev::Enter { w, .. } | Ev::Land { w } | Ev::Ack { w } => {
            assert(!s.inflight.contains(w));
            assert forall|b: int| #[trigger] (t.dirty)(b) && !(t.logged)(b) implies exists|v: int|
                #[trigger] t.inflight.contains(v) && (t.w)(v).blk == b by {
                let v = choose|v: int| #[trigger] s.inflight.contains(v) && (s.w)(v).blk == b;
                assert(v != w);
                assert(t.inflight.contains(v) && (t.w)(v).blk == b);
            }
        },
        _ => {},
    }
    assert(c1(t)); assert(c2(t)); assert(c3(t)); assert(c4(t)); assert(c5(t)); assert(c6(t)); assert(c7(t)); assert(c8(t)); assert(c9(t));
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
        (run(s, t).dirty)(b) ==> (run(s, t).landed)(b),
{
    lemma_x_a_fresh_system_is_in_the_invariant(s);
    lemma_x_every_trace_keeps_the_invariant(s, t);
}

pub proof fn thm_x_an_acknowledged_write_has_its_record_appended(s: Sys, t: Seq<Ev>, b: int)
    requires
        fresh_sys(s),
        valid_trace(s, t),
    ensures
        (run(s, t).ackd)(b) ==> (run(s, t).logged)(b),
{
    lemma_x_a_fresh_system_is_in_the_invariant(s);
    lemma_x_every_trace_keeps_the_invariant(s, t);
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

/// Steps a write still has to take.
pub open spec fn remaining(p: WPh) -> int {
    match p {
        WPh::Idle => 0,
        WPh::Promoted => 3,
        WPh::Written => 2,
        WPh::Marked => 1,
    }
}

/// The refusals are the wait of a rotation (it needs every writer idle) and the order (an event out of turn). Under FA-writer-progress (a writer
/// that holds the gate takes its next step: a pwrite, a mark, an append and an acknowledgement each return), a live writer always has an
/// enabled step that lowers its remaining count, and when none is live the rotation is enabled.
pub proof fn lemma_x_a_live_writer_has_an_enabled_step_and_a_quiet_system_rotates(s: Sys, w: int)
    requires
        inv(s),
    ensures
        (s.w)(w).ph != WPh::Idle ==> ((s.w)(w).ph == WPh::Marked && (s.w)(w).owes ==> enabled(s, Ev::Append { w })),
        (s.w)(w).ph != WPh::Idle ==> ((s.w)(w).ph == WPh::Marked && !(s.w)(w).owes ==> enabled(s, Ev::Ack { w })),
        (s.w)(w).ph == WPh::Promoted ==> enabled(s, Ev::Land { w }),
        (s.w)(w).ph == WPh::Written ==> enabled(s, Ev::Mark { w }),
        quiet(s) ==> enabled(s, Ev::Rotate),
{
}

} // verus!
