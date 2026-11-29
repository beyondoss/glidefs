//! The dirty and syncing block counters a recovered write cache starts with, as a pure function of the blocks' final phases, proven with
//! Verus and called verbatim by `WriteCache::open` (`write_cache/init.rs`). `P.volume.glidefs-block-counters-equal-the-block-phases`: an
//! export's counters are zero exactly when no block is DIRTY or SYNCING, and (stronger, so the counters can be maintained by deltas from
//! there) each equals the number of blocks in its phase.
//!
//! * [`recount`]: after recovery has settled every block (metadata loaded, WAL replayed, SYNCING resolved, CLEAN demoted), the counters are
//!   the number of DIRTY and of SYNCING blocks in the final state map. They are never carried through the recovery steps as deltas: a delta
//!   that is applied to a block the load never counted (a CLEAN block demoted, a WAL entry over a SYNCING block) leaves the counter
//!   below or above the phases, and a counter at 0 over DIRTY blocks makes the flush scheduler skip them and a detach report drained.
//!
//! * [`move_delta`]: after the open, every move of one block between phases (a write, a claim, an eviction, a requeue, a promotion, a WAL tail
//!   replay) moves the two counters by exactly the change of that block's phase, and [`lemma_a_block_move_keeps_the_counters_equal`]: from
//!   counters equal to the numbers of DIRTY and SYNCING blocks, the counters after the move equal the numbers after it, for any block count.
//!   `CacheInner::count_move` (`write_cache/inner.rs`) applies it after each CAS that succeeded.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_count_by_deltas` must go red, and glidefs's
//! `a_restart_counts_the_dirty_blocks_the_metadata_holds` fail): the counters are the load's count (DIRTY and SYNCING blocks), one
//! subtracted for every CLEAN block.

use vstd::prelude::*;

verus! {

/// `SparseBlockState::NOT_PRESENT` (`block_map.rs`; a glidefs test pins the four values).
pub const NOT_PRESENT: u8 = 0;
/// `SparseBlockState::CLEAN`.
pub const CLEAN: u8 = 1;
/// `SparseBlockState::DIRTY`.
pub const DIRTY: u8 = 2;
/// `SparseBlockState::SYNCING`.
pub const SYNCING: u8 = 3;

/// The number of blocks in `phase`.
pub open spec fn count_of(s: Seq<u8>, phase: u8) -> nat
    decreases s.len(),
{
    if s.len() == 0 {
        0
    } else {
        count_of(s.drop_last(), phase) + (if s.last() == phase { 1nat } else { 0nat })
    }
}

pub struct Counts {
    pub dirty: u64,
    pub syncing: u64,
}

/// A counter is zero exactly when no block is in the phase.
proof fn lemma_count_zero(s: Seq<u8>, phase: u8)
    ensures
        count_of(s, phase) == 0 <==> forall|i: int| 0 <= i < s.len() ==> #[trigger] s[i] != phase,
    decreases s.len(),
{
    if s.len() > 0 {
        lemma_count_zero(s.drop_last(), phase);
        let d = s.drop_last();
        assert(forall|i: int| 0 <= i < d.len() ==> #[trigger] d[i] == s[i]);
        assert(s[s.len() - 1] == s.last());
        if count_of(s, phase) == 0 {
            assert forall|i: int| 0 <= i < s.len() implies #[trigger] s[i] != phase by {
                if i < s.len() - 1 {
                    assert(d[i] == s[i]);
                }
            }
        }
        if forall|i: int| 0 <= i < s.len() ==> #[trigger] s[i] != phase {
            assert forall|i: int| 0 <= i < d.len() implies #[trigger] d[i] != phase by {
                assert(d[i] == s[i]);
            }
        }
    }
}

proof fn lemma_count_bound(s: Seq<u8>, phase: u8)
    ensures
        count_of(s, phase) <= s.len(),
    decreases s.len(),
{
    if s.len() > 0 {
        lemma_count_bound(s.drop_last(), phase);
    }
}

#[cfg(not(feature = "mut_count_by_deltas"))]
pub fn recount(states: &[u8]) -> (r: Counts)
    ensures
        r.dirty == count_of(states@, DIRTY),
        r.syncing == count_of(states@, SYNCING),
        r.dirty == 0 <==> forall|i: int| 0 <= i < states@.len() ==> #[trigger] states@[i] != DIRTY,
        r.syncing == 0 <==> forall|i: int| 0 <= i < states@.len() ==> #[trigger] states@[i] != SYNCING,
{
    let mut dirty: usize = 0;
    let mut syncing: usize = 0;
    let mut i: usize = 0;
    while i < states.len()
        invariant
            0 <= i <= states.len(),
            dirty as nat == count_of(states@.subrange(0, i as int), DIRTY),
            syncing as nat == count_of(states@.subrange(0, i as int), SYNCING),
            dirty <= i,
            syncing <= i,
        decreases states.len() - i,
    {
        let s = states[i];
        proof {
            let p = states@.subrange(0, i as int + 1);
            assert(p.drop_last() =~= states@.subrange(0, i as int));
            assert(p.last() == states@[i as int]);
        }
        if s == DIRTY {
            dirty += 1;
        }
        if s == SYNCING {
            syncing += 1;
        }
        i += 1;
    }
    proof {
        assert(states@.subrange(0, states@.len() as int) =~= states@);
        lemma_count_zero(states@, DIRTY);
        lemma_count_zero(states@, SYNCING);
    }
    Counts { dirty: dirty as u64, syncing: syncing as u64 }
}

/// Mutation: the load's count (DIRTY and SYNCING blocks, as `load_metadata` counted) with one taken off for each CLEAN block that recovery
/// demotes, and the SYNCING counter left at 0 (as `open` initialised it).
#[cfg(feature = "mut_count_by_deltas")]
pub fn recount(states: &[u8]) -> (r: Counts)
    ensures
        r.dirty == count_of(states@, DIRTY),
        r.syncing == count_of(states@, SYNCING),
        r.dirty == 0 <==> forall|i: int| 0 <= i < states@.len() ==> #[trigger] states@[i] != DIRTY,
        r.syncing == 0 <==> forall|i: int| 0 <= i < states@.len() ==> #[trigger] states@[i] != SYNCING,
{
    let mut dirty: usize = 0;
    let mut i: usize = 0;
    while i < states.len()
        invariant
            0 <= i <= states.len(),
            dirty <= i,
        decreases states.len() - i,
    {
        let s = states[i];
        if s == DIRTY || s == SYNCING {
            dirty += 1;
        }
        if s == CLEAN && dirty > 0 {
            dirty -= 1;
        }
        i += 1;
    }
    Counts { dirty: dirty as u64, syncing: 0 }
}

/// How far a counter moves: down one, up one, or not at all.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Step {
    Down,
    Same,
    Up,
}

/// The two counters' moves for one block that went from phase `from` to phase `to`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Delta {
    pub dirty: Step,
    pub syncing: Step,
}

pub open spec fn step_spec(from_in: bool, to_in: bool) -> int {
    (if to_in { 1int } else { 0int }) - (if from_in { 1int } else { 0int })
}

pub open spec fn step_value(s: Step) -> int {
    match s {
        Step::Down => -1int,
        Step::Same => 0int,
        Step::Up => 1int,
    }
}

/// A counter's move for one block going from phase `from` to `to`: up when the block enters the counted phase, down when it leaves it.
pub fn counter_step(from: u8, to: u8, counted: u8) -> (r: Step)
    ensures
        step_value(r) == step_spec(from == counted, to == counted),
{
    if to == counted && from != counted {
        Step::Up
    } else if from == counted && to != counted {
        Step::Down
    } else {
        Step::Same
    }
}

/// The counters' moves for one block that went from `from` to `to`: the dirty counter by the change in "is DIRTY", the syncing counter by
/// the change in "is SYNCING". Called by `CacheInner::count_move` for every successful move of a block.
#[cfg(not(feature = "mut_move_forgets_syncing"))]
pub fn move_delta(from: u8, to: u8) -> (r: Delta)
    ensures
        step_value(r.dirty) == step_spec(from == DIRTY, to == DIRTY),
        step_value(r.syncing) == step_spec(from == SYNCING, to == SYNCING),
{
    Delta { dirty: counter_step(from, to, DIRTY), syncing: counter_step(from, to, SYNCING) }
}

/// Mutation: a block that leaves SYNCING for DIRTY leaves the syncing counter where it was.
#[cfg(feature = "mut_move_forgets_syncing")]
pub fn move_delta(from: u8, to: u8) -> (r: Delta)
    ensures
        step_value(r.dirty) == step_spec(from == DIRTY, to == DIRTY),
        step_value(r.syncing) == step_spec(from == SYNCING, to == SYNCING),
{
    let syncing = if from == SYNCING && to == DIRTY { Step::Same } else { counter_step(from, to, SYNCING) };
    Delta { dirty: counter_step(from, to, DIRTY), syncing }
}

/// One block's change of phase changes the number of blocks in a phase by exactly that phase's step.
proof fn lemma_count_of_update(s: Seq<u8>, i: int, to: u8, phase: u8)
    requires
        0 <= i < s.len(),
    ensures
        count_of(s.update(i, to), phase) == count_of(s, phase) + step_spec(s[i] == phase, to == phase),
    decreases s.len(),
{
    let u = s.update(i, to);
    assert(u.len() == s.len());
    assert(u.drop_last() =~= (if i == s.len() - 1 { s.drop_last() } else { s.drop_last().update(i, to) }));
    if i < s.len() - 1 {
        lemma_count_of_update(s.drop_last(), i, to, phase);
        assert(s.drop_last()[i] == s[i]);
        assert(u.last() == s.last());
    } else {
        assert(u.last() == to);
    }
}

/// With the counters equal to the numbers of DIRTY and SYNCING blocks, the counters moved by `move_delta` for one block's change of
/// phase equal the numbers after the change, for any number of blocks (every move the write cache makes keeps `counts_match`).
pub proof fn lemma_a_block_move_keeps_the_counters_equal(s: Seq<u8>, i: int, to: u8, dirty: int, syncing: int, d: Delta)
    requires
        0 <= i < s.len(),
        dirty == count_of(s, DIRTY),
        syncing == count_of(s, SYNCING),
        step_value(d.dirty) == step_spec(s[i] == DIRTY, to == DIRTY),
        step_value(d.syncing) == step_spec(s[i] == SYNCING, to == SYNCING),
    ensures
        dirty + step_value(d.dirty) == count_of(s.update(i, to), DIRTY),
        syncing + step_value(d.syncing) == count_of(s.update(i, to), SYNCING),
{
    lemma_count_of_update(s, i, to, DIRTY);
    lemma_count_of_update(s, i, to, SYNCING);
}

} // verus!
