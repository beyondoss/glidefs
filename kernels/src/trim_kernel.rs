//! Which blocks a trim empties: the decisions of `BlockHandler::trim_once`, pure, proven with Verus and called verbatim by it.
//!
//! A guest's trim says a byte range is free. A block (128 KiB) wholly inside the range becomes empty; a block the range covers only in part keeps
//! every byte, so nothing is fetched for it. A block that is empty already is left alone, or a trim of a large unwritten range would mark every
//! block of it dirty.
//!
//! * [`whole_blocks`]: the blocks wholly inside the range.
//! * [`may_hold_data`]: over what the node knows without asking the store. A block whose pack index is not in memory may hold data: the guest
//!   believes the block free and may never name it again, so it is not left for later.
//! * [`trim_runs`]: the blocks to empty, as runs of neighbours.
//! * The rule, [`thm_a_trim_empties_exactly_the_whole_blocks_that_may_hold_data`].
//!
//! The caller reads each block's local state BEFORE the manifest that names its stored copy: a flush names a block in the manifest before it
//! evicts it, so a block seen evicted is in the manifest read after. `models/src/writepath.rs` takes the two reads as two steps.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red; `kernels/tests/trim_kernel.rs` too): `mut_trim_rounds_outward` (the
//! blocks the range covers in part are emptied too), `mut_trim_skips_an_unknown_index` (a block whose index is not in memory counts as empty),
//! `mut_trim_skips_a_local_block` (a block only the local disk holds counts as empty).

use crate::flush_kernel::Phase;
use vstd::prelude::*;

verus! {

/// What the pack indexes in memory say of a block's stored copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stored {
    /// An index of the chunk is not in memory: any pack may name the block.
    Unknown,
    /// The newest entry of the block holds data.
    Data,
    /// No pack names the block, or its newest entry is a zero block.
    Empty,
}

/// What is known of one block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Known {
    pub local: Phase,
    pub stored: Stored,
}

pub open spec fn holds_spec(k: Known) -> bool {
    k.local != Phase::NotPresent || k.stored != Stored::Empty
}

/// Only a block that is neither on the local disk nor named with data by any pack is known to be empty.
pub fn may_hold_data(k: Known) -> (r: bool)
    ensures
        r == holds_spec(k),
{
    if cfg!(feature = "mut_trim_skips_an_unknown_index") && matches!(k.stored, Stored::Unknown) && matches!(k.local, Phase::NotPresent) {
        return false;
    }
    if cfg!(feature = "mut_trim_skips_a_local_block") {
        return !matches!(k.stored, Stored::Empty);
    }
    !matches!(k.local, Phase::NotPresent) || !matches!(k.stored, Stored::Empty)
}

/// Every byte of block `b` is in `[offset, offset + len)`.
pub open spec fn inside(offset: int, len: int, block_size: int, b: int) -> bool {
    offset <= b * block_size && (b + 1) * block_size <= offset + len
}

/// The blocks wholly inside the range: `first..end`, empty when `first == end`.
#[allow(clippy::manual_is_multiple_of)] // verus! exec code: the form Verus verifies
pub fn whole_blocks(offset: u64, len: u64, block_size: u64) -> (r: (u64, u64))
    requires
        block_size > 0,
        offset + len <= u64::MAX,
    ensures
        r.0 <= r.1,
        forall|b: int| r.0 <= b < r.1 <==> #[trigger] inside(offset as int, len as int, block_size as int, b),
{
    if cfg!(feature = "mut_trim_rounds_outward") {
        let (first, last) = (offset / block_size, (offset + len) / block_size);
        let end = if (offset + len) % block_size == 0 || last == u64::MAX { last } else { last + 1 };
        return (first, if end < first { first } else { end });
    }
    let start = offset / block_size;
    let first = if offset % block_size == 0 || start == u64::MAX { start } else { start + 1 };
    let last = (offset + len) / block_size;
    let end = if last < first { first } else { last };
    proof {
        let (o, l, s) = (offset as int, len as int, block_size as int);
        assert forall|b: int| first <= b < end <==> #[trigger] inside(o, l, s, b) by {
            lemma_whole(o, l, s, b);
        }
    }
    (first, end)
}

/// A block is inside the range exactly when it is at or past the offset rounded up and before the end rounded down.
proof fn lemma_whole(o: int, l: int, s: int, b: int)
    requires
        s > 0,
        0 <= o,
        0 <= l,
    ensures
        inside(o, l, s, b) <==> (if o % s == 0 { o / s } else { o / s + 1 }) <= b < (o + l) / s,
{
    let e = o + l;
    assert(o == s * (o / s) + o % s && 0 <= o % s < s) by (nonlinear_arith)
        requires
            s > 0,
    ;
    assert(e == s * (e / s) + e % s && 0 <= e % s < s) by (nonlinear_arith)
        requires
            s > 0,
    ;
    let (q, m) = (o / s, o % s);
    let (qe, me) = (e / s, e % s);
    assert(o <= b * s <==> (if m == 0 { q } else { q + 1 }) <= b) by (nonlinear_arith)
        requires
            s > 0,
            o == s * q + m,
            0 <= m < s,
    ;
    assert((b + 1) * s <= e <==> b < qe) by (nonlinear_arith)
        requires
            s > 0,
            e == s * qe + me,
            0 <= me < s,
    ;
}

/// A run of neighbouring blocks: `from..to`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Run {
    pub from: u64,
    pub to: u64,
}

/// Block `b` is in one of the runs.
pub open spec fn emptied(runs: Seq<Run>, b: int) -> bool {
    exists|r: int| 0 <= r < runs.len() && (#[trigger] runs[r]).from <= b < runs[r].to
}

/// The runs of blocks to empty. `known[i]` is what is known of block `first + i`; the caller passes every block of [`whole_blocks`].
pub fn trim_runs(first: u64, known: &[Known]) -> (runs: Vec<Run>)
    requires
        first + known.len() <= u64::MAX,
    ensures
        forall|b: int| #[trigger] emptied(runs@, b) <==> first <= b < first + known.len() && holds_spec(known@[b - first]),
        // Ascending, none empty, a gap between two: each run is one operation on the disk.
        forall|r: int| 0 <= r < runs.len() ==> (#[trigger] runs@[r]).from < runs@[r].to,
        forall|q: int, r: int| 0 <= q < r < runs.len() ==> (#[trigger] runs@[q]).to < (#[trigger] runs@[r]).from,
{
    let mut runs: Vec<Run> = Vec::new();
    let mut i: usize = 0;
    while i < known.len()
        invariant
            i <= known.len(),
            first + known.len() <= u64::MAX,
            forall|b: int| #[trigger] emptied(runs@, b) <==> first <= b < first + i && holds_spec(known@[b - first]),
            forall|r: int| 0 <= r < runs.len() ==> (#[trigger] runs@[r]).from < runs@[r].to <= first + i,
            forall|q: int, r: int| 0 <= q < r < runs.len() ==> (#[trigger] runs@[q]).to < (#[trigger] runs@[r]).from,
        decreases known.len() - i,
    {
        let b = first + i as u64;
        let ghost before = runs@;
        if may_hold_data(known[i]) {
            let n = runs.len();
            if n > 0 && runs[n - 1].to == b {
                let from = runs[n - 1].from;
                runs.set(n - 1, Run { from, to: b + 1 });
                proof {
                    assert forall|c: int| #[trigger] emptied(runs@, c) <==> emptied(before, c) || c == b by {
                        if emptied(runs@, c) {
                            let r = choose|r: int| 0 <= r < runs.len() && (#[trigger] runs@[r]).from <= c < runs@[r].to;
                            assert(before[r].from == runs@[r].from);
                        }
                        if emptied(before, c) {
                            let r = choose|r: int| 0 <= r < before.len() && (#[trigger] before[r]).from <= c < before[r].to;
                            assert(runs@[r].from <= c < runs@[r].to);
                        }
                        if c == b {
                            assert(runs@[n - 1].from <= c < runs@[n - 1].to);
                        }
                    }
                }
            } else {
                runs.push(Run { from: b, to: b + 1 });
                proof {
                    assert forall|c: int| #[trigger] emptied(runs@, c) <==> emptied(before, c) || c == b by {
                        if emptied(runs@, c) {
                            let r = choose|r: int| 0 <= r < runs.len() && (#[trigger] runs@[r]).from <= c < runs@[r].to;
                            if r < before.len() {
                                assert(before[r] == runs@[r]);
                            }
                        }
                        if emptied(before, c) {
                            let r = choose|r: int| 0 <= r < before.len() && (#[trigger] before[r]).from <= c < before[r].to;
                            assert(runs@[r] == before[r]);
                        }
                        if c == b {
                            assert(runs@[n as int].from <= c < runs@[n as int].to);
                        }
                    }
                    if n > 0 {
                        assert(before[n - 1].to <= b);
                    }
                }
            }
        }
        i += 1;
    }
    runs
}

/// THE RULE OF A TRIM. The blocks emptied by the trim of `len` bytes at `offset` are exactly the blocks wholly inside the range that may hold
/// data: none the range covers in part or not at all, and none left that is not known to be empty.
pub proof fn thm_a_trim_empties_exactly_the_whole_blocks_that_may_hold_data(
    offset: int,
    len: int,
    block_size: int,
    first: int,
    end: int,
    known: Seq<Known>,
    runs: Seq<Run>,
    b: int,
)
    requires
        // `whole_blocks`' ensures, and one fact per block.
        first <= end,
        forall|b: int| first <= b < end <==> #[trigger] inside(offset, len, block_size, b),
        known.len() == end - first,
        // `trim_runs`' ensures.
        forall|b: int| #[trigger] emptied(runs, b) <==> first <= b < first + known.len() && holds_spec(known[b - first]),
    ensures
        emptied(runs, b) ==> inside(offset, len, block_size, b) && holds_spec(known[b - first]),
        inside(offset, len, block_size, b) && !emptied(runs, b) ==> known[b - first] == (Known { local: Phase::NotPresent, stored: Stored::Empty }),
{
    assert(inside(offset, len, block_size, b) <==> first <= b < end);
}

} // verus!
