//! A chunk's live-block count after a pack's entries are applied: the count the manifest records and storage is billed from. Proven with
//! Verus and called verbatim by `pack_index_cache::live_blocks_after` (the flush, `write_cache/flush.rs`, and the backfill, `live_count.rs`).
//!
//! The merged view of a chunk is the existing entries and then the new ones, the newest entry of each `chunk_offset` winning (an entry is
//! `(chunk_offset, live)`; a zero tombstone is not live).
//!
//! * [`live_after`]: `Some(n)` exactly when the number of offsets whose newest entry is live is `n <= u32::MAX`; `None` otherwise. For every
//!   input: duplicate offsets in `existing` or in `new`, and any order, need no precondition the caller must keep.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_s9_live_by_delta` must go red): origin's count, `existing`'s live blocks plus the sum
//! of `now - was` per new entry against `existing` alone, cast to `u32` (a block `new` zeroes twice is subtracted twice and a wrapped count
//! results).

use std::collections::HashMap;
use vstd::prelude::*;

verus! {

broadcast use vstd::std_specs::hash::group_hash_axioms;


/// `m` with `entries` applied in order, each overwriting its offset.
pub open spec fn apply(m: Map<u32, bool>, entries: Seq<(u32, bool)>) -> Map<u32, bool>
    decreases entries.len(),
{
    if entries.len() == 0 {
        m
    } else {
        apply(m, entries.drop_last()).insert(entries.last().0, entries.last().1)
    }
}

/// The offsets whose newest entry is live.
pub open spec fn live_set(m: Map<u32, bool>) -> Set<u32> {
    m.dom().filter(|k: u32| m[k])
}

proof fn lemma_apply_concat(m: Map<u32, bool>, a: Seq<(u32, bool)>, b: Seq<(u32, bool)>)
    ensures
        apply(m, a + b) == apply(apply(m, a), b),
    decreases b.len(),
{
    if b.len() > 0 {
        lemma_apply_concat(m, a, b.drop_last());
        assert((a + b).drop_last() =~= a + b.drop_last());
        assert((a + b).last() == b.last());
    }
}

/// One entry applied to `m`, with the live count kept in step.
#[allow(clippy::assign_op_pattern)] // verus! exec code: keep the form Verus verifies
fn absorb(m: &mut HashMap<u32, bool>, count: &mut u128, entries: &[(u32, bool)])
    requires
        *old(count) < 0x1_0000_0000_0000_0000_0000_0000u128,
        old(m)@.dom().finite(),
        *old(count) as int == live_set(old(m)@).len(),
    ensures
        final(m)@ == apply(old(m)@, entries@),
        *final(count) as int == live_set(final(m)@).len(),
        *final(count) <= *old(count) + entries.len(),
{
    let ghost m0 = old(m)@;
    let mut i: usize = 0;
    while i < entries.len()
        invariant
            0 <= i <= entries.len(),
            m@ == apply(m0, entries@.take(i as int)),
            m@.dom().finite(),
            *count as int == live_set(m@).len(),
            *count <= *old(count) + i,
            *old(count) < 0x1_0000_0000_0000_0000_0000_0000u128,
            i <= entries.len(),
            entries.len() <= usize::MAX,
        decreases entries.len() - i,
    {
        let (k, now) = entries[i];
        let was = match m.get(&k) {
            Some(v) => *v,
            None => false,
        };
        proof {
            assert(entries@.take((i + 1) as int).drop_last() =~= entries@.take(i as int));
            assert(entries@.take((i + 1) as int).last() == entries@[i as int]);
            let before = live_set(m@);
            assert(was == (m@.dom().contains(k) && m@[k]));
            let after = m@.insert(k, now);
            if now {
                assert(live_set(after) =~= before.insert(k));
                vstd::set::lemma_set_insert_len(before, k);
            } else {
                assert(live_set(after) =~= before.remove(k));
                vstd::set::lemma_set_remove_len(before, k);
            }
            assert(live_set(m@).finite());
        }
        if now && !was {
            *count = *count + 1;
        } else if !now && was {
            assert(live_set(m@).contains(k));
            *count = *count - 1;
        }
        m.insert(k, now);
        i += 1;
    }
    proof {
        assert(entries@.take(entries.len() as int) =~= entries@);
    }
}

#[cfg(not(feature = "mut_s9_live_by_delta"))]
pub fn live_after(existing: &[(u32, bool)], new: &[(u32, bool)]) -> (r: Option<u32>)
    ensures
        ({
            let n = live_set(apply(apply(Map::empty(), existing@), new@)).len();
            &&& (n <= u32::MAX ==> r == Some(n as u32))
            &&& (r is None ==> n > u32::MAX)
        }),
{
    let mut m: HashMap<u32, bool> = HashMap::new();
    let mut count: u128 = 0;
    proof {
        assert(m@ =~= Map::<u32, bool>::empty());
        assert(live_set(m@) =~= Set::<u32>::empty());
    }
    absorb(&mut m, &mut count, existing);
    absorb(&mut m, &mut count, new);
    proof {
        lemma_apply_concat(Map::empty(), existing@, new@);
        assert(apply(apply(Map::empty(), existing@), new@) == m@);
    }
    if count > u32::MAX as u128 {
        None
    } else {
        Some(count as u32)
    }
}

/// Mutation (origin's count): `existing`'s live blocks plus `now - was` per new entry read against `existing` alone, cast to `u32`.
#[cfg(feature = "mut_s9_live_by_delta")]
pub fn live_after(existing: &[(u32, bool)], new: &[(u32, bool)]) -> (r: Option<u32>)
    ensures
        ({
            let n = live_set(apply(apply(Map::empty(), existing@), new@)).len();
            &&& (n <= u32::MAX ==> r == Some(n as u32))
            &&& (r is None ==> n > u32::MAX)
        }),
{
    let mut m: HashMap<u32, bool> = HashMap::new();
    let mut count: u128 = 0;
    proof {
        assert(m@ =~= Map::<u32, bool>::empty());
        assert(live_set(m@) =~= Set::<u32>::empty());
    }
    absorb(&mut m, &mut count, existing);
    let mut live: u32 = count as u32;
    let mut i: usize = 0;
    while i < new.len()
        invariant
            0 <= i <= new.len(),
        decreases new.len() - i,
    {
        let (k, now) = new[i];
        let was = match m.get(&k) {
            Some(v) => *v,
            None => false,
        };
        live = live.wrapping_add(now as u32).wrapping_sub(was as u32);
        i += 1;
    }
    Some(live)
}

} // verus!
