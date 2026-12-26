//! The decisions of GlideFS's inline compaction (`write_cache/compact.rs`, `VolumeManifest::replace_packs_cas`), proven with Verus and called
//! verbatim by them. No I/O, no clock.
//!
//! Compaction merges a chunk's delta packs into one base pack. The decisions in this module:
//!
//! * [`trigger`] / [`dead_exceeds`]: which chunks to compact (pack count over the threshold; or two packs or more, aged past the cooldown,
//!   and a dead-entry ratio over the threshold). [`dead_entries`] counts the entries no read needs: a newer entry has the offset, or the entry
//!   is a zero block (`comp_length == 0`).
//! * [`merge_newest`], [`plan`]: which entries the result holds: the newest entry of an offset, if it holds data. A newest entry that is a zero
//!   block is left out: the result replaces every pack older than itself, so nothing is left for it to hide, and an offset no pack names
//!   reads as zeros. A chunk with no live entry is [`Merged::Empty`]: no pack is built and the chunk leaves the manifest.
//! * [`hash_matches`]: a fetched block is copied into the result only when its bytes hash to what the index says.
//! * [`swap_packs`]: the manifest's compare-and-swap. The packs compaction read are replaced only when they are still the head of the chunk's
//!   list; packs appended since stay named. [`released`]: the packs of the old list that the swapped list no longer names.
//!
//! What is proven (each `thm_` is a proof fn; the exec fns carry theirs in `ensures`), for every input and with no bound:
//!
//! * No read changes. [`read`] is the lookup a reader does over a chunk's pack list (`read_locate`'s walk and its answer, over index entries).
//!   [`thm_a_compaction_changes_no_read`]: it answers the same for every offset before and after the swap, over the whole list, packs
//!   appended while the compaction ran included. It needs what [`plan`] ensures of the result ([`thm_the_planned_pack_holds_the_live_entries`])
//!   and that a pack names an offset once (`pack_index::thm_an_admitted_index_is_ordered_and_tiles_the_data`).
//! * Nothing dead is kept. [`thm_a_result_holds_no_dead_entry`]; and [`plan`] is `Empty` exactly when no entry is live.
//! * It ends. A compacted chunk is not picked again until something is appended ([`thm_a_compacted_chunk_is_left_alone`]); an emptied one is
//!   over every threshold ([`thm_an_emptied_chunk_is_over_every_threshold`]).
//! * [`released`] is exactly the packs of the old list that the swapped list does not name (`released_spec`). A result may carry the content
//!   id of an old pack ([A, B] where B rewrote every offset of A merges to B): that pack stays named and is not released.
//! * Liveness partners of the refusals: [`thm_a_skip_ends`], [`thm_an_append_never_aborts_a_swap`], [`thm_a_fresh_snapshot_swaps`].
//!
//! Not proven here: when a released pack may be deleted. The collector decides from every root; compaction deletes nothing.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red; `kernels/tests/compaction_kernel.rs` too):
//! `mut_compaction_drops_newest` (the oldest entry of an offset wins the merge), `mut_compaction_zero_anywhere_drops` (an offset with a zero
//! entry anywhere is left out, whatever was written since), `mut_compaction_keeps_zero_entries` (a newest zero entry is kept),
//! `mut_compaction_empty_chunk_uploads` (a chunk with nothing left still builds a pack), `mut_compaction_swap_drops_tail` (a swap forgets the packs
//! appended since `old` was read), `mut_compaction_swap_keeps_an_old_pack` (the oldest pack stays named under the result),
//! `mut_compaction_swap_ignores_the_head` (a swap applies to a list that no longer starts with `old`), `mut_compaction_swap_needs_exact_list`
//! (a swap applies only to the exact list `old`, so a flush's append aborts it), `mut_compaction_dead_entries_zero` (no entry is ever dead),
//! `mut_compaction_released_keeps_result` (a pack the result carries is released).

use std::collections::HashMap;
#[cfg(verus_only)]
use crate::read_locate::{cold_location_spec, walk_spec, Cold, Index, Walk};
use vstd::prelude::*;

verus! {

broadcast use vstd::std_specs::hash::group_hash_axioms;

// ---- which chunks to compact ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    /// More packs than the threshold: compact whatever the cooldown.
    Compact,
    /// Two packs or more, aged past the cooldown: compact when the dead ratio is over its threshold.
    EvalDeadRatio,
    /// Not a candidate this cycle.
    Skip,
}

pub open spec fn trigger_spec(pack_count: int, threshold: int, cooldown: int, idle_age: int) -> Trigger {
    if pack_count > threshold {
        Trigger::Compact
    } else if pack_count >= 2 && (cooldown == 0 || idle_age >= cooldown) {
        Trigger::EvalDeadRatio
    } else {
        Trigger::Skip
    }
}

/// What a chunk with `pack_count` packs, last written `idle_age` flush cycles ago (0 when untracked), is for this cycle.
pub fn trigger(pack_count: usize, threshold: usize, cooldown: u64, idle_age: u64) -> (r: Trigger)
    ensures
        r == trigger_spec(pack_count as int, threshold as int, cooldown as int, idle_age as int),
{
    if pack_count > threshold {
        Trigger::Compact
    } else if pack_count >= 2 && (cooldown == 0 || idle_age >= cooldown) {
        Trigger::EvalDeadRatio
    } else {
        Trigger::Skip
    }
}

/// Liveness partner of a skip. A chunk over the threshold is always compacted. A chunk of two packs or more behind the cooldown is
/// evaluated after `cooldown - idle_age` more cycles (axiom `A-cycles`: each cycle that does not write it raises `idle_age` by one; ranking:
/// `cooldown - idle_age`, which falls by one per cycle and the skip ends when it reaches zero).
pub proof fn thm_a_skip_ends(pack_count: int, threshold: int, cooldown: int, idle_age: int)
    requires
        cooldown > 0,
        0 <= idle_age,
    ensures
        pack_count > threshold ==> trigger_spec(pack_count, threshold, cooldown, idle_age) == Trigger::Compact,
        (pack_count <= threshold && pack_count >= 2 && trigger_spec(pack_count, threshold, cooldown, idle_age) == Trigger::Skip)
            ==> idle_age < cooldown && trigger_spec(pack_count, threshold, cooldown, cooldown) == Trigger::EvalDeadRatio,
{
}

/// Whether `dead` of `total` entries being superseded is over `threshold_ppm` (millionths of the entries): `dead / total > threshold`. An empty chunk has no
/// dead entry.
pub fn dead_exceeds(dead: usize, total: usize, threshold_ppm: u32) -> (r: bool)
    ensures
        r == (total > 0 && dead as int * 1_000_000 > threshold_ppm as int * total as int),
{
    proof {
        assert((dead as u128) * 1_000_000u128 <= 0xFFFF_FFFF_FFFF_FFFFu128 * 1_000_000u128);
        assert((threshold_ppm as u128) * (total as u128) <= 0xFFFF_FFFFu128 * 0xFFFF_FFFF_FFFF_FFFFu128) by (nonlinear_arith)
            requires
                threshold_ppm as u128 <= 0xFFFF_FFFFu128,
                total as u128 <= 0xFFFF_FFFF_FFFF_FFFFu128,
        {
        }
    }
    total > 0 && (dead as u128) * 1_000_000u128 > (threshold_ppm as u128) * (total as u128)
}

// ---- which entries the result holds ----

/// `i` is the newest entry of its offset: no later entry has the same `chunk_offset`.
pub open spec fn is_last(offs: Seq<u32>, i: int) -> bool {
    0 <= i < offs.len() && forall|j: int| i < j < offs.len() ==> offs[j] != offs[i]
}

/// The winners `w` hold, at or after position `i`, an entry of `i`'s offset.
pub open spec fn newest_in(offs: Seq<u32>, w: Seq<usize>, i: int) -> bool {
    exists|k: int| 0 <= k < w.len() && #[trigger] w[k] >= i && offs[w[k] as int] == offs[i]
}

proof fn lemma_last_exists(offs: Seq<u32>, i: int)
    requires
        0 <= i < offs.len(),
    ensures
        exists|j: int| i <= j < offs.len() && offs[j] == offs[i] && is_last(offs, j),
    decreases offs.len() - i,
{
    if !is_last(offs, i) {
        let j = choose|j: int| i < j < offs.len() && offs[j] == offs[i];
        lemma_last_exists(offs, j);
    }
}

/// The newest position of every offset of `offs`.
fn last_map(offs: &[u32]) -> (last: HashMap<u32, usize>)
    ensures
        forall|k: u32| last@.contains_key(k) <==> exists|j: int| 0 <= j < offs.len() && offs@[j] == k,
        forall|k: u32| last@.contains_key(k) ==> {
            let j = last@[k] as int;
            0 <= j < offs.len() && offs@[j] == k && forall|j2: int| j < j2 < offs.len() ==> offs@[j2] != k
        },
{
    let mut last: HashMap<u32, usize> = HashMap::new();
    let mut i: usize = 0;
    while i < offs.len()
        invariant
            i <= offs.len(),
            forall|k: u32| last@.contains_key(k) <==> exists|j: int| 0 <= j < i && offs@[j] == k,
            forall|k: u32| last@.contains_key(k) ==> {
                let j = last@[k] as int;
                0 <= j < i && offs@[j] == k && forall|j2: int| j < j2 < i ==> offs@[j2] != k
            },
        decreases offs.len() - i,
    {
        let k = offs[i];
        last.insert(k, i);
        i += 1;
    }
    last
}

/// A position is the newest of its offset exactly when the map of newest positions holds it.
proof fn lemma_last_iff(offs: Seq<u32>, last: Map<u32, usize>, i: int)
    requires
        0 <= i < offs.len(),
        forall|k: u32| last.contains_key(k) <==> exists|j: int| 0 <= j < offs.len() && offs[j] == k,
        forall|k: u32| last.contains_key(k) ==> {
            let j = last[k] as int;
            0 <= j < offs.len() && offs[j] == k && forall|j2: int| j < j2 < offs.len() ==> offs[j2] != k
        },
    ensures
        is_last(offs, i) <==> last[offs[i]] as int == i,
{
    assert(last.contains_key(offs[i]));
    let j = last[offs[i]] as int;
    if is_last(offs, i) {
        if j > i {
            assert(offs[j] != offs[i]);
        }
        if j < i {
            assert(offs[i] != offs[j]);
        }
    }
}

/// The winners of a merge. `offs` is the `chunk_offset` of every entry of the chunk's packs, oldest pack first and in index order inside a
/// pack, so a later position is a newer entry. The result lists, ascending, exactly the positions whose entry is the newest of its offset.
#[cfg(not(feature = "mut_compaction_drops_newest"))]
pub fn merge_newest(offs: &[u32]) -> (w: Vec<usize>)
    ensures
        forall|k: int| 0 <= k < w.len() ==> is_last(offs@, w@[k] as int),
        forall|k: int| 0 <= k < w.len() - 1 ==> #[trigger] w@[k] < w@[k + 1],
        forall|i: int| is_last(offs@, i) ==> w@.contains(i as usize),
        forall|i: int| 0 <= i < offs.len() ==> #[trigger] newest_in(offs@, w@, i),
{
    let last = last_map(offs);
    let mut w: Vec<usize> = Vec::new();
    let mut i: usize = 0;
    while i < offs.len()
        invariant
            i <= offs.len(),
            forall|k: u32| last@.contains_key(k) <==> exists|j: int| 0 <= j < offs.len() && offs@[j] == k,
            forall|k: u32| last@.contains_key(k) ==> {
                let j = last@[k] as int;
                0 <= j < offs.len() && offs@[j] == k && forall|j2: int| j < j2 < offs.len() ==> offs@[j2] != k
            },
            forall|k: int| 0 <= k < w.len() ==> is_last(offs@, w@[k] as int) && w@[k] < i,
            forall|k: int| 0 <= k < w.len() - 1 ==> #[trigger] w@[k] < w@[k + 1],
            forall|j: int| 0 <= j < i && is_last(offs@, j) ==> w@.contains(j as usize),
        decreases offs.len() - i,
    {
        let k = offs[i];
        let j = *last.get(&k).unwrap();
        let ghost w0 = w@;
        proof {
            assert(last@.contains_key(k)) by {
                assert(offs@[i as int] == k);
            }
            lemma_last_iff(offs@, last@, i as int);
        }
        if j == i {
            w.push(i);
            proof {
                lemma_push_contains(w0, i);
                assert(w@[w0.len() as int] == i);
                assert forall|j2: int| 0 <= j2 < i + 1 && is_last(offs@, j2) implies w@.contains(j2 as usize) by {
                    if j2 < i {
                        assert(w0.contains(j2 as usize));
                    }
                }
            }
        }
        i += 1;
    }
    proof {
        assert forall|i: int| 0 <= i < offs.len() implies #[trigger] newest_in(offs@, w@, i) by {
            lemma_last_exists(offs@, i);
            let j = choose|j: int| i <= j < offs.len() && offs@[j] == offs@[i] && is_last(offs@, j);
            assert(w@.contains(j as usize));
            let k = choose|k: int| 0 <= k < w.len() && w@[k] == j as usize;
            assert(w@[k] >= i);
        }
    }
    w
}

/// Mutation: the oldest entry of an offset wins the merge (a later entry never overwrites an earlier one).
#[cfg(feature = "mut_compaction_drops_newest")]
pub fn merge_newest(offs: &[u32]) -> (w: Vec<usize>)
    ensures
        forall|k: int| 0 <= k < w.len() ==> is_last(offs@, w@[k] as int),
        forall|k: int| 0 <= k < w.len() - 1 ==> #[trigger] w@[k] < w@[k + 1],
        forall|i: int| is_last(offs@, i) ==> w@.contains(i as usize),
        forall|i: int| 0 <= i < offs.len() ==> #[trigger] newest_in(offs@, w@, i),
{
    let mut first: HashMap<u32, usize> = HashMap::new();
    let mut w: Vec<usize> = Vec::new();
    let mut i: usize = 0;
    while i < offs.len()
        invariant
            i <= offs.len(),
        decreases offs.len() - i,
    {
        let k = offs[i];
        if !first.contains_key(&k) {
            first.insert(k, i);
            w.push(i);
        }
        i += 1;
    }
    w
}

/// `i` is an entry a read needs: the newest of its offset, and it holds data (`comp[i] != 0`).
pub open spec fn is_live(offs: Seq<u32>, comp: Seq<u32>, i: int) -> bool {
    is_last(offs, i) && comp[i] != 0
}

/// `w` lists, ascending, exactly the positions of the live entries.
pub open spec fn lists_live(offs: Seq<u32>, comp: Seq<u32>, w: Seq<usize>) -> bool {
    &&& forall|k: int| 0 <= k < w.len() ==> is_live(offs, comp, #[trigger] w[k] as int)
    &&& forall|k: int, j: int| 0 <= k < j < w.len() ==> #[trigger] w[k] < #[trigger] w[j]
    &&& forall|i: int| #[trigger] is_live(offs, comp, i) ==> w.contains(i as usize)
}

/// What a merge leaves of a chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Merged {
    /// No entry is live: the chunk leaves the manifest and no pack is built.
    Empty,
    /// The positions of the live entries, to copy into the new pack.
    Pack(Vec<usize>),
}

#[cfg(feature = "mut_compaction_zero_anywhere_drops")]
fn zero_anywhere(offs: &[u32], comp: &[u32], off: u32) -> bool
    requires
        offs.len() == comp.len(),
{
    let mut i: usize = 0;
    while i < offs.len()
        invariant
            offs.len() == comp.len(),
        decreases offs.len() - i,
    {
        if offs[i] == off && comp[i] == 0 {
            return true;
        }
        i += 1;
    }
    false
}

/// The merge of a chunk whose entries have the offsets `offs` and compressed lengths `comp` (`comp[i] == 0` is a zero block), oldest pack first
/// and in index order inside a pack.
#[allow(clippy::len_zero)] // verus! exec code: the form Verus verifies
pub fn plan(offs: &[u32], comp: &[u32]) -> (m: Merged)
    requires
        offs.len() == comp.len(),
    ensures
        m is Empty <==> forall|i: int| !#[trigger] is_live(offs@, comp@, i),
        m is Pack ==> lists_live(offs@, comp@, m->Pack_0@),
{
    let newest = merge_newest(offs);
    let mut live: Vec<usize> = Vec::new();
    let mut k: usize = 0;
    while k < newest.len()
        invariant
            k <= newest.len(),
            offs.len() == comp.len(),
            forall|q: int| 0 <= q < newest.len() ==> is_last(offs@, #[trigger] newest@[q] as int),
            forall|q: int| 0 <= q < newest.len() - 1 ==> #[trigger] newest@[q] < newest@[q + 1],
            forall|q: int| 0 <= q < live.len() ==> is_live(offs@, comp@, #[trigger] live@[q] as int),
            forall|q: int| 0 <= q < live.len() && k < newest.len() ==> #[trigger] live@[q] < newest@[k as int],
            forall|q: int, j: int| 0 <= q < j < live.len() ==> #[trigger] live@[q] < #[trigger] live@[j],
            forall|q: int| 0 <= q < k && comp@[newest@[q] as int] != 0 ==> live@.contains(#[trigger] newest@[q]),
        decreases newest.len() - k,
    {
        let i = newest[k];
        assert(is_last(offs@, i as int));
        let ghost before = live@;
        let holds_data = comp[i] != 0 || cfg!(feature = "mut_compaction_keeps_zero_entries");
        #[cfg(feature = "mut_compaction_zero_anywhere_drops")]
        let holds_data = !zero_anywhere(offs, comp, offs[i]);
        if holds_data {
            live.push(i);
            proof {
                lemma_push_contains(before, i);
                assert(live@[before.len() as int] == i);
            }
        }
        proof {
            if k + 1 < newest.len() {
                assert(newest@[k as int] < newest@[k as int + 1]);
            }
        }
        k += 1;
    }
    proof {
        assert forall|i: int| #[trigger] is_live(offs@, comp@, i) implies live@.contains(i as usize) by {
            assert(newest@.contains(i as usize));
            let q = choose|q: int| 0 <= q < newest.len() && newest@[q] == i as usize;
            assert(live@.contains(newest@[q]));
        }
    }
    if live.len() == 0 && !cfg!(feature = "mut_compaction_empty_chunk_uploads") {
        Merged::Empty
    } else {
        proof {
            assert(is_live(offs@, comp@, live@[0] as int));
        }
        Merged::Pack(live)
    }
}

/// What a push adds to a sequence's members.
proof fn lemma_push_contains(s: Seq<usize>, a: usize)
    ensures
        forall|x: usize| s.push(a).contains(x) <==> (s.contains(x) || x == a),
{
    assert forall|x: usize| s.push(a).contains(x) <==> (s.contains(x) || x == a) by {
        if s.contains(x) {
            let i = choose|i: int| 0 <= i < s.len() && s[i] == x;
            assert(s.push(a)[i] == x);
        }
        if x == a {
            assert(s.push(a)[s.len() as int] == a);
        }
        if s.push(a).contains(x) {
            let i = choose|i: int| 0 <= i < s.push(a).len() && s.push(a)[i] == x;
            if i < s.len() {
                assert(s[i] == x);
            }
        }
    }
}

/// The entries among the first `k` that no read needs (every entry that is not live).
pub open spec fn dead_count(offs: Seq<u32>, comp: Seq<u32>, k: int) -> int
    decreases k,
{
    if k <= 0 {
        0
    } else {
        dead_count(offs, comp, k - 1) + if is_live(offs, comp, k - 1) { 0int } else { 1int }
    }
}

/// Entries of the chunk's packs that no read needs: superseded, or a zero block.
#[cfg(not(feature = "mut_compaction_dead_entries_zero"))]
pub fn dead_entries(offs: &[u32], comp: &[u32]) -> (n: usize)
    requires
        offs.len() == comp.len(),
    ensures
        n as int == dead_count(offs@, comp@, offs.len() as int),
        n <= offs.len(),
{
    let last = last_map(offs);
    let mut n: usize = 0;
    let mut i: usize = 0;
    while i < offs.len()
        invariant
            i <= offs.len(),
            offs.len() == comp.len(),
            n <= i,
            n as int == dead_count(offs@, comp@, i as int),
            forall|k: u32| last@.contains_key(k) <==> exists|j: int| 0 <= j < offs.len() && offs@[j] == k,
            forall|k: u32| last@.contains_key(k) ==> {
                let j = last@[k] as int;
                0 <= j < offs.len() && offs@[j] == k && forall|j2: int| j < j2 < offs.len() ==> offs@[j2] != k
            },
        decreases offs.len() - i,
    {
        let k = offs[i];
        proof {
            assert(last@.contains_key(k)) by {
                assert(offs@[i as int] == k);
            }
            lemma_last_iff(offs@, last@, i as int);
        }
        if *last.get(&k).unwrap() != i || comp[i] == 0 {
            n += 1;
        }
        i += 1;
    }
    n
}

/// Mutation: no entry is ever dead, so the dead-ratio trigger never fires.
#[cfg(feature = "mut_compaction_dead_entries_zero")]
pub fn dead_entries(offs: &[u32], comp: &[u32]) -> (n: usize)
    requires
        offs.len() == comp.len(),
    ensures
        n as int == dead_count(offs@, comp@, offs.len() as int),
        n <= offs.len(),
{
    0
}

/// An emptied chunk (no entry is live) is over every threshold below the whole: written and then emptied, a chunk is compacted, whatever the
/// count of each. With [`thm_a_skip_ends`] it is evaluated once it has two packs and is past the cooldown.
pub proof fn thm_an_emptied_chunk_is_over_every_threshold(offs: Seq<u32>, comp: Seq<u32>, threshold_ppm: u32)
    requires
        offs.len() > 0,
        forall|i: int| !#[trigger] is_live(offs, comp, i),
        threshold_ppm < 1_000_000,
    ensures
        dead_count(offs, comp, offs.len() as int) * 1_000_000 > threshold_ppm as int * offs.len(),
{
    lemma_all_dead(offs, comp, offs.len() as int);
    assert(offs.len() * 1_000_000 > threshold_ppm as int * offs.len()) by (nonlinear_arith)
        requires
            offs.len() > 0,
            threshold_ppm < 1_000_000,
    ;
}

proof fn lemma_all_dead(offs: Seq<u32>, comp: Seq<u32>, k: int)
    requires
        0 <= k,
        forall|i: int| !#[trigger] is_live(offs, comp, i),
    ensures
        dead_count(offs, comp, k) == k,
    decreases k,
{
    if k > 0 {
        lemma_all_dead(offs, comp, k - 1);
        assert(!is_live(offs, comp, k - 1));
    }
}

// ---- a fetched block ----

/// Whether a block fetched from a source pack is the block the index named: its bytes hash to the index's hash. Only such a block is copied
/// into the result, which may become the only copy once the collector deletes the sources.
pub fn hash_matches(expected: &[u8; 16], actual: &[u8; 16]) -> (r: bool)
    ensures
        r == (expected@ == actual@),
{
    let mut i: usize = 0;
    while i < 16
        invariant
            i <= 16,
            forall|j: int| 0 <= j < i ==> expected@[j] == actual@[j],
        decreases 16 - i,
    {
        if expected[i] != actual[i] {
            proof {
                assert(expected@ != actual@);
            }
            return false;
        }
        i += 1;
    }
    proof {
        assert(expected@ =~= actual@);
    }
    true
}

// ---- the manifest swap ----

/// The list a swap leaves: `new`, then the packs `cur` holds past the `old` it read; none (the swap aborts, nothing changes) unless `cur`
/// exists and `old` is its head.
pub open spec fn swap_spec(cur: Option<Seq<u64>>, old: Seq<u64>, new: Seq<u64>) -> Option<Seq<u64>> {
    match cur {
        Some(c) => if old.len() <= c.len() && forall|i: int| 0 <= i < old.len() ==> c[i] == old[i] {
            Some(new + c.skip(old.len() as int))
        } else {
            None
        },
        None => None,
    }
}

pub open spec fn opt_view(c: Option<&[u64]>) -> Option<Seq<u64>> {
    match c {
        Some(s) => Some(s@),
        None => None,
    }
}

/// Whether `old` is the head of `cur`.
fn is_head(cur: &[u64], old: &[u64]) -> (r: bool)
    ensures
        r == (old.len() <= cur.len() && forall|i: int| 0 <= i < old.len() ==> cur@[i] == old@[i]),
{
    if cur.len() < old.len() {
        return false;
    }
    let mut i: usize = 0;
    while i < old.len()
        invariant
            i <= old.len(),
            old.len() <= cur.len(),
            forall|j: int| 0 <= j < i ==> cur@[j] == old@[j],
        decreases old.len() - i,
    {
        if cur[i] != old[i] {
            proof {
                assert(cur@[i as int] != old@[i as int]);
            }
            return false;
        }
        i += 1;
    }
    true
}

/// The pack list a swap leaves (`swap_spec`).
#[cfg(not(any(feature = "mut_compaction_swap_drops_tail", feature = "mut_compaction_swap_needs_exact_list")))]
pub fn swap_packs(current: Option<&[u64]>, old: &[u64], new: &[u64]) -> (r: Option<Vec<u64>>)
    ensures
        (r is Some) == (swap_spec(opt_view(current), old@, new@) is Some),
        r is Some ==> Some(r.unwrap()@) == swap_spec(opt_view(current), old@, new@),
{
    match current {
        None => None,
        Some(cur) => {
            let applies = is_head(cur, old) || cfg!(feature = "mut_compaction_swap_ignores_the_head") && old.len() <= cur.len();
            if !applies {
                return None;
            }
            let mut merged: Vec<u64> = Vec::new();
            #[cfg(feature = "mut_compaction_swap_keeps_an_old_pack")]
            {
                if old.len() > 0 {
                    merged.push(old[0]);
                }
            }
            let mut a: usize = 0;
            while a < new.len()
                invariant
                    a <= new.len(),
                    merged@ == new@.take(a as int),
                decreases new.len() - a,
            {
                merged.push(new[a]);
                proof {
                    assert(new@.take((a + 1) as int) =~= new@.take(a as int).push(new@[a as int]));
                }
                a += 1;
            }
            let mut t: usize = old.len();
            proof {
                assert(new@.take(new.len() as int) =~= new@);
            }
            while t < cur.len()
                invariant
                    old.len() <= t <= cur.len(),
                    merged@ == new@ + cur@.take(t as int).skip(old.len() as int),
                decreases cur.len() - t,
            {
                merged.push(cur[t]);
                proof {
                    assert(cur@.take((t + 1) as int).skip(old.len() as int)
                        =~= cur@.take(t as int).skip(old.len() as int).push(cur@[t as int]));
                }
                t += 1;
            }
            proof {
                assert(cur@.take(cur.len() as int) =~= cur@);
            }
            Some(merged)
        },
    }
}

/// Mutation: a swap forgets the packs appended since `old` was read.
#[cfg(feature = "mut_compaction_swap_drops_tail")]
pub fn swap_packs(current: Option<&[u64]>, old: &[u64], new: &[u64]) -> (r: Option<Vec<u64>>)
    ensures
        (r is Some) == (swap_spec(opt_view(current), old@, new@) is Some),
        r is Some ==> Some(r.unwrap()@) == swap_spec(opt_view(current), old@, new@),
{
    match current {
        None => None,
        Some(cur) => {
            if !is_head(cur, old) {
                return None;
            }
            let mut merged: Vec<u64> = Vec::new();
            let mut a: usize = 0;
            while a < new.len()
                invariant
                    a <= new.len(),
                decreases new.len() - a,
            {
                merged.push(new[a]);
                a += 1;
            }
            Some(merged)
        },
    }
}

/// Mutation (the liveness partner): a swap applies only to the exact list `old` read, so a flush that appended a pack aborts it.
#[cfg(feature = "mut_compaction_swap_needs_exact_list")]
pub fn swap_packs(current: Option<&[u64]>, old: &[u64], new: &[u64]) -> (r: Option<Vec<u64>>)
    ensures
        (r is Some) == (swap_spec(opt_view(current), old@, new@) is Some),
        r is Some ==> Some(r.unwrap()@) == swap_spec(opt_view(current), old@, new@),
{
    match current {
        None => None,
        Some(cur) => {
            if cur.len() != old.len() || !is_head(cur, old) {
                return None;
            }
            let mut merged: Vec<u64> = Vec::new();
            let mut a: usize = 0;
            while a < new.len()
                invariant
                    a <= new.len(),
                decreases new.len() - a,
            {
                merged.push(new[a]);
                a += 1;
            }
            Some(merged)
        },
    }
}

/// Liveness partner of an aborted swap. A flush only appends: a swap that applied to `cur` applies to `cur` with packs appended, and the
/// appended packs stay named. A swap refuses only a list that no longer starts with `old` (or a chunk that vanished), so under axiom
/// `A-single-compactor` (one compaction of a chunk in flight; nothing but flushes changes a chunk's list meanwhile) it is refused only for a
/// vanished chunk, and the next pass reads a fresh snapshot ([`thm_a_fresh_snapshot_swaps`]). Ranking: the number of other swaps in flight, 0.
pub proof fn thm_an_append_never_aborts_a_swap(cur: Seq<u64>, old: Seq<u64>, new: Seq<u64>, appended: Seq<u64>)
    requires
        swap_spec(Some(cur), old, new) is Some,
    ensures
        swap_spec(Some(cur + appended), old, new) == Some(swap_spec(Some(cur), old, new).unwrap() + appended),
{
    assert((cur + appended).skip(old.len() as int) =~= cur.skip(old.len() as int) + appended);
    assert(forall|i: int| 0 <= i < old.len() ==> (cur + appended)[i] == cur[i]);
    assert(new + (cur + appended).skip(old.len() as int) =~= (new + cur.skip(old.len() as int)) + appended);
}

/// The pass after a failed one reads the list as it is: a swap of a fresh snapshot (`old == cur`) always applies, and leaves `new`.
pub proof fn thm_a_fresh_snapshot_swaps(cur: Seq<u64>, new: Seq<u64>)
    ensures
        swap_spec(Some(cur), cur, new) == Some(new),
{
    assert(cur.skip(cur.len() as int) =~= Seq::<u64>::empty());
    assert(new + Seq::<u64>::empty() =~= new);
}

/// No live block is dropped by the swap: every pack the chunk names beyond the `old` the compaction read is named after it.
pub proof fn thm_a_swap_keeps_every_pack_appended_since(cur: Seq<u64>, old: Seq<u64>, new: Seq<u64>, i: int)
    requires
        swap_spec(Some(cur), old, new) is Some,
        old.len() <= i < cur.len(),
    ensures
        swap_spec(Some(cur), old, new).unwrap().contains(cur[i]),
{
    let r = swap_spec(Some(cur), old, new).unwrap();
    let idx = new.len() + i - old.len();
    assert(r[idx] == cur[i]);
}

/// A compacted chunk is not picked again until something is appended to it: the swapped list holds at most the result.
pub proof fn thm_a_compacted_chunk_is_left_alone(cur: Seq<u64>, new: Seq<u64>, threshold: int, cooldown: int, idle_age: int)
    requires
        new.len() <= 1,
        threshold >= 1,
    ensures
        swap_spec(Some(cur), cur, new) is Some,
        trigger_spec(swap_spec(Some(cur), cur, new).unwrap().len() as int, threshold, cooldown, idle_age) == Trigger::Skip,
{
    thm_a_fresh_snapshot_swaps(cur, new);
}

// ---- what a reader finds ----

/// One entry of a pack's index, as a reader uses it: the block's offset in the chunk, its compressed length (0: a zero block) and its content.
pub ghost struct Entry {
    pub off: u32,
    pub comp: u32,
    pub hash: Seq<u8>,
}

/// The pack names an offset at most once (`pack_index::thm_an_admitted_index_is_ordered_and_tiles_the_data`: the offsets ascend strictly).
pub open spec fn distinct(p: Seq<Entry>) -> bool {
    forall|a: int, b: int| 0 <= a < p.len() && 0 <= b < p.len() && (#[trigger] p[a]).off == (#[trigger] p[b]).off ==> a == b
}

pub open spec fn names_off(p: Seq<Entry>, off: u32) -> bool {
    exists|k: int| 0 <= k < p.len() && (#[trigger] p[k]).off == off
}

/// The pack's entry of `off`.
pub open spec fn entry_of(p: Seq<Entry>, off: u32) -> Entry {
    p[choose|k: int| 0 <= k < p.len() && (#[trigger] p[k]).off == off]
}

/// The content a read returns for what its walk found, `None` for zeros: `read_locate::cold_location` decides.
pub open spec fn answer(resolved: bool, e: Entry) -> Option<Seq<u8>> {
    if cold_location_spec(resolved, e.comp, false) == Cold::Zero { None } else { Some(e.hash) }
}

/// What a reader finds at `off` in a chunk whose packs, oldest first, hold `packs` (`WriteCache::locate_block`): `read_locate::walk_step`
/// newest first, every index in hand, then `cold_location`.
pub open spec fn read(packs: Seq<Seq<Entry>>, off: u32) -> Option<Seq<u8>>
    decreases packs.len(),
{
    if packs.len() == 0 {
        answer(false, arbitrary())
    } else {
        match walk_spec(if names_off(packs.last(), off) { Index::Names } else { Index::Lacks }) {
            Walk::Answer => answer(true, entry_of(packs.last(), off)),
            Walk::Older => read(packs.drop_last(), off),
            Walk::Needed => arbitrary(),
        }
    }
}

/// The entries of the packs in one row, oldest pack first: what [`plan`] and [`dead_entries`] are given, as columns.
pub open spec fn flat(packs: Seq<Seq<Entry>>) -> Seq<Entry>
    decreases packs.len(),
{
    if packs.len() == 0 { Seq::empty() } else { flat(packs.drop_last()) + packs.last() }
}

pub open spec fn offs_of(f: Seq<Entry>) -> Seq<u32> {
    Seq::new(f.len(), |i: int| f[i].off)
}

pub open spec fn comps_of(f: Seq<Entry>) -> Seq<u32> {
    Seq::new(f.len(), |i: int| f[i].comp)
}

pub open spec fn live_in(f: Seq<Entry>, i: int) -> bool {
    is_live(offs_of(f), comps_of(f), i)
}

/// `e` is one of the live entries of `f`.
pub open spec fn is_live_entry(e: Entry, f: Seq<Entry>) -> bool {
    exists|i: int| #[trigger] live_in(f, i) && f[i] == e
}

/// The pack `r` holds exactly the live entries of `f`, in any order.
pub open spec fn holds_the_live(r: Seq<Entry>, f: Seq<Entry>) -> bool {
    &&& forall|k: int| 0 <= k < r.len() ==> is_live_entry(#[trigger] r[k], f)
    &&& forall|i: int| #[trigger] live_in(f, i) ==> exists|k: int| 0 <= k < r.len() && #[trigger] r[k] == f[i]
}

pub open spec fn packs_of(list: Seq<u64>, content: spec_fn(u64) -> Seq<Entry>) -> Seq<Seq<Entry>> {
    Seq::new(list.len(), |i: int| content(list[i]))
}

/// The answer of the newest entry of `off` in `f`.
spec fn newest(f: Seq<Entry>, off: u32) -> Option<Seq<u8>>
    decreases f.len(),
{
    if f.len() == 0 {
        None
    } else if f.last().off == off {
        answer(true, f.last())
    } else {
        newest(f.drop_last(), off)
    }
}

proof fn lemma_entry_at(p: Seq<Entry>, k: int)
    requires
        distinct(p),
        0 <= k < p.len(),
    ensures
        names_off(p, p[k].off),
        entry_of(p, p[k].off) == p[k],
{
    let off = p[k].off;
    let c = choose|c: int| 0 <= c < p.len() && (#[trigger] p[c]).off == off;
    assert(p[c].off == p[k].off);
}

proof fn lemma_newest_past_a_pack(f: Seq<Entry>, p: Seq<Entry>, off: u32)
    requires
        distinct(p),
    ensures
        newest(f + p, off) == if names_off(p, off) { answer(true, entry_of(p, off)) } else { newest(f, off) },
    decreases p.len(),
{
    if p.len() == 0 {
        assert(f + p =~= f);
    } else {
        let q = p.drop_last();
        let m = p.len() - 1;
        assert((f + p).last() == p[m]);
        assert((f + p).drop_last() =~= f + q);
        if p[m].off == off {
            lemma_entry_at(p, m);
        } else {
            assert(distinct(q)) by {
                assert forall|a: int, b: int| 0 <= a < q.len() && 0 <= b < q.len() && (#[trigger] q[a]).off == (#[trigger] q[b]).off implies a == b by {
                    assert(q[a] == p[a] && q[b] == p[b]);
                }
            }
            lemma_newest_past_a_pack(f, q, off);
            if names_off(p, off) {
                let k = choose|k: int| 0 <= k < p.len() && (#[trigger] p[k]).off == off;
                assert(q[k] == p[k]);
                lemma_entry_at(p, k);
                lemma_entry_at(q, k);
            } else if names_off(q, off) {
                let k = choose|k: int| 0 <= k < q.len() && (#[trigger] q[k]).off == off;
                assert(p[k] == q[k]);
            }
        }
    }
}

/// The reader's walk over the packs answers with the newest entry of the row.
proof fn lemma_read_is_newest(packs: Seq<Seq<Entry>>, off: u32)
    requires
        forall|i: int| 0 <= i < packs.len() ==> distinct(#[trigger] packs[i]),
    ensures
        read(packs, off) == newest(flat(packs), off),
    decreases packs.len(),
{
    if packs.len() > 0 {
        let older = packs.drop_last();
        assert forall|i: int| 0 <= i < older.len() implies distinct(#[trigger] older[i]) by {
            assert(older[i] == packs[i]);
        }
        lemma_read_is_newest(older, off);
        assert(distinct(packs[packs.len() - 1]));
        lemma_newest_past_a_pack(flat(older), packs.last(), off);
    }
}

proof fn lemma_newest_at(f: Seq<Entry>, i: int)
    requires
        is_last(offs_of(f), i),
    ensures
        newest(f, f[i].off) == answer(true, f[i]),
    decreases f.len(),
{
    let m = f.len() - 1;
    if i < m {
        assert(offs_of(f)[m] != offs_of(f)[i]);
        let g = f.drop_last();
        assert forall|j: int| i < j < g.len() implies offs_of(g)[j] != offs_of(g)[i] by {
            assert(offs_of(f)[j] != offs_of(f)[i]);
        }
        lemma_newest_at(g, i);
    }
}

proof fn lemma_newest_of_an_absent_offset(f: Seq<Entry>, off: u32)
    requires
        !names_off(f, off),
    ensures
        newest(f, off) is None,
    decreases f.len(),
{
    if f.len() > 0 {
        assert(f[f.len() - 1].off != off);
        let g = f.drop_last();
        assert(!names_off(g, off)) by {
            if names_off(g, off) {
                let k = choose|k: int| 0 <= k < g.len() && (#[trigger] g[k]).off == off;
                assert(f[k] == g[k]);
            }
        }
        lemma_newest_of_an_absent_offset(g, off);
    }
}

/// A pack of exactly the live entries reads, alone, as the packs it was made from.
proof fn lemma_the_result_reads_the_same(r: Seq<Entry>, f: Seq<Entry>, off: u32)
    requires
        distinct(r),
        holds_the_live(r, f),
    ensures
        read(seq![r], off) == newest(f, off),
{
    assert(seq![r].last() == r);
    assert(seq![r].drop_last() =~= Seq::<Seq<Entry>>::empty());
    assert(read(seq![r].drop_last(), off) is None);
    if names_off(f, off) {
        let i = choose|i: int| 0 <= i < f.len() && (#[trigger] f[i]).off == off;
        lemma_last_exists(offs_of(f), i);
        let j = choose|j: int| i <= j < f.len() && offs_of(f)[j] == offs_of(f)[i] && is_last(offs_of(f), j);
        lemma_newest_at(f, j);
        if live_in(f, j) {
            let k = choose|k: int| 0 <= k < r.len() && #[trigger] r[k] == f[j];
            lemma_entry_at(r, k);
        } else if names_off(r, off) {
            let k = choose|k: int| 0 <= k < r.len() && (#[trigger] r[k]).off == off;
            let l = choose|l: int| #[trigger] live_in(f, l) && f[l] == r[k];
            assert(offs_of(f)[l] == offs_of(f)[j]);
            assert(l == j);
        }
    } else {
        lemma_newest_of_an_absent_offset(f, off);
        if names_off(r, off) {
            let k = choose|k: int| 0 <= k < r.len() && (#[trigger] r[k]).off == off;
            let l = choose|l: int| #[trigger] live_in(f, l) && f[l] == r[k];
            assert(f[l].off == off);
        }
    }
}

/// Packs appended to two lists that read the same leave two lists that read the same.
proof fn lemma_read_under_appended_packs(a: Seq<Seq<Entry>>, b: Seq<Seq<Entry>>, t: Seq<Seq<Entry>>, off: u32)
    requires
        read(a, off) == read(b, off),
    ensures
        read(a + t, off) == read(b + t, off),
    decreases t.len(),
{
    if t.len() == 0 {
        assert(a + t =~= a);
        assert(b + t =~= b);
    } else {
        lemma_read_under_appended_packs(a, b, t.drop_last(), off);
        assert((a + t).drop_last() =~= a + t.drop_last());
        assert((b + t).drop_last() =~= b + t.drop_last());
        assert((a + t).last() == t.last());
        assert((b + t).last() == t.last());
    }
}

/// A compaction changes no read. `cur` is the chunk's list when the swap applies, `old` the list the compaction read (so `cur` is `old` and the packs
/// appended while it ran), `new` what it leaves: nothing if no entry of `old` was live, else one pack of exactly the live ones. Whatever a
/// pack's id stands for (`content`; a result may carry the id of an old pack), every offset reads the same before and after. So a flush that
/// skipped a block because the list it read answers with that block's bytes (or with zeros, for a zero block) is right after the swap too.
pub proof fn thm_a_compaction_changes_no_read(cur: Seq<u64>, old: Seq<u64>, new: Seq<u64>, content: spec_fn(u64) -> Seq<Entry>, off: u32)
    requires
        swap_spec(Some(cur), old, new) is Some,
        forall|i: int| 0 <= i < old.len() ==> distinct(content(#[trigger] old[i])),
        ({
            ||| new.len() == 0 && forall|i: int| !#[trigger] live_in(flat(packs_of(old, content)), i)
            ||| new.len() == 1 && distinct(content(new[0])) && holds_the_live(content(new[0]), flat(packs_of(old, content)))
        }),
    ensures
        read(packs_of(swap_spec(Some(cur), old, new).unwrap(), content), off) == read(packs_of(cur, content), off),
{
    let (o, n) = (packs_of(old, content), packs_of(new, content));
    let t = packs_of(cur.skip(old.len() as int), content);
    let f = flat(o);
    lemma_read_is_newest(o, off);
    if new.len() == 1 {
        assert(n =~= seq![content(new[0])]);
        lemma_the_result_reads_the_same(content(new[0]), f, off);
    } else {
        assert(read(n, off) is None);
        if names_off(f, off) {
            let i = choose|i: int| 0 <= i < f.len() && (#[trigger] f[i]).off == off;
            lemma_last_exists(offs_of(f), i);
            let j = choose|j: int| i <= j < f.len() && offs_of(f)[j] == offs_of(f)[i] && is_last(offs_of(f), j);
            lemma_newest_at(f, j);
            assert(!live_in(f, j));
        } else {
            lemma_newest_of_an_absent_offset(f, off);
        }
    }
    lemma_read_under_appended_packs(n, o, t, off);
    assert(packs_of(cur, content) =~= o + t);
    assert(packs_of(swap_spec(Some(cur), old, new).unwrap(), content) =~= n + t);
}

/// `r` is the row's entries at [`plan`]'s positions `w`, laid out in the order `order` (a permutation).
#[verifier::opaque]
pub open spec fn laid_out(f: Seq<Entry>, w: Seq<usize>, order: Seq<int>, r: Seq<Entry>) -> bool {
    &&& order.len() == w.len()
    &&& r.len() == w.len()
    &&& forall|k: int| 0 <= k < order.len() ==> 0 <= #[trigger] order[k] < w.len()
    &&& forall|a: int, b: int| 0 <= a < order.len() && 0 <= b < order.len() && #[trigger] order[a] == #[trigger] order[b] ==> a == b
    &&& forall|q: int| 0 <= q < w.len() ==> #[trigger] order.contains(q)
    &&& forall|k: int| 0 <= k < r.len() ==> #[trigger] r[k] == f[w[order[k]] as int]
}

proof fn lemma_laid_out_is_live(f: Seq<Entry>, w: Seq<usize>, order: Seq<int>, r: Seq<Entry>, k: int) -> (i: int)
    requires
        lists_live(offs_of(f), comps_of(f), w),
        laid_out(f, w, order, r),
        0 <= k < r.len(),
    ensures
        live_in(f, i),
        f[i] == r[k],
        0 <= order[k] < w.len(),
        i == w[order[k]],
{
    reveal(laid_out);
    w[order[k]] as int
}

proof fn lemma_live_is_laid_out(f: Seq<Entry>, w: Seq<usize>, order: Seq<int>, r: Seq<Entry>, i: int) -> (k: int)
    requires
        f.len() <= usize::MAX,
        lists_live(offs_of(f), comps_of(f), w),
        laid_out(f, w, order, r),
        live_in(f, i),
    ensures
        0 <= k < r.len(),
        r[k] == f[i],
{
    reveal(laid_out);
    assert(w.contains(i as usize));
    let q = choose|q: int| 0 <= q < w.len() && w[q] == i as usize;
    assert(order.contains(q));
    choose|k: int| 0 <= k < order.len() && order[k] == q
}

proof fn lemma_laid_out_once(f: Seq<Entry>, w: Seq<usize>, order: Seq<int>, r: Seq<Entry>, a: int, b: int)
    requires
        lists_live(offs_of(f), comps_of(f), w),
        laid_out(f, w, order, r),
        0 <= a < r.len(),
        0 <= b < r.len(),
        r[a].off == r[b].off,
    ensures
        a == b,
{
    let x = lemma_laid_out_is_live(f, w, order, r, a);
    let y = lemma_laid_out_is_live(f, w, order, r, b);
    assert(offs_of(f)[x] == offs_of(f)[y]);
    assert(x == y);
    let (qa, qb) = (order[a], order[b]);
    if qa < qb {
        assert(w[qa] < w[qb]);
    } else if qb < qa {
        assert(w[qb] < w[qa]);
    }
    reveal(laid_out);
}

/// The pack built from [`plan`]'s positions `w` over the row `f` holds exactly its live entries and names an offset once, in whatever order
/// its writer lays them out.
pub proof fn thm_the_planned_pack_holds_the_live_entries(f: Seq<Entry>, w: Seq<usize>, order: Seq<int>, r: Seq<Entry>)
    requires
        // The row is a slice in memory: a position is a `usize`.
        f.len() <= usize::MAX,
        lists_live(offs_of(f), comps_of(f), w),
        laid_out(f, w, order, r),
    ensures
        distinct(r),
        holds_the_live(r, f),
{
    hide(lists_live);
    assert forall|k: int| 0 <= k < r.len() implies is_live_entry(#[trigger] r[k], f) by {
        let i = lemma_laid_out_is_live(f, w, order, r, k);
        assert(live_in(f, i) && f[i] == r[k]);
    }
    assert forall|i: int| #[trigger] live_in(f, i) implies exists|k: int| 0 <= k < r.len() && #[trigger] r[k] == f[i] by {
        let k = lemma_live_is_laid_out(f, w, order, r, i);
        assert(r[k] == f[i]);
    }
    assert forall|a: int, b: int| 0 <= a < r.len() && 0 <= b < r.len() && (#[trigger] r[a]).off == (#[trigger] r[b]).off implies a == b by {
        lemma_laid_out_once(f, w, order, r, a, b);
    }
}

/// Every entry of a result is live: a compaction of it would find nothing to drop.
pub proof fn thm_a_result_holds_no_dead_entry(r: Seq<Entry>, f: Seq<Entry>)
    requires
        distinct(r),
        holds_the_live(r, f),
    ensures
        dead_count(offs_of(r), comps_of(r), r.len() as int) == 0,
{
    assert forall|k: int| 0 <= k < r.len() implies #[trigger] is_live(offs_of(r), comps_of(r), k) by {
        assert(is_live_entry(r[k], f));
        let i = choose|i: int| #[trigger] live_in(f, i) && f[i] == r[k];
        assert(comps_of(f)[i] != 0);
        assert forall|j: int| k < j < r.len() implies offs_of(r)[j] != offs_of(r)[k] by {
            assert(r[j].off == offs_of(r)[j] && r[k].off == offs_of(r)[k]);
        }
    }
    lemma_none_dead(offs_of(r), comps_of(r), r.len() as int);
}

proof fn lemma_none_dead(offs: Seq<u32>, comp: Seq<u32>, k: int)
    requires
        0 <= k,
        forall|i: int| 0 <= i < k ==> #[trigger] is_live(offs, comp, i),
    ensures
        dead_count(offs, comp, k) == 0,
    decreases k,
{
    if k > 0 {
        lemma_none_dead(offs, comp, k - 1);
        assert(is_live(offs, comp, k - 1));
    }
}

// ---- what the swapped list stops naming ----

/// `list` names `x`.
fn names(list: &[u64], x: u64) -> (b: bool)
    ensures
        b == list@.contains(x),
{
    let mut i: usize = 0;
    while i < list.len()
        invariant
            i <= list.len(),
            forall|j: int| 0 <= j < i ==> list@[j] != x,
        decreases list.len() - i,
    {
        if list[i] == x {
            return true;
        }
        i += 1;
    }
    false
}

/// The packs of the `old` list that the `kept` list (the swapped list: the result, then every pack appended since) does not name. The result
/// can carry the content id of an old pack (`[A, B]` where `B` rewrote every offset of `A` merges to `B`): that pack is in `kept` and is not
/// released. This module names no deletion: the collector decides from every root whether a released pack is still named elsewhere.
#[cfg(not(feature = "mut_compaction_released_keeps_result"))]
pub fn released(old: &[u64], kept: &[u64]) -> (r: Vec<u64>)
    ensures
        forall|x: u64| r@.contains(x) <==> (old@.contains(x) && !kept@.contains(x)),
{
    let mut r: Vec<u64> = Vec::new();
    let mut i: usize = 0;
    while i < old.len()
        invariant
            i <= old.len(),
            forall|x: u64| r@.contains(x) <==> (old@.take(i as int).contains(x) && !kept@.contains(x)),
        decreases old.len() - i,
    {
        let x = old[i];
        let ghost r0 = r@;
        if !names(kept, x) {
            r.push(x);
            proof {
                assert(r@ == r0.push(x));
                assert forall|y: u64| r@.contains(y) <==> (old@.take((i + 1) as int).contains(y) && !kept@.contains(y)) by {
                    lemma_take_push_contains(old@, i as int, y);
                    lemma_push_contains_u64(r0, x, y);
                }
            }
        } else {
            proof {
                assert forall|y: u64| r@.contains(y) <==> (old@.take((i + 1) as int).contains(y) && !kept@.contains(y)) by {
                    lemma_take_push_contains(old@, i as int, y);
                }
            }
        }
        i += 1;
    }
    proof {
        assert(old@.take(old.len() as int) =~= old@);
    }
    r
}

/// Mutation: every pack of the old list is released, the result's included.
#[cfg(feature = "mut_compaction_released_keeps_result")]
pub fn released(old: &[u64], kept: &[u64]) -> (r: Vec<u64>)
    ensures
        forall|x: u64| r@.contains(x) <==> (old@.contains(x) && !kept@.contains(x)),
{
    let mut r: Vec<u64> = Vec::new();
    let mut i: usize = 0;
    while i < old.len()
        invariant
            i <= old.len(),
        decreases old.len() - i,
    {
        r.push(old[i]);
        i += 1;
    }
    r
}

proof fn lemma_push_contains_u64(s: Seq<u64>, a: u64, x: u64)
    ensures
        s.push(a).contains(x) <==> (s.contains(x) || x == a),
{
    if s.contains(x) {
        let i = choose|i: int| 0 <= i < s.len() && s[i] == x;
        assert(s.push(a)[i] == x);
    }
    if x == a {
        assert(s.push(a)[s.len() as int] == a);
    }
    if s.push(a).contains(x) {
        let i = choose|i: int| 0 <= i < s.push(a).len() && s.push(a)[i] == x;
        if i < s.len() {
            assert(s[i] == x);
        }
    }
}

/// The first `i + 1` members of `s` are the first `i` and the next one.
proof fn lemma_take_push_contains(s: Seq<u64>, i: int, x: u64)
    requires
        0 <= i < s.len(),
    ensures
        s.take(i + 1).contains(x) <==> (s.take(i).contains(x) || x == s[i]),
{
    assert(s.take(i + 1) =~= s.take(i).push(s[i]));
    lemma_push_contains_u64(s.take(i), s[i], x);
}

} // verus!
