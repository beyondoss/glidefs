//! The decisions of GlideFS's inline compaction (`write_cache/compact.rs`, `VolumeManifest::replace_packs_cas`), proven with Verus and called
//! verbatim by them. No I/O, no clock.
//!
//! Compaction merges a chunk's delta packs into one base pack. The decisions in this module:
//!
//! * [`trigger`] / [`dead_exceeds`]: which chunks to compact (pack count over the threshold; or two packs or more, aged past the cooldown,
//!   and a dead-entry ratio over the threshold). [`dead_entries`] counts the superseded entries.
//! * [`merge_newest`], [`plan`]: which entries the result holds. The newest entry of every `chunk_offset` is in the result; a zero block
//!   (`comp_length == 0`) is a tombstone that is kept, not fetched; an empty merge builds no pack.
//! * [`hash_matches`]: a fetched block is copied into the result only when its bytes hash to what the index says.
//! * [`swap_packs`]: the manifest's compare-and-swap. The packs compaction read are replaced only when they are still the head of the chunk's
//!   list; packs appended since stay named. [`released`]: the packs of the old list that the swapped list no longer names.
//!
//! What is proven (each `thm_` is a proof fn; the exec fns carry theirs in `ensures`), for every input and with no bound:
//!
//! * No live block is dropped. [`merge_newest`]: the winners are exactly the last occurrence of each offset, so every offset's newest entry
//!   is in the result; [`plan`] puts each winner in exactly one of the tombstones and the fetches. [`swap_packs`] is `swap_spec`: the swapped
//!   list is `new` then the packs appended since, so every pack the chunk names beyond the ones read stays named
//!   ([`thm_a_swap_keeps_every_pack_appended_since`]).
//! * [`released`] is exactly the packs of the old list that the swapped list does not name (`released_spec`). A result may carry the content
//!   id of an old pack (the merge of `[A, B]` where `B` rewrote every offset of `A` is `B`): that pack is in the swapped list and not in
//!   `released`.
//! * [`dead_entries`] is the number of entries a newer entry of the same offset supersedes (`dead_count`).
//!
//! What is NOT proven here: when a pack may be deleted. The kernel names which packs this volume's manifest stops naming; whether a pack is
//! still named by a snapshot, a fork child or a tag is decided by the collector from every root (`gc_liveness`), never by this module.
//! Compaction itself deletes nothing.
//!
//! Liveness partners (each refusal has one). The fairness axioms are named; a ranking is the quantity that falls:
//! * a chunk over the pack threshold is compacted, whatever the cooldown ([`thm_a_skip_ends`]); a chunk behind the cooldown is evaluated
//!   once `cooldown - idle_age` cycles have passed. Axiom `A-cycles`: each flush cycle that does not write the chunk raises its `idle_age`
//!   by one. Ranking: `cooldown - idle_age`.
//! * a dead ratio over the threshold is compacted and one at or below it is not ([`dead_exceeds`] is an iff); a hash that is equal is
//!   copied and one that differs is refused ([`hash_matches`] is an iff). These two verdicts are total functions of their inputs: no state to
//!   rank.
//! * a swap is refused only when the chunk's list no longer starts with the packs read (`swap_spec` is `None` exactly then). Appends never
//!   refuse it ([`thm_an_append_never_aborts_a_swap`]) and a fresh snapshot of the list always applies ([`thm_a_fresh_snapshot_swaps`]).
//!   Axiom `A-single-compactor`: one compaction of a chunk is in flight at a time (the flush scheduler awaits `compact_if_needed`, one
//!   `compact_chunk` per chunk). Under it every refusal comes from the chunk having vanished and the retry reads a fresh snapshot; ranking:
//!   the number of other swaps in flight, 0.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and `cargo test -p glidefs-kernels --features mut_x`):
//! `mut_compaction_drops_newest` (the oldest entry of an offset wins the merge), `mut_compaction_swap_drops_tail` (a swap forgets the packs
//! appended since), `mut_compaction_swap_needs_exact_list` (the liveness partner: a swap applies only to the exact list),
//! `mut_compaction_dead_entries_zero` (no entry is ever dead), `mut_compaction_released_keeps_result` (a pack the result carries is released).

use std::collections::HashMap;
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

/// The plan holds, at or after position `i`, the newest entry of `i`'s offset: a zero block among the tombstones, any other among the fetches.
pub open spec fn planned(offs: Seq<u32>, comp: Seq<u32>, tomb: Seq<usize>, fetch: Seq<usize>, i: int) -> bool {
    exists|j: int| #![trigger offs[j]] i <= j < offs.len() && offs[j] == offs[i]
        && ((tomb.contains(j as usize) && comp[j] == 0) || (fetch.contains(j as usize) && comp[j] != 0))
}

/// A merge's plan: the winners that are zero blocks (kept as tombstones, nothing to fetch) and the winners to fetch from their source pack.
/// Both hold positions into the flattened entries.
pub struct Plan {
    pub tombstones: Vec<usize>,
    pub fetches: Vec<usize>,
}

impl Plan {
    /// Live blocks in the result.
    pub fn live(&self) -> (n: usize)
        requires
            self.tombstones.len() + self.fetches.len() <= usize::MAX,
        ensures
            n == self.tombstones.len() + self.fetches.len(),
    {
        self.tombstones.len() + self.fetches.len()
    }
}

/// The plan of a chunk whose entries have the offsets `offs` and compressed lengths `comp` (`comp[i] == 0` is a zero block). Every offset's
/// newest entry is in the plan exactly once: a zero block among the tombstones, any other among the fetches. A plan of nothing builds no pack.
pub fn plan(offs: &[u32], comp: &[u32]) -> (p: Plan)
    requires
        offs.len() == comp.len(),
    ensures
        forall|k: int| 0 <= k < p.tombstones.len() ==> is_last(offs@, p.tombstones@[k] as int) && comp@[p.tombstones@[k] as int] == 0,
        forall|k: int| 0 <= k < p.fetches.len() ==> is_last(offs@, p.fetches@[k] as int) && comp@[p.fetches@[k] as int] != 0,
        forall|i: int| 0 <= i < offs.len() ==> #[trigger] planned(offs@, comp@, p.tombstones@, p.fetches@, i),
        p.tombstones.len() + p.fetches.len() == 0 <==> offs.len() == 0,
        p.tombstones.len() + p.fetches.len() <= offs.len(),
{
    let w = merge_newest(offs);
    let mut tombstones: Vec<usize> = Vec::new();
    let mut fetches: Vec<usize> = Vec::new();
    let mut k: usize = 0;
    while k < w.len()
        invariant
            k <= w.len(),
            offs.len() == comp.len(),
            forall|q: int| 0 <= q < w.len() ==> is_last(offs@, w@[q] as int),
            forall|q: int| 0 <= q < w.len() - 1 ==> #[trigger] w@[q] < w@[q + 1],
            forall|q: int| 0 <= q < tombstones.len() ==> is_last(offs@, tombstones@[q] as int) && comp@[tombstones@[q] as int] == 0,
            forall|q: int| 0 <= q < fetches.len() ==> is_last(offs@, fetches@[q] as int) && comp@[fetches@[q] as int] != 0,
            forall|q: int| 0 <= q < k ==> (tombstones@.contains(w@[q]) && comp@[w@[q] as int] == 0)
                || (fetches@.contains(w@[q]) && comp@[w@[q] as int] != 0),
            tombstones.len() + fetches.len() == k,
        decreases w.len() - k,
    {
        let i = w[k];
        assert(is_last(offs@, i as int));
        let ghost t0 = tombstones@;
        let ghost f0 = fetches@;
        if comp[i] == 0 {
            tombstones.push(i);
            proof {
                lemma_push_contains(t0, i);
                lemma_push_contains(f0, i);
                assert(fetches@ == f0);
                assert forall|q: int| 0 <= q < k + 1 implies (tombstones@.contains(w@[q]) && comp@[w@[q] as int] == 0)
                    || (fetches@.contains(w@[q]) && comp@[w@[q] as int] != 0) by {
                    if q == k {
                        assert(w@[q] == i);
                        assert(tombstones@ == t0.push(i));
                        lemma_push_has(t0, i);
                        assert(t0.push(i).contains(i));
                    } else {
                        assert(q < k);
                        assert((t0.contains(w@[q]) && comp@[w@[q] as int] == 0) || (f0.contains(w@[q]) && comp@[w@[q] as int] != 0));
                    }
                }
            }
        } else {
            fetches.push(i);
            proof {
                lemma_push_contains(t0, i);
                lemma_push_contains(f0, i);
                assert(tombstones@ == t0);
                assert forall|q: int| 0 <= q < k + 1 implies (tombstones@.contains(w@[q]) && comp@[w@[q] as int] == 0)
                    || (fetches@.contains(w@[q]) && comp@[w@[q] as int] != 0) by {
                    if q == k {
                        assert(w@[q] == i);
                        assert(fetches@ == f0.push(i));
                        lemma_push_has(f0, i);
                        assert(f0.push(i).contains(i));
                    } else {
                        assert(q < k);
                        assert((t0.contains(w@[q]) && comp@[w@[q] as int] == 0) || (f0.contains(w@[q]) && comp@[w@[q] as int] != 0));
                    }
                }
            }
        }
        k += 1;
    }
    proof {
        assert forall|i: int| 0 <= i < offs.len() implies #[trigger] planned(offs@, comp@, tombstones@, fetches@, i) by {
            assert(newest_in(offs@, w@, i));
            let q = choose|q: int| 0 <= q < w.len() && #[trigger] w@[q] >= i && offs@[w@[q] as int] == offs@[i];
            let j = w@[q] as int;
            assert(is_last(offs@, j));
            assert(offs@[j] == offs@[i]);
            assert(w@.contains(j as usize) || true);
        }
        if offs.len() == 0 {
            if w.len() > 0 {
                assert(is_last(offs@, w@[0] as int));
            }
            assert(w.len() == 0);
        } else {
            assert(w.len() > 0) by {
                if w.len() == 0 {
                    assert(newest_in(offs@, w@, 0));
                    let q = choose|q: int| 0 <= q < w.len() && #[trigger] w@[q] >= 0 && offs@[w@[q] as int] == offs@[0];
                    assert(false);
                }
            }
        }
        // Winners have distinct, ascending positions below `offs.len()`: there are at most that many.
        lemma_ascending_len(w@, offs.len() as int);
    }
    Plan { tombstones, fetches }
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

/// In an ascending sequence of naturals each member is at least its position.
proof fn lemma_ascending_ge(s: Seq<usize>, k: int)
    requires
        forall|k: int| 0 <= k < s.len() - 1 ==> #[trigger] s[k] < s[k + 1],
        0 <= k < s.len(),
    ensures
        s[k] >= k,
    decreases k,
{
    if k > 0 {
        lemma_ascending_ge(s, k - 1);
        assert(s[k - 1] < s[k]);
    }
}

/// A pushed member is a member.
proof fn lemma_push_has(s: Seq<usize>, a: usize)
    ensures
        s.push(a).contains(a),
{
    let n = s.len() as int;
    assert(s.push(a)[n] == a);
    assert(0 <= n < s.push(a).len());
}

/// An ascending sequence of naturals below `n` has at most `n` of them.
proof fn lemma_ascending_len(s: Seq<usize>, n: int)
    requires
        0 <= n,
        forall|k: int| 0 <= k < s.len() ==> s[k] < n,
        forall|k: int| 0 <= k < s.len() - 1 ==> #[trigger] s[k] < s[k + 1],
    ensures
        s.len() <= n,
{
    if s.len() > 0 {
        let m = s.len() - 1;
        lemma_ascending_ge(s, m);
        assert(s[m] >= m);
        assert(s[m] < n);
    }
}

/// The entries among the first `k` that a newer entry of the same offset supersedes (every entry that is not the newest of its offset).
pub open spec fn dead_count(offs: Seq<u32>, k: int) -> int
    decreases k,
{
    if k <= 0 {
        0
    } else {
        dead_count(offs, k - 1) + if is_last(offs, k - 1) { 0int } else { 1int }
    }
}

/// Entries of the chunk's packs that a newer entry of the same offset supersedes.
#[cfg(not(feature = "mut_compaction_dead_entries_zero"))]
pub fn dead_entries(offs: &[u32]) -> (n: usize)
    ensures
        n as int == dead_count(offs@, offs.len() as int),
        n <= offs.len(),
{
    let last = last_map(offs);
    let mut n: usize = 0;
    let mut i: usize = 0;
    while i < offs.len()
        invariant
            i <= offs.len(),
            n <= i,
            n as int == dead_count(offs@, i as int),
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
        if *last.get(&k).unwrap() != i {
            n += 1;
        }
        i += 1;
    }
    n
}

/// Mutation: no entry is ever dead, so the dead-ratio trigger never fires.
#[cfg(feature = "mut_compaction_dead_entries_zero")]
pub fn dead_entries(offs: &[u32]) -> (n: usize)
    ensures
        n as int == dead_count(offs@, offs.len() as int),
        n <= offs.len(),
{
    0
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
            if !is_head(cur, old) {
                return None;
            }
            let mut merged: Vec<u64> = Vec::new();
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
