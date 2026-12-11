//! The decisions of GlideFS's inline compaction (`write_cache/compact.rs`, `VolumeManifest::replace_packs_cas`, the flush scheduler's
//! post-compaction sync), proven with Verus and called verbatim by them. No I/O, no clock.
//!
//! Compaction merges a chunk's delta packs into one base pack. Every decision it takes is one of these:
//!
//! * [`trigger`] / [`dead_exceeds`]: which chunks to compact (pack count over the threshold; or two packs or more, aged past the cooldown,
//!   and a dead-entry ratio over the threshold).
//! * [`merge_newest`], [`plan`]: which entries the result holds. The newest entry of every `chunk_offset` is in the result; a zero block
//!   (`comp_length == 0`) is a tombstone that is kept, not fetched; an empty merge builds no pack.
//! * [`may_upload`], [`hash_matches`]: the result is uploaded only when every live block was fetched, and a fetched block is copied only when
//!   its bytes hash to what the index says.
//! * [`swap_packs`]: the manifest's compare-and-swap. The packs compaction read are replaced only when they are still the head of the
//!   chunk's list; packs appended since stay named.
//! * [`step`]: the phase of one compaction (`Idle`, `Uploaded`, `Swapped`, `Published`) and the action each event takes. The superseded packs
//!   are released to the collector (`ReleaseOld`) only once the stored manifest names the result.
//!
//! Theorems (each `thm_` is a proof fn; the exec fns carry theirs in `ensures`):
//!
//! * No live block is dropped. [`merge_newest`]: the winners are exactly the last occurrence of each offset, so every offset's newest entry
//!   is in the result ([`plan`] puts each winner in exactly one of the tombstones and the fetches). [`swap_packs`]: the result is `new` then
//!   the packs appended since, so every other pack the chunk names stays named.
//! * A superseded pack is released only after the stored manifest names the result: [`thm_release_follows_publish`], over the world of
//!   [`World`] (the stored manifest, the in-memory one, the result object), with another publisher (`OtherPublish`) interleaved anywhere.
//! * A crash at any step is recoverable: [`thm_a_crash_lands_idle`] (the next pass starts from the stored manifest), [`thm_inv_is_preserved`]
//!   (the stored manifest names the old packs or the result at every step and every crash), [`thm_a_fresh_snapshot_swaps`] (the pass that
//!   follows reads the stored list, so its swap applies).
//!
//! Liveness partners (every refusal has one): a pack count over the threshold is always compacted ([`trigger`]); an aged chunk is always
//! evaluated; a dead ratio over the threshold is always compacted ([`dead_exceeds`]); a hash that matches is always copied
//! ([`hash_matches`]); a result with every live block is always uploaded ([`may_upload`]); a swap whose packs are still the head of the list
//! always applies, so a flush that only appended never aborts it ([`thm_an_append_never_aborts_a_swap`], ranking: a swap aborts only when
//! another compaction replaced the list, and each replacement removes a pack from the chunk); a clean pass publishes
//! ([`thm_a_clean_pass_publishes`], ranking: the phase order).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and `cargo test -p glidefs-kernels --features mut_x`):
//! `mut_compaction_drops_newest` (the oldest entry of an offset wins the merge), `mut_compaction_swap_drops_tail` (a swap forgets the packs
//! appended since), `mut_compaction_releases_before_publish` (the superseded packs are released at the swap), `mut_compaction_crash_keeps_phase`
//! (a crash leaves the phase as it was), `mut_compaction_swap_needs_exact_list` (the liveness partner: a swap applies only to the exact list).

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

/// Liveness partners of a skip: a chunk over the threshold is compacted, and an aged chunk is evaluated.
pub proof fn thm_a_skip_is_never_forever(pack_count: int, threshold: int, cooldown: int, idle_age: int)
    ensures
        pack_count > threshold ==> trigger_spec(pack_count, threshold, cooldown, idle_age) == Trigger::Compact,
        (pack_count <= threshold && pack_count >= 2 && idle_age >= cooldown)
            ==> trigger_spec(pack_count, threshold, cooldown, idle_age) == Trigger::EvalDeadRatio,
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
        proof {
            assert(last@.contains_key(k)) by {
                assert(offs@[i as int] == k);
            }
        }
        let ghost w0 = w@;
        if j == i {
            proof {
                assert(is_last(offs@, i as int));
            }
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
        } else {
            proof {
                assert(j < offs.len());
                if is_last(offs@, i as int) {
                    // `j` is the newest entry of `k`: it is not before `i`; and `i` is the newest of `k`: it is not before `j`.
                    assert(offs@[j as int] == k);
                    if j > i {
                        assert(offs@[j as int] != offs@[i as int]);
                    } else {
                        assert(j < i);
                        assert(offs@[i as int] != k);
                    }
                    assert(false);
                }
                assert forall|j2: int| 0 <= j2 < i + 1 && is_last(offs@, j2) implies w@.contains(j2 as usize) by {
                    if j2 == i {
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

/// Entries of the chunk's packs that a newer entry of the same offset supersedes: every entry but each offset's newest.
pub fn dead_entries(offs: &[u32]) -> (n: usize)
    ensures
        n <= offs.len(),
{
    let w = merge_newest(offs);
    proof {
        lemma_ascending_len(w@, offs.len() as int);
    }
    offs.len() - w.len()
}

// ---- when the result is uploaded ----

/// Whether the result may be uploaded: only when every live block of the plan was fetched. (`assembled` is the blocks collected; a fetch that
/// failed ended the compaction before this.)
pub fn may_upload(live: usize, assembled: usize) -> (r: bool)
    ensures
        r == (assembled == live),
{
    assembled == live
}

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

/// The pack list a swap leaves: `new`, then the packs `current` holds past the `old` it read. `None` (the swap aborts, nothing is changed)
/// unless `current` exists and `old` is its head.
#[cfg(not(any(feature = "mut_compaction_swap_drops_tail", feature = "mut_compaction_swap_needs_exact_list")))]
pub fn swap_packs(current: Option<&[u64]>, old: &[u64], new: &[u64]) -> (r: Option<Vec<u64>>)
    ensures
        r is Some <==> (current is Some && old.len() <= current.unwrap().len()
            && forall|i: int| 0 <= i < old.len() ==> current.unwrap()@[i] == old@[i]),
        r is Some ==> r.unwrap()@ == new@ + current.unwrap()@.skip(old.len() as int),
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
        r is Some <==> (current is Some && old.len() <= current.unwrap().len()
            && forall|i: int| 0 <= i < old.len() ==> current.unwrap()@[i] == old@[i]),
        r is Some ==> r.unwrap()@ == new@ + current.unwrap()@.skip(old.len() as int),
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
        r is Some <==> (current is Some && old.len() <= current.unwrap().len()
            && forall|i: int| 0 <= i < old.len() ==> current.unwrap()@[i] == old@[i]),
        r is Some ==> r.unwrap()@ == new@ + current.unwrap()@.skip(old.len() as int),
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

/// Liveness partner of an aborted swap: a flush only appends, and a swap whose `old` is the head of the list is not aborted by an append.
pub proof fn thm_an_append_never_aborts_a_swap(cur: Seq<u64>, old: Seq<u64>, appended: Seq<u64>)
    requires
        old.len() <= cur.len(),
        forall|i: int| 0 <= i < old.len() ==> cur[i] == old[i],
    ensures
        old.len() <= (cur + appended).len(),
        forall|i: int| 0 <= i < old.len() ==> (cur + appended)[i] == old[i],
{
}

/// After a crash the next pass reads the stored list as its snapshot: the swap of a fresh snapshot (`old == current`) always applies.
pub proof fn thm_a_fresh_snapshot_swaps(cur: Seq<u64>)
    ensures
        cur.len() <= cur.len(),
        forall|i: int| 0 <= i < cur.len() ==> cur[i] == cur[i],
{
}

// ---- the phases of one compaction ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Nothing of the compaction is named anywhere.
    Idle,
    /// The result pack is uploaded (or the merge was empty and builds none); no manifest names it.
    Uploaded,
    /// The in-memory manifest names the result in place of the superseded packs; the stored manifest does not yet.
    Swapped,
    /// The stored manifest names the result.
    Published,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// The result is ready: the upload finished (`ok`), or the merge was empty.
    Upload { ok: bool },
    /// The in-memory swap: `applied` when the packs read were still the head of the list.
    Swap { applied: bool },
    /// The manifest sync that follows compaction: `ok` when the store took the PUT.
    Publish { ok: bool },
    /// A flush's manifest PUT landed: the stored manifest is the in-memory one.
    OtherPublish,
    /// The process died: everything in memory is gone.
    Crash,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    /// Swap the in-memory manifest.
    Swap,
    /// Sync the manifest to the store.
    Publish,
    /// The compaction is over and the stored manifest names the result: the superseded packs are unreferenced, the collector may delete them
    /// when it has its grace. The only place that is said.
    ReleaseOld,
    /// Retry the sync (the in-memory manifest keeps the swap).
    RetrySync,
    /// Nothing was named: stop, the next cycle starts again. A result uploaded and not named is an orphan for the collector.
    Abandon,
    /// Start again from the stored manifest.
    Restart,
    /// Nothing to do.
    Nothing,
}

pub open spec fn step_spec(p: Phase, e: Event) -> (Phase, Act) {
    match (p, e) {
        (Phase::Idle, Event::Upload { ok }) => if ok { (Phase::Uploaded, Act::Swap) } else { (Phase::Idle, Act::Abandon) },
        (Phase::Uploaded, Event::Swap { applied }) => if applied { (Phase::Swapped, release_at_swap()) } else { (Phase::Idle, Act::Abandon) },
        (Phase::Swapped, Event::Publish { ok }) => if ok { (Phase::Published, Act::ReleaseOld) } else { (Phase::Swapped, Act::RetrySync) },
        (_, Event::OtherPublish) => (p, Act::Nothing),
        (_, Event::Crash) => (crash_phase(p), Act::Restart),
        _ => (Phase::Idle, Act::Abandon),
    }
}

#[cfg(not(feature = "mut_compaction_releases_before_publish"))]
pub open spec fn release_at_swap() -> Act {
    Act::Publish
}

#[cfg(feature = "mut_compaction_releases_before_publish")]
pub open spec fn release_at_swap() -> Act {
    Act::ReleaseOld
}

#[cfg(not(feature = "mut_compaction_crash_keeps_phase"))]
pub open spec fn crash_phase(p: Phase) -> Phase {
    Phase::Idle
}

#[cfg(feature = "mut_compaction_crash_keeps_phase")]
pub open spec fn crash_phase(p: Phase) -> Phase {
    p
}

/// The one transition. Production folds its events through this and does what the action says.
pub fn step(p: Phase, e: Event) -> (r: (Phase, Act))
    ensures
        r == step_spec(p, e),
{
    match (p, e) {
        (Phase::Idle, Event::Upload { ok }) => if ok { (Phase::Uploaded, Act::Swap) } else { (Phase::Idle, Act::Abandon) },
        (Phase::Uploaded, Event::Swap { applied }) => {
            if applied {
                #[cfg(not(feature = "mut_compaction_releases_before_publish"))]
                { (Phase::Swapped, Act::Publish) }
                #[cfg(feature = "mut_compaction_releases_before_publish")]
                { (Phase::Swapped, Act::ReleaseOld) }
            } else {
                (Phase::Idle, Act::Abandon)
            }
        },
        (Phase::Swapped, Event::Publish { ok }) => if ok { (Phase::Published, Act::ReleaseOld) } else { (Phase::Swapped, Act::RetrySync) },
        (_, Event::OtherPublish) => (p, Act::Nothing),
        (_, Event::Crash) => {
            #[cfg(not(feature = "mut_compaction_crash_keeps_phase"))]
            { (Phase::Idle, Act::Restart) }
            #[cfg(feature = "mut_compaction_crash_keeps_phase")]
            { (p, Act::Restart) }
        },
        _ => (Phase::Idle, Act::Abandon),
    }
}

/// What the stored and in-memory manifests and the object store hold of one compaction (ghost: production tracks only the phase).
pub struct World {
    /// The stored manifest names the superseded packs.
    pub stored_old: bool,
    /// The stored manifest names the result.
    pub stored_res: bool,
    /// The result object exists in the store (an empty merge has no result: its blocks are none).
    pub res_exists: bool,
    /// The in-memory manifest names the result.
    pub mem_res: bool,
}

pub open spec fn valid(p: Phase, e: Event) -> bool {
    match (p, e) {
        (Phase::Idle, Event::Upload { .. }) => true,
        (Phase::Uploaded, Event::Swap { .. }) => true,
        (Phase::Swapped, Event::Publish { .. }) => true,
        (_, Event::OtherPublish) => true,
        (_, Event::Crash) => true,
        _ => false,
    }
}

/// What an event does to the world; an event the phase does not take (the machine abandons) does nothing.
pub open spec fn effect(w: World, p: Phase, e: Event) -> World {
    if !valid(p, e) {
        w
    } else {
        match e {
            Event::Upload { ok } => World { res_exists: w.res_exists || ok, ..w },
            Event::Swap { applied } => if applied { World { mem_res: true, ..w } } else { w },
            Event::Publish { ok } => if ok { World { stored_res: w.mem_res, stored_old: !w.mem_res, ..w } } else { w },
            Event::OtherPublish => World { stored_res: w.mem_res, stored_old: !w.mem_res, ..w },
            Event::Crash => World { mem_res: w.stored_res, ..w },
        }
    }
}

/// The invariant: the stored manifest always names the superseded packs or the result (every live block is reachable from it), a name the
/// manifests hold exists, and the phase says what is named.
pub open spec fn inv(w: World, p: Phase) -> bool {
    &&& w.stored_old || w.stored_res
    &&& w.stored_res ==> w.res_exists
    &&& w.mem_res ==> w.res_exists
    &&& (p is Uploaded ==> w.res_exists)
    &&& (p is Swapped ==> w.mem_res)
    &&& (p is Published ==> w.stored_res && w.mem_res)
}

/// The start: the stored manifest names the packs to be superseded, and nothing else.
pub open spec fn fresh(w: World) -> bool {
    w.stored_old && !w.stored_res && !w.res_exists && !w.mem_res
}

/// Every step, whatever event arrives (a publish by someone else and a crash included), keeps the invariant: the stored manifest never loses
/// a live block.
pub proof fn thm_inv_is_preserved(w: World, p: Phase, e: Event)
    requires
        inv(w, p),
    ensures
        inv(effect(w, p, e), step_spec(p, e).0),
{
}

/// The superseded packs are released only when the stored manifest names the result and no longer the superseded packs.
pub proof fn thm_release_follows_publish(w: World, p: Phase, e: Event)
    requires
        inv(w, p),
        step_spec(p, e).1 is ReleaseOld,
    ensures
        effect(w, p, e).stored_res,
        !effect(w, p, e).stored_old,
{
}

/// A crash at any step lands `Idle`, with the stored manifest intact (naming the superseded packs or the result): the next pass starts from it.
pub proof fn thm_a_crash_lands_idle(w: World, p: Phase)
    requires
        inv(w, p),
    ensures
        step_spec(p, Event::Crash).0 is Idle,
        inv(effect(w, p, Event::Crash), Phase::Idle),
        effect(w, p, Event::Crash).stored_old == w.stored_old,
        effect(w, p, Event::Crash).stored_res == w.stored_res,
{
}

/// A fresh world satisfies the invariant.
pub proof fn thm_fresh_is_inv(w: World)
    requires
        fresh(w),
    ensures
        inv(w, Phase::Idle),
{
}

/// Liveness partner of every `Abandon`: a pass whose upload, swap and publish succeed ends `Published` and releases, whatever the world.
/// Ranking: the phase order `Idle < Uploaded < Swapped < Published`; only a failed upload, an aborted swap or a crash goes back, and each
/// starts the next pass from the stored manifest, whose swap applies (`thm_a_fresh_snapshot_swaps`).
pub proof fn thm_a_clean_pass_publishes()
    ensures
        step_spec(Phase::Idle, Event::Upload { ok: true }) == (Phase::Uploaded, Act::Swap),
        step_spec(Phase::Uploaded, Event::Swap { applied: true }) == (Phase::Swapped, Act::Publish),
        step_spec(Phase::Swapped, Event::Publish { ok: true }) == (Phase::Published, Act::ReleaseOld),
        step_spec(Phase::Swapped, Event::Publish { ok: false }) == (Phase::Swapped, Act::RetrySync),
{
}

} // verus!
