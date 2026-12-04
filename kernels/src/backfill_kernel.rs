//! Two decisions of the write path's backfill (`BlockHandler::backfill_blocks_in_range`, `backfill_and_write`) that keep a partial write from
//! destroying the rest of its block: whether the store holds a prior image of the block, and whether a write may go on past a block another
//! writer is still materializing.
//!
//! * [`needs_backfill`]: judged over what the pack indexes of the block's chunk show, newest first, observed once per pack (the same
//!   observation the read path's walk makes). The prior image is needed unless every pack's index is cached and none names the block; so
//!   a block a read would take from the store is never zero-filled by a partial write ([`thm_a_block_a_pack_names_is_backfilled_before_a_partial_write`]).
//! * [`clean_wait`]: a block in the `CLEAN` state (claimed by a backfill whose pre-image pwrite has not landed) is waited on until the claim
//!   resolves, with no deadline; the write never proceeds past a `CLEAN` block ([`thm_a_write_never_proceeds_past_a_clean_block`]).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_dv12_today` (a pack that names the block counts as lacking it
//! when the pack index's lookup raced its insertion), `mut_dv11_today` (a wait of 5 s proceeds).

#[cfg(verus_only)]
use crate::read_locate::{cold_location_spec, Cold};
use vstd::prelude::*;

verus! {

/// What one pack index of the block's chunk shows for the block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    /// The pack's index is not cached: it may name the block, so it is assumed to.
    Uncached,
    /// The pack's cached index names the block.
    Names,
    /// The pack's cached index does not name the block.
    Lacks,
}

pub open spec fn needs_spec(probes: Seq<Probe>) -> bool
    decreases probes.len(),
{
    if probes.len() == 0 {
        false
    } else {
        probes[probes.len() - 1] != Probe::Lacks || needs_spec(probes.drop_last())
    }
}

/// Whether the store may hold a prior image of the block: some pack's index names it or is not cached.
#[cfg(not(feature = "mut_dv12_today"))]
pub fn needs_backfill(probes: &[Probe]) -> (r: bool)
    ensures
        r == needs_spec(probes@),
        // A block no pack names is read as zeros, so skipping the backfill is only for such a block.
        !r ==> forall|i: int| 0 <= i < probes@.len() ==> probes@[i] == Probe::Lacks,
{
    let mut i: usize = 0;
    while i < probes.len()
        invariant
            0 <= i <= probes.len(),
            forall|j: int| 0 <= j < i ==> probes@[j] == Probe::Lacks,
        decreases probes.len() - i,
    {
        match probes[i] {
            Probe::Lacks => {},
            _ => {
                proof {
                    lemma_needs_witness(probes@, i as int);
                }
                return true;
            },
        }
        i += 1;
    }
    proof {
        lemma_all_lack(probes@);
    }
    false
}

/// Mutation (today's `handler.rs:507-524`: per pack, `lookup_block` hit counts; else an uncached index counts (`get_entries(..).is_none()`);
/// a cached index the lookup missed, as when its insertion raced or `pack_index_cache.rs:172` `inner.get(..).ok()??` missed, is lacking): a
/// cached index that names the block counts as lacking it.
#[cfg(feature = "mut_dv12_today")]
pub fn needs_backfill(probes: &[Probe]) -> (r: bool)
    ensures
        r == needs_spec(probes@),
        !r ==> forall|i: int| 0 <= i < probes@.len() ==> probes@[i] == Probe::Lacks,
{
    let mut i: usize = 0;
    while i < probes.len()
        invariant
            0 <= i <= probes.len(),
            forall|j: int| 0 <= j < i ==> probes@[j] == Probe::Lacks,
        decreases probes.len() - i,
    {
        match probes[i] {
            Probe::Uncached => {
                proof {
                    lemma_needs_witness(probes@, i as int);
                }
                return true;
            },
            _ => {},
        }
        i += 1;
    }
    false
}

proof fn lemma_needs_witness(probes: Seq<Probe>, i: int)
    requires
        0 <= i < probes.len(),
        probes[i] != Probe::Lacks,
    ensures
        needs_spec(probes),
    decreases probes.len(),
{
    if i < probes.len() - 1 {
        lemma_needs_witness(probes.drop_last(), i);
    }
}

proof fn lemma_all_lack(probes: Seq<Probe>)
    requires
        forall|i: int| 0 <= i < probes.len() ==> probes[i] == Probe::Lacks,
    ensures
        !needs_spec(probes),
    decreases probes.len(),
{
    if probes.len() > 0 {
        lemma_all_lack(probes.drop_last());
    }
}

/// Some probe shows the pack's index naming the block: the read path's `resolved`.
pub open spec fn names_any(probes: Seq<Probe>) -> bool
    decreases probes.len(),
{
    if probes.len() == 0 {
        false
    } else {
        probes[probes.len() - 1] == Probe::Names || names_any(probes.drop_last())
    }
}

proof fn lemma_names_witness(probes: Seq<Probe>, i: int)
    requires
        0 <= i < probes.len(),
        probes[i] == Probe::Names,
    ensures
        names_any(probes),
    decreases probes.len(),
{
    if i < probes.len() - 1 {
        lemma_names_witness(probes.drop_last(), i);
    }
}

proof fn lemma_no_names_when_all_lack(probes: Seq<Probe>)
    requires
        forall|i: int| 0 <= i < probes.len() ==> probes[i] == Probe::Lacks,
    ensures
        !names_any(probes),
    decreases probes.len(),
{
    if probes.len() > 0 {
        lemma_no_names_when_all_lack(probes.drop_last());
    }
}

/// Safety link to the read, over the real probe results: when the backfill is skipped (`!needs_spec(probes)`), no pack names the block, so the
/// read path (`read_locate::cold_location`, whatever the clean cache holds and whatever compressed length) returns zeros for it.
pub proof fn thm_a_skipped_backfill_is_a_block_the_read_returns_as_zeros(probes: Seq<Probe>, comp_length: u32, cached: bool)
    requires
        !needs_spec(probes),
    ensures
        !names_any(probes),
        cold_location_spec(names_any(probes), comp_length, cached) == Cold::Zero,
{
    assert forall|i: int| 0 <= i < probes.len() implies probes[i] == Probe::Lacks by {
        if probes[i] != Probe::Lacks {
            lemma_needs_witness(probes, i);
        }
    }
    lemma_no_names_when_all_lack(probes);
}

/// Liveness partner: a block some pack names is backfilled, and the read of it (with data) is never zeros.
pub proof fn thm_a_block_a_pack_names_is_backfilled_before_a_partial_write(probes: Seq<Probe>, i: int, comp_length: u32, cached: bool)
    requires
        0 <= i < probes.len(),
        probes[i] == Probe::Names,
        comp_length != 0,
    ensures
        needs_spec(probes),
        names_any(probes),
        cold_location_spec(names_any(probes), comp_length, cached) != Cold::Zero,
{
    lemma_needs_witness(probes, i);
    lemma_names_witness(probes, i);
}

// ---- the wait for a CLEAN block ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    /// The block is not `CLEAN`: go on.
    Proceed,
    /// The block is `CLEAN`: its claimant has not committed or released it yet; look again.
    Again,
}

pub open spec fn clean_wait_spec(is_clean: bool, waited_us: u64) -> Wait {
    if is_clean { Wait::Again } else { Wait::Proceed }
}

/// A write waits for a block another writer holds (`CLEAN`) until the claim resolves, with no timeout of its own: going on without the claim
/// could land the claimant's stale pre-image over the guest's bytes, and failing the write would give the guest an EIO for a slow store.
/// `waited_us` is the time spent so far (only a deadline would use it).
#[cfg(not(feature = "mut_dv11_today"))]
pub fn clean_wait(is_clean: bool, waited_us: u64) -> (r: Wait)
    ensures
        r == clean_wait_spec(is_clean, waited_us),
        r is Proceed ==> !is_clean,
{
    if is_clean { Wait::Again } else { Wait::Proceed }
}

/// Mutation (today's `handler.rs:464-473`): after 5 s the wait warns and proceeds.
#[cfg(feature = "mut_dv11_today")]
pub fn clean_wait(is_clean: bool, waited_us: u64) -> (r: Wait)
    ensures
        r == clean_wait_spec(is_clean, waited_us),
        r is Proceed ==> !is_clean,
{
    if is_clean && waited_us < 5_000_000 { Wait::Again } else { Wait::Proceed }
}

pub proof fn thm_a_write_never_proceeds_past_a_clean_block(is_clean: bool, waited_us: u64)
    ensures
        clean_wait_spec(is_clean, waited_us) == Wait::Proceed <==> !is_clean,
{
}

/// Liveness partner, under the fairness axiom AX-claim-resolves: every claim on a block is resolved (committed, or released: the claimant's
/// `ClaimedBlocks` guard drops on every exit, and the S3 fetch under a claim has its own bounded timeout that ends in a release) within
/// `resolves_at_us` of the wait's start, so the block is not `CLEAN` from then on. Then the wait ends: the ranking is `resolves_at_us -
/// waited_us`, which falls by `step_us` on every `Again`, and the verdict at or past `resolves_at_us` is `Proceed`.
pub proof fn thm_a_wait_on_a_clean_block_ends(waited_us: u64, resolves_at_us: u64, step_us: u64)
    requires
        step_us > 0,
        waited_us < resolves_at_us,
        waited_us as int + step_us as int <= u64::MAX as int,
    ensures
        clean_wait_spec(true, waited_us) == Wait::Again,
        resolves_at_us as int - (waited_us as int + step_us as int) < resolves_at_us as int - waited_us as int,
        (waited_us as int + step_us as int >= resolves_at_us as int) ==> clean_wait_spec(false, (waited_us + step_us) as u64) == Wait::Proceed,
{
}

} // verus!
