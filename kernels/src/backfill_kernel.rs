//! Two decisions of the write path's backfill (`BlockHandler::backfill_blocks_in_range`, `backfill_and_write`) that keep a partial write from
//! destroying the rest of its block: whether the store holds a prior image of the block, and whether a write may go on past a block another
//! writer is still materializing.
//!
//! * [`needs_backfill`]: judged over what the pack indexes of the block's chunk show, newest first, observed once per pack (the same
//!   observation the read path's walk makes). The prior image is needed unless every pack's index is cached and none names the block; so
//!   a block a read would take from the store is never zero-filled by a partial write ([`thm_a_block_a_pack_names_is_backfilled_before_a_partial_write`]).
//! * [`clean_wait`]: a block in the `CLEAN` state (claimed by a backfill whose pre-image pwrite has not landed) is waited on while the wait
//!   is under its budget; the write never proceeds past a `CLEAN` block ([`thm_a_write_never_proceeds_past_a_clean_block`]).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_dv12_today` (a pack that names the block counts as lacking it
//! when the pack index's lookup raced its insertion), `mut_dv11_today` (a wait past its budget proceeds).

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

/// Mutation (today's `handler.rs:507`: `lookup_block` first, and a cached index it missed is taken as lacking the block): a pack that names the
/// block counts as lacking it.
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

/// The row's whole text: a partial write skips the store's prior image of its block only when every pack's index is cached and none names the
/// block, and then the read path finds zeros for the block (`read_locate::cold_location`); a block some pack's index names is backfilled.
pub proof fn thm_a_block_a_pack_names_is_backfilled_before_a_partial_write(probes: Seq<Probe>, i: int, comp_length: u32, cached: bool)
    requires
        0 <= i < probes.len(),
        probes[i] == Probe::Names,
    ensures
        needs_spec(probes),
{
    lemma_needs_witness(probes, i);
}

/// Safety link to the read: the block is not backfilled only when no pack names it, which is exactly when the read resolves nothing and
/// returns zeros.
pub proof fn thm_a_skipped_backfill_is_a_block_the_read_returns_as_zeros(probes: Seq<Probe>, comp_length: u32, cached: bool)
    requires
        !needs_spec(probes),
    ensures
        forall|i: int| 0 <= i < probes.len() ==> probes[i] == Probe::Lacks,
        cold_location_spec(false, comp_length, cached) == Cold::Zero,
{
    assert forall|i: int| 0 <= i < probes.len() implies probes[i] == Probe::Lacks by {
        if probes[i] != Probe::Lacks {
            lemma_needs_witness(probes, i);
        }
    }
}

// ---- the wait for a CLEAN block ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    /// The block is not `CLEAN`: go on.
    Proceed,
    /// The block is `CLEAN` and the wait is under budget: wait and look again.
    Again,
    /// The block is still `CLEAN` after the budget: fail the write; never write past it.
    GiveUp,
}

pub open spec fn clean_wait_spec(is_clean: bool, waited_us: u64, budget_us: u64) -> Wait {
    if !is_clean {
        Wait::Proceed
    } else if waited_us < budget_us {
        Wait::Again
    } else {
        Wait::GiveUp
    }
}

#[cfg(not(feature = "mut_dv11_today"))]
pub fn clean_wait(is_clean: bool, waited_us: u64, budget_us: u64) -> (r: Wait)
    ensures
        r == clean_wait_spec(is_clean, waited_us, budget_us),
        r is Proceed ==> !is_clean,
{
    if !is_clean {
        Wait::Proceed
    } else if waited_us < budget_us {
        Wait::Again
    } else {
        Wait::GiveUp
    }
}

/// Mutation (today's `handler.rs:464`): a wait past its budget warns and proceeds.
#[cfg(feature = "mut_dv11_today")]
pub fn clean_wait(is_clean: bool, waited_us: u64, budget_us: u64) -> (r: Wait)
    ensures
        r == clean_wait_spec(is_clean, waited_us, budget_us),
        r is Proceed ==> !is_clean,
{
    if !is_clean || waited_us >= budget_us {
        Wait::Proceed
    } else {
        Wait::Again
    }
}

pub proof fn thm_a_write_never_proceeds_past_a_clean_block(is_clean: bool, waited_us: u64, budget_us: u64)
    ensures
        clean_wait_spec(is_clean, waited_us, budget_us) == Wait::Proceed <==> !is_clean,
{
}

/// Liveness partner: each look at a `CLEAN` block under budget waits a positive step, so the wait ends in a verdict: the ranking is the budget
/// left (`budget_us - waited_us`), which falls by the step on each `Again`; at zero the verdict is `GiveUp`.
pub proof fn thm_a_wait_on_a_clean_block_ends(waited_us: u64, budget_us: u64, step_us: u64)
    requires
        step_us > 0,
        waited_us < budget_us,
        waited_us as int + step_us as int <= u64::MAX as int,
    ensures
        clean_wait_spec(true, waited_us, budget_us) == Wait::Again,
        budget_us as int - (waited_us as int + step_us as int) < budget_us as int - waited_us as int,
        (waited_us as int + step_us as int >= budget_us as int)
            ==> clean_wait_spec(true, (waited_us + step_us) as u64, budget_us) == Wait::GiveUp,
{
}

} // verus!
