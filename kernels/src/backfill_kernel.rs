//! Two decisions of the write path's backfill (`BlockHandler::backfill_blocks_in_range`, `backfill_and_write`) that keep a partial write from
//! destroying the rest of its block: whether the store holds a prior image of the block, and whether a write may go on past a block another
//! writer is still materializing.
//!
//! * [`needs_backfill`]: judged over what the pack indexes of the block's chunk show, newest first, observed once per pack (the same
//!   observation the read path's walk makes). The prior image is needed unless every pack's index is cached and none names the block; so
//!   a block a read would take from the store is never zero-filled by a partial write ([`thm_a_block_a_pack_names_is_backfilled_before_a_partial_write`]).
//! * [`clean_wait`]: a block in the `CLEAN` state (claimed by a backfill whose pre-image pwrite has not landed) is waited on until the claim
//!   resolves or the deadline passes (then the write fails); the write never proceeds past a `CLEAN` block ([`thm_a_write_never_proceeds_past_a_clean_block`]).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_dv12_today` (a pack that names the block counts as lacking it
//! when the pack index's lookup raced its insertion), `mut_zc5_clean_wait_ignores_deadline` (the CLEAN wait never times out), `mut_zc6_clean_wait_proceeds_at_deadline` (it goes on past a CLEAN block at the deadline), `mut_fill1_unfilled_lands` ([`fill_verdict`]
//! lets a writer go on over another writer's unfilled `CLEAN` block), `mut_fill2_part_is_whole` ([`covers_whole`] takes a part-covered block for a whole one; `kernels/tests/backfill_slot_wait.rs`).

#[cfg(verus_only)]
use crate::read_locate::{cold_location_spec, Cold};
use crate::flush_kernel::Phase;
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

// ---- the waits of a zero-copy write ----

/// How long a zero-copy write waits for a sibling's promote slot before it fails: a third of the guest block layer's request timeout. The guest's
/// disks (virtio-blk, and NVMe) keep the Linux blk-mq default `rq_timeout` of 30 s (nothing in this repo overrides it: `nvme_core.io_timeout`,
/// `io_timeout` and `rq_timeout` are set nowhere), so a write that waits 10 s and then fails EIO fails before the guest's own timer fires and runs
/// its error handling (reset, abort). The host's ublk device does not time out while the daemon lives (`ublk_drv.c`, `ublk_timeout`: `BLK_EH_RESET_TIMER`).
pub const ZC_SLOT_WAIT_DEADLINE_MS: u64 = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotWait {
    /// No block of the range has its slot held: retry.
    Go,
    /// A slot is held and the deadline has not passed: wait for its release (or for the rest of the deadline).
    Again,
    /// A slot is still held at the deadline: fail the write.
    TimedOut,
}

pub open spec fn slot_wait_spec(held: bool, waited_ms: u64, deadline_ms: u64) -> SlotWait {
    if !held { SlotWait::Go } else if waited_ms < deadline_ms { SlotWait::Again } else { SlotWait::TimedOut }
}

/// A zero-copy write whose promote was refused (`BlockEvicted`) looks again only once no block of its range has its promote slot held: a held slot
/// is a sibling's materialization in flight (the refusal is its, not an eviction's), and a retry before it ends is refused again, so the retries
/// would be spent in microseconds against a fetch that takes milliseconds (`fio_verify_random_cold_wake`: two refusals 9 us apart, then EIO). The
/// wait has its own deadline: past it the write fails (`TimedOut`) rather than hold its pin and the guest's request for as long as the fetch hangs.
#[cfg(not(any(feature = "mut_zc3_slot_wait_proceeds", feature = "mut_zc4_slot_wait_ignores_deadline")))]
pub fn slot_wait(held: bool, waited_ms: u64, deadline_ms: u64) -> (r: SlotWait)
    ensures
        r == slot_wait_spec(held, waited_ms, deadline_ms),
        r is Again <==> (held && waited_ms < deadline_ms),
        r is TimedOut <==> (held && waited_ms >= deadline_ms),
{
    if !held { SlotWait::Go } else if waited_ms < deadline_ms { SlotWait::Again } else { SlotWait::TimedOut }
}

/// Mutation: the retry goes on whatever holds the slot (the hot spin).
#[cfg(feature = "mut_zc3_slot_wait_proceeds")]
pub fn slot_wait(held: bool, waited_ms: u64, deadline_ms: u64) -> (r: SlotWait)
    ensures
        r == slot_wait_spec(held, waited_ms, deadline_ms),
        r is Again <==> (held && waited_ms < deadline_ms),
        r is TimedOut <==> (held && waited_ms >= deadline_ms),
{
    SlotWait::Go
}

/// Mutation: the wait never times out (the deadline is ignored).
#[cfg(feature = "mut_zc4_slot_wait_ignores_deadline")]
pub fn slot_wait(held: bool, waited_ms: u64, deadline_ms: u64) -> (r: SlotWait)
    ensures
        r == slot_wait_spec(held, waited_ms, deadline_ms),
        r is Again <==> (held && waited_ms < deadline_ms),
        r is TimedOut <==> (held && waited_ms >= deadline_ms),
{
    if !held { SlotWait::Go } else { SlotWait::Again }
}

/// A write waits for a block another writer holds (`CLEAN`: a backfill whose pre-image pwrite has not landed) until the claim resolves, and no
/// longer than the deadline, the same `slot_wait` verdict over `is_clean`. Going on without the claim could land the claimant's stale pre-image
/// over the guest's bytes, so past the deadline the write fails (`TimedOut`: EIO, counted) and never proceeds past a `CLEAN` block. Without the
/// deadline the wait lasted as long as the claimant's store fetch, up to the store's request timeout (300 s), ten times the guest's own.
#[cfg(not(any(feature = "mut_zc5_clean_wait_ignores_deadline", feature = "mut_zc6_clean_wait_proceeds_at_deadline")))]
pub fn clean_wait(is_clean: bool, waited_ms: u64, deadline_ms: u64) -> (r: SlotWait)
    ensures
        r == slot_wait_spec(is_clean, waited_ms, deadline_ms),
        r is Go ==> !is_clean,
{
    slot_wait(is_clean, waited_ms, deadline_ms)
}

/// Mutation: the CLEAN wait never times out (the deadline is ignored).
#[cfg(feature = "mut_zc5_clean_wait_ignores_deadline")]
pub fn clean_wait(is_clean: bool, waited_ms: u64, deadline_ms: u64) -> (r: SlotWait)
    ensures
        r == slot_wait_spec(is_clean, waited_ms, deadline_ms),
        r is Go ==> !is_clean,
{
    if !is_clean { SlotWait::Go } else { SlotWait::Again }
}

/// Mutation (safety): at the deadline the write goes on past the block's `CLEAN` claim (the old `mut_dv11_today`).
#[cfg(feature = "mut_zc6_clean_wait_proceeds_at_deadline")]
pub fn clean_wait(is_clean: bool, waited_ms: u64, deadline_ms: u64) -> (r: SlotWait)
    ensures
        r == slot_wait_spec(is_clean, waited_ms, deadline_ms),
        r is Go ==> !is_clean,
{
    if !is_clean || waited_ms >= deadline_ms { SlotWait::Go } else { SlotWait::Again }
}

/// The wait's ranking: the deadline that remains. `Again` only while it is positive.
pub open spec fn slot_wait_rank(waited_ms: u64, deadline_ms: u64) -> int {
    if waited_ms < deadline_ms { deadline_ms as int - waited_ms as int } else { 0 }
}

/// Liveness, under the axiom that the clock advances (FA-clock: `waited_ms` grows without bound): a wait over a slot that never releases ends. Every
/// `Again` has a positive rank, the rank falls as the clock advances, and at rank 0 the verdict is `TimedOut`, never `Again`.
pub proof fn lemma_a_slot_wait_ends(held: bool, w0: u64, w1: u64, deadline_ms: u64)
    requires
        held,
        slot_wait_spec(held, w0, deadline_ms) is Again,
        w1 > w0,
    ensures
        slot_wait_rank(w1, deadline_ms) < slot_wait_rank(w0, deadline_ms),
        slot_wait_rank(w0, deadline_ms) > 0,
        w1 >= deadline_ms ==> slot_wait_spec(held, w1, deadline_ms) is TimedOut,
{
}

pub proof fn thm_a_write_never_proceeds_past_a_clean_block(is_clean: bool, waited_ms: u64, deadline_ms: u64)
    ensures
        slot_wait_spec(is_clean, waited_ms, deadline_ms) is Go <==> !is_clean,
{
}

/// The refusal's partner: the wait ends the moment the block is no longer `CLEAN`, and at the deadline whatever the block is. That the claim on a
/// block does resolve (a materialization claim's guard drops and its fetch has a bounded timeout; a zero-ZC write's claim is committed or released
/// when its I/O completes) is NOT proved here: the deadline is what bounds the wait when it does not.
pub proof fn thm_a_wait_on_a_clean_block_ends(waited_ms: u64, deadline_ms: u64)
    ensures
        slot_wait_spec(false, waited_ms, deadline_ms) is Go,
        waited_ms >= deadline_ms ==> slot_wait_spec(true, waited_ms, deadline_ms) is TimedOut,
{
}

// ---- when a write that covers part of a block may land ----

/// What a writer does with the block it just observed, before it may land bytes that do not cover all of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fill {
    /// The block's other bytes are in the cache file, or are the writer's own claim's to hold: go on.
    Ready,
    /// Another writer's `CLEAN` block, not filled yet: wait for its commit or release ([`clean_wait`]), then observe again.
    Wait,
    /// `NOT_PRESENT`: claim the block and fill it. Whether the claim is won or lost, observe again: a lost claim fills nothing.
    Claim,
}

#[cfg(not(feature = "mut_fill1_unfilled_lands"))]
pub open spec fn fill_spec(st: Phase, mine: bool) -> Fill {
    match st {
        Phase::Dirty | Phase::Syncing => Fill::Ready,
        Phase::Clean => if mine { Fill::Ready } else { Fill::Wait },
        Phase::NotPresent => Fill::Claim,
    }
}

/// Mutation (unfilled lands): a writer goes on over another writer's `CLEAN` block, whose other bytes are not there yet.
#[cfg(feature = "mut_fill1_unfilled_lands")]
pub open spec fn fill_spec(st: Phase, mine: bool) -> Fill {
    match st {
        Phase::Dirty | Phase::Syncing => Fill::Ready,
        Phase::Clean => Fill::Ready,
        Phase::NotPresent => Fill::Claim,
    }
}

/// `st`: the block's phase; `mine`: the writer's own claim made it `CLEAN`. The handler's write, WRITE_ZEROES, trim and zero-copy preparation
/// reach a block they cover only in part through this verdict alone: none goes on over a `NOT_PRESENT` block or another writer's `CLEAN` one.
pub fn fill_verdict(st: Phase, mine: bool) -> (r: Fill)
    ensures
        r == fill_spec(st, mine),
        r == Fill::Ready ==> (st == Phase::Dirty || st == Phase::Syncing || (st == Phase::Clean && mine)),
{
    match st {
        Phase::Dirty | Phase::Syncing => Fill::Ready,
        #[cfg(not(feature = "mut_fill1_unfilled_lands"))]
        Phase::Clean => if mine { Fill::Ready } else { Fill::Wait },
        #[cfg(feature = "mut_fill1_unfilled_lands")]
        Phase::Clean => Fill::Ready,
        Phase::NotPresent => Fill::Claim,
    }
}

// ---- which blocks a write brings whole ----

pub open spec fn whole_spec(offset: u64, len: u64, block_start: u64, block_size: u64) -> bool {
    offset <= block_start && offset + len >= block_start + block_size
}

/// Whether the write of `len` bytes at `offset` brings every byte of the block at `block_start`. Only such a block may be made `CLEAN` with
/// nothing filled into it (the fill's claim, the write path's full-block claim, `WriteCache::pre_write`'s claim): a part-written one keeps
/// bytes the write does not bring.
pub fn covers_whole(offset: u64, len: u64, block_start: u64, block_size: u64) -> (r: bool)
    requires
        offset + len <= u64::MAX,
        block_start + block_size <= u64::MAX,
    ensures
        r == whole_spec(offset, len, block_start, block_size),
{
    #[cfg(not(feature = "mut_fill2_part_is_whole"))]
    {
        offset <= block_start && offset + len >= block_start + block_size
    }
    // Mutation: any block the write touches is taken for one it brings whole.
    #[cfg(feature = "mut_fill2_part_is_whole")]
    {
        offset < block_start + block_size && offset + len > block_start
    }
}

} // verus!
