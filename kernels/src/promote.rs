//! The decisions of one block's promote from the flushing file (`CacheInner::promote_syncing_blocks`), as pure functions proven with Verus. A
//! promote is not one step: it reads the block's state, claims the block's promote slot, re-reads the state under the claim, reads the flushing
//! file, and lands the copy. Every decision on that path is one of these functions; the loop in `inner.rs` only carries them out, and the model in
//! `preimage` (`Sys`, `step`) calls the same functions for the same steps, over pages and over any number of writers, backfills and flushes.
//!
//! * [`read_verdict`]: what a promoter does with the state it just read: nothing to promote (`Done`), refuse so the caller re-backfills (`Bail`),
//!   or claim the block (`Claim`). A CLEAN block is another writer's: a sub-block write (`require`) refuses it while its claim is held, and
//!   whenever the promoter has already seen the block in another state (`reread`: a bypassing `NOT_PRESENT` to `CLEAN` took it).
//! * [`claim_attempt`]: the promoter's claim of the slot, one step under the claim map's lock: granted to a free slot, taken over from a
//!   materialization (its landing needs a CLEAN block and the claimed one is not), else refused: the holder is a promoter inside the gate.
//! * [`after_wait`]: what a parked promoter does when the slot's holder released (or the wait timed out): it RE-CHECKS from the top, never
//!   assumes the holder promoted (a holder that found stale zeros promoted nothing).
//! * [`recheck_verdict`]: the state is re-read under the claim; a promoter that read it before another promoter promoted AND wrote, and then won
//!   the free claim, must not copy the flushing pre-image over that write.
//! * [`copy_verdict`]: what to do with the flushing file's bytes. A NOT_PRESENT block's flushing bytes are the store's only if the block was
//!   evicted by THIS flush; an all-zero read of one is a block an earlier flush evicted (its data is in the store), so it is never copied
//!   (`Bail` for a sub-block write, `Skip` for a full-block one). A NOT_PRESENT copy lands only under the promoter's live claim
//!   (`CopyLocked`: a bypassing `NOT_PRESENT` to `CLEAN` invalidates it first), inside the claim map's critical section; a SYNCING block cannot be
//!   bypassed (it is present, and its eviction is drained), so its copy lands outside the lock (`Copy`).
//! * [`evict_admitted`]: an eviction of a SYNCING block runs only with the data-file write lock held (`Drained`): with a writer inside it would
//!   flip a block a promoter claimed (`preimage::thm_x_a_committed_write_is_never_lost` needs it).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red on `preimage::thm_x_a_committed_write_is_never_lost`):
//! `mut_x10_stale_zero_copied`, `mut_x11_waiter_skips_recheck`, `mut_x12_claim_without_recheck`, `mut_x13_copy_ignores_token`,
//! `mut_x14_evict_without_drain`, `mut_x15_reread_clean_proceeds`, `mut_zc1_evict_ignores_pin` (red on the `pinned ==> !r` ensure); each is also red in `kernels/tests/promote.rs`.

use crate::flush_kernel::Phase;
use crate::preimage::{claim_step, CEv, Slot};
use vstd::prelude::*;

verus! {

/// What a promoter does with the state it read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadV {
    /// Nothing to promote: the write goes on.
    Done,
    /// Refuse (`BlockEvicted`): the caller re-backfills from the store.
    Bail,
    /// The block is SYNCING or NOT_PRESENT with a flushing file: claim it.
    Claim,
}

pub open spec fn read_spec(ffp: bool, st: Phase, claimed: bool, require: bool, reread: bool) -> ReadV {
    match st {
        Phase::Clean => if require && (claimed || cfg_reread_clean(reread)) { ReadV::Bail } else { ReadV::Done },
        Phase::Dirty => ReadV::Done,
        _ => if ffp { ReadV::Claim } else if require { ReadV::Bail } else { ReadV::Done },
    }
}

#[cfg(not(feature = "mut_x15_reread_clean_proceeds"))]
pub open spec fn cfg_reread_clean(reread: bool) -> bool {
    reread
}

/// Mutation: a promoter that saw the block in another state goes on over a CLEAN block that is another writer's.
#[cfg(feature = "mut_x15_reread_clean_proceeds")]
pub open spec fn cfg_reread_clean(reread: bool) -> bool {
    false
}

/// `ffp`: there is a flushing file (the promoter cloned it at entry); `st`: the block's state; `claimed`: the block's promote slot is held;
/// `require`: the write is a sub-block one (it needs the block's other bytes); `reread`: the promoter has already read this block once in this call.
pub fn read_verdict(ffp: bool, st: Phase, claimed: bool, require: bool, reread: bool) -> (r: ReadV)
    ensures
        r == read_spec(ffp, st, claimed, require, reread),
        // A promote claims a block only when it has a flushing file and the block is SYNCING or NOT_PRESENT.
        r == ReadV::Claim ==> ffp && (st == Phase::Syncing || st == Phase::NotPresent),
{
    match st {
        Phase::Clean => {
            #[cfg(not(feature = "mut_x15_reread_clean_proceeds"))]
            let again = reread;
            #[cfg(feature = "mut_x15_reread_clean_proceeds")]
            let again = false;
            if require && (claimed || again) { ReadV::Bail } else { ReadV::Done }
        },
        Phase::Dirty => ReadV::Done,
        _ => if ffp { ReadV::Claim } else if require { ReadV::Bail } else { ReadV::Done },
    }
}

pub open spec fn attempt_spec(slot: Option<Slot>, token: u64) -> (Option<Slot>, bool) {
    match slot {
        None => (Some(Slot { token, valid: true, materializing: false }), true),
        Some(s) => if s.materializing {
            (Some(Slot { token, valid: true, materializing: false }), true)
        } else {
            (slot, false)
        },
    }
}

/// The promoter's claim: the slot after it and whether the promoter holds it. A free slot is granted; a slot held by a materialization is taken
/// over (a materialization lands only on a CLEAN block, and the block a promoter claims is SYNCING or NOT_PRESENT, so its landing cannot succeed:
/// waiting for it would park a writer inside the rotation gate behind a landing that needs the gate empty); any other held slot is a promoter's,
/// which is itself inside the gate and descends.
pub fn claim_attempt(slot: Option<Slot>, token: u64) -> (r: (Option<Slot>, bool))
    ensures
        r == attempt_spec(slot, token),
        // A held slot is taken over only from a materialization.
        (slot.is_some() && r.1) ==> slot.unwrap().materializing,
        // The promoter's slot is its own non-materializing one, live, with its token.
        r.1 ==> r.0 == Some(Slot { token, valid: true, materializing: false }),
        // A promoter's slot is never taken over.
        (slot.is_some() && !slot.unwrap().materializing) ==> (r.0 == slot && !r.1),
{
    let (s1, took) = claim_step(slot, CEv::Claim { token, materializing: false });
    if took {
        (s1, true)
    } else {
        let (s2, stole) = claim_step(slot, CEv::Steal { token });
        (s2, stole)
    }
}

/// What a parked promoter does after its wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitV {
    /// Read the state again from the top.
    Recheck,
    /// Refuse (`BlockEvicted`): the wait timed out and the write needs the block's other bytes.
    Bail,
    /// Go on as if the holder had promoted (only the mutation returns this).
    Proceed,
}

#[cfg(not(feature = "mut_x11_waiter_skips_recheck"))]
pub open spec fn wait_spec(released: bool, require: bool) -> WaitV {
    if !released && require { WaitV::Bail } else { WaitV::Recheck }
}

/// Mutation: a released wait goes on without re-reading (the holder may have promoted nothing).
#[cfg(feature = "mut_x11_waiter_skips_recheck")]
pub open spec fn wait_spec(released: bool, require: bool) -> WaitV {
    if !released && require { WaitV::Bail } else if released { WaitV::Proceed } else { WaitV::Recheck }
}

/// `released`: the holder released the slot (the wait did not time out).
pub fn after_wait(released: bool, require: bool) -> (r: WaitV)
    ensures
        r == wait_spec(released, require),
        // The wait ends in a re-read or a refusal, never in going on unpromoted.
        r != WaitV::Proceed,
{
    #[cfg(feature = "mut_x11_waiter_skips_recheck")]
    {
        // The mutation's body returns what its spec says, so the system proof (not this ensures) is what fails.
        return if !released && require { WaitV::Bail } else if released { WaitV::Proceed } else { WaitV::Recheck };
    }
    #[cfg(not(feature = "mut_x11_waiter_skips_recheck"))]
    if !released && require { WaitV::Bail } else { WaitV::Recheck }
}

#[cfg(not(feature = "mut_x12_claim_without_recheck"))]
pub open spec fn recheck_spec(seen: Phase, now: Phase) -> bool {
    seen == now
}

/// Mutation: the state is not re-read under the claim.
#[cfg(feature = "mut_x12_claim_without_recheck")]
pub open spec fn recheck_spec(seen: Phase, now: Phase) -> bool {
    true
}

/// The promoter holds the claim: go on only if the block is in the state it was claimed in.
pub fn recheck_verdict(seen: Phase, now: Phase) -> (r: bool)
    ensures
        r == recheck_spec(seen, now),
{
    #[cfg(not(feature = "mut_x12_claim_without_recheck"))]
    {
        matches!((seen, now), (Phase::NotPresent, Phase::NotPresent) | (Phase::Clean, Phase::Clean) | (Phase::Dirty, Phase::Dirty) | (Phase::Syncing, Phase::Syncing))
    }
    #[cfg(feature = "mut_x12_claim_without_recheck")]
    { true }
}

/// What to do with the flushing file's bytes of a claimed block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyV {
    /// A NOT_PRESENT block whose flushing bytes are zeros, for a sub-block write: refuse, the store has the block.
    Bail,
    /// The same for a full-block write: copy nothing, the write covers every byte.
    Skip,
    /// The claim is no longer live: release it and read the state again.
    Retry,
    /// Copy into the active file inside the claim map's critical section (NOT_PRESENT: only a live claim may land).
    CopyLocked,
    /// Copy into the active file (SYNCING: nothing can bypass it).
    Copy,
}

#[cfg(not(any(feature = "mut_x10_stale_zero_copied", feature = "mut_x13_copy_ignores_token")))]
pub open spec fn copy_spec(seen: Phase, zero: bool, require: bool, live: bool) -> CopyV {
    if seen == Phase::NotPresent {
        if zero {
            if require { CopyV::Bail } else { CopyV::Skip }
        } else if !live {
            CopyV::Retry
        } else {
            CopyV::CopyLocked
        }
    } else {
        CopyV::Copy
    }
}

/// Mutation (stale zero): a NOT_PRESENT block's zero flushing bytes are copied (an earlier flush evicted it; its data is in the store).
#[cfg(feature = "mut_x10_stale_zero_copied")]
pub open spec fn copy_spec(seen: Phase, zero: bool, require: bool, live: bool) -> CopyV {
    if seen == Phase::NotPresent {
        if !live { CopyV::Retry } else { CopyV::CopyLocked }
    } else {
        CopyV::Copy
    }
}

/// Mutation (token): a NOT_PRESENT copy lands whether or not the claim is live (a bypassing write's landed data is overwritten).
#[cfg(feature = "mut_x13_copy_ignores_token")]
pub open spec fn copy_spec(seen: Phase, zero: bool, require: bool, live: bool) -> CopyV {
    if seen == Phase::NotPresent {
        if zero {
            if require { CopyV::Bail } else { CopyV::Skip }
        } else {
            CopyV::CopyLocked
        }
    } else {
        CopyV::Copy
    }
}

/// `seen`: the state the claim was taken in; `zero`: the flushing bytes read are all zero; `require`: a sub-block write; `live`: the promoter's
/// token is the slot's live one (read under the claim map's lock).
pub fn copy_verdict(seen: Phase, zero: bool, require: bool, live: bool) -> (r: CopyV)
    ensures
        r == copy_spec(seen, zero, require, live),
{
    #[cfg(not(any(feature = "mut_x10_stale_zero_copied", feature = "mut_x13_copy_ignores_token")))]
    {
        if matches!(seen, Phase::NotPresent) {
            if zero {
                if require { CopyV::Bail } else { CopyV::Skip }
            } else if !live {
                CopyV::Retry
            } else {
                CopyV::CopyLocked
            }
        } else {
            CopyV::Copy
        }
    }
    #[cfg(feature = "mut_x10_stale_zero_copied")]
    {
        if matches!(seen, Phase::NotPresent) {
            if !live { CopyV::Retry } else { CopyV::CopyLocked }
        } else {
            CopyV::Copy
        }
    }
    #[cfg(feature = "mut_x13_copy_ignores_token")]
    {
        if matches!(seen, Phase::NotPresent) {
            if zero {
                if require { CopyV::Bail } else { CopyV::Skip }
            } else {
                CopyV::CopyLocked
            }
        } else {
            CopyV::Copy
        }
    }
}

#[cfg(not(any(feature = "mut_x14_evict_without_drain", feature = "mut_zc1_evict_ignores_pin")))]
pub open spec fn evict_spec(write_locked: bool, covered: bool, pinned: bool) -> bool {
    write_locked && covered && !pinned
}

/// Mutation: an eviction runs whether or not the data-file write lock is held (a writer may be inside the gate).
#[cfg(feature = "mut_x14_evict_without_drain")]
pub open spec fn evict_spec(write_locked: bool, covered: bool, pinned: bool) -> bool {
    covered && !pinned
}

/// Mutation: an eviction takes a block a zero-copy write is preparing (the flusher wins the race the pin exists to close).
#[cfg(feature = "mut_zc1_evict_ignores_pin")]
pub open spec fn evict_spec(write_locked: bool, covered: bool, pinned: bool) -> bool {
    write_locked && covered
}

/// A block's pin count: zero-copy writes preparing it. Taking a pin raises it (saturating), dropping one lowers it; the block is pinned while it is
/// above zero, so two overlapping writes hold the block until BOTH have dropped theirs.
pub open spec fn pin_up_spec(n: u32) -> u32 {
    if n == u32::MAX { n } else { (n + 1) as u32 }
}

pub open spec fn pin_down_spec(n: u32) -> u32 {
    if n == 0 { 0 } else { (n - 1) as u32 }
}

pub open spec fn pinned_spec(n: u32) -> bool {
    n > 0
}

pub fn pin_up(n: u32) -> (r: u32)
    ensures
        r == pin_up_spec(n),
        r >= 1,
{
    if n == u32::MAX { n } else { n + 1 }
}

pub fn pin_down(n: u32) -> (r: u32)
    ensures
        r == pin_down_spec(n),
{
    if n == 0 { 0 } else { n - 1 }
}

pub fn is_pinned(n: u32) -> (r: bool)
    ensures
        r == pinned_spec(n),
{
    n > 0
}

/// Two overlapping writes: the block stays pinned after the first drops, and is free after the second.
pub proof fn lemma_a_two_overlapping_pins_hold_until_both_drop(n: u32)
    requires
        n == 0,
    ensures
        pinned_spec(pin_down_spec(pin_up_spec(pin_up_spec(n)))),
        !pinned_spec(pin_down_spec(pin_down_spec(pin_up_spec(pin_up_spec(n))))),
{
}

/// `write_locked`: the data-file write lock is held (`Drained`), so no writer is inside the gate; `covered`: the flush's manifest names the
/// block's upload; `pinned`: a zero-copy write is preparing the block (`zc_prepare_write` pins its range from before its first state read until
/// its promote has landed under the gate). An eviction is admitted only when the lock is held, the block is covered and it is not pinned: a
/// pinned block stays SYNCING (the not-covered path of `flush_kernel`), its flushing file stays, and the write's promote copies it back.
pub fn evict_admitted(write_locked: bool, covered: bool, pinned: bool) -> (r: bool)
    ensures
        r == evict_spec(write_locked, covered, pinned),
        // A pinned block is never evicted: the write that pinned it never loses it to the flusher.
        pinned ==> !r,
{
    #[cfg(not(any(feature = "mut_x14_evict_without_drain", feature = "mut_zc1_evict_ignores_pin")))]
    { write_locked && covered && !pinned }
    #[cfg(feature = "mut_x14_evict_without_drain")]
    { covered && !pinned }
    #[cfg(feature = "mut_zc1_evict_ignores_pin")]
    { write_locked && covered }
}

} // verus!
