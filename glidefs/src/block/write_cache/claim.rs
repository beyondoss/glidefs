//! The only way a block becomes CLEAN, and the only way it stops being CLEAN without a commit.
//!
//! CLEAN means "claimed, data not committed": every later writer of the block waits for the commit
//! (`backfill_kernel::clean_wait`, to its deadline). So a CLEAN block must never outlive the I/O or fetch that
//! made it. This module makes that a property of the types:
//!
//! * [`ClaimCap`] can be constructed only here, and `SparseStateMap::try_set_present_with` (the NOT_PRESENT to
//!   CLEAN CAS) takes one; `SparseStateMap::cas` refuses a CLEAN target outside tests. Nothing else can
//!   make a block CLEAN.
//! * [`ClaimSet`] is the only holder of a `ClaimCap`, and its fields are private. Every CLEAN it makes is
//!   recorded with an owner id (`CacheInner::make_clean`). Dropping the set (normal exit, early return, a
//!   cancelled future, an unwinding panic) gives each block back (CLEAN to NOT_PRESENT) if the set's owner id
//!   is still the block's live owner (`claim_kernel::release_verdict`); a set `settle`d as committed gives
//!   nothing back, its blocks being DIRTY.
//!
//! Under `panic = abort` a panic ends the process and a restart loads no CLEAN block (`SparseStateMap::restore`).
//!
//! ```compile_fail
//! // A capability cannot be built outside this module.
//! let _ = glidefs::block::write_cache::ClaimCap(());
//! ```
//!
//! ```compile_fail
//! // The NOT_PRESENT to CLEAN transition needs that capability: there is no capability-free way to call it.
//! fn make_clean(map: &glidefs::block::block_map::SparseStateMap) {
//!     map.try_set_present(0);
//! }
//! ```
//!
//! ```compile_fail
//! // A claim set cannot be assembled from outside: its fields are private.
//! fn forge(set: glidefs::block::write_cache::ClaimSet) {
//!     let _ = set.owned;
//! }
//! ```

use super::inner::{CacheInner, ClaimToken};
use super::WriteCache;
use crate::block::state::Active;
use glidefs_kernels::claim_kernel::{Fate, GiveBack, cache_write_fate, release_verdict, zc_write_fate};
use std::sync::Arc;

/// Proof that the holder is a [`ClaimSet`]: required to make a block CLEAN. Constructible only in this module.
pub struct ClaimCap(());

impl ClaimCap {
    /// Test-only: raw state-map tests make CLEAN blocks directly.
    #[cfg(any(test, feature = "loom"))]
    pub(crate) fn for_tests() -> Self {
        ClaimCap(())
    }
}

/// The CLEAN blocks one write or fetch holds. See the module docs.
#[must_use = "dropping a ClaimSet releases its blocks"]
pub struct ClaimSet {
    inner: Arc<CacheInner>,
    owned: smallvec::SmallVec<[(usize, u64); 8]>,
    /// Set by `settle*` when the write committed: the blocks are DIRTY and are not touched on drop.
    committed: std::cell::Cell<bool>,
    cap: ClaimCap,
}

/// The blocks one zero-copy write is preparing, pinned against eviction until this drops (see `CacheInner::zc_pins`).
#[must_use = "dropping a ZcPin unpins its blocks"]
pub struct ZcPin {
    inner: Arc<CacheInner>,
    blocks: std::ops::RangeInclusive<usize>,
}

/// Test-only: a promote slot held until dropped.
#[cfg(any(test, feature = "test-utils"))]
pub struct ZcSlotHold {
    inner: Arc<CacheInner>,
    idx: usize,
    token: super::inner::ClaimToken,
}

#[cfg(any(test, feature = "test-utils"))]
impl Drop for ZcSlotHold {
    fn drop(&mut self) {
        self.inner.promote_claim.release_token(self.idx, self.token);
    }
}

impl Drop for ZcPin {
    fn drop(&mut self) {
        let mut pins = self.inner.zc_pins.lock();
        for idx in self.blocks.clone() {
            if let std::collections::hash_map::Entry::Occupied(mut e) = pins.entry(idx) {
                let n = glidefs_kernels::promote::pin_down(*e.get());
                if glidefs_kernels::promote::is_pinned(n) {
                    *e.get_mut() = n;
                } else {
                    e.remove();
                }
            }
        }
    }
}

impl WriteCache<Active> {
    /// Pin the blocks `[offset, offset + length)` covers against eviction, from now until the pin drops. Take it BEFORE the first read of their
    /// state: an eviction that ran before the pin is seen as a state (`BlockEvicted`, one re-backfill), and none can run after it.
    pub fn zc_pin(&self, offset: u64, length: u64) -> ZcPin {
        let bs = self.inner.config.block_size as u64;
        let first = (offset / bs) as usize;
        let last = ((offset + length.max(1) - 1) / bs) as usize;
        let last = last.min(self.inner.num_blocks.saturating_sub(1));
        let mut pins = self.inner.zc_pins.lock();
        for idx in first..=last {
            let n = pins.entry(idx).or_insert(0);
            *n = glidefs_kernels::promote::pin_up(*n);
        }
        ZcPin { inner: Arc::clone(&self.inner), blocks: first..=last }
    }

    /// Some block of `[offset, offset + length)` has its promote slot held (a sibling's materialization in flight, or a promoter).
    pub fn zc_range_slot_held(&self, offset: u64, length: u64) -> bool {
        let bs = self.inner.config.block_size as u64;
        let first = (offset / bs) as usize;
        let last = (((offset + length.max(1) - 1) / bs) as usize).min(self.inner.num_blocks.saturating_sub(1));
        (first..=last).any(|idx| self.inner.promote_claim.with_presence(idx, |held| held))
    }

    /// Woken whenever a promote slot is released (a sibling's materialization or a promoter finished).
    pub fn zc_slot_released(&self) -> &tokio::sync::Notify {
        self.inner.promote_claim.released_async()
    }

    /// Test-only: hold block `idx`'s promote slot as a sibling's materialization would, until the guard drops.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn hold_promote_slot_for_test(&self, idx: usize) -> Option<ZcSlotHold> {
        let token = self.inner.promote_claim.claim_promote(idx)?;
        Some(ZcSlotHold { inner: Arc::clone(&self.inner), idx, token })
    }

    /// Test-only: force block `idx` NOT_PRESENT, as a flush eviction that ran before a write's pin was seen would leave it.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn evict_for_test(&self, idx: usize) {
        let cur = self.inner.state_map.get(idx);
        let _ = self.inner.state_map.cas(idx, cur, crate::block::block_map::SparseBlockState::NOT_PRESENT);
    }

    /// An empty claim set for one write.
    pub fn claim_set(&self) -> ClaimSet {
        ClaimSet {
            inner: Arc::clone(&self.inner),
            owned: smallvec::SmallVec::new(),
            committed: std::cell::Cell::new(false),
            cap: ClaimCap(()),
        }
    }
}

impl ClaimSet {
    /// Win `idx` (NOT_PRESENT to CLEAN, linearized through the promote claim) for this write, or lose it.
    ///
    /// The CAS is linearized THROUGH the promote claim: a promote holder captures the block state, preads the
    /// flushing file, and pwrites the copy into the active file; if a writer could claim the state and land guest
    /// data between that capture and the pwrite, the promote's stale copy would clobber the newer write.
    pub fn claim(&mut self, idx: usize) -> bool {
        let Some(token) = self.inner.promote_claim.try_claim_promote(idx) else {
            return false;
        };
        let owner = self.inner.make_clean(idx, &self.cap);
        self.inner.promote_claim.release_token(idx, token);
        match owner {
            Some(owner) => {
                self.owned.push((idx, owner));
                true
            }
            None => false,
        }
    }

    /// Whether this set made `idx`'s CLEAN.
    pub fn owns(&self, idx: usize) -> bool {
        self.owned.iter().any(|&(i, _)| i == idx)
    }

    /// Claim `idx` for S3 materialization: the CLEAN and the promote claim with its identity token.
    pub(super) fn claim_materialization(&mut self, idx: usize) -> Option<ClaimToken> {
        let token = self.inner.promote_claim.try_claim_token(idx)?;
        match self.inner.make_clean(idx, &self.cap) {
            Some(owner) => {
                self.owned.push((idx, owner));
                Some(token)
            }
            None => {
                self.inner.promote_claim.release_token(idx, token);
                None
            }
        }
    }

    /// Make `idx` present for a write that is about to land data on it (the bypassing NOT_PRESENT to CLEAN
    /// that invalidates a live materialization claim first). True if this call made it CLEAN.
    pub fn mark_present(&mut self, idx: usize) -> bool {
        if idx >= self.inner.num_blocks || self.inner.is_present(idx) {
            return false;
        }
        self.inner.promote_claim.invalidate(idx);
        match self.inner.make_clean(idx, &self.cap) {
            Some(owner) => {
                self.owned.push((idx, owner));
                true
            }
            None => false,
        }
    }

    /// A zero-copy write ended with `result` (the guest-visible result): its blocks stay only if it committed
    /// (`claim_kernel::zc_write_fate`).
    pub fn settle(&self, result: i32) {
        self.committed.set(zc_write_fate(result) == Fate::Keep);
    }

    /// A cache write or zeroing moved `written` of `requested` bytes (0 when it failed): its blocks stay only
    /// if it moved them all and committed (`claim_kernel::cache_write_fate`).
    pub fn settle_written(&self, written: u64, requested: u64) {
        self.committed.set(cache_write_fate(written, requested) == Fate::Keep);
    }
}

impl Drop for ClaimSet {
    fn drop(&mut self) {
        for &(idx, owner) in &self.owned {
            let mut owners = self.inner.clean_owners.lock();
            let live = owners.get(&idx).copied();
            if self.committed.get() {
                // The blocks are DIRTY: forget this owner's record.
                if live == Some(owner) {
                    owners.remove(&idx);
                }
                continue;
            }
            // Give the block back only if this set's CLEAN is still the live one.
            if release_verdict(live, owner) == GiveBack::Yes {
                self.inner.state_map.drop_clean(idx);
                owners.remove(&idx);
            }
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl WriteCache<Active> {
    /// Test helper: win `idx` and keep its CLEAN (nothing gives it back), as the old `try_claim_block` did.
    pub fn try_claim_block(&self, idx: usize) -> bool {
        let mut claims = self.claim_set();
        let won = claims.claim(idx);
        claims.owned.clear();
        won
    }
}
