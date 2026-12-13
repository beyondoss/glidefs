//! The order of one write is a fact of the types. A write is Promote, then the data lands, then the block is marked DIRTY and its record appended
//! (`glidefs_kernels::write_order`, proven: a DIRTY block has its data written, an acknowledged write has its record appended, a rotation never
//! splits a write). Each phase's token is made only here and consumed by the next:
//!
//! * [`Promoted`]: the flushing file's copy of the touched blocks is in the active file (or the write needs none), under the rotation gate.
//! * [`Landed`]: made only by [`Promoted::land`] (the data write returned) or [`Promoted::kernel_landed`] (the kernel's `WRITE_FIXED` completed).
//! * [`Committed`]: made only by the commit (`WriteCache::wal_append_and_mark_dirty` takes a [`Landed`]).
//!
//! The tokens are zero-sized: the order is the types'. `write_order::write_step` is the table the model takes (the same four steps).
//!
//! ```compile_fail
//! // Nothing marks a block DIRTY without a landed write: a token cannot be built outside this module.
//! let _ = glidefs::block::write_cache::Landed(());
//! ```
//!
//! ```compile_fail
//! // A promote token cannot be built outside this module either.
//! let _ = glidefs::block::write_cache::Promoted(());
//! ```
//!
//! ```compile_fail
//! // Landing consumes the promote token: a second landing needs a second promote.
//! fn twice(p: glidefs::block::write_cache::Promoted) {
//!     let _a = p.kernel_landed();
//!     let _b = p.kernel_landed();
//! }
//! ```

use super::CacheError;
use super::inner::{CacheInner, SyncFile};

/// Promote is done under the rotation gate. See the module docs.
#[must_use = "a write that promoted must land its data"]
#[derive(Debug)]
pub struct Promoted(());

/// The data is in the active file. See the module docs.
#[must_use = "landed data must be committed"]
#[derive(Debug)]
pub struct Landed(());

/// The block is DIRTY and its record is appended.
#[must_use]
#[derive(Debug)]
pub struct Committed(());

impl Promoted {
    /// Promote the flushing file's copy of `[start_block, end_block]` into the active file (`CacheInner::promote_syncing_blocks`), under the
    /// rotation gate `df`.
    pub(super) fn promote(
        inner: &CacheInner,
        df: &SyncFile,
        start_block: u64,
        end_block: u64,
        require_promotion: bool,
    ) -> Result<Self, CacheError> {
        inner.promote_syncing_blocks(df, start_block, end_block, require_promotion)?;
        Ok(Self(()))
    }

    /// A write of a materialized block lands through its claim, which holds the block against every other writer: nothing to promote.
    pub(super) fn claimed(_claim: &super::flush::MaterializationClaim<'_>) -> Self {
        Self(())
    }

    /// A zero-length zero-copy write has no block to promote.
    #[cfg_attr(not(all(target_os = "linux", feature = "ublk")), allow(dead_code))]
    pub(super) fn claimed_empty() -> Self {
        Self(())
    }

    /// Land the data (`f` writes it to the active file).
    pub(super) fn land(
        self,
        f: impl FnOnce() -> Result<(), CacheError>,
    ) -> Result<Landed, CacheError> {
        f()?;
        Ok(Landed(()))
    }

    /// The kernel's `WRITE_FIXED` completed with a non-negative result.
    #[cfg_attr(not(all(target_os = "linux", feature = "ublk")), allow(dead_code))]
    pub fn kernel_landed(self) -> Landed {
        Landed(())
    }
}

impl Landed {
    pub(super) fn commit_token(self) -> Committed {
        Committed(())
    }
}
