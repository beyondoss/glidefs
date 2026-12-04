//! What becomes of the CLEAN blocks a zero-copy write took when its I/O ends, as pure functions proven with Verus. A zero-copy write marks the
//! blocks it covers present (`NOT_PRESENT -> CLEAN`) before the kernel moves the data, and its commit (`CLEAN -> DIRTY`) runs only after a
//! successful data write. A write that fails must hand those blocks back: a block left `CLEAN` makes every later writer of it wait for a commit
//! that never comes (`backfill_kernel::clean_wait` has no deadline).
//!
//! * [`zc_write_fate`]: the claims of a ZC write are kept (the commit made the blocks `DIRTY`) only when the write succeeded; on any failure they
//!   are released. Called by `ClaimSet::settle` from `GlidefsZcTarget::after_write`, which the worker runs at `finalize` for every outcome.
//! * [`thm_a_zc_write_never_leaves_its_block_clean`]: composed with `flush_kernel::step_spec` (a write makes a block `Dirty`, a drop of a clean
//!   block makes it `NotPresent`), whatever result the I/O ends with, the block it claimed is not `Clean` afterwards.
//!
//! `thm_a_clean_block_is_resolved_when_its_io_ends` is the liveness of the CLEAN wait: a block is `Clean` only while the I/O (or fetch) that claimed
//! it is live, and that ends with a result (`E-ublk`: the device completes or aborts every I/O; `E-S3`: every store request returns or times out,
//! so a fetch under a claim ends with a result or an error) after which the block is not `Clean`.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_dv14_today` must go red): a failed write keeps its claims.

#[cfg(verus_only)]
use crate::flush_kernel::{Event, Phase, step_spec};
use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    /// The write committed: its blocks are `DIRTY`; nothing to give back.
    Keep,
    /// The write did not commit: give its `CLEAN` blocks back (`CLEAN -> NOT_PRESENT`).
    Release,
}

pub open spec fn zc_write_fate_spec(result: i32) -> Fate {
    if result >= 0 { Fate::Keep } else { Fate::Release }
}

/// `result`: what the guest sees for the write (`after_write`'s final result: the length, or a negative errno).
#[cfg(not(feature = "mut_dv14_today"))]
pub fn zc_write_fate(result: i32) -> (f: Fate)
    ensures
        f == zc_write_fate_spec(result),
        result < 0 ==> f is Release,
{
    if result >= 0 { Fate::Keep } else { Fate::Release }
}

/// Mutation (today's `device.rs` `after_write`: `if result < 0 { return result; }` with no release): a failed write keeps its claims.
#[cfg(feature = "mut_dv14_today")]
pub fn zc_write_fate(result: i32) -> (f: Fate)
    ensures
        f == zc_write_fate_spec(result),
        result < 0 ==> f is Release,
{
    Fate::Keep
}

/// The phase of a block a ZC write claimed, once the write ended with `result`: a kept claim is the block the commit wrote, a released one
/// is the block given back.
pub open spec fn phase_after(result: i32) -> Phase {
    match zc_write_fate_spec(result) {
        Fate::Keep => step_spec(Phase::Clean, Event::Write),
        Fate::Release => step_spec(Phase::Clean, Event::Drop),
    }
}

pub proof fn thm_a_zc_write_never_leaves_its_block_clean(result: i32)
    ensures
        phase_after(result) != Phase::Clean,
        result < 0 ==> phase_after(result) == Phase::NotPresent,
        result >= 0 ==> phase_after(result) == Phase::Dirty,
{
}

/// Liveness of the CLEAN wait. Every CLEAN block a write path creates is held by a claim (`ClaimSet`, private fields) that settles with the
/// result of the I/O or fetch that owns it, whatever that result is; and each I/O ends with some result (E-ublk, E-S3). So no result leaves
/// the block `Clean`: a waiter on it proceeds.
pub proof fn thm_a_clean_block_is_resolved_when_its_io_ends(result: i32)
    ensures
        phase_after(result) != Phase::Clean,
        crate::backfill_kernel::clean_wait_spec(phase_after(result) == Phase::Clean) == crate::backfill_kernel::Wait::Proceed,
{
}

} // verus!
