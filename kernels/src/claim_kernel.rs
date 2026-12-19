//! What becomes of the CLEAN blocks a zero-copy write took when its I/O ends, as pure functions proven with Verus. A zero-copy write marks the
//! blocks it covers present (`NOT_PRESENT -> CLEAN`) before the kernel moves the data, and its commit (`CLEAN -> DIRTY`) runs only after a
//! successful data write. A write that fails must hand those blocks back: a block left `CLEAN` makes every later writer of it wait for a commit
//! that never comes (`backfill_kernel::clean_wait` ends at its deadline).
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
//! * [`cache_write_fate`]: the same for a cache write or zeroing (`WriteCache::write`, `zero_range`): its claims are kept only when it moved
//!   every byte it was asked to and committed (DV-15).
//! * [`release_verdict`]: a release gives a block back only when the set's owner id is the block's live owner, so a claim whose block was stolen,
//!   flushed and re-claimed never knocks the later claim back (`ClaimSet`'s drop; owner ids are recorded with the NOT_PRESENT to CLEAN CAS).
//!
//! Premises of the liveness theorem (environment and language, not claims about our code): E-ublk, E-S3, and that a panic unwinds (`Drop` runs)
//! or, under `panic = abort`, ends the process, whose restart loads no CLEAN block (`SparseStateMap::restore`). That a CLEAN block exists only in
//! a `ClaimSet` is the type fact `write_cache::claim` states with registered compile_fail doctests.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_dv14_today` (a failed ZC write keeps its claims), `mut_dv15_today` (a
//! failed cache write keeps its claims), `mut_release_ignores_token` (a release gives back whatever CLEAN is there).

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
        crate::backfill_kernel::slot_wait_spec(phase_after(result) == Phase::Clean, 0, 0) == crate::backfill_kernel::SlotWait::Go,
{
}

// ---- a cache write or zeroing (DV-15) ----

pub open spec fn cache_write_fate_spec(written: u64, requested: u64) -> Fate {
    if written == requested { Fate::Keep } else { Fate::Release }
}

/// `written` of `requested` bytes landed and were committed (0 when the write failed).
#[cfg(not(feature = "mut_dv15_today"))]
pub fn cache_write_fate(written: u64, requested: u64) -> (f: Fate)
    ensures
        f == cache_write_fate_spec(written, requested),
        written != requested ==> f is Release,
{
    if written == requested { Fate::Keep } else { Fate::Release }
}

/// Mutation (today's `write.rs` `write`/`zero_range`: a failed pwrite or commit returns with the CLEANs it made): the claims are always kept.
#[cfg(feature = "mut_dv15_today")]
pub fn cache_write_fate(written: u64, requested: u64) -> (f: Fate)
    ensures
        f == cache_write_fate_spec(written, requested),
        written != requested ==> f is Release,
{
    Fate::Keep
}

pub open spec fn phase_after_cache_write(written: u64, requested: u64) -> Phase {
    match cache_write_fate_spec(written, requested) {
        Fate::Keep => step_spec(Phase::Clean, Event::Write),
        Fate::Release => step_spec(Phase::Clean, Event::Drop),
    }
}

pub proof fn thm_a_cache_write_never_leaves_its_block_clean(written: u64, requested: u64)
    ensures
        phase_after_cache_write(written, requested) != Phase::Clean,
        written != requested ==> phase_after_cache_write(written, requested) == Phase::NotPresent,
        // Liveness partner: a write that moved every byte keeps its (now DIRTY) blocks.
        written == requested ==> phase_after_cache_write(written, requested) == Phase::Dirty,
{
}

// ---- who may give a CLEAN block back ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GiveBack {
    Yes,
    No,
}

pub open spec fn release_verdict_spec(live: Option<u64>, mine: u64) -> GiveBack {
    if live == Some(mine) { GiveBack::Yes } else { GiveBack::No }
}

/// `live`: the block's current owner id (none if no claim set owns its CLEAN); `mine`: the owner id this set recorded when it made the block
/// CLEAN. A block is given back only by the claim that made it.
#[cfg(not(feature = "mut_release_ignores_token"))]
pub fn release_verdict(live: Option<u64>, mine: u64) -> (r: GiveBack)
    ensures
        r == release_verdict_spec(live, mine),
        r is Yes ==> live == Some(mine),
{
    match live {
        Some(l) => if l == mine { GiveBack::Yes } else { GiveBack::No },
        None => GiveBack::No,
    }
}

/// Mutation (a release without the claim's token): whatever CLEAN is there is given back.
#[cfg(feature = "mut_release_ignores_token")]
pub fn release_verdict(live: Option<u64>, mine: u64) -> (r: GiveBack)
    ensures
        r == release_verdict_spec(live, mine),
        r is Yes ==> live == Some(mine),
{
    GiveBack::Yes
}

pub proof fn thm_a_release_gives_back_only_its_own_claim(live: Option<u64>, mine: u64)
    ensures
        release_verdict_spec(live, mine) == GiveBack::Yes ==> live == Some(mine),
        // Liveness partner: the claim that still owns its CLEAN gives it back.
        live == Some(mine) ==> release_verdict_spec(live, mine) == GiveBack::Yes,
{
}

} // verus!
