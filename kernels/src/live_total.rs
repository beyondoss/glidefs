//! A chunk's live-block count after a pack's entries are applied, proven with Verus and called verbatim by
//! `pack_index_cache::live_blocks_after` (the count the manifest records and storage is billed from).
//!
//! The count is the live blocks in the existing merged view, plus the blocks the new entries make live (`grows`: a tombstone or absent
//! block written live), minus the blocks they zero (`shrinks`: a live block written as a tombstone). It is held in a `u32`.
//!
//! * [`live_total`]: `Some(v)` exactly when `existing + grows - shrinks` is a value in `0..=u32::MAX`, and then `v` is it. A count that
//!   would go below zero (an entry list that zeroes the same block twice) or past `u32::MAX` is `None` and the caller fails, never a wrapped
//!   number. Completeness: whenever the true count fits, the answer is `Some` (a retry of a correct input is never refused).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_s9_live_wraps` (today: the signed sum is cast `as u32`).

use vstd::prelude::*;

verus! {

#[cfg(not(feature = "mut_s9_live_wraps"))]
pub fn live_total(existing: u64, grows: u64, shrinks: u64) -> (r: Option<u32>)
    ensures
        r is Some ==> r.unwrap() as int == existing as int + grows as int - shrinks as int,
        r is None ==> (existing as int + grows as int - shrinks as int) < 0 || (existing as int + grows as int - shrinks as int) > (u32::MAX as int),
        (0 <= (existing as int + grows as int - shrinks as int) && (existing as int + grows as int - shrinks as int) <= (u32::MAX as int)) ==> r is Some,
{
    let up: u128 = existing as u128 + grows as u128;
    if (shrinks as u128) > up {
        return None;
    }
    let t: u128 = up - shrinks as u128;
    if t > u32::MAX as u128 {
        None
    } else {
        Some(t as u32)
    }
}

/// Mutation (today): the signed sum is cast to `u32`, wrapping a negative or oversized count.
#[cfg(feature = "mut_s9_live_wraps")]
pub fn live_total(existing: u64, grows: u64, shrinks: u64) -> (r: Option<u32>)
    ensures
        r is Some ==> r.unwrap() as int == existing as int + grows as int - shrinks as int,
        r is None ==> (existing as int + grows as int - shrinks as int) < 0 || (existing as int + grows as int - shrinks as int) > (u32::MAX as int),
        (0 <= (existing as int + grows as int - shrinks as int) && (existing as int + grows as int - shrinks as int) <= (u32::MAX as int)) ==> r is Some,
{
    let up: u128 = existing as u128 + grows as u128;
    let t: u128 = up.wrapping_sub(shrinks as u128);
    Some(t as u32)
}

} // verus!
