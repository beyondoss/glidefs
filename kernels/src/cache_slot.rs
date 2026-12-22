//! A block that is not present has no bytes in its slot of the cache file, as pure functions proven with Verus.
//!
//! A write to part of a block the store has no image of is not backfilled: the rest of the slot "is zero". Whatever is left in a
//! `NOT_PRESENT` slot therefore comes back with that write. Eviction keeps the rule by itself (a rotation makes a new, empty file). Two ways
//! into `NOT_PRESENT` leave bytes behind, and each asks here:
//!
//! * [`reopen_slot`]: a cold open calls a block not present that the last run wrote (no durable record covers it, or it was only claimed).
//!   A passive handoff successor empties nothing: its predecessor is writing the file.
//! * [`failed_write_slot`]: a data write that failed may have landed part of itself in a block whose claim is then given back.
//!
//! A lost punch (a power cut) is redone by the next cold open: a block counts as present again only after a data-file sync, which persists
//! the punch with the data.

use crate::flush_kernel::Phase;
#[cfg(verus_only)]
use crate::flush_kernel::{Event, step_spec};
use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    /// Punch the range out of the file.
    Empty,
    Keep,
}

/// Whether the slot holds bytes once the verdict is carried out.
pub open spec fn holds_after(s: Slot, held: bool) -> bool {
    s == Slot::Keep && held
}

pub open spec fn reopen_slot_spec(p: Phase, passive: bool) -> Slot {
    if !passive && p == Phase::NotPresent { Slot::Empty } else { Slot::Keep }
}

/// `p`: the block's phase once recovery has settled every block. `passive`: a handoff successor's open.
pub fn reopen_slot(p: Phase, passive: bool) -> (r: Slot)
    ensures
        r == reopen_slot_spec(p, passive),
{
    if !passive && matches!(p, Phase::NotPresent) && !cfg!(feature = "mut_reopen_keeps_stale_slots") {
        Slot::Empty
    } else {
        Slot::Keep
    }
}

/// After a cold open no block that is not present holds bytes, and every present block holds what it held. A passive open changes nothing.
pub proof fn thm_a_cold_open_leaves_no_bytes_in_an_absent_block(p: Phase, passive: bool, held: bool)
    ensures
        !passive && p == Phase::NotPresent ==> !holds_after(reopen_slot_spec(p, passive), held),
        p != Phase::NotPresent || passive ==> holds_after(reopen_slot_spec(p, passive), held) == held,
{
}

pub open spec fn failed_write_slot_spec(p: Phase) -> Slot {
    if p == Phase::Dirty { Slot::Keep } else { Slot::Empty }
}

/// `p`: the phase of a block a failed data write covered, read after the failure. Only the range the write asked for is emptied.
pub fn failed_write_slot(p: Phase) -> (r: Slot)
    ensures
        r == failed_write_slot_spec(p),
{
    if matches!(p, Phase::Dirty) || cfg!(feature = "mut_failed_write_keeps_slot") {
        Slot::Keep
    } else {
        Slot::Empty
    }
}

/// A claim given back after a failed write leaves a block that is not present and holds none of the write's bytes; a DIRTY block (whose
/// bytes a failed write may leave in any state) is not touched.
pub proof fn thm_a_failed_write_leaves_no_bytes_in_a_block_given_back(held: bool)
    ensures
        step_spec(Phase::Clean, Event::Drop) == Phase::NotPresent,
        !holds_after(failed_write_slot_spec(Phase::Clean), held),
        !holds_after(failed_write_slot_spec(Phase::NotPresent), held),
        !holds_after(failed_write_slot_spec(Phase::Syncing), held),
        holds_after(failed_write_slot_spec(Phase::Dirty), held) == held,
{
}

} // verus!
