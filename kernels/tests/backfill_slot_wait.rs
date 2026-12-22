//! `backfill_kernel::slot_wait`: a refused zero-copy promote looks again only when no block of its range has its promote slot held, and a held
//! slot is waited on only until the deadline. Red under `mut_zc3_slot_wait_proceeds` and `mut_zc4_slot_wait_ignores_deadline`.

use glidefs_kernels::backfill_kernel::{covers_whole, fill_verdict, slot_wait, Fill, SlotWait, ZC_SLOT_WAIT_DEADLINE_MS as D};
use glidefs_kernels::flush_kernel::Phase;

#[test]
fn a_held_slot_is_waited_on_until_the_deadline_and_a_free_one_is_not() {
    assert_eq!(slot_wait(true, 0, D), SlotWait::Again, "the retry would be refused again at once");
    assert_eq!(slot_wait(true, D - 1, D), SlotWait::Again);
    assert_eq!(slot_wait(true, D, D), SlotWait::TimedOut, "a hung fetch holds the write for ever");
    assert_eq!(slot_wait(true, D * 3, D), SlotWait::TimedOut);
    assert_eq!(slot_wait(false, 0, D), SlotWait::Go);
    assert_eq!(slot_wait(false, D * 3, D), SlotWait::Go);
}

/// The deadline is under the guest block layer's 30 s request timeout.
#[test]
fn the_deadline_is_under_the_guests_request_timeout() {
    const { assert!(D < 30_000) };
}

/// `fill_verdict`: the only way past a block a write covers in part. A lost claim leaves it `NOT_PRESENT` or another writer's `CLEAN`, and
/// neither is `Ready`. Red under `mut_fill1_unfilled_lands`.
#[test]
fn no_write_goes_on_over_a_block_that_does_not_hold_its_bytes() {
    for mine in [false, true] {
        assert_eq!(fill_verdict(Phase::NotPresent, mine), Fill::Claim);
        assert_eq!(fill_verdict(Phase::Dirty, mine), Fill::Ready);
        assert_eq!(fill_verdict(Phase::Syncing, mine), Fill::Ready);
    }
    assert_eq!(fill_verdict(Phase::Clean, false), Fill::Wait);
    assert_eq!(fill_verdict(Phase::Clean, true), Fill::Ready);
}

/// Only a block a write brings whole may be made CLEAN with nothing in it. Red under `mut_fill2_part_is_whole`.
#[test]
fn only_a_block_the_write_brings_whole_needs_no_fill() {
    assert!(covers_whole(4096, 4096, 4096, 4096));
    assert!(covers_whole(0, 3 * 4096, 4096, 4096));
    assert!(!covers_whole(4096, 4095, 4096, 4096));
    assert!(!covers_whole(4097, 8192, 4096, 4096));
    assert!(!covers_whole(2048, 4096, 0, 4096));
}
