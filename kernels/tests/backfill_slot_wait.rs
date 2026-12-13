//! `backfill_kernel::slot_wait`: a refused zero-copy promote looks again only when no block of its range has its promote slot held, and a held
//! slot is waited on only until the deadline. Red under `mut_zc3_slot_wait_proceeds` and `mut_zc4_slot_wait_ignores_deadline`.

use glidefs_kernels::backfill_kernel::{SlotWait, ZC_SLOT_WAIT_DEADLINE_MS as D, slot_wait};

#[test]
fn a_held_slot_is_waited_on_until_the_deadline_and_a_free_one_is_not() {
    assert_eq!(
        slot_wait(true, 0, D),
        SlotWait::Again,
        "the retry would be refused again at once"
    );
    assert_eq!(slot_wait(true, D - 1, D), SlotWait::Again);
    assert_eq!(
        slot_wait(true, D, D),
        SlotWait::TimedOut,
        "a hung fetch holds the write for ever"
    );
    assert_eq!(slot_wait(true, D * 3, D), SlotWait::TimedOut);
    assert_eq!(slot_wait(false, 0, D), SlotWait::Go);
    assert_eq!(slot_wait(false, D * 3, D), SlotWait::Go);
}

/// The deadline is under the guest block layer's 30 s request timeout.
#[test]
fn the_deadline_is_under_the_guests_request_timeout() {
    const { assert!(D < 30_000) };
}
