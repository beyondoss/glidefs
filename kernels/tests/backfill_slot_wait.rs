//! `backfill_kernel::slot_wait`: a refused zero-copy promote looks again only when no block of its range has its promote slot held.
//! Red under `mut_zc3_slot_wait_proceeds` (`cargo test -p glidefs-kernels --features mut_zc3_slot_wait_proceeds --test backfill_slot_wait`).

use glidefs_kernels::backfill_kernel::{slot_wait, Wait};

#[test]
fn a_held_slot_is_waited_on_and_a_free_one_is_not() {
    assert_eq!(slot_wait(true), Wait::Again, "the retry would be refused again at once");
    assert_eq!(slot_wait(false), Wait::Proceed);
}
