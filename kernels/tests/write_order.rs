//! `glidefs_kernels::write_order` as `write_cache` calls it. Red under `mut_x1_today`, `mut_x2_commit_before_data`.

use glidefs_kernels::write_order::{WEv, WPh, append_needed, write_step};

/// X-order (`mut_x2_commit_before_data`): the phases of a write are taken in order and no other event is admitted.
#[test]
fn a_write_takes_its_phases_in_order_and_nothing_else() {
    let order = [WEv::Enter, WEv::Land, WEv::Mark, WEv::Ack];
    let mut p = WPh::Idle;
    for e in order {
        p = write_step(p, e).expect("the next phase is admitted");
    }
    assert_eq!(p, WPh::Idle);
    let phases = [WPh::Idle, WPh::Promoted, WPh::Written, WPh::Marked];
    for (i, &ph) in phases.iter().enumerate() {
        for (j, &e) in order.iter().enumerate() {
            let admitted = write_step(ph, e).is_some();
            assert_eq!(admitted, i == j, "{ph:?} then {e:?}");
        }
    }
}

/// X-WAL (`mut_x1_today`): a write that finds its block DIRTY appends unless no writer owes the block's record.
#[test]
fn a_write_that_finds_its_block_dirty_appends_while_a_record_is_owed() {
    assert!(append_needed(true, 0));
    assert!(append_needed(true, 3));
    assert!(append_needed(false, 1));
    assert!(!append_needed(false, 0));
}
