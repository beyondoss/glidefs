//! `glidefs_kernels::write_order` as `write_cache` calls it. Red under `mut_x1_today`, `mut_x2_commit_before_data`, `mut_x7_today`.

use glidefs_kernels::write_order::{ObEv, WEv, WPh, append_needed, obligation_after, write_step};

/// X-order (`mut_x2_commit_before_data`): the phases of a write are taken in order and no other event is admitted.
#[test]
fn a_write_takes_its_phases_in_order_and_nothing_else() {
    let order = [WEv::Enter, WEv::Land, WEv::Count, WEv::Mark, WEv::Ack];
    let mut p = WPh::Idle;
    for e in order {
        p = write_step(p, e).expect("the next phase is admitted");
    }
    assert_eq!(p, WPh::Idle);
    let phases = [
        WPh::Idle,
        WPh::Promoted,
        WPh::Written,
        WPh::Counted,
        WPh::Marked,
    ];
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

/// X-WAL (`mut_x7_today`): an enter adds an obligation, a successful append's settle releases one, a failed append's settle leaves it standing.
#[test]
fn only_a_successful_append_releases_an_obligation() {
    assert_eq!(obligation_after(0, ObEv::Enter), 1);
    assert_eq!(obligation_after(3, ObEv::Enter), 4);
    assert_eq!(obligation_after(3, ObEv::Settle { ok: true }), 2);
    assert_eq!(
        obligation_after(3, ObEv::Settle { ok: false }),
        3,
        "a failed append leaves its obligation"
    );
    assert_eq!(obligation_after(0, ObEv::Settle { ok: true }), 0);
    assert_eq!(obligation_after(usize::MAX, ObEv::Enter), usize::MAX);
}
