//! `block_counters`: the counters a recovered cache starts with are the numbers of DIRTY and SYNCING blocks (a CLEAN block subtracts nothing),
//! and a block's move changes each counter by exactly the change of its own phase. Red under `mut_count_by_deltas` and `mut_move_forgets_syncing`.
use glidefs_kernels::block_counters::{
    CLEAN, DIRTY, NOT_PRESENT, SYNCING, Step, move_delta, recount,
};

#[test]
fn the_recount_is_the_number_of_blocks_in_each_phase() {
    let c = recount(&[
        DIRTY,
        CLEAN,
        SYNCING,
        CLEAN,
        DIRTY,
        NOT_PRESENT,
        SYNCING,
        SYNCING,
    ]);
    assert_eq!((c.dirty, c.syncing), (2, 3));
    let c = recount(&[CLEAN, CLEAN, CLEAN]);
    assert_eq!((c.dirty, c.syncing), (0, 0), "clean blocks are not dirty");
    let c = recount(&[DIRTY, CLEAN, CLEAN]);
    assert_eq!(
        (c.dirty, c.syncing),
        (1, 0),
        "a CLEAN block does not take a dirty one off the count"
    );
    assert_eq!(recount(&[]).dirty, 0);
    let c = recount(&[SYNCING, SYNCING]);
    assert_eq!(
        (c.dirty, c.syncing),
        (0, 2),
        "syncing blocks are counted as syncing, not dirty"
    );
}

fn step(n: i64) -> Step {
    match n {
        -1 => Step::Down,
        0 => Step::Same,
        _ => Step::Up,
    }
}

#[test]
fn a_move_changes_each_counter_by_the_change_of_its_own_phase() {
    for from in [NOT_PRESENT, CLEAN, DIRTY, SYNCING] {
        for to in [NOT_PRESENT, CLEAN, DIRTY, SYNCING] {
            let d = move_delta(from, to);
            let want_dirty = (to == DIRTY) as i64 - (from == DIRTY) as i64;
            let want_syncing = (to == SYNCING) as i64 - (from == SYNCING) as i64;
            assert_eq!(d.dirty, step(want_dirty), "dirty counter for {from}->{to}");
            assert_eq!(
                d.syncing,
                step(want_syncing),
                "syncing counter for {from}->{to}"
            );
        }
    }
    let requeue = move_delta(SYNCING, DIRTY);
    assert_eq!(
        (requeue.dirty, requeue.syncing),
        (Step::Up, Step::Down),
        "a requeued block leaves the syncing count"
    );
}
