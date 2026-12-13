//! `compaction_kernel`: what a compaction keeps, when its manifest swap applies, and which packs the swapped list stops naming. Red under
//! `mut_compaction_drops_newest`, `mut_compaction_swap_drops_tail`, `mut_compaction_swap_needs_exact_list`,
//! `mut_compaction_dead_entries_zero` and `mut_compaction_released_keeps_result`.
use glidefs_kernels::compaction_kernel::{
    Trigger, dead_entries, dead_exceeds, hash_matches, merge_newest, plan, released, swap_packs,
    trigger,
};

#[test]
fn the_newest_entry_of_an_offset_wins() {
    // Offsets of three packs, oldest first: offset 5 is written in packs 0, 1 and 2; offset 7 only in pack 0.
    assert_eq!(
        merge_newest(&[5, 7, 5, 5]),
        vec![1, 3],
        "positions 0 and 2 are superseded by 3"
    );
    assert_eq!(merge_newest(&[]), Vec::<usize>::new());
    assert_eq!(
        merge_newest(&[1, 2, 3]),
        vec![0, 1, 2],
        "distinct offsets all survive"
    );
    assert_eq!(dead_entries(&[5, 7, 5, 5]), 2);
}

#[test]
fn a_zero_block_is_a_kept_tombstone_and_the_rest_are_fetched() {
    // Entry 2 (offset 5) zeroes what entry 0 wrote: the tombstone is kept, the older block is not fetched.
    let p = plan(&[5, 7, 5], &[100, 200, 0]);
    assert_eq!(p.tombstones, vec![2]);
    assert_eq!(p.fetches, vec![1]);
    assert_eq!(p.live(), 2);
    let empty = plan(&[], &[]);
    assert_eq!(empty.live(), 0, "an empty merge builds no pack");
}

#[test]
fn a_block_is_copied_only_when_its_hash_verifies() {
    let a = [7u8; 16];
    let mut b = a;
    assert!(hash_matches(&a, &b));
    b[15] ^= 1;
    assert!(!hash_matches(&a, &b));
}

#[test]
fn the_triggers_are_the_pack_count_and_the_aged_dead_ratio() {
    assert_eq!(
        trigger(17, 16, 5, 0),
        Trigger::Compact,
        "over the threshold is compacted whatever the cooldown"
    );
    assert_eq!(trigger(3, 16, 0, 0), Trigger::EvalDeadRatio);
    assert_eq!(
        trigger(3, 16, 5, 4),
        Trigger::Skip,
        "a chunk not yet idle for the cooldown is deferred"
    );
    assert_eq!(
        trigger(3, 16, 5, 5),
        Trigger::EvalDeadRatio,
        "and evaluated once it has been idle that long"
    );
    assert_eq!(
        trigger(1, 16, 0, 99),
        Trigger::Skip,
        "one pack has nothing to merge"
    );
    assert!(dead_exceeds(3, 4, 500_000));
    assert!(
        !dead_exceeds(2, 4, 500_000),
        "exactly the threshold is not over it"
    );
    assert!(!dead_exceeds(0, 0, 500_000));
}

#[test]
fn a_swap_keeps_the_packs_appended_since() {
    assert_eq!(
        swap_packs(Some(&[100, 200, 300, 999]), &[100, 200, 300], &[400]),
        Some(vec![400, 999])
    );
    assert_eq!(
        swap_packs(Some(&[100, 200]), &[100, 200], &[]),
        Some(vec![])
    );
}

#[test]
fn a_swap_survives_an_append() {
    // A flush appended 999 while the compaction was merging [100, 200]: the swap still applies.
    assert!(swap_packs(Some(&[100, 200, 999]), &[100, 200], &[400]).is_some());
    assert!(
        swap_packs(Some(&[100, 200]), &[100, 200], &[400]).is_some(),
        "a fresh snapshot swaps"
    );
}

#[test]
fn a_swap_of_a_diverged_or_missing_list_aborts() {
    assert_eq!(
        swap_packs(Some(&[100, 999]), &[100, 200], &[400]),
        None,
        "another compaction replaced the list"
    );
    assert_eq!(swap_packs(Some(&[100]), &[100, 200], &[400]), None);
    assert_eq!(swap_packs(None, &[100], &[400]), None, "the chunk vanished");
}

#[test]
fn the_dead_entries_are_counted() {
    assert_eq!(dead_entries(&[5, 7, 5, 5]), 2);
    assert_eq!(dead_entries(&[1, 2, 3]), 0);
    assert_eq!(dead_entries(&[4, 4, 4, 4]), 3);
    assert!(
        dead_exceeds(dead_entries(&[4, 4, 4, 4]), 4, 500_000),
        "a chunk rewritten four times over is compacted"
    );
}

#[test]
fn a_result_that_reuses_an_old_pack_id_releases_nothing_of_it() {
    // Old [1, 2] where pack 2 rewrote every offset of pack 1: the merge is pack 2's content, so the result carries id 2.
    let swapped = swap_packs(Some(&[1, 2]), &[1, 2], &[2]).unwrap();
    assert_eq!(swapped, vec![2], "the swapped list names the result");
    assert_eq!(
        released(&[1, 2], &swapped),
        vec![1],
        "pack 2 is the result: it is not released"
    );
    // A pack a flush appended with an old pack's id stays named too.
    let swapped = swap_packs(Some(&[1, 2, 1]), &[1, 2], &[3]).unwrap();
    assert_eq!(swapped, vec![3, 1]);
    assert_eq!(released(&[1, 2], &swapped), vec![2]);
    assert_eq!(
        released(&[1, 2], &[3]),
        vec![1, 2],
        "the usual case releases the whole old list"
    );
}
