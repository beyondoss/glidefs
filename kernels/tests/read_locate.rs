//! `read_locate`: a block a node does not hold is read from the store, never from its own sparse file, and a block the pack index names with
//! data is never read as zeros. Red under `mut_absent_block_reads_local`, `mut_named_block_reads_zero` and
//! `mut_missing_index_passed_over`.
use glidefs_kernels::read_locate::{cold_location, local_candidate, walk_step, Cold, Index, Walk, CLEAN, DIRTY, NOT_PRESENT, SYNCING};

#[test]
fn only_a_dirty_or_syncing_block_may_be_answered_by_the_local_file() {
    assert!(!local_candidate(NOT_PRESENT), "a block this node never held reads the store");
    assert!(!local_candidate(CLEAN), "a claimed block's file bytes may still be sparse zeros");
    assert!(local_candidate(DIRTY));
    assert!(local_candidate(SYNCING));
    for s in 4..=u8::MAX {
        assert!(!local_candidate(s), "unknown state {s}");
    }
}

#[test]
fn a_block_the_index_names_with_data_is_cached_or_fetched_never_zero() {
    for comp in [1u32, 7, u32::MAX] {
        assert_eq!(cold_location(true, comp, true), Cold::Cached);
        assert_eq!(cold_location(true, comp, false), Cold::Fetch, "a named block missing from the clean cache is fetched");
    }
    assert_eq!(cold_location(true, 0, false), Cold::Zero, "a zero tombstone");
    assert_eq!(cold_location(true, 0, true), Cold::Zero);
    assert_eq!(cold_location(false, 0, false), Cold::Zero, "no pack names it");
    assert_eq!(cold_location(false, 9, true), Cold::Zero, "an unresolved block is zeros whatever else is said");
    assert_eq!(cold_location(false, 9, false), Cold::Zero);
}

#[test]
fn a_pack_is_passed_over_only_on_its_own_index() {
    assert_eq!(walk_step(Index::Names), Walk::Answer);
    assert_eq!(walk_step(Index::Lacks), Walk::Older);
    assert_eq!(walk_step(Index::NotInHand), Walk::Needed, "an index not in hand is fetched, never passed over");
}
