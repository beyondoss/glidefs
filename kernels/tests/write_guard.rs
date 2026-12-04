//! `glidefs_kernels::write_guard` as `BlockHandler::lock_write_range` and `write_materialized` call it. Red under `mut_x4_preimage_ignores_token`,
//! `mut_x5_preimage_ignores_clean`, `mut_x6_shard_out_of_range`.

use glidefs_kernels::write_guard::{preimage_lands, shard_of};

/// X6: every block maps to a lock of the array, and a block maps to the same lock every time.
#[test]
fn a_blocks_shard_is_a_lock_of_the_array() {
    for shards in [1usize, 2, 64, 2048] {
        for b in [0u64, 1, 2047, 2048, 2049, 1 << 40, u64::MAX] {
            let s = shard_of(b, shards);
            assert!(s < shards);
            assert_eq!(s, shard_of(b, shards));
            assert_eq!(s as u64, b % shards as u64);
        }
    }
}

/// X4, X5: a pre-image lands only under the claim's live token on a block that is still CLEAN.
#[test]
fn a_preimage_lands_only_under_a_live_token_on_a_clean_block() {
    assert!(preimage_lands(true, true));
    assert!(!preimage_lands(false, true), "a re-claimed block: the token is not the claim's");
    assert!(!preimage_lands(true, false), "a committed guest write: the block is not CLEAN");
    assert!(!preimage_lands(false, false));
}
