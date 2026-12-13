//! `glidefs_kernels::write_guard` as `BlockHandler::lock_write_range` and `write_materialized` call it. Red under `mut_x4_preimage_ignores_token`,
//! `mut_x5_preimage_ignores_clean`, `mut_x6_shard_out_of_range`.

use glidefs_kernels::write_guard::{next_shard, preimage_lands, shard_of};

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
    assert!(
        !preimage_lands(false, true),
        "a re-claimed block: the token is not the claim's"
    );
    assert!(
        !preimage_lands(true, false),
        "a committed guest write: the block is not CLEAN"
    );
    assert!(!preimage_lands(false, false));
}

/// X8: the shards of a range come out lowest first, each once, and are exactly the shards of its blocks.
#[test]
fn a_ranges_shards_are_taken_lowest_first_each_once() {
    for shards in [1usize, 2, 4, 64] {
        for s in [0u64, 1, 3, 63, 64, 65, 1000] {
            for len in [1u64, 2, 3, 63, 64, 65, 200] {
                let e = s + len - 1;
                let mut got = Vec::new();
                let mut from = 0;
                while let Some(x) = next_shard(s, e, shards, from) {
                    assert!(
                        x >= from && x < shards,
                        "shards={shards} s={s} e={e}: {x} after {from}"
                    );
                    got.push(x);
                    from = x + 1;
                }
                let mut want: Vec<usize> = (s..=e).map(|b| shard_of(b, shards)).collect();
                want.sort_unstable();
                want.dedup();
                assert_eq!(got, want, "shards={shards} s={s} e={e}");
            }
        }
    }
}
