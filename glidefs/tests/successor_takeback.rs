//! A handoff takeover over a flushing file the predecessor left: the successor copies back every block whose bytes are only there, deciding
//! from the files as a cold open does, and writes no `.meta` while it warms.
//!
//! One test, one process: the successor flag is process-global.

#![cfg(feature = "test-utils")]

use glidefs::block::state::{Active, Initializing};
use glidefs::block::write_cache::{WriteCache, WriteCacheConfig, set_successor_passive};

const BLOCK: usize = 4096;

fn config(dir: &std::path::Path) -> WriteCacheConfig {
    WriteCacheConfig { cache_dir: dir.to_path_buf(), device_name: "vol".to_string(), device_size: 1024 * 1024, block_size: BLOCK }
}

/// The predecessor: blocks 0, 2 and 3 written, block 2 trimmed, all in the `.meta` as DIRTY, then rotated into the flushing file, which stays (a
/// failed flush). With `write_after`, block 1 is written and block 3 trimmed after the rotation.
async fn predecessor(dir: &std::path::Path, write_after: bool) -> WriteCache<Active> {
    let cache = WriteCache::<Initializing>::open(config(dir)).unwrap().finish_recovery().await.unwrap();
    for block in [0, 2, 3] {
        cache.write(block * BLOCK as u64, &[0x77; BLOCK]).unwrap();
    }
    cache.zero_range(2 * BLOCK as u64, BLOCK as u64).unwrap();
    cache.checkpoint().await.unwrap();
    cache.test_rotate_and_snapshot().unwrap();
    if write_after {
        cache.write(BLOCK as u64, &[0x55; BLOCK]).unwrap();
        cache.zero_range(3 * BLOCK as u64, BLOCK as u64).unwrap();
    }
    cache
}

/// The successor as the daemon runs it: passive from before its open until the takeover is done.
async fn takeover(dir: &std::path::Path, write_after: bool) {
    let meta = std::fs::read(config(dir).metadata_path()).unwrap();
    set_successor_passive(true);
    let cache = WriteCache::<Initializing>::open(config(dir)).unwrap().finish_recovery().await.unwrap();
    cache.checkpoint().await.unwrap();
    let warmed = std::fs::read(config(dir).metadata_path()).unwrap();
    cache.replay_wal_tail().unwrap();
    cache.recover_pending_flush_file().unwrap();
    set_successor_passive(false);
    assert_eq!(cache.read_local_only(0, BLOCK).unwrap()[..], [0x77; BLOCK], "the block whose bytes were only in the flushing file");
    let block_3 = if write_after { 0 } else { 0x77 };
    assert_eq!(cache.read_local_only(2 * BLOCK as u64, BLOCK).unwrap()[..], [0; BLOCK], "trimmed before the rotation");
    assert_eq!(cache.read_local_only(3 * BLOCK as u64, BLOCK).unwrap()[..], [block_3; BLOCK], "in the flushing file, and trimmed after the rotation: {write_after}");
    if write_after {
        assert_eq!(cache.read_local_only(BLOCK as u64, BLOCK).unwrap()[..], [0x55; BLOCK], "the write after the rotation");
    }
    assert_eq!(warmed, meta, "a warming successor wrote the predecessor's .meta");
}

#[tokio::test]
async fn a_takeover_copies_back_what_only_the_flushing_file_holds() {
    for write_after in [false, true] {
        let dir = tempfile::TempDir::new().unwrap();
        // Dead at the takeover (PREDS_DEAD); in one process its WAL lock would also refuse the successor's passive open.
        drop(predecessor(dir.path(), write_after).await);
        takeover(dir.path(), write_after).await;
    }
}
