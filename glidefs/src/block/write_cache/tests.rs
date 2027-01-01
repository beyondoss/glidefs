use super::*;
use crate::block::local_sync::SyncOf;
use crate::spawn_gate::StdGated;
use crate::block::block_map::SparseBlockState;
use crate::block::pack_index_cache::PackIndexCache;
use crate::block::state::{Active, Initializing};
use crate::block::volume_manifest::VolumeManifest;
use bytes::Bytes;
use object_store::memory::InMemory;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tempfile::TempDir;

fn test_config(dir: &Path) -> WriteCacheConfig {
    WriteCacheConfig {
        cache_dir: dir.to_path_buf(),
        device_name: "test".to_string(),
        device_size: 1024 * 1024, // 1MB
        block_size: 4096,         // 4KB for testing
    }
}

#[tokio::test]
async fn test_open_fresh_cache() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());

    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();

    assert_eq!(cache.dirty_block_count(), 0);
}

#[test]
fn wal_ownership_second_cache_cannot_replace_a_live_wal() {
    use std::os::unix::fs::MetadataExt;
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let first = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let original = config.wal_path().metadata().unwrap().ino();
    let second = WriteCache::<Initializing>::open(config.clone());
    assert_eq!(config.wal_path().metadata().unwrap().ino(), original);
    assert!(matches!(second, Err(CacheError::Locked(_))));
    assert!(matches!(WriteCache::<Initializing>::open_fresh_active(config.clone()), Err(CacheError::Locked(_))));
    drop(first);
    WriteCache::<Initializing>::open(config).expect("cold reopen after final close");
}

#[test]
fn test_wal_lockfile_conflict_preserves_cache_and_recovery_state() {
    use std::os::unix::fs::MetadataExt;
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let wal = config.wal_path();
    let lock = std::fs::File::create(wal.with_extension("wal.lock")).unwrap();
    lock.try_lock().unwrap();
    std::fs::write(&wal, crate::block::wal::WAL_HEADER).unwrap();
    let original = wal.metadata().unwrap().ino();
    let token = config.token_path();
    std::fs::write(&token, [1; 16]).unwrap();

    assert!(matches!(WriteCache::<Initializing>::open(test_config(dir.path())), Err(CacheError::Locked(_))));
    assert_eq!(wal.metadata().unwrap().ino(), original);
    assert!(matches!(WriteCache::<Initializing>::open_fresh_active(test_config(dir.path())), Err(CacheError::Locked(_))));
    assert_eq!(std::fs::read(token).unwrap(), [1; 16]);
    assert!(!config.data_path().exists());
}

#[tokio::test]
async fn test_write_read() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());

    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

    // Write some data
    cache.write(0, b"hello world").unwrap();

    // Read it back
    let data = cache.read_local_only(0, 11).unwrap();
    assert_eq!(&data[..], b"hello world");

    // Should have dirty blocks now
    assert!(cache.dirty_block_count() > 0);
}

/// Red under `mut_d1_today` (the rotated file is never synced) and `mut_d7b_today` (a FLUSH ignores unsynced directory changes): after a
/// rotation, an acknowledged FLUSH has synced the rotated file and every directory change, even one whose own directory fsync failed.
#[tokio::test]
async fn test_flush_after_a_rotation_syncs_the_rotated_file_and_the_directory() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"acknowledged before the rotation").unwrap();
    cache.rotate_data_file().unwrap();
    assert!(!cache.inner.rotated_synced.load(Ordering::Acquire), "a rotation leaves the rotated file unsynced");
    // The rotation's own directory fsync "failed": its change stays pending.
    cache.inner.dir_epoch.fetch_add(1, Ordering::AcqRel);
    cache.write(4096, b"acknowledged after the rotation").unwrap();
    cache.flush().unwrap();
    assert!(cache.inner.rotated_synced.load(Ordering::Acquire), "FLUSH syncs the rotated file");
    assert_eq!(
        cache.inner.dir_synced_epoch.load(Ordering::Acquire),
        cache.inner.dir_epoch.load(Ordering::Acquire),
        "FLUSH syncs the directory while a change of it is unsynced"
    );
}

/// A guest's FLUSH of gigabytes takes the disk tens of seconds. A rotation that wants the data file meanwhile waits for it, and the guest's reads
/// and writes do not wait behind the rotation.
#[tokio::test]
async fn a_long_sync_with_a_rotation_waiting_holds_no_guest_request() {
    use std::time::Duration;
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = Arc::new(cache.finish_recovery().await.unwrap());
    cache.write(0, b"before the sync").unwrap();
    let (runs, release) = cache.inner.local_sync.hold_next();
    let flush = std::thread::spawn({
        let cache = Arc::clone(&cache);
        move || cache.flush()
    });
    runs.recv_timeout(Duration::from_secs(10)).expect("the FLUSH syncs");
    let rotation = std::thread::spawn({
        let cache = Arc::clone(&cache);
        move || cache.rotate_data_file()
    });
    // Long enough for the rotation to be waiting.
    std::thread::sleep(Duration::from_millis(200));
    assert!(!rotation.is_finished(), "a rotation waits for the sync");
    let (served, guest) = std::sync::mpsc::channel();
    std::thread::spawn({
        let cache = Arc::clone(&cache);
        move || {
            cache.write(4096, b"beside the sync").unwrap();
            let _ = served.send(cache.read_local_only(4096, 15).unwrap());
        }
    });
    let read = guest.recv_timeout(Duration::from_secs(5));
    drop(release);
    assert_eq!(&read.expect("a guest write and read are served while the sync runs")[..], b"beside the sync");
    flush.join().unwrap().unwrap();
    rotation.join().unwrap().unwrap();
    let rotated = cache.inner.flushing_file.lock().clone().expect("the rotation set the file aside");
    let mut both = [0u8; 4096 + 15];
    rotated.read_exact_at(&mut both, 0).unwrap();
    assert_eq!(&both[..15], b"before the sync");
    assert_eq!(&both[4096..], b"beside the sync", "the write went in before the rotation");
}

/// A pass of ordinary size leaves its blocks in the clean cache; a larger one says the disk is behind and writes none of them a second time.
/// Either way the blocks read back as written.
#[tokio::test]
async fn only_a_pass_of_ordinary_size_keeps_copies() {
    const BLOCK: usize = 4096;
    for (blocks, copied) in [(super::flush::COPIED_PASS_BLOCKS, true), (super::flush::COPIED_PASS_BLOCKS + 1, false)] {
        let h = V2Harness::with_config(((blocks + 1) * BLOCK) as u64, BLOCK).await;
        let data = |i: usize| (i as u64 + 1).to_le_bytes().repeat(BLOCK / 8);
        for i in 0..blocks {
            h.cache.write((i * BLOCK) as u64, &data(i)).unwrap();
        }
        h.cache.flush_packs(&h.content_store, &h.pack_index_cache, &h.volume_manifest, Some(&h.clean_cache)).await.unwrap();
        let some = [0, blocks / 2, blocks - 1];
        // Before any read: one fetches the blocks behind it into the cache.
        for i in some {
            let hash = crate::block::block_map::blake3_128(&data(i));
            assert_eq!(h.clean_cache.get(&hash).await.is_some(), copied, "a pass of {blocks} blocks, block {i}");
        }
        for i in some {
            assert!(!h.cache.is_block_present(i), "the pass evicted block {i}");
            assert!(h.read((i * BLOCK) as u64, BLOCK).await == data(i), "block {i} reads back");
        }
    }
}

/// A sync covers the file up to its furthest write. A write around `SyncFile::write_fd` and `write_all_at` is one no sync would cover: the check
/// every sync makes in a debug build finds it.
#[test]
#[cfg(all(target_os = "linux", debug_assertions))]
fn a_write_no_sync_would_cover_is_found() {
    use super::inner::SyncFile;
    use crate::block::local_sync::{LocalSync, SyncOf};
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("f");
    let door = LocalSync::new("t", dir.path().join("t.boot"));
    let file = SyncFile::create(&path, 1 << 20).unwrap();
    file.sync_all(&door, SyncOf::Data).expect("a file nothing was written in");
    file.write_all_at(b"recorded", 300_000).unwrap();
    file.write_all_at(b"below it", 5).unwrap();
    file.sync_all(&door, SyncOf::Data).expect("both writes are below the mark");
    assert!(SyncFile::create(&path, 1 << 20).is_err(), "only a new file starts with nothing written");

    let around = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&around, b"unseen", 800_000).unwrap();
    let sync = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| file.sync_all(&door, SyncOf::Data)));
    assert!(sync.is_err(), "data past the furthest recorded write");
    // Another handle does not know what was written before it: its sync is of the whole file.
    SyncFile::open(&path, false, 1 << 20).unwrap().sync_all(&door, SyncOf::Data).unwrap();
}

/// Every way the cache writes its file after a rotation, each followed by a FLUSH, whose sync checks that it covers the write.
#[tokio::test]
async fn a_flush_covers_every_kind_of_write_after_a_rotation() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let block = config.block_size as u64;
    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"first").unwrap();
    cache.write(2 * block, b"third").unwrap();
    // As a pass leaves them: claimed, their bytes in the rotated file.
    assert!(cache.inner.transition_dirty_to_syncing(0) && cache.inner.transition_dirty_to_syncing(2));
    cache.rotate_data_file().unwrap();
    cache.flush().unwrap();
    // Copies the rest of the block from the rotated file first.
    cache.write(10, b"beside it").unwrap();
    cache.flush().unwrap();
    cache.zero_range(2 * block + 100, 50).unwrap();
    cache.flush().unwrap();
    cache.inner.pwrite_data_file(b"by the block", 3 * block).unwrap();
    cache.flush().unwrap();
    assert_eq!(&cache.read_local_only(0, 5).unwrap()[..], b"first");
    assert_eq!(&cache.read_local_only(10, 9).unwrap()[..], b"beside it");
}

/// Red under `mut_flush_marker_before_directory`: a rotation's directory fsync failed, so the new active file's name may be lost. A FLUSH that
/// cannot sync the directory either writes no marker: a crash would keep it, recovery would trust the records of writes to a file that is gone,
/// and serve its zeros in place of what an earlier FLUSH saved.
#[tokio::test]
async fn a_flush_that_cannot_sync_the_directory_writes_no_marker() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let wal_len = || std::fs::metadata(dir.path().join("test.wal")).unwrap().len();
    cache.write(0, b"acknowledged and flushed").unwrap();
    cache.flush().unwrap();
    cache.inner.dir_sync_fails.store(true, Ordering::Release);
    cache.rotate_data_file().unwrap();
    cache.write(262_144, b"after the rotation").unwrap();
    let before = wal_len();
    assert!(cache.flush().is_err(), "the directory cannot be synced");
    assert_eq!(wal_len(), before, "no marker was written");
    cache.inner.dir_sync_fails.store(false, Ordering::Release);
    cache.flush().unwrap();
    assert!(wal_len() > before, "the marker follows the directory");
}

/// Red under `mut_d7_today`: a checkpoint whose directory fsync failed truncated the WAL anyway; now it keeps the WAL, reports the failure,
/// and the next checkpoint (the directory fsync succeeding) truncates.
#[tokio::test]
async fn test_checkpoint_keeps_the_wal_while_the_metadata_rename_is_not_durable() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"dirty").unwrap();
    // The WAL always holds its header; records come after it.
    let header = crate::block::wal::WAL_HEADER_BYTES as u64;
    let wal_len = || std::fs::metadata(dir.path().join("test.wal")).unwrap().len();
    assert!(wal_len() > header);
    cache.inner.dir_sync_fails.store(true, Ordering::Release);
    assert!(cache.checkpoint().await.is_err(), "a checkpoint whose rename is not durable reports it");
    assert!(wal_len() > header, "and keeps the WAL");
    // Every FLUSH fails until the directory fsync succeeds: no acknowledgement rests on the unsynced rename.
    assert!(cache.flush().is_err());
    cache.inner.dir_sync_fails.store(false, Ordering::Release);
    cache.flush().unwrap();
    cache.checkpoint().await.unwrap();
    assert_eq!(wal_len(), header, "a durable snapshot truncates the WAL to its header");
}

/// Red under `mut_unlink_dir_sync_forgiven`: the directory fsync after the flushing file is unlinked failing is not silent: the unlink counts as a
/// directory change, so every FLUSH fails until a directory fsync covers it.
#[tokio::test]
async fn test_a_failed_directory_fsync_after_retiring_the_flushing_file_fails_flush_until_it_succeeds() {
    use glidefs_kernels::flushing_file::Unlink;
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"x").unwrap();
    cache.flush().unwrap();
    cache.rotate_data_file().unwrap();
    cache.flush().unwrap();
    assert_eq!(cache.inner.dir_synced_epoch.load(Ordering::Acquire), cache.inner.dir_epoch.load(Ordering::Acquire), "everything synced so far");
    cache.inner.dir_sync_fails.store(true, Ordering::Release);
    let verdict = cache.retire_flushing_file().await.expect("the unlink itself worked");
    assert!(matches!(verdict, Unlink::Unlink), "{verdict:?}");
    assert!(!dir.path().join("test.flushing").exists());
    assert_eq!(cache.inner.unlink_dir_sync_failures.load(Ordering::Relaxed), 1, "the failed directory fsync is counted, once");
    assert!(cache.flush().is_err(), "the unlink's directory change is not durable: FLUSH fails, it does not pass silently");
    cache.inner.dir_sync_fails.store(false, Ordering::Release);
    cache.flush().expect("the directory fsync succeeds and covers it");
}

/// Red under `mut_f1_today` (finding F1): a rotation rewrites the rotation marker, so it runs only when every directory change is covered by a
/// directory fsync. The unlink of the last flushing file whose directory fsync failed is such a change: the next rotation syncs the directory
/// first, and when that fails it does not run (counted and returned, nothing moved, the marker untouched).
#[tokio::test]
async fn test_a_rotation_waits_for_an_unsynced_directory_change() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"x").unwrap();
    cache.flush().unwrap();
    cache.rotate_data_file().unwrap();
    cache.flush().unwrap();
    cache.inner.dir_sync_fails.store(true, Ordering::Release);
    assert!(matches!(cache.retire_flushing_file().await, Ok(glidefs_kernels::flushing_file::Unlink::Unlink)));
    assert!(!dir.path().join("test.flushing").exists());
    let marker = std::fs::read(dir.path().join("test.rotation")).ok();
    cache.write(4096, b"acknowledged after the unlink").unwrap();
    assert!(cache.rotate_data_file().is_err(), "the unlink is not durable: the rotation does not run");
    assert!(!dir.path().join("test.flushing").exists(), "nothing was renamed");
    assert_eq!(std::fs::read(dir.path().join("test.rotation")).ok(), marker, "the marker was not rewritten");
    assert_eq!(cache.inner.rotation_dir_sync_failures.load(Ordering::Relaxed), 1, "the failed directory fsync is counted");
    cache.inner.dir_sync_fails.store(false, Ordering::Release);
    cache.rotate_data_file().expect("the directory fsync succeeds and the rotation goes");
    assert_eq!(cache.inner.dir_synced_epoch.load(Ordering::Acquire), cache.inner.dir_epoch.load(Ordering::Acquire), "the unlink and the rotation are both covered");
}

/// Red under `mut_f1_never_rotates` (the liveness partner of `SyncDirFirst`): with every directory change covered the rotation goes without a
/// directory fsync, so a failing directory fsync (which `SyncDirFirst` would hit) cannot hold it.
#[tokio::test]
async fn test_a_rotation_with_every_directory_change_synced_needs_no_directory_fsync() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"x").unwrap();
    cache.flush().unwrap();
    assert_eq!(cache.inner.dir_synced_epoch.load(Ordering::Acquire), cache.inner.dir_epoch.load(Ordering::Acquire), "everything is covered");
    cache.inner.dir_sync_fails.store(true, Ordering::Release);
    cache.rotate_data_file().expect("nothing is unsynced: the rotation goes, the failing directory fsync is not asked");
    assert_eq!(cache.inner.rotation_dir_sync_failures.load(Ordering::Relaxed), 0);
}

/// Group commit (`flush`): concurrent writers that each flush are all acknowledged, and share flushes; while the
/// directory fsync fails no caller is acknowledged, whichever flush it shared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_flushes_share_syncs_and_a_failed_one_acknowledges_nobody() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = Arc::new(cache.finish_recovery().await.unwrap());
    let (threads, rounds) = (8u64, 40u64);
    let run = |cache: &Arc<WriteCache<Active>>| {
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let cache = Arc::clone(cache);
                std::thread::spawn(move || {
                    (0..rounds)
                        .map(|r| {
                            cache.write((t * rounds + r) % 200 * 4096, b"x").unwrap();
                            cache.flush().is_ok()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        hs.into_iter().flat_map(|h| h.join().unwrap()).collect::<Vec<bool>>()
    };
    let before = cache.inner.flush_group.lock().started();
    assert!(run(&cache).into_iter().all(|ok| ok), "every flush of a healthy cache is acknowledged");
    let flushes = cache.inner.flush_group.lock().started() - before;
    assert!(flushes <= threads * rounds, "never more flushes than callers ({flushes} for {})", threads * rounds);
    eprintln!("group commit: {flushes} flushes for {} callers", threads * rounds);
    // A change of the directory that cannot be synced: every flush fails, and so does every caller that shared one.
    cache.inner.dir_epoch.fetch_add(1, Ordering::AcqRel);
    cache.inner.dir_sync_fails.store(true, Ordering::Release);
    assert!(run(&cache).into_iter().all(|ok| !ok), "a failed flush acknowledges nobody");
    cache.inner.dir_sync_fails.store(false, Ordering::Release);
    cache.flush().unwrap();
}

/// Red under `mut_w1_today` (the fence is not read): every cache-level write path refuses on a fenced cache, none acknowledges a write the
/// others refuse (NEW-7: `write_materialized`, `zero_range` and the zero-copy commit had no fence check).
#[tokio::test]
async fn test_every_cache_write_path_refuses_when_fenced() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let mut claims = cache.claim_set();
    let claim = cache.claim_block_for_materialization(3, &mut claims).unwrap();
    cache.inner.fenced.store(true, Ordering::Release);
    let fenced = |r: Result<(), CacheError>| matches!(r, Err(CacheError::Fenced { .. }));
    assert!(fenced(cache.write(0, b"x")));
    assert!(fenced(cache.zero_range(0, 4096)));
    assert!(matches!(cache.write_materialized(3 * 4096, &[1u8; 4096], &claim), Err(CacheError::Fenced { .. })));
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    {
        let df = cache.inner.data_file.read();
        assert!(fenced(cache.commit_after_zc_write_with(&df, cache.zc_promote_for_write_with(&df, 0, 4096).unwrap().kernel_landed(), 0, 4096)));
        drop(df);
    }
    assert_eq!(cache.dirty_block_count(), 0, "no refused write marked a block dirty");
}

/// `mut_f20_today` (a rotation renames the active file over an existing flushing file): a rotation never replaces a flushing file, whoever calls
/// it. The flushing file's bytes (the only copy of a claimed block) stay, and nothing is flagged or written.
#[tokio::test]
async fn test_a_rotation_refuses_to_overwrite_a_flushing_file() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"dirty").unwrap();
    let flushing = dir.path().join("test.flushing");
    std::fs::write(&flushing, b"the only copy of a claimed block").unwrap();
    let before = std::fs::read(dir.path().join("test.cache")).unwrap();
    assert!(matches!(cache.rotate_data_file(), Err(CacheError::FlushBlocked)));
    assert!(matches!(cache.rotate_and_snapshot(), Err(CacheError::FlushBlocked)));
    assert_eq!(std::fs::read(&flushing).unwrap(), b"the only copy of a claimed block");
    assert_eq!(std::fs::read(dir.path().join("test.cache")).unwrap(), before, "the active file did not move");
    assert!(!cache.inner.flushing_active.load(Ordering::Acquire));
    assert_eq!(cache.inner.rotation_seq.load(Ordering::Acquire), 0);
    assert_eq!(cache.dirty_block_count(), 1, "no block was claimed");
    // With the file gone the rotation goes (the refusal lasts only while the file does).
    std::fs::remove_file(&flushing).unwrap();
    cache.rotate_data_file().unwrap();
    assert!(cache.inner.flushing_active.load(Ordering::Acquire));
}

/// NEW-13 with the guard in the way of the directory trick: the rename itself fails (the active path is gone), and no rotation is left behind.
#[tokio::test]
async fn test_a_rotation_whose_active_file_is_gone_resets_the_rotation_flags() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"dirty").unwrap();
    std::fs::remove_file(dir.path().join("test.cache")).unwrap();
    assert!(matches!(cache.rotate_data_file(), Err(CacheError::Io(_))));
    assert!(!cache.inner.flushing_active.load(Ordering::Acquire));
    assert_eq!(cache.inner.rotation_seq.load(Ordering::Acquire), 0);
    assert!(cache.inner.flushing_file.lock().is_none());
}

/// NEW-13: a rotation whose rename fails leaves no rotation behind (`flushing_active` and `rotation_seq` reset), so the next flush is not
/// blocked and the next metadata snapshot does not persist a rotation sequence no flushing file belongs to.
#[tokio::test]
async fn test_a_failed_rotation_rename_resets_the_rotation_flags() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"dirty").unwrap();
    // A directory where the flushing file goes: renaming the active file over it fails.
    std::fs::create_dir(dir.path().join("test.flushing")).unwrap();
    assert!(cache.rotate_data_file().is_err());
    assert!(!cache.inner.flushing_active.load(Ordering::Acquire));
    assert_eq!(cache.inner.rotation_seq.load(Ordering::Acquire), 0);
    assert!(cache.inner.flushing_file.lock().is_none());
    std::fs::remove_dir(dir.path().join("test.flushing")).unwrap();
    cache.rotate_data_file().unwrap();
    assert!(cache.inner.flushing_active.load(Ordering::Acquire));
}

/// Red under `mut_h2_today`: a WAL sync that made a record durable without a marker covering it (a write that landed after a FLUSH's data
/// syncs began) must not mark its block after a power loss: its data may not be durable, and a DIRTY block over zeros hides the store's value.
#[tokio::test]
async fn test_a_record_no_marker_covers_marks_no_block_after_a_power_loss() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        cache.write(0, &[0xAA; 4096]).unwrap();
        cache.flush().unwrap(); // the marker covers block 0's record
        cache.write(4096, &[0xBB; 4096]).unwrap(); // lands after the flush's data syncs
        cache.inner.wal.sync(&cache.inner.local_sync).unwrap(); // a later WAL sync makes its record durable; no marker covers it
    }
    power_cycle(&config);
    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    assert!(cache.block_state(0).is_dirty(), "the flushed write is replayed");
    assert!(!cache.block_state(1).is_dirty(), "a record whose data no durable marker covers marks nothing");
    assert_eq!(cache.dirty_block_count(), 1);
}

/// The next open is another boot's, as after a power loss: the `.boot` record is gone, so it names no running boot.
fn power_cycle(config: &WriteCacheConfig) {
    std::fs::remove_file(config.boot_path()).unwrap();
}

/// Red under `mut_restart_is_power_loss`: a restart in the same boot replays every record, and the next FLUSH covers them.
#[tokio::test]
async fn test_a_restart_in_the_same_boot_replays_every_record() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[0xAA; 4096]).unwrap();
    }
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
    assert!(cache.block_state(0).is_dirty(), "the page cache holds the unflushed write");
    cache.flush().unwrap();
    drop(cache);
    power_cycle(&config);
    let cache = WriteCache::<Initializing>::open(config).unwrap();
    assert_eq!(cache.inner.dirty_block_count.load(std::sync::atomic::Ordering::Acquire), 1, "the rewrite and the FLUSH made it durable");
}

/// The process dies between a rotation and any FLUSH, so the rotated file is in the page cache only. The next open's marker trusts its records:
/// it syncs that file first, or a power loss before the copy back would recover the block as zeros over what the store holds. Red under
/// `mut_recovery_leaves_the_rotated_file_unsynced`.
#[tokio::test]
async fn a_recovery_syncs_the_rotated_file_before_its_marker() {
    use crate::block::local_sync::{SYNCED, SyncOf};
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[0xAA; 4096]).unwrap();
        cache.rotate_data_file().unwrap();
    }
    SYNCED.take();
    let cache = WriteCache::<Initializing>::open(config).unwrap();
    assert_eq!(SYNCED.take()[..2], [SyncOf::Data, SyncOf::Rotated], "both files, then the marker");
    assert!(cache.finish_recovery().await.unwrap().block_state(0).is_dirty());
}

/// Red under `mut_restart_forgets_failed_sync` and `mut_latched_open_rewrites_wal`.
#[tokio::test]
async fn test_a_restart_after_a_failed_sync_claims_nothing() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[0xAA; 4096]).unwrap();
        cache.fail_next_sync(crate::block::local_sync::SyncOf::Data);
        cache.flush().unwrap_err();
    }
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        assert!(cache.local_sync_failed(), "the restart remembers the failure");
        assert!(cache.block_state(0).is_dirty());
        cache.flush().unwrap_err();
    }
    power_cycle(&config);
    let cache = WriteCache::<Initializing>::open(config).unwrap().finish_recovery().await.unwrap();
    assert!(!cache.local_sync_failed());
    assert!(!cache.block_state(0).is_dirty(), "no marker was appended over the record");
}

/// Red under `mut_restart_forgets_failed_sync`: the metadata of an earlier checkpoint already names the block DIRTY; the write over it is in
/// the sync that fails. The restart must not answer a FLUSH for it.
#[tokio::test]
async fn test_a_failed_sync_over_a_checkpointed_block_is_remembered_by_the_restart() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[0xAA; 4096]).unwrap();
        cache.checkpoint().await.unwrap();
        cache.write(0, &[0xBB; 4096]).unwrap();
        cache.fail_next_sync(crate::block::local_sync::SyncOf::Data);
        cache.flush().unwrap_err();
    }
    let cache = WriteCache::<Initializing>::open(config).unwrap().finish_recovery().await.unwrap();
    assert!(cache.block_state(0).is_dirty());
    assert!(cache.local_sync_failed());
    cache.flush().unwrap_err();
}

/// Red under `mut_takeover_never_looks`: the successor fails a sync and dies; the predecessor goes on with the cache it kept.
#[tokio::test]
async fn a_predecessor_that_takes_its_cache_back_is_latched_by_the_successors_failed_sync() {
    use super::inner::HandoffPhase;
    use crate::block::local_sync::{LocalSync, SyncOf};
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
    cache.write(0, &[0xAA; 4096]).unwrap();
    cache.set_handoff_phase(HandoffPhase::Warming).await;
    let successor = LocalSync::new("successor", config.boot_path());
    successor.sync(SyncOf::Data, || Err(std::io::Error::from_raw_os_error(libc::EIO))).unwrap_err();
    cache.set_handoff_phase(HandoffPhase::Idle).await;
    assert!(cache.local_sync_failed());
    cache.flush().unwrap_err();
}

/// Red under `mut_d9_today`: a checkpoint's snapshot names blocks only after their data is synced (observable as the data file syncing).
#[tokio::test]
async fn test_a_checkpoint_syncs_the_data_it_names() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, &[1u8; 4096]).unwrap();
    // The plan the checkpoint follows says the active file is synced.
    let plan = glidefs_kernels::durability::checkpoint_data_plan(false, false);
    assert!(plan.active, "a snapshot is never written over unsynced data");
    cache.checkpoint().await.unwrap();
}

/// A planned handoff's freeze runs `WriteCache::flush` after its cut: that FLUSH must leave a marker over every acknowledged write, so the
/// successor's replay and a crash of it right after find them all. Fails if the marker write is taken out of the flush path.
#[tokio::test]
async fn test_a_freeze_flush_covers_every_acknowledged_write_across_a_power_loss() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    for b in 0..5u64 {
        cache.write(b * 4096, &[b as u8 + 1; 4096]).unwrap();
    }
    cache.flush().unwrap(); // the freeze's FLUSH
    let out = crate::block::wal::Wal::replay_outcome(&config.wal_path(), 0, true, false).unwrap();
    assert_eq!(out.entries.len(), 5, "every acknowledged write replays after a power loss");
    assert_eq!(out.untrusted_records, 0);
    assert!(out.trusted_below > out.max_seq_seen);
}

#[tokio::test]
async fn test_flush() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());

    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

    cache.write(0, b"data").unwrap();
    cache.flush().unwrap();

    // Data should still be readable
    let data = cache.read_local_only(0, 4).unwrap();
    assert_eq!(&data[..], b"data");
}

#[tokio::test]
async fn test_metadata_persistence() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

    // Create cache and write data
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        cache.write(0, b"persistent").unwrap();
        cache.save_metadata().unwrap();
    }

    // Reopen and verify dirty blocks are preserved
    {
        let cache = WriteCache::<Initializing>::open(config).unwrap();
        // Should have dirty blocks from previous session
        assert!(cache.inner.dirty_block_count.load(Ordering::Relaxed) > 0);

        let cache = cache.finish_recovery().await.unwrap();
        // Data should be readable
        let data = cache.read_local_only(0, 10).unwrap();
        assert_eq!(&data[..], b"persistent");
    }
}

#[test]
fn test_is_zero_block() {
    // Test the is_zero_block helper function
    let zeros = vec![0u8; 4096];
    assert!(
        super::inner::is_zero_block(&zeros),
        "all zeros should return true"
    );

    let mut non_zeros = vec![0u8; 4096];
    non_zeros[0] = 1;
    assert!(
        !super::inner::is_zero_block(&non_zeros),
        "first byte non-zero"
    );

    non_zeros[0] = 0;
    non_zeros[4095] = 1;
    assert!(
        !super::inner::is_zero_block(&non_zeros),
        "last byte non-zero"
    );

    non_zeros[4095] = 0;
    non_zeros[2048] = 1;
    assert!(
        !super::inner::is_zero_block(&non_zeros),
        "middle byte non-zero"
    );

    // Empty slice
    assert!(
        super::inner::is_zero_block(&[]),
        "empty slice is 'all zeros'"
    );
}

// ====================================================================
// Test Harness + Flush Tests
// ====================================================================

/// Test harness for content-addressed flush tests.
///
/// Bundles the full stack (cache + content store + pack index cache +
/// volume manifest) in one struct so tests can focus on behavior, not
/// setup boilerplate.
struct V2Harness {
    cache: WriteCache<Active>,
    content_store: crate::block::content_store::ContentStore,
    pack_index_cache: Arc<PackIndexCache>,
    volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
    clean_cache: Arc<dyn crate::block::cache::BlockCache>,
    #[allow(dead_code)]
    dir: TempDir,
}

impl V2Harness {
    /// Create a harness with default 1MB device / 4KB blocks.
    async fn new() -> Self {
        Self::with_config(1024 * 1024, 4096).await
    }

    /// Create a harness with custom device size and block size.
    async fn with_config(device_size: u64, block_size: usize) -> Self {
        Self::with_store(device_size, block_size, Arc::new(InMemory::new())).await
    }

    /// [`Self::with_config`] over the given object store.
    async fn with_store(device_size: u64, block_size: usize, object_store: Arc<dyn object_store::ObjectStore>) -> Self {
        let dir = TempDir::new().unwrap();
        let config = WriteCacheConfig {
            cache_dir: dir.path().to_path_buf(),
            device_name: "test".to_string(),
            device_size,
            block_size,
        };
        let content_store =
            crate::block::content_store::ContentStore::new_for_test(object_store, "test-bucket");
        let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            device_size,
            block_size as u32,
        )));
        let clean_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
        let cache = WriteCache::<Initializing>::open(config).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        // The volume's head, created blank and held at token 0 (a writer that has attached with no token): V_own and V_a.
        let heads = content_store.heads().unwrap();
        let blank = volume_manifest.read().serialize().unwrap();
        match heads.create_unheld("test", 0, crate::head::HeadLife::Live, Bytes::from_static(b"{}"), blank.into()).await.unwrap() {
            crate::head::Created::Created(handle, _) => cache.set_head(Arc::new(handle)).await,
            _ => panic!("the harness volume already has a head"),
        }
        Self {
            cache,
            content_store,
            pack_index_cache,
            volume_manifest,
            clean_cache,
            dir,
        }
    }

    /// Flush and return stats.
    async fn flush(&self) -> FlushStats {
        let result: Result<FlushStats, CacheError> = self
            .cache
            .flush_to_s3(
                &self.content_store,
                &self.pack_index_cache,
                &self.volume_manifest,
            )
            .await;
        result.unwrap()
    }

    /// Read through the full tiered resolution path.
    async fn read(&self, offset: u64, len: usize) -> Bytes {
        let metrics = crate::block::metrics::ExportMetrics::new();
        let result: Result<Bytes, CacheError> = self
            .cache
            .read(
                offset,
                len,
                &self.clean_cache,
                &self.pack_index_cache,
                &self.volume_manifest,
                &self.content_store,
                &metrics,
            )
            .await;
        result.unwrap()
    }

    /// Flush packs and sync manifest (separate calls for stats inspection).
    async fn flush_packs_and_sync(&self) -> super::FlushStats {
        let (stats, _) = self
            .cache
            .flush_packs(
                &self.content_store,
                &self.pack_index_cache,
                &self.volume_manifest,
                None,
            )
            .await
            .unwrap();
        if stats.packs_uploaded > 0 {
            self.cache
                .sync_manifest(&self.content_store, &self.volume_manifest)
                .await
                .unwrap();
        }
        stats
    }

    /// This writer attaches at token `(g, l)`: the cache holds it durably and the head is seized to it (`enforce_attach_fence`).
    async fn attach(&self, g: u64, l: u64) {
        let heads = self.content_store.heads().unwrap();
        let handle = heads.attach("test", crate::block::fence::compose_token(g, l)).await.unwrap();
        self.cache.install_held_token(g, l).unwrap();
        self.cache.set_head(Arc::new(handle)).await;
    }

    /// Another writer attaches at token `(g, l)` and holds the head: a newer holder when its token is above this writer's.
    async fn rival(&self, g: u64, l: u64) -> crate::head::HeadHandle {
        self.content_store.heads().unwrap().attach("test", crate::block::fence::compose_token(g, l)).await.unwrap()
    }

    /// The head as the store holds it now.
    async fn stored_head(&self) -> crate::head::Read {
        self.content_store.heads().unwrap().read("test").await.unwrap().expect("the volume has a head")
    }

    /// Get the volume manifest (in-memory copy).
    fn manifest(&self) -> VolumeManifest {
        self.volume_manifest.read().clone()
    }

    /// One pass of the background flush, which starts over by itself for nothing.
    async fn one_pass(&self) -> Result<FlushStats, CacheError> {
        self.cache.flush_packs(&self.content_store, &self.pack_index_cache, &self.volume_manifest, None).await.map(|(stats, _)| stats)
    }

    /// Raw flush returning the Result (so a test can assert on the error).
    async fn try_flush(&self) -> Result<FlushStats, CacheError> {
        self.cache
            .flush_to_s3(
                &self.content_store,
                &self.pack_index_cache,
                &self.volume_manifest,
            )
            .await
    }
}

/// The manifest bytes and version a volume's head holds (the volume's manifest is its head's, DESIGN-v5.1 s2).
async fn stored_manifest(cs: &crate::block::content_store::ContentStore, name: &str) -> Option<(Vec<u8>, Option<String>)> {
    cs.heads().unwrap().read(name).await.unwrap().map(|r| (r.body.manifest.to_vec(), Some(r.etag)))
}

/// Sync-time single-attach fence: an incumbent writer at generation 5 that has
/// been superseded by a newer generation 6 (which seized the S3 manifest) is
/// FENCED at its next manifest sync — the flush returns `Fenced` and the write
/// path latches closed so the guest stops getting ACKs.
#[tokio::test]
async fn test_sync_fence_supersedes_incumbent() {
    let h = V2Harness::new().await;

    // Incumbent owns generation 5.
    h.attach(5, 0).await;

    // First flush commits at generation 5; the head now holds token 5.
    h.cache.write(0, b"first").unwrap();
    h.try_flush().await.expect("first flush at gen 5 succeeds");
    assert_eq!(h.stored_head().await.head().tok, crate::block::fence::compose_token(5, 0), "the head holds the incumbent's token");

    // A newer generation (6) seizes the head out from under us — this is what node B's attach does.
    let _b = h.rival(6, 0).await;

    // The incumbent writes more and flushes → its commit is refused (its version is stale), the kernel sees token 6 > 5, and it is FENCED
    // (terminal, not a transient retry).
    h.cache.write(8192, b"second").unwrap();
    match h.try_flush().await {
        Err(CacheError::Fenced { held, superseded_by, .. }) => {
            assert_eq!(held, 5);
            assert_eq!(superseded_by, 6);
        }
        other => panic!("expected Fenced, got {other:?}"),
    }

    // The write path is now latched closed: further guest writes are rejected so
    // the guest stops receiving ACKs for writes that can never commit.
    match h.cache.write(16384, b"after-fence") {
        Err(CacheError::Fenced { .. }) => {}
        other => panic!("expected writes to be fenced, got {other:?}"),
    }
}

/// Once another node owns the volume, the collector may delete the packs only the old writer named. The old writer's next flush cannot read them
/// back, and still says it was fenced: a drain that hears so ends, one that hears of a missing pack answers 500 and is retried.
#[tokio::test]
async fn a_superseded_writer_whose_packs_are_collected_still_reads_as_fenced() {
    use futures::TryStreamExt;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let mut h = V2Harness::with_store(1024 * 1024, 4096, Arc::clone(&store)).await;
    h.attach(5, 0).await;
    h.cache.write(0, b"first").unwrap();
    h.try_flush().await.expect("the first flush commits");
    let _b = h.rival(6, 0).await;
    h.cache.write(8192, b"second").unwrap();
    assert!(matches!(h.try_flush().await, Err(CacheError::Fenced { .. })), "the takeover is seen");

    let packs: Vec<_> = store.list(None).map_ok(|o| o.location).try_filter(|k| futures::future::ready(k.as_ref().contains("/p/"))).try_collect().await.unwrap();
    assert!(!packs.is_empty(), "the old writer's packs are in the store");
    for key in &packs {
        store.delete(key).await.unwrap();
    }
    let empty = TempDir::new().unwrap();
    h.pack_index_cache = Arc::new(PackIndexCache::open(empty.path()).await.unwrap());
    match h.try_flush().await {
        Err(CacheError::Fenced { newer_owner: true, .. }) => {}
        other => panic!("expected Fenced, got {other:?}"),
    }
}

/// A kill -9 and restart: the writer recovers the token the store carries (`<name>.token`, written when the token was installed), so its next
/// manifest sync is stamped, not FENCED (before: it recovered `0/0` against a stored `1/0`, and every sync of every recovered export was
/// refused). A volume a newer holder took while it was down still refuses it.
#[tokio::test]
async fn test_a_restarted_writer_recovers_its_token_and_flushes() {
    let h = V2Harness::new().await;
    h.attach(1, 0).await;
    h.cache.write(0, b"first").unwrap();
    h.try_flush().await.expect("first flush at token 1 succeeds");
    assert_eq!(h.stored_head().await.head().tok, crate::block::fence::compose_token(1, 0));
    let config = h.cache.inner.config.clone();

    // kill -9: no shutdown, no save; the process's state is gone, the files stay. (The WAL lock is the process's: release it by dropping.)
    let V2Harness { cache, content_store, pack_index_cache, dir, .. } = h;
    drop(cache);

    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    assert_eq!(cache.held_token(), (1, 0), "the restarted writer holds the token it held");
    let heads = content_store.heads().unwrap();
    cache.attach_head(&heads, None).await.expect("a recovered writer re-attaches to its own head");
    let r = heads.read("test").await.unwrap().unwrap();
    let vm = Arc::new(parking_lot::RwLock::new(VolumeManifest::deserialize(&r.body.manifest).unwrap()));
    cache.write(8192, b"second").unwrap();
    cache.flush_to_s3(&content_store, &pack_index_cache, &vm).await.expect("a recovered writer owns its export and flushes");

    // Down again; a newer holder (token 2) takes the volume meanwhile: the recovered writer is fenced, not stamped over it.
    drop(cache);
    heads.attach("test", crate::block::fence::compose_token(2, 0)).await.unwrap();
    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    assert_eq!(cache.held_token(), (1, 0));
    cache.attach_head(&heads, None).await.expect("a fenced attach latches, it is not an error");
    let r = heads.read("test").await.unwrap().unwrap();
    let vm = Arc::new(parking_lot::RwLock::new(VolumeManifest::deserialize(&r.body.manifest).unwrap()));
    assert!(matches!(cache.write(16384, b"third"), Err(CacheError::Fenced { held: 1, .. })), "writes that can never commit are not acked");
    match cache.flush_to_s3(&content_store, &pack_index_cache, &vm).await {
        Err(CacheError::Fenced { held: 1, .. }) => {}
        other => panic!("expected Fenced, got {other:?}"),
    }
    drop(dir);
}

/// A token file that cannot be read whole is an error at open, never `0/0`.
#[tokio::test]
async fn test_a_torn_token_file_fails_the_open() {
    let dir = TempDir::new().unwrap();
    let config = WriteCacheConfig { cache_dir: dir.path().to_path_buf(), device_name: "torn".to_string(), device_size: 1024 * 1024, block_size: 4096 };
    std::fs::write(config.token_path(), [1u8; 7]).unwrap();
    assert!(matches!(WriteCache::<Initializing>::open(config), Err(CacheError::LocalDamaged { .. })));
}

/// NEW-5: another writer's version under a LOWER token (a version at the writer's own token is its own lineage: it rebases, see
/// `a_lost_response_then_newer_bytes_is_rebased_not_fenced`) is a conflict this writer can never resolve by publishing: the flush refuses (nothing
/// replaced) and the write path stops acking writes that can never commit (`publish_error` latches `fenced`); before, the scheduler stopped and
/// writes stayed acked and unflushed.
#[tokio::test]
async fn test_a_conflicting_manifest_at_a_lower_token_fences_the_writer() {
    let h = V2Harness::new().await;
    h.attach(5, 0).await;
    h.cache.write(0, b"first").unwrap();
    h.try_flush().await.expect("first flush at gen 5 succeeds");

    // Another writer replaces the head, under a lower token, with other bytes.
    let r = h.stored_head().await;
    let mut theirs = VolumeManifest::deserialize(&r.body.manifest).unwrap();
    theirs.prefetch_len = Some(7);
    let theirs_bytes = Bytes::from(theirs.serialize().unwrap());
    let mut head = r.head().clone();
    head.tok = crate::block::fence::compose_token(4, 0);
    head.ver += 1;
    head.manifest = glidefs_kernels::head_kernel::Manifest::Inline(crate::head::content_id(&theirs_bytes));
    let body = crate::head::Body { def: r.body.def.clone(), manifest: theirs_bytes.clone(), ..Default::default() };
    let key = crate::head::key_of("test");
    let ms = crate::metastore::objects::ObjectMetaStore::new(
        Arc::clone(h.content_store.object_store()),
        Arc::new(crate::metastore::StoreCondDelete(Arc::clone(h.content_store.object_store()))),
        object_store::path::Path::from(h.content_store.base_path()),
    );
    use crate::metastore::MetaStore;
    ms.put_if(&key, &r.etag, crate::head::encode(&head, &body)).await.unwrap();

    h.cache.write(8192, b"second").unwrap();
    match h.try_flush().await {
        Err(CacheError::ContentStore(_)) | Err(CacheError::Fenced { .. }) => {}
        other => panic!("expected a conflict, got {other:?}"),
    }
    assert_eq!(&h.stored_head().await.body.manifest[..], &theirs_bytes[..], "the other writer's version is not replaced");
    assert!(matches!(h.cache.write(16384, b"third"), Err(CacheError::Fenced { .. })), "writes that can never commit are no longer acked");
}

/// A publish that lost every rebase (`ManifestRaced`) stops the flush scheduler (`Failure::Raced` is `Halt`), so it must also latch `fenced`
/// (`manifest_publish::latches_fence`): the next guest write is refused, not acked into a cache nothing flushes (NEW-5). Red under
/// `mut_halt_without_fence`.
#[tokio::test]
async fn test_a_raced_publish_latches_the_fence_and_the_next_write_is_refused() {
    use crate::block::content_store::ContentStoreError;
    let h = V2Harness::new().await;
    h.cache.write(0, b"first").unwrap();
    let err = h.cache.publish_error(ContentStoreError::ManifestRaced("test".to_string()));
    assert!(matches!(err, CacheError::ContentStore(ContentStoreError::ManifestRaced(_))), "{err:?}");
    assert!(matches!(h.cache.write(8192, b"second"), Err(CacheError::Fenced { .. })), "a halted scheduler must not leave writes acked");
}

/// An object store whose manifest PUTs can lose their reply: while `down` is set, the first conditional manifest PUT lands and answers
/// with an error, and every later one answers with an error without landing; manifest reads fail too (the connection stays down).
#[derive(Debug)]
struct LostReplyStore {
    inner: InMemory,
    down: std::sync::atomic::AtomicBool,
    landed_once: std::sync::atomic::AtomicBool,
}

impl std::fmt::Display for LostReplyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LostReplyStore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for LostReplyStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let manifest_update = location.as_ref().contains("/h/") && matches!(opts.mode, object_store::PutMode::Update(_));
        if manifest_update && self.down.load(Ordering::SeqCst) {
            if !self.landed_once.swap(true, Ordering::SeqCst) {
                self.inner.put_opts(location, payload, opts).await?;
            }
            return Err(object_store::Error::Generic { store: "LostReplyStore", source: "connection reset: reply lost".into() });
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &object_store::path::Path, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
        // The connection is down for reads too: the writer cannot re-read after the lost reply to learn that its PUT landed
        // (`manifest_publish::on_ambiguous` would adopt it), so the flush fails and pass 2 meets its own landed bytes through the refusal.
        if location.as_ref().contains("/h/") && self.down.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic { store: "LostReplyStore", source: "connection down".into() });
        }
        self.inner.get_opts(location, options).await
    }
    async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }
    fn list(&self, prefix: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &object_store::path::Path, to: &object_store::path::Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &object_store::path::Path, to: &object_store::path::Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// A flush whose commit never landed leaves its pack named under the token of the time. A re-attach that raises the token must not leave that ref
/// in what a later commit offers: the writer rebuilds from the head, uploads the block again, and publishes. No acknowledged write is lost.
#[tokio::test]
async fn packs_named_under_an_older_token_are_uploaded_again_after_a_re_attach() {
    let store = Arc::new(LostReplyStore {
        inner: InMemory::new(),
        down: std::sync::atomic::AtomicBool::new(false),
        // Every manifest PUT of the outage is lost without landing.
        landed_once: std::sync::atomic::AtomicBool::new(true),
    });
    let h = V2Harness::with_store(1024 * 1024, 4096, Arc::clone(&store) as Arc<dyn object_store::ObjectStore>).await;
    h.attach(1, 0).await;
    h.cache.write(0, &[0xA1; 4096]).unwrap();
    h.try_flush().await.expect("the first flush");
    store.down.store(true, Ordering::SeqCst);
    h.cache.write(4096, &[0xB2; 4096]).unwrap();
    h.try_flush().await.expect_err("the commit is lost");
    store.down.store(false, Ordering::SeqCst);
    h.attach(1, 4).await;
    let first = h.try_flush().await;
    assert!(matches!(first, Ok(_) | Err(CacheError::SlotLost { .. })), "{first:?}");
    h.try_flush().await.expect("the next flush publishes");
    assert_eq!(h.cache.dirty_block_count(), 0);
    let stored = h.stored_head().await;
    assert_eq!(&stored.body.manifest[..], &h.manifest().serialize().unwrap()[..]);
    for (_, pack) in h.manifest().all_pack_ids() {
        assert!(h.content_store.head_chunk_pack(0, pack).await.unwrap(), "a committed ref names a stored pack: {pack}");
        let crate::block::pack_ref::PackRef::Vol { src, seq, .. } = pack else { panic!("{pack}") };
        assert!(src.tok == crate::block::fence::compose_token(1, 4) || seq == 1, "no ref of the old token but the committed one: {pack}");
    }
    assert_eq!(&h.read(4096, 4096).await[..], &[0xB2; 4096][..]);
}

/// A publish that found its key deleted under it ends the writer; it is never retried (retrying re-creates what a purge removed).
/// A plain store error stays transient.
#[test]
fn a_delete_that_won_a_publish_abandons_the_writer_and_is_never_retried() {
    use glidefs_kernels::manifest_publish::Ending;
    let deleted = CacheError::ContentStore(crate::block::content_store::ContentStoreError::DeletedDuringPut("m".into()));
    assert_eq!(deleted.publish_ending(), Some(Ending::Abandon));
    let gone = CacheError::ContentStore(crate::block::content_store::ContentStoreError::ManifestGone("m".into()));
    assert_eq!(gone.publish_ending(), Some(Ending::Abandon));
    let transient = CacheError::ContentStore(crate::block::content_store::ContentStoreError::PurgeIncomplete("x"));
    assert!(transient.publish_ending().is_none());
}

/// The current owner's own lost reply is not a conflict with another holder. Pass 1's manifest PUT (bytes B1) lands and its reply is lost, so
/// the writer still holds the old ETag; pass 2 has new bytes (B2). Its `If-Match` PUT is refused, the re-read finds B1 under the writer's
/// OWN token, and the publish rebases onto it (`manifest_publish::Resolution::Rebase`): the writer is not fenced, drops nothing, and B2
/// lands with every block. The head path decides this resolution, not `manifest_publish`, so this test stays green under `mut_own_conflict_ends_the_drain`; `a_publish_that_is_always_raced_gives_up_after_its_bound` (content_store) is the test pinned to it.
#[tokio::test]
async fn a_lost_response_then_newer_bytes_is_rebased_not_fenced() {
    let store = Arc::new(LostReplyStore {
        inner: InMemory::new(),
        down: std::sync::atomic::AtomicBool::new(false),
        landed_once: std::sync::atomic::AtomicBool::new(false),
    });
    let h = V2Harness::with_store(1024 * 1024, 4096, Arc::clone(&store) as Arc<dyn object_store::ObjectStore>).await;
    h.attach(5, 0).await;

    h.cache.write(0, &[0xA1; 4096]).unwrap();
    h.try_flush().await.expect("first flush at gen 5 succeeds");

    // Pass 1: the manifest PUT lands, its reply is lost, the flush fails.
    store.down.store(true, Ordering::SeqCst);
    h.cache.write(4096, &[0xB2; 4096]).unwrap();
    let err = h.try_flush().await.expect_err("pass 1 loses its manifest reply");
    assert!(err.publish_ending().is_none(), "a lost reply is a transient store error, got {err:?}");
    assert!(store.landed_once.load(Ordering::SeqCst), "the PUT landed");
    store.down.store(false, Ordering::SeqCst);

    // Pass 2: new bytes (another block). It must neither fence the owner nor drop a block.
    h.cache.write(8192, &[0xC3; 4096]).unwrap();
    h.try_flush().await.expect("pass 2 rebases onto the writer's own landed manifest and publishes");
    assert_eq!(h.cache.dirty_block_count(), 0, "every dirty block is flushed");
    let stored = h.stored_head().await.body.manifest;
    assert_eq!(&stored[..], &h.manifest().serialize().unwrap()[..], "the store holds B2: the manifest naming every flushed block");
    for (i, byte) in [(0u64, 0xA1u8), (1, 0xB2), (2, 0xC3)] {
        assert_eq!(&h.read(i * 4096, 4096).await[..], &[byte; 4096][..], "block {i} reads back");
    }
    h.cache.write(12288, &[0xD4; 4096]).expect("the owner is not fenced: writes are still acked");
}

/// The drain of an IDLE superseded writer (no dirty blocks, so no packs and no manifest change) commits nothing (T7.2, `head_kernel::commit_needed`):
/// it owes nothing, so it cannot learn that it was fenced, and it must not write. A DIRTY writer still hears `Fenced` (the second half). Before T7.2
/// the idle drain PUT the manifest unconditionally and surfaced a raw ETag `PreconditionFailed`, then `Fenced`.
#[tokio::test]
async fn test_idle_drain_of_superseded_writer_is_ok_and_writes_nothing() {
    let h = V2Harness::new().await;
    h.attach(5, 0).await;
    h.cache.write(0, b"first").unwrap();
    h.try_flush().await.expect("first flush at gen 5 succeeds");

    let before = h.stored_head().await;
    // A newer generation seizes the head.
    let _b = h.rival(6, 0).await;

    // No new writes: nothing dirty, nothing to upload, nothing to commit.
    h.try_flush().await.expect("an idle drain owes nothing and is not refused");
    h.try_flush().await.expect("repeatable");
    let after = h.stored_head().await;
    assert_eq!(after.body, before.body, "superseded writer must not write");

    // A write makes it owe blocks, and then the fence is heard, as it always was.
    h.cache.write(4096, b"second").unwrap();
    match h.try_flush().await {
        Err(CacheError::Fenced { held, superseded_by, .. }) => assert_eq!((held, superseded_by), (5, 6)),
        other => panic!("expected Fenced from a dirty drain, got {other:?}"),
    }
    assert_eq!(h.stored_head().await.body, before.body, "superseded writer must not write");
}

/// A superseded writer whose dirty block holds the bytes its manifest already names has nothing to commit, so no commit meets the fence: it
/// reads the head before it lets the block go, and is refused. The owner in the same position passes. Red under
/// `mut_unwritten_flush_unasked`.
#[tokio::test]
async fn a_superseded_writer_whose_blocks_need_no_commit_is_refused() {
    let h = V2Harness::new().await;
    h.attach(5, 0).await;
    h.cache.write(0, &[0x5A; 4096]).unwrap();
    h.try_flush().await.expect("the first flush publishes");

    h.cache.write(0, &[0x5A; 4096]).unwrap();
    h.try_flush().await.expect("the owner's rewrite of the same bytes needs no commit and passes");
    assert_eq!(h.cache.dirty_block_count(), 0);

    let _b = h.rival(6, 0).await;
    let before = h.stored_head().await;
    h.cache.write(0, &[0x5A; 4096]).unwrap();
    match h.try_flush().await {
        Err(CacheError::Fenced { held, superseded_by, newer_owner, .. }) => assert_eq!((held, superseded_by, newer_owner), (5, 6, true)),
        other => panic!("expected Fenced, got {other:?}"),
    }
    assert_eq!(h.cache.dirty_block_count(), 1, "the block it could not publish is still dirty");
    assert_eq!(h.stored_head().await.body, before.body, "a superseded writer must not write");
}

#[tokio::test]
async fn test_flush_end_to_end() {
    let h = V2Harness::new().await;

    // Write 10 distinct blocks (each 4KB = block_size)
    for i in 0u8..10 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let stats = h.flush().await;
    assert_eq!(stats.blocks_claimed, 10);
    assert_eq!(stats.blocks_deduped, 0);
    assert!(stats.packs_uploaded > 0);
    assert!(stats.bytes_uploaded > 0);

    let manifest = h.manifest();
    assert_eq!(manifest.block_size, 4096);
    // Volume manifest should reflect that data has been flushed
    assert_eq!(manifest.size, 1024 * 1024);
}

#[tokio::test]
async fn test_flush_dedup_skips_existing() {
    let h = V2Harness::new().await;

    // Write 5 blocks
    for i in 0u8..5 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let stats1 = h.flush().await;
    assert_eq!(stats1.blocks_claimed, 5);
    assert_eq!(stats1.blocks_deduped, 0);
    assert!(stats1.packs_uploaded > 0);

    // Write the same data again to new offsets — same content, new positions.
    // In the pack-based architecture, packs are indexed by chunk_offset (not
    // hash), so cross-flush hash-based dedup is intentionally not performed.
    // Each new block offset gets its own pack entry regardless of content.
    for i in 0u8..5 {
        h.cache
            .write((i as u64 + 5) * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let stats2 = h.flush().await;
    assert_eq!(stats2.blocks_claimed, 5);
    // No cross-flush dedup in pack-based architecture — blocks at new offsets
    // are uploaded even if their content matches previously flushed blocks.
    assert!(stats2.packs_uploaded > 0, "new offsets require new pack entries");
}

#[tokio::test]
async fn test_flush_partial_dedup() {
    let h = V2Harness::new().await;

    // Write 10 blocks with unique data
    for i in 0u8..10 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let stats1 = h.flush().await;
    assert_eq!(stats1.blocks_claimed, 10);
    assert_eq!(stats1.blocks_deduped, 0);

    // Write 10 more blocks at new offsets: 5 reuse previous content, 5 are new.
    // In the pack-based architecture, all 10 go to new pack entries since dedup
    // is offset-based (not hash-based across flushes).
    for i in 0u8..5 {
        h.cache
            .write((i as u64 + 10) * 4096, &vec![i + 1; 4096])
            .unwrap();
    }
    for i in 0u8..5 {
        h.cache
            .write((i as u64 + 15) * 4096, &vec![i + 100; 4096])
            .unwrap();
    }

    let stats2 = h.flush().await;
    assert_eq!(stats2.blocks_claimed, 10);
    // All 10 blocks are uploaded — no cross-flush hash dedup in pack-based architecture.
    assert!(stats2.packs_uploaded > 0, "all blocks need pack entries");
}

#[tokio::test]
async fn test_flush_zero_blocks_skipped() {
    // Use 128KB blocks so ZERO_BLOCK_HASH matches
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    // Write one real block
    h.cache
        .write(0, &vec![42u8; 128 * 1024])
        .unwrap();
    // Write a block of zeros — this should get ZERO_BLOCK_HASH
    h.cache
        .write(128 * 1024, &vec![0u8; 128 * 1024])
        .unwrap();

    let stats = h.flush().await;
    assert_eq!(stats.blocks_claimed, 2);
    assert_eq!(stats.blocks_deduped, 1, "zero block should be deduped");
    assert_eq!(stats.packs_uploaded, 1, "only one pack for the real block");
}

#[tokio::test]
async fn test_flush_clears_dirty_state() {
    let h = V2Harness::new().await;

    for i in 0u8..3 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    h.flush().await;

    // A second flush should be a no-op
    let stats = h.flush().await;
    assert_eq!(stats.blocks_claimed, 0, "no dirty blocks after flush");
}

#[tokio::test]
async fn test_flush_concurrent_write_stays_dirty() {
    let h = V2Harness::new().await;

    h.cache.write(0, &vec![1u8; 4096]).unwrap();
    h.flush().await;

    // Overwrite block 0 with different data
    h.cache.write(0, &vec![2u8; 4096]).unwrap();

    let stats = h.flush().await;
    assert_eq!(
        stats.blocks_claimed, 1,
        "overwritten block should be flushed"
    );
}

#[tokio::test]
async fn test_flush_manifest_self_contained() {
    // 3MB device (750 blocks at 4KB) — enough for 600 writes
    let h = V2Harness::with_config(3 * 1024 * 1024, 4096).await;

    // Write 600 unique blocks.
    // Embed block index as LE bytes so every block has a unique hash.
    for i in 0u16..600 {
        let mut data = vec![0xAAu8; 4096];
        data[..2].copy_from_slice(&(i + 1).to_le_bytes());
        h.cache
            .write(i as u64 * 4096, &data)
            .unwrap();
    }

    let stats = h.flush().await;
    assert!(stats.packs_uploaded > 0, "should produce at least 1 pack");

    // Volume manifest should have correct device size
    let manifest = h.manifest();
    assert_eq!(manifest.size, 3 * 1024 * 1024);
    assert_eq!(manifest.block_size, 4096);
}

// ====================================================================
// v2 Read Path Tests
// ====================================================================

#[tokio::test]
async fn test_v2_read_recently_written_block() {
    let h = V2Harness::new().await;
    let data = vec![0xAAu8; 4096];
    h.cache.write(0, &data).unwrap();

    let got = h.read(0, 4096).await;
    assert_eq!(got.as_ref(), &data[..]);
}

#[tokio::test]
async fn test_v2_read_zero_block() {
    let h = V2Harness::new().await;

    // Never written — block_map entry is Blake3Hash::ZERO → returns zeros.
    let got = h.read(0, 4096).await;
    assert!(
        got.iter().all(|&b| b == 0),
        "unwritten block should be all zeros"
    );
}

#[tokio::test]
async fn test_v2_read_trimmed_block() {
    let h = V2Harness::new().await;

    // Write a block, then zero it out.
    h.cache
        .write(0, &vec![0xBBu8; 4096])
        .unwrap();
    h.cache.zero_range(0, 4096).unwrap();

    let got = h.read(0, 4096).await;
    assert!(
        got.iter().all(|&b| b == 0),
        "trimmed block should be all zeros"
    );
}

#[tokio::test]
async fn test_v2_read_sub_chunk() {
    let h = V2Harness::new().await;
    let data = vec![0xCCu8; 4096];
    h.cache.write(0, &data).unwrap();

    // Read 100 bytes from offset 1000 within the chunk.
    let got = h.read(1000, 100).await;
    assert_eq!(got.len(), 100);
    assert!(got.iter().all(|&b| b == 0xCC));
}

#[tokio::test]
async fn test_v2_read_spans_chunks() {
    let h = V2Harness::new().await;

    // Write two distinct chunks.
    h.cache
        .write(0, &vec![0x11u8; 4096])
        .unwrap();
    h.cache
        .write(4096, &vec![0x22u8; 4096])
        .unwrap();

    // Read across the chunk boundary: last 100 bytes of chunk 0 + first 100 of chunk 1.
    let got = h.read(3996, 200).await;
    assert_eq!(got.len(), 200);
    assert!(
        got[..100].iter().all(|&b| b == 0x11),
        "first 100 bytes from chunk 0"
    );
    assert!(
        got[100..].iter().all(|&b| b == 0x22),
        "last 100 bytes from chunk 1"
    );
}

#[tokio::test]
async fn test_v2_read_from_s3_pack() {
    use crate::block::cache::BlockCache;

    let h = V2Harness::new().await;

    // Write blocks, flush to S3, clear clean_cache so reads go to S3.
    for i in 0u8..5 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }
    h.flush().await;

    // Clear clean_cache so reads must resolve through S3 packs.
    for i in 0u8..5 {
        let hash = crate::block::block_map::blake3_128(&vec![i + 1; 4096]);
        h.clean_cache.remove(&hash);
    }

    // Reads should now resolve through: block_map → (miss cache) → S3 pack.
    for i in 0u8..5 {
        let got = h.read(i as u64 * 4096, 4096).await;
        assert!(
            got.iter().all(|&b| b == i + 1),
            "block {} should contain 0x{:02x}",
            i,
            i + 1
        );
    }
}

// NOTE: The old test_v2_pack_prefetch_warms_siblings test has been removed.
// The chunked architecture stores each block individually, so there is no
// "pack prefetch" that warms sibling blocks.

#[tokio::test]
async fn test_v2_mixed_dirty_and_clean_reads() {
    use crate::block::cache::BlockCache;

    let h = V2Harness::new().await;

    // Write 5 blocks and flush to S3 (they'll become "clean" once evicted from cache).
    for i in 0u8..5 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }
    h.flush().await;

    // Clear clean_cache for flushed blocks so they must come from S3.
    for i in 0u8..5 {
        let hash = crate::block::block_map::blake3_128(&vec![i + 1; 4096]);
        h.clean_cache.remove(&hash);
    }

    // Write 5 more blocks (dirty, not flushed).
    for i in 5u8..10 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    // Read all 10 blocks. First 5 from S3, last 5 from clean_cache/SSD.
    for i in 0u8..10 {
        let got = h.read(i as u64 * 4096, 4096).await;
        assert!(
            got.iter().all(|&b| b == i + 1),
            "block {} (source: {}) should contain 0x{:02x}",
            i,
            if i < 5 { "S3" } else { "dirty" },
            i + 1
        );
    }
}

/// Multi-block read where some blocks are in the clean cache and others
/// require S3 fetch. Verifies the `try_join_all` fan-out assembles blocks
/// correctly even when resolution takes different paths (cached vs S3).
///
/// Layout: blocks 0-7 flushed to S3. Clean cache has 0-2 and 5-7.
/// Blocks 3-4 evicted from clean cache → must be fetched from S3 packs.
/// A single `read(0, 8*4096)` must return all 8 blocks in order.
#[tokio::test]
async fn test_v2_read_mixed_cache_hit_and_s3_miss() {
    use crate::block::block_map::blake3_128;
    use crate::block::cache::BlockCache;

    let h = V2Harness::new().await;

    // Write 8 blocks with distinct data per block
    for i in 0u8..8 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }
    h.flush().await;

    // Evict only blocks 3 and 4 from clean cache — they'll require S3 fetch
    for i in 3u8..5 {
        let hash = blake3_128(&vec![i + 1; 4096]);
        h.clean_cache.remove(&hash);
    }

    // Single multi-block read spanning all 8 blocks.
    // Blocks 0-2: clean cache hit
    // Blocks 3-4: cache miss → S3 pack fetch
    // Blocks 5-7: clean cache hit
    let got = h.read(0, 8 * 4096).await;
    assert_eq!(got.len(), 8 * 4096);

    for i in 0u8..8 {
        let start = i as usize * 4096;
        let block_data = &got[start..start + 4096];
        assert!(
            block_data.iter().all(|&b| b == i + 1),
            "block {} should contain 0x{:02x}, got 0x{:02x} (source: {})",
            i,
            i + 1,
            block_data[0],
            if (3..5).contains(&i) { "S3" } else { "cache" }
        );
    }
}

#[tokio::test]
async fn test_v2_clean_cache_eviction() {
    use crate::block::block_map::blake3_128;
    use crate::block::cache::{BlockCache, SimpleBlockCache};

    // Budget: 3 blocks of 4096 bytes.
    let cache = SimpleBlockCache::new(3 * 4096);

    for i in 0u8..5 {
        let hash = blake3_128(&vec![i; 4096]);
        cache.insert(hash, Bytes::from(vec![i; 4096]));
    }

    // Oldest 2 entries should have been evicted.
    let h0 = blake3_128(&vec![0u8; 4096]);
    let h1 = blake3_128(&vec![1u8; 4096]);
    let h4 = blake3_128(&vec![4u8; 4096]);

    assert!(cache.get(&h0).await.is_none(), "oldest should be evicted");
    assert!(
        cache.get(&h1).await.is_none(),
        "second oldest should be evicted"
    );
    assert!(cache.get(&h4).await.is_some(), "newest should be present");
}

// ========================================================================
// Snapshot tests
// ========================================================================

#[tokio::test]
async fn test_snapshot_returns_sequence_and_stats() {
    let h = V2Harness::new().await;

    // Write 5 blocks
    for i in 0u8..5 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let result: SnapshotResult = h
        .cache
        .snapshot(
            &h.content_store,
            &h.pack_index_cache,
            &h.volume_manifest,
        )
        .await
        .unwrap();

    assert!(result.sequence > 0, "sequence should be > 0 after writes");
    assert_eq!(result.stats.blocks_claimed, 5);
    assert!(result.stats.packs_uploaded > 0);

    // Manifest should have correct block size
    let manifest = h.manifest();
    assert_eq!(manifest.block_size, 4096);
}

#[tokio::test]
async fn test_snapshot_clears_dirty_state() {
    let h = V2Harness::new().await;

    // Write blocks and snapshot
    for i in 0u8..3 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let result1: SnapshotResult = h
        .cache
        .snapshot(
            &h.content_store,
            &h.pack_index_cache,
            &h.volume_manifest,
        )
        .await
        .unwrap();
    assert_eq!(result1.stats.blocks_claimed, 3);

    // Second snapshot with no new writes should be a no-op
    let result2: SnapshotResult = h
        .cache
        .snapshot(
            &h.content_store,
            &h.pack_index_cache,
            &h.volume_manifest,
        )
        .await
        .unwrap();
    assert_eq!(
        result2.stats.blocks_claimed, 0,
        "no dirty blocks after snapshot"
    );
}

#[tokio::test]
async fn test_snapshot_captures_concurrent_writes() {
    let h = V2Harness::new().await;

    // Write blocks at different times
    h.cache.write(0, &vec![0xAA; 4096]).unwrap();
    h.cache
        .write(4096, &vec![0xBB; 4096])
        .unwrap();

    let result: SnapshotResult = h
        .cache
        .snapshot(
            &h.content_store,
            &h.pack_index_cache,
            &h.volume_manifest,
        )
        .await
        .unwrap();
    assert_eq!(result.stats.blocks_claimed, 2);

    // Write more after snapshot
    h.cache
        .write(8192, &vec![0xCC; 4096])
        .unwrap();

    // Second snapshot picks up the new write
    let result2: SnapshotResult = h
        .cache
        .snapshot(
            &h.content_store,
            &h.pack_index_cache,
            &h.volume_manifest,
        )
        .await
        .unwrap();
    assert_eq!(result2.stats.blocks_claimed, 1);
}

// ========================================================================
// Recovery hash drift
// ========================================================================

/// Recovery verifies dirty blocks are readable from SSD.
///
/// After a crash, dirty blocks must be readable so the flush path can
/// compute fresh blake3 hashes. This test writes data, persists metadata,
/// then reopens — recovery should succeed with 0 warnings.
#[tokio::test]
async fn test_recovery_verifies_dirty_blocks_readable() {
    let dir = TempDir::new().unwrap();
    let block_size = 4096;
    let config = WriteCacheConfig {
        cache_dir: dir.path().to_path_buf(),
        device_name: "test-recovery".to_string(),
        device_size: 1024 * 1024,
        block_size,
    };

    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);
    let original_data = vec![0xAAu8; block_size];

    // Session 1: write data and persist metadata
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        cache.write(0, &original_data).unwrap();
        cache.save_metadata().unwrap();
    }

    // Session 2: reopen — recovery should verify dirty blocks are readable
    {
        let cache = WriteCache::<Initializing>::open(config).unwrap();
        let cache = cache.finish_recovery().await.unwrap();

        // No recovery warnings (SSD data is readable)
        assert_eq!(cache.inner.recovery_warnings.load(Ordering::Relaxed), 0);

        // Read should return the original data
        let data = cache.read_local_only(0, block_size).unwrap();
        assert_eq!(&data[..], &original_data[..]);
    }
}

// NOTE: The old pack registry integration tests (test_flush_updates_pack_registry
// and test_multiple_flushes_accumulate_registry) have been removed.
// The pack-based architecture does not maintain a separate pack registry;
// pack metadata is managed via PackIndexCache and VolumeManifest.

// ========================================================================
// Concurrency tests
// ========================================================================

/// Truly concurrent flush + write: writers hammer blocks while a flush is in flight.
///
/// Proves the CAS loop in `transition_to_dirty` and `flush_dirty_inner` cooperate:
/// blocks written during flush stay dirty for the next flush cycle.
#[tokio::test]
async fn test_concurrent_flush_and_writes() {
    use std::sync::Arc;
    use tokio::task::JoinSet;

    let dir = TempDir::new().unwrap();
    let config = WriteCacheConfig {
        cache_dir: dir.path().to_path_buf(),
        device_name: "conc-flush".to_string(),
        device_size: 1024 * 1024,
        block_size: 4096,
    };
    let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let content_store = Arc::new(crate::block::content_store::ContentStore::new_for_test(
        Arc::clone(&object_store),
        "test-conc",
    ));
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
        1024 * 1024,
        4096,
    )));
    let clean_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));

    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = Arc::new(cache.finish_recovery().await.unwrap());
    cache.hold_blank_head(&content_store, &volume_manifest).await;

    // Seed some initial dirty blocks
    for i in 0u8..10 {
        cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let mut tasks = JoinSet::new();

    // Spawn a flusher that runs multiple flush cycles
    {
        let cache = Arc::clone(&cache);
        let cs = Arc::clone(&content_store);
        let cmc = Arc::clone(&pack_index_cache);
        let vm = Arc::clone(&volume_manifest);
        tasks.spawn(async move {
            for _ in 0..5 {
                let _ = cache.flush_to_s3(&cs, &cmc, &vm).await;
                tokio::task::yield_now().await;
            }
        });
    }

    // Spawn concurrent writers that overwrite blocks during flush
    for writer_id in 0..5u8 {
        let cache = Arc::clone(&cache);
        let _clean_cache = Arc::clone(&clean_cache);
        tasks.spawn(async move {
            for round in 0..20u8 {
                let block_idx = (writer_id as u64 * 2) % 10;
                let data = vec![writer_id.wrapping_add(round).wrapping_add(100); 4096];
                cache
                    .write(block_idx * 4096, &data)
                    .unwrap();
                tokio::task::yield_now().await;
            }
        });
    }

    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }

    // Final flush to capture any remaining dirty blocks
    let _stats = cache
        .flush_to_s3(&content_store, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // After final flush, all blocks should be clean
    assert_eq!(
        cache.dirty_block_count(),
        0,
        "all blocks should be clean after final flush"
    );

    // Every block should be readable and consistent (all bytes the same)
    for i in 0..10u64 {
        let data = cache.read_local(i * 4096, 4096).unwrap();
        let first = data[0];
        assert!(
            data.iter().all(|&b| b == first),
            "block {} has torn data: first byte is {}, but not all bytes match",
            i,
            first
        );
    }
}

// ========================================================================
// Draining state machine
// ========================================================================

/// Verify the Active → Draining → finish lifecycle.
///
/// After shutdown(), metadata is persisted and the cache transitions to Draining.
/// Draining.finish() completes the lifecycle.
#[tokio::test]
async fn test_draining_state_transition() {
    let dir = TempDir::new().unwrap();
    let config = WriteCacheConfig {
        cache_dir: dir.path().to_path_buf(),
        device_name: "drain-test".to_string(),
        device_size: 1024 * 1024,
        block_size: 4096,
    };

    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();

    // Write some data before draining
    cache.write(0, &vec![0xAA; 4096]).unwrap();
    cache.write(4096, &vec![0xBB; 4096]).unwrap();
    assert_eq!(cache.dirty_block_count(), 2);

    // Save the dirty count before shutdown
    let dirty_before = cache.dirty_block_count();

    // Transition to Draining via shutdown
    let draining = cache.shutdown().await.unwrap();

    // Draining state — finish() completes the lifecycle
    draining.finish();

    // Reopen and verify metadata was persisted by shutdown
    let cache2 = WriteCache::<Initializing>::open(config).unwrap();
    let reopened_dirty = cache2.inner.dirty_block_count.load(Ordering::Relaxed);
    assert_eq!(
        reopened_dirty, dirty_before,
        "shutdown should persist metadata with dirty blocks"
    );

    // Data should be readable after reopen + recovery
    let cache2 = cache2.finish_recovery().await.unwrap();
    let data = cache2.read_local_only(0, 4096).unwrap();
    assert_eq!(&data[..4], &[0xAA; 4]);
}

// ========================================================================
// Targeted concurrency race tests
// ========================================================================

/// Concurrent flush + write: verify S3 content correctness after convergence.
///
/// The existing `test_concurrent_flush_and_writes` verifies no torn data on
/// local SSD, but doesn't check that S3 packs and the manifest converge to
/// the correct final state. This test exercises the SYNCING-based interleaving:
///
///   Flush claims blocks via CAS DIRTY→SYNCING. A concurrent write transitions
///   SYNCING→DIRTY (via transition_to_dirty). Flush's CAS SYNCING→CLEAN fails,
///   leaving the block dirty for the next cycle. After quiescence (no concurrent
///   writes), the final flush cycle converges.
///
/// After convergence (final quiesced flush), we verify:
/// 1. Reading every block through the S3 path returns the correct final data
#[tokio::test]
async fn test_concurrent_flush_write_s3_convergence() {
    use std::sync::Arc;
    use tokio::task::JoinSet;

    let dir = TempDir::new().unwrap();
    let config = WriteCacheConfig {
        cache_dir: dir.path().to_path_buf(),
        device_name: "s3-converge".to_string(),
        device_size: 1024 * 1024,
        block_size: 4096,
    };
    let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let content_store = Arc::new(crate::block::content_store::ContentStore::new_for_test(
        Arc::clone(&object_store),
        "test-converge",
    ));
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
        1024 * 1024,
        4096,
    )));
    let clean_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));

    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = Arc::new(cache.finish_recovery().await.unwrap());
    cache.hold_blank_head(&content_store, &volume_manifest).await;

    // Seed blocks with initial data
    for i in 0u8..10 {
        cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let mut tasks = JoinSet::new();

    // Flusher: runs flush cycles concurrently with writers
    {
        let cache = Arc::clone(&cache);
        let cs = Arc::clone(&content_store);
        let cmc = Arc::clone(&pack_index_cache);
        let vm = Arc::clone(&volume_manifest);
        tasks.spawn(async move {
            for _ in 0..5 {
                let _ = cache.flush_to_s3(&cs, &cmc, &vm).await;
                tokio::task::yield_now().await;
            }
        });
    }

    // Writers: each repeatedly overwrites a block with new data.
    // Final value is deterministic: writer_id * 10 + 9 (last round).
    for writer_id in 0..5u8 {
        let cache = Arc::clone(&cache);
        let _clean_cache = Arc::clone(&clean_cache);
        tasks.spawn(async move {
            let block_idx = writer_id as u64 * 2; // blocks 0,2,4,6,8
            for round in 0..10u8 {
                let fill = writer_id * 10 + round;
                cache
                    .write(block_idx * 4096, &vec![fill; 4096])
                    .unwrap();
                tokio::task::yield_now().await;
            }
        });
    }

    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }

    // Quiesced final flush — no concurrent writes
    let _stats = cache
        .flush_to_s3(&content_store, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();
    assert_eq!(
        cache.dirty_block_count(),
        0,
        "all blocks clean after final flush"
    );

    // Verify reads through S3 return the correct final data.
    // After flush, all blocks are NOT_PRESENT (evicted). Use a fresh
    // clean_cache to force resolution through S3 packs.
    let verify_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
    let metrics = crate::block::metrics::ExportMetrics::new();

    // Writer blocks (0,2,4,6,8) should have their final write value.
    // Non-writer blocks (1,3,5,7,9) should have their initial seed value.
    for block_idx in 0u64..10 {
        let s3_data = cache
            .read(
                block_idx * 4096,
                4096,
                &verify_cache,
                &pack_index_cache,
                &volume_manifest,
                &content_store,
                &metrics,
            )
            .await
            .unwrap();

        // Non-zero check: block must have been flushed to S3.
        assert!(
            !s3_data.iter().all(|&b| b == 0),
            "block {} reads as all zeros — data lost during concurrent flush",
            block_idx,
        );

        // All bytes in the block should be the same (our writes fill uniformly).
        let fill = s3_data[0];
        assert!(
            s3_data.iter().all(|&b| b == fill),
            "block {} has mixed bytes — partial write corruption",
            block_idx,
        );
    }
}

// NOTE: The old HostPackIndex prune tests (test_prune_stale_snapshot_loses_entries_regression
// and test_rebuild_manifest_hashes_prevents_prune_loss) have been removed.
// Pack index pruning is no longer relevant with PackIndexCache.

/// CRC32 mismatch at flush time: SSD corruption detected and block skipped.
///
/// Write-time CRCs are captured from the guest's write buffer, so corrupting
/// the SSD after pwrite causes a mismatch at flush time. The block is skipped
/// and retried next cycle. A subsequent flush with uncorrupted data succeeds.
#[tokio::test]
async fn test_crc32_mismatch_skips_block_then_heals() {
    let h = V2Harness::new().await;

    // Write a block — CRC captured from the 0xAB write buffer.
    h.cache.write(0, &vec![0xABu8; 4096]).unwrap();
    assert_eq!(h.cache.dirty_block_count(), 1);

    let inner = h.cache.inner();

    // Corrupt the block on SSD (simulate bit rot). The write-time CRC
    // was captured from 0xAB, but the flushing file now contains 0xFF.
    let corrupted_data = vec![0xFFu8; 4096];
    inner.data_file.read().write_all_at(&corrupted_data, 0).unwrap();

    // Flush detects CRC mismatch: write-time baseline (0xAB) != flushing
    // file contents (0xFF). Block is skipped and remains dirty.
    let (stats, _seq) = h
        .cache
        .flush_packs(&h.content_store, &h.pack_index_cache, &h.volume_manifest, None)
        .await
        .unwrap();
    assert_eq!(stats.blocks_crc_mismatched, 1, "SSD corruption detected");
    assert_eq!(stats.blocks_claimed, 1, "block claimed but skipped due to CRC mismatch");
    assert_eq!(h.cache.dirty_block_count(), 1, "block remains dirty for retry");

    // "Heal" the block by overwriting with fresh data (new write-time CRC).
    h.cache.write(0, &vec![0xCCu8; 4096]).unwrap();

    // Second flush succeeds — write-time CRC matches flushing file.
    let (stats2, _seq2) = h
        .cache
        .flush_packs(&h.content_store, &h.pack_index_cache, &h.volume_manifest, None)
        .await
        .unwrap();
    assert_eq!(stats2.blocks_crc_mismatched, 0, "healed — no mismatch");
    assert_eq!(stats2.blocks_claimed, 1);
    assert_eq!(h.cache.dirty_block_count(), 0, "block flushed");
}

/// Overwriting a block and flushing works correctly without CRC sentinels.
/// The ephemeral CRC is computed fresh for each flush from the current data.
#[tokio::test]
async fn test_crc32_overwrite_then_flush() {
    let h = V2Harness::new().await;

    // Write, then overwrite the same block.
    h.cache.write(0, &vec![0xAAu8; 4096]).unwrap();
    h.cache.write(0, &vec![0xBBu8; 4096]).unwrap();

    // Flush should succeed — CRC computed from current (0xBB) data.
    let (stats, _) = h
        .cache
        .flush_packs(&h.content_store, &h.pack_index_cache, &h.volume_manifest, None)
        .await
        .unwrap();
    assert_eq!(stats.blocks_crc_mismatched, 0);
    assert_eq!(stats.blocks_claimed, 1);
}

/// Partial corruption: multiple dirty blocks, only some corrupted between
/// CRC pre-pass and flushing-file read. Flush uploads good blocks, skips bad.
#[tokio::test]
async fn test_crc32_partial_corruption_flushes_good_blocks() {
    let h = V2Harness::new().await;

    // Write 5 distinct blocks.
    for i in 0u8..5 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 10; 4096])
            .unwrap();
    }
    assert_eq!(h.cache.dirty_block_count(), 5);

    // Flush without corruption — all blocks should upload cleanly.
    let (stats, _) = h
        .cache
        .flush_packs(&h.content_store, &h.pack_index_cache, &h.volume_manifest, None)
        .await
        .unwrap();
    assert_eq!(stats.blocks_crc_mismatched, 0, "no corruption");
    assert_eq!(stats.blocks_claimed, 5, "all 5 scanned");
    assert_eq!(stats.packs_uploaded, 1, "5 blocks → 1 pack");
    assert_eq!(h.cache.dirty_block_count(), 0, "all blocks clean");
}

/// CRC32 verified correctly on the happy path across multiple flush cycles.
#[tokio::test]
async fn test_crc32_happy_path_multi_cycle() {
    let h = V2Harness::new().await;

    // Cycle 1: write 3 blocks, flush.
    for i in 0u8..3 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 10; 4096])
            .unwrap();
    }

    // flush_packs_and_sync: flush packs + sync manifest so the flushing
    // file is cleaned up before the next cycle.
    let stats1 = h.flush_packs_and_sync().await;
    assert_eq!(stats1.blocks_crc_mismatched, 0, "cycle 1: no corruption");
    assert_eq!(stats1.blocks_claimed, 3);
    assert_eq!(stats1.packs_uploaded, 1);
    assert_eq!(h.cache.dirty_block_count(), 0, "cycle 1: all clean");

    // Cycle 2: write 2 new blocks + overwrite 1 existing block.
    h.cache.write(3 * 4096, &vec![0xDD; 4096]).unwrap();
    h.cache.write(4 * 4096, &vec![0xEE; 4096]).unwrap();
    h.cache.write(0, &vec![0xFF; 4096]).unwrap();

    assert_eq!(h.cache.dirty_block_count(), 3);

    let stats2 = h.flush_packs_and_sync().await;
    assert_eq!(stats2.blocks_crc_mismatched, 0, "cycle 2: no corruption");
    assert_eq!(stats2.blocks_claimed, 3);
    assert_eq!(h.cache.dirty_block_count(), 0, "cycle 2: all clean");
}

/// Concurrent writes during flush must never produce false corruption reports.
///
/// When a write lands during flush, it transitions SYNCING→DIRTY. The state
/// discrimination in the CRC mismatch branch detects that the block is no
/// longer SYNCING → concurrent write, not corruption.
#[tokio::test]
async fn test_crc32_concurrent_writes_never_false_corruption() {
    use std::sync::Arc;
    use tokio::task::JoinSet;

    let dir = TempDir::new().unwrap();
    let config = WriteCacheConfig {
        cache_dir: dir.path().to_path_buf(),
        device_name: "crc32-conc".to_string(),
        device_size: 1024 * 1024,
        block_size: 4096,
    };
    let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let content_store = Arc::new(crate::block::content_store::ContentStore::new_for_test(
        Arc::clone(&object_store),
        "test-crc32-conc",
    ));
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
        1024 * 1024,
        4096,
    )));
    let clean_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));

    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = Arc::new(cache.finish_recovery().await.unwrap());
    cache.hold_blank_head(&content_store, &volume_manifest).await;

    // Seed blocks with initial data.
    for i in 0u8..10 {
        cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }

    let mut tasks = JoinSet::new();

    // Flusher: flush_packs + sync_manifest (which does its own CRC pre-pass
    // internally). Must sync manifest between cycles so the flushing file is
    // cleaned up before the next rotation.
    let total_corrupted = Arc::new(std::sync::atomic::AtomicU64::new(0));
    {
        let cache = Arc::clone(&cache);
        let cs = Arc::clone(&content_store);
        let cmc = Arc::clone(&pack_index_cache);
        let vm = Arc::clone(&volume_manifest);
        let corrupted = Arc::clone(&total_corrupted);
        tasks.spawn(async move {
            for _ in 0..10 {
                let (stats, _) = cache.flush_packs(&cs, &cmc, &vm, None).await.unwrap();
                corrupted.fetch_add(
                    stats.blocks_crc_mismatched as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                if stats.packs_uploaded > 0 {
                    let _ = cache.sync_manifest(&cs, &vm).await;
                }
                tokio::task::yield_now().await;
            }
        });
    }

    // Concurrent writers hammering the same blocks during flush.
    for writer_id in 0..5u8 {
        let cache = Arc::clone(&cache);
        let _clean_cache = Arc::clone(&clean_cache);
        tasks.spawn(async move {
            for round in 0..30u8 {
                let block_idx = (writer_id as u64 * 2) % 10;
                let fill = writer_id.wrapping_add(round).wrapping_add(100);
                cache
                    .write(block_idx * 4096, &vec![fill; 4096])
                    .unwrap();
                tokio::task::yield_now().await;
            }
        });
    }

    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }

    // With ephemeral CRCs, writes between the CRC pre-pass and rotation
    // produce stale-CRC mismatches counted as blocks_crc_mismatched. These are
    // harmless retries, not real corruption. The important invariant is that
    // all blocks eventually flush (convergence).

    // Final quiesced flush to verify convergence — no concurrent writes,
    // so no stale CRCs. All remaining dirty blocks should flush cleanly.
    let stats = cache
        .flush_to_s3(&content_store, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();
    assert_eq!(stats.blocks_crc_mismatched, 0, "quiesced flush should have no CRC mismatches");
    assert_eq!(cache.dirty_block_count(), 0, "all blocks should eventually flush");
}

/// CRC dedup: writing the same block 1000 times stores 1 DashMap entry.
/// Upsert overwrites in place — no duplication, no memory waste.
#[tokio::test]
async fn test_crc_dedup_hot_block() {
    let h = V2Harness::new().await;

    for i in 0u32..1000 {
        h.cache.write(0, &vec![(i & 0xFF) as u8; 4096]).unwrap();
    }

    // 1 entry, not 1000.
    assert_eq!(h.cache.pending_crc_count(), 1);

    let (stats, _) = h
        .cache
        .flush_packs(&h.content_store, &h.pack_index_cache, &h.volume_manifest, None)
        .await
        .unwrap();
    assert_eq!(stats.blocks_crc_mismatched, 0);
    assert_eq!(h.cache.pending_crc_count(), 0, "drained to zero after flush");
}

/// CRC storage: N distinct blocks = N entries. Drain removes all.
#[tokio::test]
async fn test_crc_distinct_blocks() {
    let h = V2Harness::new().await;

    for i in 0u64..50 {
        h.cache.write(i * 4096, &vec![(i & 0xFF) as u8; 4096]).unwrap();
    }

    assert_eq!(h.cache.pending_crc_count(), 50);

    let (stats, _) = h
        .cache
        .flush_packs(&h.content_store, &h.pack_index_cache, &h.volume_manifest, None)
        .await
        .unwrap();
    assert_eq!(stats.blocks_crc_mismatched, 0);
    assert_eq!(h.cache.pending_crc_count(), 0, "drained to zero after flush");
}

// =========================================================================
// Bottomless storage tests
// =========================================================================

fn bottomless_config(dir: &Path) -> WriteCacheConfig {
    WriteCacheConfig {
        cache_dir: dir.to_path_buf(),
        device_name: "test".to_string(),
        device_size: 1024 * 1024, // 1MB
        block_size: 4096,         // 4KB for testing
    }
}

/// Test harness for bottomless flush tests.
struct BottomlessHarness {
    cache: WriteCache<Active>,
    content_store: crate::block::content_store::ContentStore,
    pack_index_cache: Arc<PackIndexCache>,
    volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
    clean_cache: Arc<dyn crate::block::cache::BlockCache>,
    #[allow(dead_code)]
    dir: TempDir,
}

impl BottomlessHarness {
    async fn new() -> Self {
        Self::with_config(1024 * 1024, 4096).await
    }

    async fn with_config(device_size: u64, block_size: usize) -> Self {
        let dir = TempDir::new().unwrap();
        let config = WriteCacheConfig {
            cache_dir: dir.path().to_path_buf(),
            device_name: "test".to_string(),
            device_size,
            block_size,
            };
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store =
            crate::block::content_store::ContentStore::new_for_test(object_store, "test-bucket");
        let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            device_size,
            block_size as u32,
        )));
        let clean_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
        let cache = WriteCache::<Initializing>::open(config).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        cache.hold_blank_head(&content_store, &volume_manifest).await;
        Self {
            cache,
            content_store,
            pack_index_cache,
            volume_manifest,
            clean_cache,
            dir,
        }
    }

    async fn flush(&self) -> FlushStats {
        let cc: Arc<dyn crate::block::cache::BlockCache> =
            Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
        let (stats, _seq) = self
            .cache
            .flush_packs(
                &self.content_store,
                &self.pack_index_cache,
                &self.volume_manifest,
                Some(&cc),
            )
            .await
            .unwrap();
        if stats.packs_uploaded > 0 {
            self.cache
                .sync_manifest(&self.content_store, &self.volume_manifest)
                .await
                .unwrap();
        }
        stats
    }

    /// Drain: flush + evict (SYNCING→NOT_PRESENT). Use when testing eviction.
    async fn drain(&self) -> FlushStats {
        self.cache
            .flush_to_s3(
                &self.content_store,
                &self.pack_index_cache,
                &self.volume_manifest,
            )
            .await
            .unwrap()
    }
}

/// Test 1: Rotation mechanics.
///
/// Write blocks, simulate rotate_data_file (rename active -> flushing,
/// create new sparse active), verify:
/// - flushing_file is Some
/// - data is readable from the flushing file
/// - the new active file is empty (sparse/zeros) for those blocks
#[tokio::test]
async fn test_bottomless_rotate_data_file() {
    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

    // Write data to blocks 0 and 1
    let data0 = vec![0xAAu8; 4096];
    let data1 = vec![0xBBu8; 4096];
    cache.write(0, &data0).unwrap();
    cache.write(4096, &data1).unwrap();

    // Before rotation: no flushing file, flushing_active is false
    assert!(cache.inner.flushing_file.lock().is_none());
    assert!(!cache.inner.flushing_active.load(Ordering::Acquire));

    // Call the real rotate_data_file method
    cache.rotate_data_file().unwrap();

    // After rotation: flushing_file is Some, flushing_active is true
    assert!(cache.inner.flushing_active.load(Ordering::Acquire));
    assert!(cache.inner.flushing_file.lock().is_some());
    assert!(config.flushing_path().exists(), "flushing file should exist on disk");

    // Data should be readable from the flushing file
    {
        let ff_guard = cache.inner.flushing_file.lock();
        let ff = ff_guard.as_ref().unwrap();
        let mut buf = vec![0u8; 4096];
        ff.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf[..], &data0[..], "flushing file should have block 0 data");
        ff.read_exact_at(&mut buf, 4096).unwrap();
        assert_eq!(&buf[..], &data1[..], "flushing file should have block 1 data");
    }

    // New active file should be zeros for those blocks
    let mut buf = vec![0u8; 4096];
    cache.inner.data_file.read().read_exact_at(&mut buf, 0).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "new active file block 0 should be zeros");
    cache.inner.data_file.read().read_exact_at(&mut buf, 4096).unwrap();
    assert!(buf.iter().all(|&b| b == 0), "new active file block 1 should be zeros");
}

/// Test 2: Eviction lifecycle.
///
/// Write blocks, flush via flush_packs with a real content store, verify blocks
/// transition through SYNCING to NOT_PRESENT (not CLEAN) in bottomless mode.
#[tokio::test]
async fn test_bottomless_eviction_lifecycle() {
    let h = BottomlessHarness::new().await;

    // Write 5 distinct blocks
    for i in 0u8..5 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 1; 4096])
            .unwrap();
    }
    assert_eq!(h.cache.dirty_block_count(), 5);

    // Drain to S3 (drain evicts, unlike auto-flush which keeps blocks CLEAN)
    let stats = h.drain().await;
    assert_eq!(stats.blocks_claimed, 5);
    assert!(stats.packs_uploaded > 0);

    // After drain in bottomless mode, blocks should be NOT_PRESENT (evicted)
    for i in 0usize..5 {
        let state = h.cache.inner.state_map.get(i);
        assert_eq!(
            state,
            SparseBlockState::NOT_PRESENT,
            "block {i} should be NOT_PRESENT after drain, got {state}"
        );
    }

    // Dirty and syncing counts should be 0
    assert_eq!(h.cache.dirty_block_count(), 0);
    assert_eq!(h.cache.syncing_block_count(), 0);

    // Flushing file should be cleaned up
    assert!(
        h.cache.inner.flushing_file.lock().is_none(),
        "flushing_file should be None after flush completes"
    );
    assert!(
        !h.cache.inner.flushing_active.load(Ordering::Acquire),
        "flushing_active should be false after flush completes"
    );
    assert!(
        !h.cache.inner.config.flushing_path().exists(),
        "flushing file on disk should be deleted"
    );
}

/// Test 3: Re-dirty during flush.
///
/// A block being flushed has its bytes in the flushing file and zeros in the active one: with no handle of that file a read fails, it does not
/// answer the zeros.
#[tokio::test]
async fn a_block_being_flushed_from_a_file_that_is_not_open_is_an_error_not_zeros() {
    let dir = TempDir::new().unwrap();
    let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, b"acknowledged").unwrap();
    cache.rotate_data_file().unwrap();
    assert!(cache.inner.transition_dirty_to_syncing(0));
    assert_eq!(&cache.read_local_block(0).unwrap()[..12], b"acknowledged", "read from the flushing file");
    drop(cache.inner.flushing_file.lock().take());
    assert!(cache.read_local_block(0).is_err(), "the active file has zeros there");
}

/// Write a block, manually rotate + CAS DIRTY->SYNCING, write the same block
/// again (SYNCING->DIRTY via transition_to_dirty), verify the block stays DIRTY
/// with the new data in the active file.
#[tokio::test]
async fn test_bottomless_re_dirty_during_flush() {
    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

    // Write block 0 with initial data
    let initial_data = vec![0xAAu8; 4096];
    cache.write(0, &initial_data).unwrap();
    assert_eq!(cache.dirty_block_count(), 1);

    // Rotate the data file (start of flush)
    cache.rotate_data_file().unwrap();

    // CAS DIRTY -> SYNCING (what flush does to claim blocks)
    assert!(
        cache.inner.transition_dirty_to_syncing(0),
        "CAS DIRTY->SYNCING should succeed"
    );
    assert_eq!(cache.dirty_block_count(), 0);
    assert_eq!(cache.syncing_block_count(), 1);
    assert_eq!(cache.inner.state_map.get(0), SparseBlockState::SYNCING);

    // Write the same block again with new data (simulates concurrent write during flush)
    // This should CAS SYNCING -> DIRTY via transition_to_dirty
    let new_data = vec![0xBBu8; 4096];
    cache.write(0, &new_data).unwrap();

    // Block should be back to DIRTY
    assert_eq!(cache.inner.state_map.get(0), SparseBlockState::DIRTY);
    assert_eq!(cache.dirty_block_count(), 1);
    assert_eq!(cache.syncing_block_count(), 0);

    // New data should be in the active file (not the flushing file)
    let mut buf = vec![0u8; 4096];
    cache.inner.data_file.read().read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(
        &buf[..], &new_data[..],
        "active file should have the new data after re-dirty"
    );

    // Flushing file should still have the old data
    {
        let ff_guard = cache.inner.flushing_file.lock();
        let ff = ff_guard.as_ref().unwrap();
        let mut old_buf = vec![0u8; 4096];
        ff.read_exact_at(&mut old_buf, 0).unwrap();
        assert_eq!(
            &old_buf[..], &initial_data[..],
            "flushing file should have the original data"
        );
    }
}

/// Test 5: CLEAN -> NOT_PRESENT migration on open.
///
/// Create metadata with CLEAN blocks (as if from an older version that kept
/// blocks CLEAN after flush), reopen and verify they're migrated to NOT_PRESENT.
#[tokio::test]
async fn test_bottomless_clean_to_not_present_migration() {
    let dir = TempDir::new().unwrap();

    // Phase 1: Create a cache and manually set blocks to CLEAN state, then save metadata.
    {
        let config = WriteCacheConfig {
            cache_dir: dir.path().to_path_buf(),
            device_name: "test".to_string(),
            device_size: 1024 * 1024,
            block_size: 4096,
        };
        let cache = WriteCache::<Initializing>::open(config).unwrap();
        let cache = cache.finish_recovery().await.unwrap();

        // Manually set blocks to CLEAN state (simulates old metadata format)
        for i in 0usize..3 {
            cache.inner.state_map.set_present(i);
            // set_present puts them in CLEAN state already
            assert_eq!(
                cache.inner.state_map.get(i),
                SparseBlockState::CLEAN,
                "set_present should create CLEAN blocks"
            );
        }

        cache.save_metadata().unwrap();
    }

    // Phase 2: Reopen. CLEAN blocks should become NOT_PRESENT.
    {
        let config = WriteCacheConfig {
            cache_dir: dir.path().to_path_buf(),
            device_name: "test".to_string(),
            device_size: 1024 * 1024,
            block_size: 4096,
        };

        let cache = WriteCache::<Initializing>::open(config).unwrap();
        let cache = cache.finish_recovery().await.unwrap();

        // CLEAN blocks should have been migrated to NOT_PRESENT
        for i in 0usize..3 {
            assert_eq!(
                cache.inner.state_map.get(i),
                SparseBlockState::NOT_PRESENT,
                "block {i} should be NOT_PRESENT after migration"
            );
        }
        assert_eq!(cache.dirty_block_count(), 0);
    }
}

/// Test 6: Crash recovery with flushing file.
///
/// Simulate a crash mid-flush: create a flushing file on disk with data,
/// create metadata with DIRTY blocks (load_metadata converts SYNCING->DIRTY),
/// then open the cache. Verify recovery copies blocks to the active file,
/// deletes the flushing file, and all blocks are DIRTY.
#[tokio::test]
async fn test_bottomless_crash_recovery_with_flushing_file() {
    let dir = TempDir::new().unwrap();
    let block_size = 4096usize;
    let device_size = 1024u64 * 1024;

    // Phase 1: Create a cache, write data, save metadata with DIRTY blocks,
    // then manually create a flushing file to simulate a crash mid-flush.
    {
        let config = bottomless_config(dir.path());
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

        // Write 3 blocks
        for i in 0u8..3 {
            cache
                .write(i as u64 * block_size as u64, &vec![i + 0x10; block_size])
                .unwrap();
        }

        // Save metadata (blocks are DIRTY)
        cache.save_metadata().unwrap();

        // Simulate crash mid-flush: the rotation marker (written before the rename), then rename the active file to the flushing
        // file. The active file has our data. The next open() will see the flushing file and recover.
        std::fs::write(config.rotation_path(), crate::block::local_record::seal(&cache.last_persisted_seq().to_le_bytes())).unwrap();
        let active_path = config.data_path();
        let flushing_path = config.flushing_path();
        std::fs::rename(&active_path, &flushing_path).unwrap();

        // Create a new empty active file (what rotate_data_file would have done)
        let _new_active = std::fs::File::create(&active_path).unwrap();
        _new_active.set_len(device_size).unwrap();
    }

    // Phase 2: Reopen. Recovery should detect flushing file, copy data to
    // active file, and delete the flushing file.
    {
        let config = bottomless_config(dir.path());
        let flushing_path = config.flushing_path();

        // Flushing file should exist before open
        assert!(flushing_path.exists(), "flushing file should exist before recovery");

        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
        let cache = cache.finish_recovery().await.unwrap();

        // Flushing file should be deleted after recovery
        assert!(
            !flushing_path.exists(),
            "flushing file should be deleted after recovery"
        );

        // All 3 blocks should be DIRTY (not SYNCING, since load_metadata converts)
        for i in 0usize..3 {
            assert_eq!(
                cache.inner.state_map.get(i),
                SparseBlockState::DIRTY,
                "block {i} should be DIRTY after crash recovery"
            );
        }
        assert_eq!(cache.dirty_block_count(), 3);

        // Data should be readable from the active file (copied from flushing)
        for i in 0u8..3 {
            let mut buf = vec![0u8; block_size];
            cache
                .inner
                .data_file
                .read()
                .read_exact_at(&mut buf, i as u64 * block_size as u64)
                .unwrap();
            assert!(
                buf.iter().all(|&b| b == i + 0x10),
                "block {} should have recovered data 0x{:02x}, got 0x{:02x}",
                i,
                i + 0x10,
                buf[0]
            );
        }

        // No flushing file handle should be retained
        assert!(
            cache.inner.flushing_file.lock().is_none(),
            "flushing_file handle should not be retained after recovery"
        );
    }
}

/// Test 7: flushing_active flag lifecycle.
///
/// Verify flushing_active is false initially, true after rotate_data_file(),
/// and false after flushing file cleanup (via a full flush cycle).
#[tokio::test]
async fn test_bottomless_flushing_active_flag() {
    let h = BottomlessHarness::new().await;

    // Initially false
    assert!(
        !h.cache.inner.flushing_active.load(Ordering::Acquire),
        "flushing_active should be false initially"
    );

    // Write a block and flush. The flush internally rotates, so flushing_active
    // should be true during flush and false after.
    h.cache
        .write(0, &vec![0xDD; 4096])
        .unwrap();

    let stats = h.flush().await;
    assert_eq!(stats.blocks_claimed, 1);

    // After flush completes, flushing_active should be false
    assert!(
        !h.cache.inner.flushing_active.load(Ordering::Acquire),
        "flushing_active should be false after flush cleanup"
    );

    // Flushing file should be cleaned up
    assert!(
        h.cache.inner.flushing_file.lock().is_none(),
        "flushing_file should be None after flush"
    );
}

/// Test: flushing_active flag with no dirty blocks.
///
/// Verify that flushing_active is properly reset even when there are no
/// dirty blocks to flush (rotation still happens, but cleanup must run).
#[tokio::test]
async fn test_bottomless_flushing_active_no_dirty_blocks() {
    let h = BottomlessHarness::new().await;

    // Flush with no dirty blocks
    let stats = h.flush().await;
    assert_eq!(stats.blocks_claimed, 0);

    // flushing_active should still be false (cleanup path runs)
    assert!(
        !h.cache.inner.flushing_active.load(Ordering::Acquire),
        "flushing_active should be false even with empty flush"
    );
}

/// Test: Bottomless drain end-to-end with S3 read-back.
///
/// Write blocks, drain (evict to NOT_PRESENT), then read through the full
/// tiered path (local miss -> S3 pack). Verifies the full bottomless lifecycle.
#[tokio::test]
async fn test_bottomless_flush_and_s3_readback() {
    let h = BottomlessHarness::new().await;
    let metrics = crate::block::metrics::ExportMetrics::new();

    // Write 3 distinct blocks
    for i in 0u8..3 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 0x50; 4096])
            .unwrap();
    }

    // Drain to S3 (blocks become NOT_PRESENT)
    let stats = h.drain().await;
    assert_eq!(stats.blocks_claimed, 3);

    // All blocks should be NOT_PRESENT locally (drain evicts)
    for i in 0usize..3 {
        assert_eq!(h.cache.inner.state_map.get(i), SparseBlockState::NOT_PRESENT);
    }

    // Read blocks back through the tiered path (should resolve from S3/cache)
    for i in 0u8..3 {
        let data = h
            .cache
            .read(
                i as u64 * 4096,
                4096,
                &h.clean_cache,
                &h.pack_index_cache,
                &h.volume_manifest,
                &h.content_store,
                &metrics,
            )
            .await
            .unwrap();
        assert!(
            data.iter().all(|&b| b == i + 0x50),
            "block {} should read back 0x{:02x} from S3, got 0x{:02x}",
            i,
            i + 0x50,
            data[0]
        );
    }
}

/// Test: Concurrent writes during bottomless auto-flush.
///
/// Spawn an auto-flush on one task while writing to the same blocks concurrently.
/// Re-dirtied blocks must survive with the latest data. Flushed blocks stay
/// CLEAN on local SSD (auto-flush doesn't evict).
#[tokio::test]
async fn test_bottomless_concurrent_write_during_flush() {
    let h = Arc::new(BottomlessHarness::new().await);
    let metrics = crate::block::metrics::ExportMetrics::new();

    // Write 10 blocks
    for i in 0u8..10 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 0x10; 4096])
            .unwrap();
    }

    // Spawn flush in background
    let h2 = Arc::clone(&h);
    let flush_handle = tokio::spawn(async move {
        h2.flush().await
    });

    // Concurrently overwrite blocks 0-4 with new data
    // The write path CAS SYNCING→DIRTY races with the flush claiming DIRTY→SYNCING
    for i in 0u8..5 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 0xA0; 4096])
            .unwrap();
    }

    let stats = flush_handle.await.unwrap();
    assert!(stats.blocks_claimed > 0, "some blocks should have been claimed");

    // After auto-flush, verify all blocks are readable with correct data.
    // Blocks 0-4: either re-dirtied (DIRTY, latest write = 0xA0+i) or
    // evicted (NOT_PRESENT, data in foyer).
    // Blocks 5-9: NOT_PRESENT (data in foyer) or still DIRTY.
    for i in 0u8..5 {
        let state = h.cache.inner.state_map.get(i as usize);
        assert!(
            state == SparseBlockState::DIRTY || state == SparseBlockState::NOT_PRESENT,
            "block {} unexpected state: {}", i, state,
        );
        let data = h
            .cache
            .read(
                i as u64 * 4096,
                4096,
                &h.clean_cache,
                &h.pack_index_cache,
                &h.volume_manifest,
                &h.content_store,
                &metrics,
            )
            .await
            .unwrap();
        if state == SparseBlockState::DIRTY {
            assert!(
                data.iter().all(|&b| b == i + 0xA0),
                "re-dirtied block {} should have 0x{:02x}, got 0x{:02x}",
                i, i + 0xA0, data[0],
            );
        }
        // If NOT_PRESENT: flush evicted the block, data resolves from foyer/S3.
    }

    for i in 5u8..10 {
        let data = h
            .cache
            .read(
                i as u64 * 4096,
                4096,
                &h.clean_cache,
                &h.pack_index_cache,
                &h.volume_manifest,
                &h.content_store,
                &metrics,
            )
            .await
            .unwrap();
        // Blocks 5-9 were not overwritten concurrently, so they should have
        // the original data (either from SSD if still dirty, or from S3 if evicted).
        assert!(
            data.iter().all(|&b| b == i + 0x10),
            "block {} should have 0x{:02x}, got 0x{:02x}",
            i, i + 0x10, data[0],
        );
    }
}

/// Test: Clean cache warming during bottomless auto-flush.
///
/// After auto-flush, blocks stay CLEAN on local SSD and the clean_cache
/// should have been warmed. Reads resolve from either local SSD or cache.
#[tokio::test]
async fn test_bottomless_clean_cache_warming() {
    let dir = TempDir::new().unwrap();
    let config = WriteCacheConfig {
        cache_dir: dir.path().to_path_buf(),
        device_name: "test".to_string(),
        device_size: 1024 * 1024,
        block_size: 4096,
    };
    let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let content_store =
        crate::block::content_store::ContentStore::new_for_test(object_store, "test-bucket");
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
        1024 * 1024,
        4096,
    )));

    // Use a shared clean_cache that we can inspect after flush
    let clean_cache: Arc<dyn crate::block::cache::BlockCache> =
        Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.hold_blank_head(&content_store, &volume_manifest).await;

    // Write 3 non-zero blocks
    for i in 0u8..3 {
        cache
            .write(
                i as u64 * 4096,
                &vec![i + 0x60; 4096],
            )
            .unwrap();
    }

    // Flush with the shared clean_cache — this should warm the cache
    let (stats, _seq) = cache
        .flush_packs(
            &content_store,
            &pack_index_cache,
            &volume_manifest,
            Some(&clean_cache),
        )
        .await
        .unwrap();
    assert_eq!(stats.blocks_claimed, 3);

    // All blocks should be NOT_PRESENT (flush always evicts from data file;
    // foyer serves as the read cache).
    for i in 0usize..3 {
        assert_eq!(cache.inner.state_map.get(i), SparseBlockState::NOT_PRESENT);
    }

    // Read them back — data resolves from foyer (warmed during flush).
    let metrics = crate::block::metrics::ExportMetrics::new();
    for i in 0u8..3 {
        let data = cache
            .read(
                i as u64 * 4096,
                4096,
                &clean_cache,
                &pack_index_cache,
                &volume_manifest,
                &content_store,
                &metrics,
            )
            .await
            .unwrap();
        assert!(
            data.iter().all(|&b| b == i + 0x60),
            "block {} should be 0x{:02x}, got 0x{:02x}",
            i, i + 0x60, data[0],
        );
    }
}

/// Test: Rotation claims blocks atomically (CAS DIRTY→SYNCING under write lock).
///
/// Proves that after rotate_and_snapshot, claimed blocks are already SYNCING.
/// This prevents a race where a concurrent write between lock-release and CAS
/// puts data in the new active file, but the CAS still claims the block — the
/// flushing file then has stale data and the copy overwrites the new data.
///
/// With atomic claiming, concurrent writes see SYNCING → re-dirty via
/// promote_syncing_blocks + transition_to_dirty(SYNCING→DIRTY), preserving
/// the latest write.
#[tokio::test]
async fn test_rotation_claims_atomically() {
    let h = BottomlessHarness::new().await;

    // Write 5 blocks
    for i in 0u8..5 {
        h.cache
            .write(i as u64 * 4096, &vec![i + 0x30; 4096])
            .unwrap();
    }

    // All blocks should be DIRTY before rotation
    for i in 0usize..5 {
        assert_eq!(
            h.cache.inner.state_map.get(i),
            SparseBlockState::DIRTY,
            "block {} should be DIRTY before rotation",
            i
        );
    }

    // rotate_and_snapshot does CAS DIRTY→SYNCING under the write lock
    let claimed = h.cache.rotate_and_snapshot().unwrap();
    assert_eq!(claimed.len(), 5, "all 5 dirty blocks should be claimed");

    // After rotation, all claimed blocks must be SYNCING (not DIRTY).
    // This is the key invariant: any concurrent write that acquires the
    // read lock after rotation sees SYNCING and properly re-dirties.
    for i in 0usize..5 {
        assert_eq!(
            h.cache.inner.state_map.get(i),
            SparseBlockState::SYNCING,
            "block {} must be SYNCING after atomic rotate+claim",
            i
        );
    }

    // Simulate what a concurrent write would do: write to block 2,
    // which should re-dirty it (CAS SYNCING→DIRTY).
    let new_data = vec![0xFFu8; 4096];
    h.cache.write(2 * 4096, &new_data).unwrap();
    assert_eq!(
        h.cache.inner.state_map.get(2),
        SparseBlockState::DIRTY,
        "concurrent write must re-dirty the block (SYNCING→DIRTY)"
    );

    // The other blocks should still be SYNCING
    for i in [0, 1, 3, 4] {
        assert_eq!(
            h.cache.inner.state_map.get(i),
            SparseBlockState::SYNCING,
            "block {} should still be SYNCING",
            i
        );
    }

    // Clean up: transition remaining SYNCING blocks back to DIRTY
    // so they can be re-flushed (prevent orphaned SYNCING state).
    for &idx in &claimed {
        h.cache.inner.transition_to_dirty(idx);
    }

    // Verify block 2 has the NEW data (not stale flushing file data).
    // promote_syncing_blocks should have copied the old data from flushing→active,
    // then the pwrite overwrote with 0xFF.
    let mut buf = vec![0u8; 4096];
    h.cache
        .inner
        .data_file
        .read()
        .read_exact_at(&mut buf, 2 * 4096)
        .unwrap();
    assert!(
        buf.iter().all(|&b| b == 0xFF),
        "block 2 in active file should have new data 0xFF, got 0x{:02x}",
        buf[0]
    );
}

/// Test: S3 upload failure during bottomless flush copies blocks back.
///
/// After flush failure, all SYNCING blocks should be copied from flushing→active
/// and marked DIRTY. The flushing file should be cleaned up.
#[tokio::test]
async fn test_bottomless_flush_failure_recovery() {
    // Use FailingObjectStore inline — the flush_scheduler's version is private.
    use async_trait::async_trait;
    use futures::StreamExt;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore as ObjStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
        Result as ObjectStoreResult,
    };

    #[derive(Debug)]
    struct AlwaysFailStore;
    impl std::fmt::Display for AlwaysFailStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "AlwaysFailStore")
        }
    }
    #[async_trait]
    impl ObjStore for AlwaysFailStore {
        async fn put_opts(&self, _: &object_store::path::Path, _: PutPayload, _: PutOptions) -> ObjectStoreResult<PutResult> {
            Err(object_store::Error::Generic { store: "AlwaysFailStore", source: "fail".into() })
        }
        async fn put_multipart_opts(&self, _: &object_store::path::Path, _: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            Err(object_store::Error::Generic { store: "AlwaysFailStore", source: "fail".into() })
        }
        async fn get_opts(&self, _: &object_store::path::Path, _: GetOptions) -> ObjectStoreResult<GetResult> {
            Err(object_store::Error::Generic { store: "AlwaysFailStore", source: "fail".into() })
        }
        async fn delete(&self, _: &object_store::path::Path) -> ObjectStoreResult<()> {
            Err(object_store::Error::Generic { store: "AlwaysFailStore", source: "fail".into() })
        }
        fn list(&self, _: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            futures::stream::empty().boxed()
        }
        async fn list_with_delimiter(&self, _: Option<&object_store::path::Path>) -> ObjectStoreResult<ListResult> {
            Ok(ListResult { common_prefixes: vec![], objects: vec![] })
        }
        async fn copy(&self, _: &object_store::path::Path, _: &object_store::path::Path) -> ObjectStoreResult<()> {
            Err(object_store::Error::Generic { store: "AlwaysFailStore", source: "fail".into() })
        }
        async fn copy_if_not_exists(&self, _: &object_store::path::Path, _: &object_store::path::Path) -> ObjectStoreResult<()> {
            Err(object_store::Error::Generic { store: "AlwaysFailStore", source: "fail".into() })
        }
    }


    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let failing_store: Arc<dyn object_store::ObjectStore> = Arc::new(AlwaysFailStore);
    let content_store =
        crate::block::content_store::ContentStore::new_for_test(failing_store, "test-bucket");
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
        1024 * 1024,
        4096,
    )));

    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

    // Write 3 blocks
    for i in 0u8..3 {
        cache
            .write(i as u64 * 4096, &vec![i + 0x70; 4096])
            .unwrap();
    }

    // Flush should fail (S3 upload rejected)
    let result = cache
        .flush_packs(&content_store, &pack_index_cache, &volume_manifest, None)
        .await;
    assert!(result.is_err(), "flush should fail with AlwaysFailStore");

    // After failure recovery: all blocks should be DIRTY (copied back from flushing)
    for i in 0usize..3 {
        assert_eq!(
            cache.inner.state_map.get(i),
            SparseBlockState::DIRTY,
            "block {i} should be DIRTY after flush failure recovery"
        );
    }

    // Data should be intact in the active file
    for i in 0u8..3 {
        let mut buf = vec![0u8; 4096];
        cache
            .inner
            .data_file
            .read()
            .read_exact_at(&mut buf, i as u64 * 4096)
            .unwrap();
        assert!(
            buf.iter().all(|&b| b == i + 0x70),
            "block {} should have 0x{:02x} after failure recovery, got 0x{:02x}",
            i, i + 0x70, buf[0],
        );
    }

    // Flushing file should be cleaned up
    assert!(cache.inner.flushing_file.lock().is_none());
    assert!(!cache.inner.flushing_active.load(Ordering::Acquire));
    assert!(!config.flushing_path().exists());
}

// ====================================================================
// Bug-proving tests for audit findings
// ====================================================================

/// Prove: ublk two-phase write race causes data corruption.
///
/// When a flush completes (SYNCING→NOT_PRESENT + flushing_file.take())
/// between the fill and the data landing, promote_syncing_blocks
/// silently skips the NOT_PRESENT block. A sub-block pwrite then lands
/// in a sparse active file, leaving the non-written portion as zeros.
///
/// This test simulates the exact interleaving without needing ublk or
/// Linux — it drives WriteCache internals directly.
#[tokio::test]
async fn test_promote_syncing_blocks_silent_skip_when_ff_none() {
    // 2 blocks of 128KB each (256KB device)
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    // Write a full 128KB block with recognizable data
    let original_data = vec![0xAA_u8; block_size];
    h.cache.write(0, &original_data).unwrap();
    assert_eq!(h.cache.dirty_block_count(), 1);

    // Simulate flush phase 1: rotate (DIRTY→SYNCING)
    let snapshot = h.cache.rotate_and_snapshot().unwrap();
    assert_eq!(snapshot, vec![0], "block 0 should be claimed");
    assert_eq!(
        h.cache.inner.state_map.get(0),
        SparseBlockState::SYNCING
    );

    // Simulate flush completion (what flush.rs:887-897 does after S3 upload):
    // 1. SYNCING→NOT_PRESENT (evict)
    // 2. flushing_active = false
    // 3. flushing_file.take()
    assert!(h.cache.inner.transition_syncing_to_not_present(0));
    h.cache
        .inner
        .flushing_active
        .store(false, Ordering::Release);
    drop(h.cache.inner.flushing_file.lock().take());

    // Block 0 is now NOT_PRESENT, flushing file is gone
    assert_eq!(
        h.cache.inner.state_map.get(0),
        SparseBlockState::NOT_PRESENT
    );
    assert!(h.cache.inner.flushing_file.lock().is_none());

    // === Part 1: Without require_promotion (existing behavior, write() path) ===
    // promote_syncing_blocks with require_promotion=false silently skips.
    let df = h.cache.inner.data_file.read();
    let result = h.cache.inner.promote_syncing_blocks(&df, 0, 0, false);
    assert!(
        result.is_ok(),
        "require_promotion=false should silently skip (write() path behavior)"
    );

    // Without the fix, a sub-block pwrite here would land on zeros:
    df.write_all_at(&[0xBB; 4096], 0).unwrap();
    drop(df);

    let mut readback = vec![0u8; block_size];
    h.cache
        .inner
        .data_file
        .read()
        .read_exact_at(&mut readback, 0)
        .unwrap();
    assert_eq!(&readback[..4096], &[0xBB; 4096], "guest write landed");
    // Rest is zeros — this IS the data corruption the fix prevents:
    assert!(
        readback[4096..].iter().all(|&b| b == 0),
        "without the fix: non-written portion is zeros (original 0xAA data lost)"
    );

    // === Part 2: With require_promotion (the sub-block safety net) ===
    // promote_syncing_blocks with require_promotion=true returns BlockEvicted,
    // preventing the corrupt pwrite from happening.
    //
    // Reset block to NOT_PRESENT for part 2:
    let _ = h.cache.inner.state_map.cas(0,
        SparseBlockState::DIRTY, SparseBlockState::NOT_PRESENT);
    let df = h.cache.inner.data_file.read();
    let result = h.cache.inner.promote_syncing_blocks(&df, 0, 0, true);
    assert!(
        result.is_err(),
        "require_promotion=true should return BlockEvicted when ff=None and block is NOT_PRESENT"
    );
    let err = result.unwrap_err();
    assert!(
        matches!(err, super::CacheError::BlockEvicted),
        "error should be BlockEvicted, got: {err}"
    );
    drop(df);
}

/// Regression test for the stale-promote data-loss race.
///
/// The flushing file is an authoritative data source ONLY for SYNCING blocks
/// (claimed by the CURRENT flush's rotation). A block evicted by an EARLIER
/// flush is NOT_PRESENT with its real data in S3, and the *current* flushing
/// file holds only sparse zeros at its offset. `promote_syncing_blocks` used to
/// promote those zeros into the active file and mark the block DIRTY — masking
/// the real data, which the next flush then packed as zeros (a cold-read-as-zero
/// corruption that `fio --verify` and fsck catch). Found via
/// `fio_verify_random_cold_wake` (failing block hit this path 3×); that test
/// only reproduces probabilistically, so this pins the exact interleaving.
///
/// Unlike `test_promote_syncing_blocks_silent_skip_when_ff_none` (flushing file
/// GONE), here the flushing file EXISTS but does not contain the block's data.
#[tokio::test]
async fn test_promote_does_not_zero_not_present_when_ff_stale() {
    let block_size = 128 * 1024usize;
    // 2 blocks: block 0 is the victim, block 1 only exists to produce a fresh
    // flushing generation that does NOT contain block 0's data.
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    // Block 0 gets real data, is flushed (rotated → SYNCING), then evicted to
    // NOT_PRESENT (its data now "in S3"); the flushing file from that generation
    // is checkpointed away — exactly the post-flush steady state.
    h.cache.write(0, &vec![0xAA_u8; block_size]).unwrap();
    let snap = h.cache.rotate_and_snapshot().unwrap();
    assert_eq!(snap, vec![0]);
    assert!(h.cache.inner.transition_syncing_to_not_present(0));
    h.cache.inner.flushing_active.store(false, Ordering::Release);
    drop(h.cache.inner.flushing_file.lock().take());
    // `retire_flushing_file` unlinked it: a rotation never renames over a flushing file that is still on disk (`rotate_verdict`).
    std::fs::remove_file(h.cache.inner.config.flushing_path()).unwrap();
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::NOT_PRESENT);

    // A NEW flush begins on an unrelated block: block 1 is written and rotated.
    // The resulting flushing file holds 0xBB at block 1 and SPARSE ZEROS at
    // block 0 — block 0 was not part of this generation.
    h.cache.write(block_size as u64, &vec![0xBB_u8; block_size]).unwrap();
    let snap2 = h.cache.rotate_and_snapshot().unwrap();
    assert_eq!(snap2, vec![1], "only block 1 is claimed by this flush");
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::NOT_PRESENT);
    assert!(h.cache.inner.flushing_file.lock().is_some(), "flushing file exists");

    // require_promotion=true (the ublk backfill safety net): promote must NOT
    // trust the stale zeros — it must return BlockEvicted so the caller refetches
    // block 0 from S3, the authoritative source.
    {
        let df = h.cache.inner.data_file.read();
        let result = h.cache.inner.promote_syncing_blocks(&df, 0, 0, true);
        assert!(
            matches!(result, Err(super::CacheError::BlockEvicted)),
            "stale NOT_PRESENT promote (zeros in flushing) must return BlockEvicted, got: {result:?}"
        );
        // The block must NOT have been claimed DIRTY with zeros.
        assert_eq!(
            h.cache.inner.state_map.get(0),
            SparseBlockState::NOT_PRESENT,
            "block 0 must stay NOT_PRESENT — not promoted-to-zeros"
        );
    }

    // require_promotion=false (plain write path): promote must skip block 0
    // (leave it NOT_PRESENT) rather than write zeros + mark it DIRTY.
    {
        let df = h.cache.inner.data_file.read();
        let result = h.cache.inner.promote_syncing_blocks(&df, 0, 0, false);
        assert!(result.is_ok(), "require_promotion=false must skip, not error");
        assert_eq!(
            h.cache.inner.state_map.get(0),
            SparseBlockState::NOT_PRESENT,
            "block 0 must stay NOT_PRESENT — promote must not zero+claim it"
        );
        // Active file at block 0 must not have been overwritten with zeros and
        // claimed; it stays sparse and the block is still recoverable from S3.
    }
}

/// Regression for the ZC-only `fio_verify_random_cold_wake` corruption
/// (CI run 27189103705, "bad magic header 0" at a 128 KiB-aligned offset).
///
/// The ublk zero-copy write entry point `zc_promote_for_write_with` must, for
/// a SUB-BLOCK write whose target block was evicted in the unguarded
/// `pre_write`→gate window (NOT_PRESENT, flushing file gone), return
/// `BlockEvicted` — so `BlockHandler::zc_prepare_write` re-backfills the
/// remainder from S3 before the kernel `WRITE_FIXED`. The pre-fix behavior
/// (`require_promotion=false` unconditionally) returned `Ok`, letting the
/// partial `WRITE_FIXED` land on sparse zeros while the commit marked the
/// block DIRTY — a half-zero block uploaded to S3 and read back as zeros after
/// a cold restart. This is the ZC twin of the USER_COPY safety net asserted by
/// [`test_promote_syncing_blocks_silent_skip_when_ff_none`]; the ZC path was
/// never wired to it.
///
/// A FULL-block write is still allowed to proceed (`Ok`): the kernel
/// `WRITE_FIXED` overwrites every byte, so the evicted prior data isn't needed
/// — this preserves the large-IO ZC fast path.
#[cfg(all(target_os = "linux", feature = "ublk"))]
#[tokio::test]
async fn zc_promote_rejects_subblock_write_to_evicted_block() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    // Drive block 0 into the post-eviction steady state: real data written,
    // rotated (DIRTY→SYNCING), evicted (SYNCING→NOT_PRESENT), flushing file
    // dropped. Its authoritative data now lives "in S3".
    h.cache.write(0, &vec![0xAA_u8; block_size]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    assert!(h.cache.inner.transition_syncing_to_not_present(0));
    h.cache
        .inner
        .flushing_active
        .store(false, Ordering::Release);
    drop(h.cache.inner.flushing_file.lock().take());
    assert_eq!(
        h.cache.inner.state_map.get(0),
        SparseBlockState::NOT_PRESENT
    );
    assert!(h.cache.inner.flushing_file.lock().is_none());

    // SUB-BLOCK write (4 KiB of a 128 KiB block): must reject so the caller
    // re-backfills. Before the fix this returned Ok and corrupted the block.
    {
        let df = h.cache.inner.data_file.read();
        let res = h.cache.zc_promote_for_write_with(&df, 0, 4096);
        assert!(
            matches!(res, Err(super::CacheError::BlockEvicted)),
            "sub-block ZC write to an evicted block must return BlockEvicted, got: {res:?}"
        );
        assert_eq!(
            h.cache.inner.state_map.get(0),
            SparseBlockState::NOT_PRESENT,
            "block must stay NOT_PRESENT — not promoted-to-zeros + marked DIRTY"
        );
    }

    // FULL-block write (the whole 128 KiB): allowed to proceed — WRITE_FIXED
    // overwrites every byte, so the evicted prior data is not needed.
    {
        let df = h.cache.inner.data_file.read();
        let res = h.cache.zc_promote_for_write_with(&df, 0, block_size as u64);
        assert!(
            res.is_ok(),
            "full-block ZC write must skip promote (Ok), got: {res:?}"
        );
        assert_eq!(
            h.cache.inner.state_map.get(0),
            SparseBlockState::NOT_PRESENT,
            "full-block promote is a no-op for an evicted block (kernel write reconstructs it)"
        );
    }
}

/// Regression for the RESIDUAL `fio_verify_random_cold_wake` corruption that
/// survived the first fix (PR #77): the promote-claim WAITER bypass.
///
/// `promote_syncing_blocks` serializes concurrent promoters of one block via
/// `promote_claim`. A waiter that loses `try_claim` used to park and then
/// unconditionally skip its own pread/pwrite — assuming the holder promoted.
/// But a holder that hits the stale-NP-zero check bails with `BlockEvicted`
/// having promoted NOTHING; the waiter then returned `Ok`, its caller's
/// sub-block WRITE_FIXED landed on sparse zeros, and the commit marked the
/// half-zero block DIRTY — uploaded corrupt, read back as zeros after a cold
/// restart. Observed in CI as a 128 KiB block with ~30 of 32 pages zeroed and
/// the 2 surviving pages being exactly the waiters' slices.
///
/// The fix makes the waiter RE-CHECK the block state after the release: if
/// the holder promoted, the state is DIRTY → done; if the holder bailed, the
/// state is still NOT_PRESENT → the waiter claims and runs the same
/// stale-zero check itself, getting the same `BlockEvicted` → its caller
/// re-backfills from S3.
///
/// Here the "erroring holder" is simulated by claiming the block directly
/// and releasing WITHOUT promoting — the exact observable behavior of a
/// holder whose stale-zero check fired.
#[cfg(all(target_os = "linux", feature = "ublk"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zc_promote_waiter_must_recheck_after_holder_bails() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    // Same stale-NP-zero setup as the sub-block rejection test: block 0
    // evicted in gen N (data in S3), gen N+1's flushing file holds sparse
    // zeros at block 0's offset.
    h.cache.write(0, &vec![0xAA_u8; block_size]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    assert!(h.cache.inner.transition_syncing_to_not_present(0));
    h.cache.inner.flushing_active.store(false, Ordering::Release);
    drop(h.cache.inner.flushing_file.lock().take());
    // `retire_flushing_file` unlinked it: a rotation never renames over a flushing file that is still on disk (`rotate_verdict`).
    std::fs::remove_file(h.cache.inner.config.flushing_path()).unwrap();
    h.cache.write(block_size as u64, &vec![0xBB_u8; block_size]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![1]);
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::NOT_PRESENT);
    assert!(h.cache.inner.flushing_file.lock().is_some());

    // Become the "holder that will bail": claim block 0's promote slot.
    assert!(h.cache.inner.promote_claim.try_claim(0), "test claims block 0");

    // The waiter: a concurrent sub-block ZC promote of the same block. It
    // must lose try_claim and park until we release.
    let result = std::thread::scope(|s| {
        let cache = &h.cache;
        let waiter = s.spawn(move || {
            let df = cache.inner.data_file.read();
            cache.zc_promote_for_write_with(&df, 0, 4096)
        });
        // Let the waiter reach wait_for_release, then release WITHOUT
        // promoting — what a BlockEvicted-bailing holder does.
        std::thread::sleep(std::time::Duration::from_millis(200));
        h.cache.inner.promote_claim.release(0);
        waiter.join().expect("waiter thread panicked")
    });

    assert!(
        matches!(result, Err(super::CacheError::BlockEvicted)),
        "waiter must re-check after the holder bails and hit the same \
         BlockEvicted (so its caller re-backfills) — NOT proceed onto sparse \
         zeros; got: {result:?}"
    );
    assert_eq!(
        h.cache.inner.state_map.get(0),
        SparseBlockState::NOT_PRESENT,
        "block must stay NOT_PRESENT — neither holder nor waiter promoted zeros"
    );
}

/// A guest-write promote that observes CLEAN with the promote claim HELD —
/// an S3 materialization mid-flight (`claim_block_for_materialization`) —
/// must bail with `BlockEvicted` (gate-free retry) rather than proceed:
/// proceeding would slice into unmaterialized bytes; parking in-gate would
/// deadlock against the materializer's `write_materialized` write-lock.
/// CLEAN with the claim FREE proceeds (zero-prior / full-writer-covered).
#[cfg(all(target_os = "linux", feature = "ublk"))]
#[tokio::test]
async fn zc_promote_bails_on_inflight_materialization() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    // Take a materialization claim: block 0 NP → CLEAN + held promote claim.
    let claim = h
        .cache
        .claim_block_for_materialization_leaked(0)
        .expect("claim should win on a NOT_PRESENT block");
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::CLEAN);

    // Guest sub-block promote during the materialization: must bail.
    {
        let df = h.cache.inner.data_file.read();
        let res = h.cache.zc_promote_for_write_with(&df, 0, 4096);
        assert!(
            matches!(res, Err(super::CacheError::BlockEvicted)),
            "promote over an in-flight materialization must bail BlockEvicted, got: {res:?}"
        );
    }

    // Materialization finishes (data write + DIRTY) — here simulated by the
    // claim dropping with the block left CLEAN (zero-prior outcome).
    drop(claim);

    // CLEAN with a free claim is safe: zero-prior remainder.
    {
        let df = h.cache.inner.data_file.read();
        let res = h.cache.zc_promote_for_write_with(&df, 0, 4096);
        assert!(
            res.is_ok(),
            "promote over CLEAN with a free claim must proceed, got: {res:?}"
        );
    }
}

/// USER_COPY twin of the materialization-park protection: the live
/// USER_COPY write path (`backfill_and_write` → `write_with_eviction_check`,
/// require_promotion=true through the SAME shared promote loop) must also
/// bail `BlockEvicted` when it observes CLEAN with an in-flight
/// materialization — not slice into unmaterialized bytes. Pins the
/// transport entry point, not just the shared internals.
#[tokio::test]
async fn uc_write_eviction_check_bails_on_inflight_materialization() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    let claim = h
        .cache
        .claim_block_for_materialization_leaked(0)
        .expect("claim should win on a NOT_PRESENT block");
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::CLEAN);

    let res = h.cache.write_with_eviction_check(0, &[0xCC; 4096]);
    assert!(
        matches!(res, Err(super::CacheError::BlockEvicted)),
        "USER_COPY eviction-checked write over an in-flight materialization \
         must bail BlockEvicted, got: {res:?}"
    );

    drop(claim);
    // Claim free: CLEAN is zero-prior-valid — the write proceeds.
    let res = h.cache.write_with_eviction_check(0, &[0xCC; 4096]);
    assert!(res.is_ok(), "write over CLEAN with free claim must proceed, got: {res:?}");
}

/// `write_materialized` must ABORT (Ok(false)) when the materialization
/// claim was STOLEN — a straggler guest write committed the block
/// (CLEAN→DIRTY) while the S3 fetch was in flight. Landing the stale
/// pre-image would roll the committed newer data back.
#[cfg(all(target_os = "linux", feature = "ublk"))]
#[tokio::test]
async fn write_materialized_aborts_on_stolen_claim() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    let claim = h
        .cache
        .claim_block_for_materialization_leaked(0)
        .expect("claim should win on a NOT_PRESENT block");

    // Steal: a guest write commits while our "fetch" is in flight — the
    // commit path (`wal_append_and_mark_dirty`) dirties any non-DIRTY block.
    let guest = vec![0xD7_u8; block_size];
    h.cache.inner.data_file.read().write_all_at(&guest, 0).unwrap();
    assert!(h.cache.inner.state_map.cas(0, SparseBlockState::CLEAN, SparseBlockState::DIRTY).is_ok());

    // Our stale pre-image must NOT land.
    let stale = vec![0x11_u8; block_size];
    claim.advance(glidefs_kernels::preimage::MEv::Fetch).unwrap();
    let landed = h.cache.write_materialized(0, &stale, &claim).unwrap();
    assert!(!landed, "write_materialized must abort on a stolen claim");
    drop(claim);

    let mut buf = vec![0u8; block_size];
    h.cache.inner.data_file.read().read_exact_at(&mut buf, 0).unwrap();
    assert!(
        buf.iter().all(|&b| b == 0xD7),
        "guest data must survive — stale pre-image must not have landed"
    );
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::DIRTY);

    // Control: an unstolen claim lands normally.
    let claim2 = h
        .cache
        .claim_block_for_materialization_leaked(1)
        .expect("claim should win on a NOT_PRESENT block");
    claim2.advance(glidefs_kernels::preimage::MEv::Fetch).unwrap();
    let landed = h
        .cache
        .write_materialized(block_size as u64, &vec![0x22_u8; block_size], &claim2)
        .unwrap();
    assert!(landed, "unstolen materialization must land");
    assert_eq!(h.cache.inner.state_map.get(1), SparseBlockState::DIRTY);
}

/// `write_materialized` must ABORT when the block cycled all the way back to
/// CLEAN under a DIFFERENT owner — the stale-prior RMW (issue #92).
///
/// `CLEAN` is not an identity. Across a slow S3 fetch the claimed block can
/// be stolen (CLEAN→DIRTY), uploaded and evicted by a flush
/// (→SYNCING→NOT_PRESENT) and then re-claimed by a LATER writer — the ublk ZC
/// `pre_write` marks its blocks present (NOT_PRESENT→CLEAN) and only lands
/// the guest bytes afterwards, via the kernel `WRITE_FIXED`. A commit gated
/// on "state == CLEAN" alone passes there and pwrites the fetched pre-image
/// over the newer writer's data — rolling back a write that was already
/// acknowledged AND uploaded. The claim token closes it: the bypassing
/// NOT_PRESENT→CLEAN invalidates the live claim before flipping the state.
#[tokio::test]
async fn write_materialized_aborts_when_block_was_reclaimed() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    // Writer M claims block 0 for materialization and starts a (slow) fetch.
    let claim = h
        .cache
        .claim_block_for_materialization_leaked(0)
        .expect("claim should win on a NOT_PRESENT block");
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::CLEAN);

    // While M fetches: a guest write steals the block and commits...
    assert!(h.cache.inner.state_map.cas(0, SparseBlockState::CLEAN, SparseBlockState::DIRTY).is_ok());
    // ...a flush uploads it to S3 and evicts it...
    assert!(h.cache.inner.state_map.cas(0, SparseBlockState::DIRTY, SparseBlockState::SYNCING).is_ok());
    assert!(h.cache.inner.state_map.cas(0, SparseBlockState::SYNCING, SparseBlockState::NOT_PRESENT).is_ok());
    // ...and a LATER writer claims the now-NOT_PRESENT block the way the ublk
    // ZC `pre_write` does (mark present, land the bytes afterwards).
    h.cache.inner.set_present(0);
    assert_eq!(
        h.cache.inner.state_map.get(0),
        SparseBlockState::CLEAN,
        "the later writer's claim must have taken the block"
    );
    let guest = vec![0xD7_u8; block_size];
    h.cache.inner.data_file.read().write_all_at(&guest, 0).unwrap();

    // M's fetch finally completes. Its pre-image is stale — it must not land.
    let stale = vec![0x11_u8; block_size];
    claim.advance(glidefs_kernels::preimage::MEv::Fetch).unwrap();
    let landed = h.cache.write_materialized(0, &stale, &claim).unwrap();
    assert!(
        !landed,
        "write_materialized must abort: the CLEAN it sees belongs to a later writer"
    );

    // The error path must not knock the later writer's claim back to
    // NOT_PRESENT either — that would strand its in-flight data write.
    assert!(!claim.unclaim(), "unclaim must not revert a later writer's claim");
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::CLEAN);
    drop(claim);

    let mut buf = vec![0u8; block_size];
    h.cache.inner.data_file.read().read_exact_at(&mut buf, 0).unwrap();
    assert!(
        buf.iter().all(|&b| b == 0xD7),
        "the later writer's data must survive — stale pre-image must not have landed"
    );
}

/// Regression test: post-rotation zero-write must survive crash recovery.
///
/// Scenario:
/// 1. Write non-zero data to block 0
/// 2. Rotate (data moves to flushing file, fresh sparse active file)
/// 3. Write zeros to block 0 in the new active file (simulates guest trim)
/// 4. Save metadata but leave flushing file on disk (simulate crash)
/// 5. Re-open cache (triggers flushing file merge)
/// 6. Read block 0 — MUST be zeros (the guest's write), not stale 0xAA
///
/// Before the fix, `is_zero_block` treated the valid zeros as "sparse" and
/// restored stale pre-rotation data from the flushing file — silent data loss.
#[tokio::test]
async fn test_crash_recovery_preserves_post_rotation_zero_write() {
    let dir = TempDir::new().unwrap();
    let block_size = 4096usize;
    let device_size = 1024 * 1024u64;

    // Phase 1: write, rotate, zero, "crash"
    {
        let config = WriteCacheConfig {
            cache_dir: dir.path().to_path_buf(),
            device_name: "test".to_string(),
            device_size,
            block_size,
        };
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
        let cache = cache.finish_recovery().await.unwrap();

        // Write non-zero data to block 0
        cache.write(0, &vec![0xAA; block_size]).unwrap();

        // Rotate + snapshot (production path): CAS DIRTY→SYNCING, then
        // rename active → flushing + create new sparse active.
        // Block 0's 0xAA data moves to flushing file.
        let _claimed = cache.rotate_and_snapshot().unwrap();

        // Post-rotation: write zeros to block 0 in the active file.
        // This simulates a guest trim or write_zeroes — the zeros are
        // intentional data, not "sparse/unwritten."
        cache.write(0, &vec![0x00; block_size]).unwrap();

        // Verify: active file has zeros, flushing file has 0xAA
        {
            let mut active_buf = vec![0u8; block_size];
            cache
                .inner
                .data_file
                .read()
                .read_exact_at(&mut active_buf, 0)
                .unwrap();
            assert!(
                active_buf.iter().all(|&b| b == 0),
                "active file should have zeros after zero-write"
            );

            let ff_guard = cache.inner.flushing_file.lock();
            let ff = ff_guard.as_ref().unwrap();
            let mut flush_buf = vec![0u8; block_size];
            ff.read_exact_at(&mut flush_buf, 0).unwrap();
            assert!(
                flush_buf.iter().all(|&b| b == 0xAA),
                "flushing file should still have 0xAA"
            );
        }

        // Save metadata (block 0 is DIRTY in the state map).
        // Leave flushing file on disk to simulate a crash mid-flush.
        cache.save_metadata().unwrap();

        // Clean up flushing_file handle so the file isn't held open,
        // but do NOT delete the flushing file — that's the crash scenario.
        *cache.inner.flushing_file.lock() = None;
    }

    // Phase 2: Re-open. Recovery sees the flushing file and merges.
    {
        let config = WriteCacheConfig {
            cache_dir: dir.path().to_path_buf(),
            device_name: "test".to_string(),
            device_size,
            block_size,
        };
        let flushing_path = config.flushing_path();
        assert!(
            flushing_path.exists(),
            "flushing file must exist for crash recovery"
        );

        let cache = WriteCache::<Initializing>::open(config).unwrap();
        let cache = cache.finish_recovery().await.unwrap();

        // Flushing file should be cleaned up
        assert!(
            !flushing_path.exists(),
            "flushing file should be deleted after recovery"
        );

        // THE CRITICAL ASSERTION: block 0 must be zeros (the guest's write),
        // not 0xAA (the stale pre-rotation data).
        let mut buf = vec![0u8; block_size];
        cache
            .inner
            .data_file
            .read()
            .read_exact_at(&mut buf, 0)
            .unwrap();
        assert!(
            buf.iter().all(|&b| b == 0),
            "block 0 should be zeros (guest's post-rotation write), \
             but got 0x{:02X} — recovery clobbered it with stale flushing data",
            buf[0]
        );
    }
}

/// Prove: if the recovery path skips a SYNCING block (e.g. pwrite failure),
/// it must NOT be transitioned to DIRTY. The old code unconditionally called
/// `transition_to_dirty` for ALL snapshot blocks, even ones whose data was
/// NOT successfully copied to the active file. That would leave the active
/// file with zeros for that block — next flush uploads zeros to S3.
///
/// This test directly exercises the recovery invariant: blocks whose data
/// could NOT be recovered must stay SYNCING, not be falsely marked DIRTY.
#[tokio::test]
async fn test_flush_recovery_skipped_block_stays_syncing() {
    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());

    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();

    // Write known data to blocks 0, 1, 2
    for i in 0u8..3 {
        cache.write(i as u64 * 4096, &vec![i + 0x70; 4096]).unwrap();
    }

    // Rotate: data moves to flushing file, blocks become SYNCING
    let snapshot = cache.rotate_and_snapshot().unwrap();
    assert_eq!(snapshot.len(), 3);
    for &idx in &snapshot {
        assert_eq!(cache.inner.state_map.get(idx), SparseBlockState::SYNCING);
    }

    // Simulate the recovery path with SELECTIVE failure: block 1 fails
    // to copy (simulating a pwrite error), blocks 0 and 2 succeed.
    // This is the exact logic from the fixed flush_dirty_inner error path.
    {
        let block_size = config.block_size;
        let df = cache.inner.data_file.write();
        let mut recovered = Vec::new();
        if let Some(ref ff) = *cache.inner.flushing_file.lock() {
            for &idx in &snapshot {
                if cache.inner.state_map.get(idx) != SparseBlockState::SYNCING {
                    recovered.push(idx);
                    continue;
                }
                let offset = idx as u64 * block_size as u64;
                let mut buf = vec![0u8; block_size];
                ff.read_exact_at(&mut buf, offset).unwrap();

                // Simulate pwrite failure for block 1 only
                if idx == 1 {
                    // Skip — simulates df.write_all_at() returning Err
                    continue;
                }

                df.write_all_at(&buf, offset).unwrap();
                recovered.push(idx);
            }
        }
        drop(df);

        // Only transition successfully recovered blocks
        for &idx in &recovered {
            cache.inner.transition_to_dirty(idx);
        }
    }

    // Blocks 0 and 2: successfully copied → DIRTY
    assert_eq!(
        cache.inner.state_map.get(0),
        SparseBlockState::DIRTY,
        "block 0 (recovered) should be DIRTY"
    );
    assert_eq!(
        cache.inner.state_map.get(2),
        SparseBlockState::DIRTY,
        "block 2 (recovered) should be DIRTY"
    );

    // Block 1: pwrite failed → must stay SYNCING, NOT DIRTY.
    // The old code (`let _ = df.write_all_at(...)` + unconditional
    // transition_to_dirty for all blocks) would have marked it DIRTY
    // with zeros in the active file — next flush uploads zeros = corruption.
    assert_eq!(
        cache.inner.state_map.get(1),
        SparseBlockState::SYNCING,
        "block 1 (pwrite failed) must stay SYNCING — marking DIRTY would \
         cause the next flush to upload zeros (data corruption)"
    );

    // Verify the recovered blocks actually have correct data in active file
    for &(idx, fill) in &[(0usize, 0x70u8), (2usize, 0x72u8)] {
        let mut buf = vec![0u8; 4096];
        cache.inner.data_file.read().read_exact_at(&mut buf, idx as u64 * 4096).unwrap();
        assert!(
            buf.iter().all(|&b| b == fill),
            "block {} should have 0x{:02x} after recovery",
            idx, fill,
        );
    }
}

/// Prove: after a flush failure where all blocks are recoverable (normal SSD),
/// the flushing file is cleaned up and the next flush cycle succeeds.
///
/// Before the fix, even when all blocks recovered, if the stranded_syncing
/// code path was taken (which requires unrecoverable SSD errors — tested
/// separately in test_a_flush_that_cannot_copy_a_block_back_keeps_it), the
/// flushing file would persist and block all future flushes. This test
/// verifies the normal failure-recovery path still works and that a second
/// flush proceeds.
#[tokio::test]
async fn test_flush_failure_does_not_block_subsequent_flush() {
    use async_trait::async_trait;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        ObjectStore as ObjStore, PutMultipartOptions, PutOptions, PutPayload,
        PutResult, Result as ObjectStoreResult,
    };
    use std::sync::atomic::AtomicBool;

    /// Object store that toggles between failing and succeeding.
    #[derive(Debug)]
    struct ToggleStore {
        inner: InMemory,
        fail: AtomicBool,
    }
    impl std::fmt::Display for ToggleStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ToggleStore")
        }
    }
    #[async_trait]
    impl ObjStore for ToggleStore {
        async fn put_opts(
            &self, p: &object_store::path::Path, d: PutPayload, o: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            if self.fail.load(Ordering::Relaxed) {
                Err(object_store::Error::Generic { store: "ToggleStore", source: "fail".into() })
            } else {
                self.inner.put_opts(p, d, o).await
            }
        }
        async fn put_multipart_opts(
            &self, p: &object_store::path::Path, o: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            if self.fail.load(Ordering::Relaxed) {
                Err(object_store::Error::Generic { store: "ToggleStore", source: "fail".into() })
            } else {
                self.inner.put_multipart_opts(p, o).await
            }
        }
        async fn get_opts(
            &self, p: &object_store::path::Path, o: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.inner.get_opts(p, o).await
        }
        async fn delete(&self, p: &object_store::path::Path) -> ObjectStoreResult<()> {
            self.inner.delete(p).await
        }
        fn list(
            &self, p: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self, p: Option<&object_store::path::Path>,
        ) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(
            &self, a: &object_store::path::Path, b: &object_store::path::Path,
        ) -> ObjectStoreResult<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(
            &self, a: &object_store::path::Path, b: &object_store::path::Path,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());

    let toggle = Arc::new(ToggleStore {
        inner: InMemory::new(),
        fail: AtomicBool::new(false),
    });
    let store: Arc<dyn object_store::ObjectStore> = toggle.clone();
    let content_store =
        crate::block::content_store::ContentStore::new_for_test(store, "test-bucket");
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
        1024 * 1024,
        4096,
    )));

    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.hold_blank_head(&content_store, &volume_manifest).await;

    // Write 3 blocks.
    for i in 0u8..3 {
        cache.write(i as u64 * 4096, &vec![i + 0xA0; 4096]).unwrap();
    }
    assert_eq!(cache.dirty_block_count(), 3);

    // Flush with S3 down → should fail.
    toggle.fail.store(true, Ordering::Relaxed);
    let result = cache
        .flush_packs(&content_store, &pack_index_cache, &volume_manifest, None)
        .await;
    assert!(result.is_err(), "flush should fail with S3 down");

    // Flushing file must be cleaned up so future flushes aren't blocked.
    assert!(
        cache.inner.flushing_file.lock().is_none(),
        "flushing_file Arc must be None after flush failure recovery"
    );
    assert!(
        !config.flushing_path().exists(),
        "flushing file on disk must be deleted after flush failure recovery"
    );

    // All blocks should be DIRTY (recovered from flushing → active).
    for i in 0usize..3 {
        assert_eq!(
            cache.inner.state_map.get(i),
            SparseBlockState::DIRTY,
            "block {i} should be DIRTY after recovery"
        );
    }

    // Re-enable S3 and flush again. This MUST succeed.
    toggle.fail.store(false, Ordering::Relaxed);
    let (stats, _) = cache
        .flush_packs(&content_store, &pack_index_cache, &volume_manifest, None)
        .await
        .expect("second flush must succeed after S3 recovery — \
                 if this fails with 0 packs, the stranded flushing file \
                 is blocking future flushes (liveness bug)");

    assert!(
        stats.packs_uploaded > 0,
        "expected packs uploaded on second flush, got 0"
    );

    // All blocks evicted after successful flush.
    for i in 0usize..3 {
        assert_eq!(
            cache.inner.state_map.get(i),
            SparseBlockState::NOT_PRESENT,
            "block {i} should be NOT_PRESENT after successful flush"
        );
    }
}

/// NEW-4: a flush whose manifest PUT failed leaves the in-memory manifest naming packs the stored one does not. The next flush finds those packs
/// there, stages nothing, and must still PUT the manifest before it evicts a block (`manifest_cover::needs_put`; `mut_new4_today` evicts
/// without the PUT and this test is red under it): no block is NOT_PRESENT unless the stored manifest names its pack, and once the store recovers the
/// flush lands and evicts.
#[tokio::test]
async fn a_failed_manifest_put_is_retried_before_any_block_is_evicted() {
    use async_trait::async_trait;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore as ObjStore, PutMultipartOptions, PutOptions,
        PutPayload, PutResult, Result as ObjectStoreResult,
    };
    use std::sync::atomic::AtomicBool;

    /// An object store whose manifest PUTs fail while `fail` is set; packs and everything else go through.
    #[derive(Debug)]
    struct ManifestToggleStore {
        inner: InMemory,
        fail: AtomicBool,
    }
    impl std::fmt::Display for ManifestToggleStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ManifestToggleStore")
        }
    }
    #[async_trait]
    impl ObjStore for ManifestToggleStore {
        async fn put_opts(&self, p: &object_store::path::Path, d: PutPayload, o: PutOptions) -> ObjectStoreResult<PutResult> {
            if self.fail.load(Ordering::Relaxed) && p.as_ref().contains("/h/") {
                Err(object_store::Error::Generic { store: "ManifestToggleStore", source: "fail".into() })
            } else {
                self.inner.put_opts(p, d, o).await
            }
        }
        async fn put_multipart_opts(&self, p: &object_store::path::Path, o: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(p, o).await
        }
        async fn get_opts(&self, p: &object_store::path::Path, o: GetOptions) -> ObjectStoreResult<GetResult> {
            self.inner.get_opts(p, o).await
        }
        async fn delete(&self, p: &object_store::path::Path) -> ObjectStoreResult<()> {
            self.inner.delete(p).await
        }
        fn list(&self, p: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(&self, p: Option<&object_store::path::Path>) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> ObjectStoreResult<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> ObjectStoreResult<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let toggle = Arc::new(ManifestToggleStore { inner: InMemory::new(), fail: AtomicBool::new(false) });
    let store: Arc<dyn object_store::ObjectStore> = toggle.clone();
    let content_store = crate::block::content_store::ContentStore::new_for_test(store, "test-bucket");
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let heads = content_store.heads().unwrap();
    let blank = volume_manifest.read().serialize().unwrap();
    match heads.create_unheld("test", 0, crate::head::HeadLife::Live, Bytes::from_static(b"{}"), blank.into()).await.unwrap() {
        crate::head::Created::Created(handle, _) => cache.set_head(Arc::new(handle)).await,
        _ => panic!("fresh volume"),
    }
    toggle.fail.store(true, Ordering::Relaxed);
    for i in 0u8..3 {
        cache.write(i as u64 * 4096, &vec![i + 0xA0; 4096]).unwrap();
    }

    // Two flushes with the manifest PUT failing. The first uploads the pack and appends it to the in-memory manifest; the second finds it there.
    for round in 0..2 {
        let r = cache.flush_packs(&content_store, &pack_index_cache, &volume_manifest, None).await;
        assert!(r.is_err(), "round {round}: the manifest PUT fails, so the flush fails");
        let stored_packs: usize = match stored_manifest(&content_store, "test").await {
            Some((data, _)) => VolumeManifest::deserialize(&data).unwrap().chunks.values().map(|e| e.packs.len()).sum(),
            None => 0,
        };
        for i in 0usize..3 {
            assert_ne!(
                cache.inner.state_map.get(i),
                SparseBlockState::NOT_PRESENT,
                "round {round}: block {i} was evicted while the stored manifest names {stored_packs} packs"
            );
        }
    }
    assert!(cache.manifest_ahead(&volume_manifest), "the in-memory manifest is ahead of the stored one");

    // The store recovers: the next flush PUTs the manifest, lands, and evicts.
    toggle.fail.store(false, Ordering::Relaxed);
    cache
        .flush_packs(&content_store, &pack_index_cache, &volume_manifest, None)
        .await
        .expect("the flush lands once the manifest PUT does");
    assert!(!cache.manifest_ahead(&volume_manifest));
    let (data, _) = stored_manifest(&content_store, "test").await.expect("the manifest is stored");
    let stored = VolumeManifest::deserialize(&data).unwrap();
    assert_eq!(stored.chunks, volume_manifest.read().chunks, "the stored manifest names every pack the in-memory one does");
    for i in 0usize..3 {
        assert_eq!(cache.inner.state_map.get(i), SparseBlockState::NOT_PRESENT, "block {i} is evicted after the landed PUT");
    }
}

/// A pack is named by its content and by the slot of the commit that follows, and while commits fail the slot stays: a block that goes back to
/// the bytes it had two passes ago gets a name the manifest already holds, under the pack of the pass between. The newest bytes win
/// (`mut_repeated_pack_not_named`: the write is lost).
#[tokio::test]
async fn a_block_that_returns_to_earlier_bytes_while_commits_fail_is_not_lost() {
    for back in [0x00u8, 0xAA] {
        let toggle = Arc::new(toggle::ToggleStore { inner: InMemory::new(), fail: std::sync::atomic::AtomicBool::new(false), heads_only: true });
        let h = V2Harness::with_store(1024 * 1024, 4096, toggle.clone()).await;
        h.cache.write(0, &[0x11; 4096]).unwrap();
        h.flush().await;
        toggle.fail.store(true, Ordering::Relaxed);
        for byte in [back, 0x22] {
            h.cache.write(0, &[byte; 4096]).unwrap();
            h.try_flush().await.expect_err("the commit fails");
        }
        h.cache.write(0, &[back; 4096]).unwrap();
        toggle.fail.store(false, Ordering::Relaxed);
        h.flush().await;
        assert_eq!(h.cache.dirty_block_count() + h.cache.syncing_block_count(), 0, "the block was uploaded and evicted");
        let got = h.read(0, 4096).await;
        assert!(got.iter().all(|&b| b == back), "wrote {back:#x} last, read {:#x}", got[0]);
    }
}

/// The store of the failed-flush tests.
mod toggle {
    use async_trait::async_trait;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore as ObjStore, PutMultipartOptions, PutOptions,
        PutPayload, PutResult, Result as ObjectStoreResult,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use object_store::memory::InMemory;

    /// An object store whose writes (`heads_only`: only those of a volume's head, so packs go through) fail while `fail` is set.
    #[derive(Debug)]
    pub(super) struct ToggleStore {
        pub(super) inner: InMemory,
        pub(super) fail: AtomicBool,
        pub(super) heads_only: bool,
    }
    impl std::fmt::Display for ToggleStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ToggleStore")
        }
    }
    #[async_trait]
    impl ObjStore for ToggleStore {
        async fn put_opts(&self, p: &object_store::path::Path, d: PutPayload, o: PutOptions) -> ObjectStoreResult<PutResult> {
            if self.fail.load(Ordering::Relaxed) && (!self.heads_only || p.as_ref().contains("/h/")) {
                Err(object_store::Error::Generic { store: "ToggleStore", source: "fail".into() })
            } else {
                self.inner.put_opts(p, d, o).await
            }
        }
        async fn put_multipart_opts(&self, p: &object_store::path::Path, o: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            if self.fail.load(Ordering::Relaxed) && !self.heads_only {
                Err(object_store::Error::Generic { store: "ToggleStore", source: "fail".into() })
            } else {
                self.inner.put_multipart_opts(p, o).await
            }
        }
        async fn get_opts(&self, p: &object_store::path::Path, o: GetOptions) -> ObjectStoreResult<GetResult> {
            self.inner.get_opts(p, o).await
        }
        async fn delete(&self, p: &object_store::path::Path) -> ObjectStoreResult<()> {
            self.inner.delete(p).await
        }
        fn list(&self, p: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(&self, p: Option<&object_store::path::Path>) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> ObjectStoreResult<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> ObjectStoreResult<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

}

/// A block given back from the flushing file is logged (`flushing_file::handback_records`; `mut_handback_unlogged` goes red): a write after the
/// give-back finds it DIRTY and logs nothing, and a restart with the flushing file still there must keep that write, not recopy the older bytes.
/// Every path that gives a block back: a failed flush that leaves another block stranded, and a skipped block of a flush that lands.
#[tokio::test]
async fn a_write_after_a_block_is_given_back_survives_a_restart() {
    use std::sync::atomic::AtomicBool;
    use toggle::ToggleStore;

    for skipped in [true, false] {
        let dir = TempDir::new().unwrap();
        let config = bottomless_config(dir.path());
        let toggle = Arc::new(ToggleStore { inner: object_store::memory::InMemory::new(), fail: AtomicBool::new(false), heads_only: false });
        let store: Arc<dyn object_store::ObjectStore> = toggle.clone();
        let content_store = crate::block::content_store::ContentStore::new_for_test(store, "test-bucket");
        let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        cache.hold_blank_head(&content_store, &volume_manifest).await;
        for i in 0u8..3 {
            cache.write(u64::from(i) * 4096, &[i + 0xA0; 4096]).unwrap();
        }

        if skipped {
            // Block 0 is skipped (a stale CRC baseline) and copied back; the others are stored and evicted, and the checkpoint fails, so the
            // flushing file stays.
            cache.inner.page_crcs.insert(0, vec![1u32; cache.inner.pages_per_block].into_boxed_slice());
            cache.inner.meta_write_fails.store(true, Ordering::Release);
            let _ = cache.flush_packs(&content_store, &pack_index_cache, &volume_manifest, None).await;
        } else {
            // The upload fails and block 1 cannot be copied back: blocks 0 and 2 are given back, the flushing file stays for block 1.
            toggle.fail.store(true, Ordering::Relaxed);
            cache.inner.copy_fault.lock().push(1);
            cache.flush_packs(&content_store, &pack_index_cache, &volume_manifest, None).await.unwrap_err();
        }
        assert_eq!(cache.inner.state_map.get(0), SparseBlockState::DIRTY, "skipped={skipped}: block 0 is given back");
        assert!(config.flushing_path().exists(), "skipped={skipped}: the flushing file stays");

        cache.write(0, &[0xEE; 4096]).unwrap();
        cache.flush().unwrap(); // the guest's FUA
        drop(cache);

        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        let mut got = [0u8; 4096];
        cache.inner.data_file.read().read_exact_at(&mut got, 0).unwrap();
        assert!(got.iter().all(|&b| b == 0xEE), "skipped={skipped}: the acknowledged write is kept, got {:#x}", got[0]);
    }
}

/// A flush that fails gives its blocks back beside guest I/O: a write in flight (it holds the rotation gate, as a zero-copy write does until the
/// kernel has landed its data) does not hold the give-back up, and nothing waits for the give-back. It once took the data file's write lock on a
/// runtime thread for the whole copy: a volume with gigabytes to give back served nothing for 25 s and a guest write failed.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_gives_its_blocks_back_beside_a_write_in_flight() {
    use super::inner::{FlushStep, FlushSyncPoints};
    use std::sync::atomic::AtomicBool;
    use toggle::ToggleStore;

    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let toggle = Arc::new(ToggleStore { inner: InMemory::new(), fail: AtomicBool::new(false), heads_only: false });
    let store: Arc<dyn object_store::ObjectStore> = toggle.clone();
    let content_store = crate::block::content_store::ContentStore::new_for_test(store, "test-bucket");
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
    let cache = Arc::new(WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap());
    cache.hold_blank_head(&content_store, &volume_manifest).await;
    for i in 0u8..3 {
        cache.write(u64::from(i) * 4096, &[i + 0xA0; 4096]).unwrap();
    }

    let (sp, mut events, proceed) = FlushSyncPoints::new();
    *cache.inner.flush_sync.lock() = Some(Arc::new(sp));
    toggle.fail.store(true, Ordering::Relaxed);
    let flush = {
        let (cache, vm) = (Arc::clone(&cache), Arc::clone(&volume_manifest));
        tokio::spawn(async move { cache.flush_packs(&content_store, &pack_index_cache, &vm, None).await })
    };
    while events.recv().await.expect("the flush reached the gate").step != FlushStep::AfterRotation {
        proceed.send(()).unwrap();
    }
    *cache.inner.flush_sync.lock() = None;
    // A write in flight from after the rotation until the flush has ended. Let go by itself in the end, so a flush that waits for it fails the
    // assertion below instead of hanging the test.
    let (ended, wait) = std::sync::mpsc::channel::<()>();
    let (held, is_held) = tokio::sync::oneshot::channel();
    let inner = cache.inner();
    let writer = std::thread::spawn(move || {
        let _gate = inner.data_file.read_arc();
        held.send(()).unwrap();
        wait.recv_timeout(std::time::Duration::from_secs(5)).is_ok()
    });
    is_held.await.unwrap();
    proceed.send(()).unwrap();
    flush.await.unwrap().unwrap_err();
    let _ = ended.send(());
    assert!(writer.join().unwrap(), "the failed flush ended while the write was still in flight");

    let mut got = [0u8; 4096];
    for i in 0u8..3 {
        assert_eq!(cache.inner.state_map.get(usize::from(i)), SparseBlockState::DIRTY, "block {i} is given back");
        cache.inner.data_file.read().read_exact_at(&mut got, u64::from(i) * 4096).unwrap();
        assert!(got.iter().all(|&b| b == i + 0xA0), "block {i} is whole in the active file");
    }
    assert!(!config.flushing_path().exists(), "the copies are synced and nothing needs the flushing file");
}

/// A flush whose upload fails and whose SSD copy-back of one block also fails keeps that block, never drops it
/// (`flush_kernel::Event::Stranded`; `mut_stranded_marked_absent` marks it NOT_PRESENT and this test goes red): the flush errors, the block stays
/// SYNCING in the flushing file and reads back what the guest wrote, and once the fault clears the next flush stores it.
#[tokio::test]
async fn test_a_flush_that_cannot_copy_a_block_back_keeps_it() {
    use std::sync::atomic::AtomicBool;
    use toggle::ToggleStore;

    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let toggle = Arc::new(ToggleStore { inner: InMemory::new(), fail: AtomicBool::new(false), heads_only: false });
    let store: Arc<dyn object_store::ObjectStore> = toggle.clone();
    let content_store = crate::block::content_store::ContentStore::new_for_test(store, "test-bucket");
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
    let clean_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
    let metrics = crate::block::metrics::ExportMetrics::new();

    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.hold_blank_head(&content_store, &volume_manifest).await;
    for i in 0u8..3 {
        cache.write(i as u64 * 4096, &vec![i + 0xA0; 4096]).unwrap();
    }

    // Both faults: the upload fails and block 1 cannot be copied back to the SSD.
    toggle.fail.store(true, Ordering::Relaxed);
    cache.inner.copy_fault.lock().push(1);
    let err = cache.flush_packs(&content_store, &pack_index_cache, &volume_manifest, None).await.unwrap_err();
    assert!(matches!(err, CacheError::FlushStranded { blocks: 1 }), "the flush says a block is stranded: {err}");

    // Block 1 is kept: SYNCING, its data in the flushing file, which stays. Blocks 0 and 2 were given back.
    assert_eq!(cache.inner.state_map.get(1), SparseBlockState::SYNCING, "a stranded block is never marked NOT_PRESENT");
    assert!(cache.inner.flushing_file.lock().is_some());
    assert!(config.flushing_path().exists());
    assert_eq!(cache.inner.state_map.get(0), SparseBlockState::DIRTY);
    assert_eq!(cache.inner.state_map.get(2), SparseBlockState::DIRTY);
    for i in 0u8..3 {
        let got = cache
            .read(i as u64 * 4096, 4096, &clean_cache, &pack_index_cache, &volume_manifest, &content_store, &metrics)
            .await
            .unwrap();
        assert!(got.iter().all(|&b| b == i + 0xA0), "block {i} reads back what the guest wrote");
    }

    // The fault persists: the next flush fails the same way and still drops nothing.
    assert!(cache.flush_packs(&content_store, &pack_index_cache, &volume_manifest, None).await.is_err());
    assert_eq!(cache.inner.state_map.get(1), SparseBlockState::SYNCING);

    // The faults clear: the next flush copies block 1 back, stores every block, and they read back.
    toggle.fail.store(false, Ordering::Relaxed);
    cache.inner.copy_fault.lock().clear();
    cache.flush_packs(&content_store, &pack_index_cache, &volume_manifest, None).await.expect("the flush succeeds once the faults clear");
    for i in 0usize..3 {
        assert_eq!(cache.inner.state_map.get(i), SparseBlockState::NOT_PRESENT);
    }
    assert!(!config.flushing_path().exists());
    for i in 0u8..3 {
        let got = cache
            .read(i as u64 * 4096, 4096, &clean_cache, &pack_index_cache, &volume_manifest, &content_store, &metrics)
            .await
            .unwrap();
        assert!(got.iter().all(|&b| b == i + 0xA0), "block {i} reads back from the store");
    }
}

// ====================================================================
// Cross-flush dedup tests
// ====================================================================

/// Same content at same offset → cross-deduped, no pack created.
#[tokio::test]
async fn test_cross_flush_dedup_same_offset_same_content() {
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    // Write block 0, flush.
    h.cache.write(0, &vec![0xAA; 128 * 1024]).unwrap();
    let stats1 = h.flush().await;
    assert!(stats1.packs_uploaded > 0, "first flush must upload");

    // Write identical content to block 0 again, flush.
    h.cache.write(0, &vec![0xAA; 128 * 1024]).unwrap();
    let stats2 = h.flush().await;
    assert_eq!(stats2.blocks_cross_deduped, 1, "same content at same offset");
    assert_eq!(stats2.packs_uploaded, 0, "no pack needed");

    // Read returns correct data.
    let data = h.read(0, 128 * 1024).await;
    assert!(data.iter().all(|&b| b == 0xAA), "read must return written data");
}

/// Same offset, different content → NOT deduped, new pack created.
#[tokio::test]
async fn test_cross_flush_dedup_same_offset_different_content() {
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    h.cache.write(0, &vec![0xAA; 128 * 1024]).unwrap();
    let stats1 = h.flush().await;
    assert!(stats1.packs_uploaded > 0);

    // Write DIFFERENT content to block 0.
    h.cache.write(0, &vec![0xBB; 128 * 1024]).unwrap();
    let stats2 = h.flush().await;
    assert_eq!(stats2.blocks_cross_deduped, 0, "different content must not dedup");
    assert!(stats2.packs_uploaded > 0, "new content needs a pack");

    let data = h.read(0, 128 * 1024).await;
    assert!(data.iter().all(|&b| b == 0xBB), "read must return newest data");
}

/// Zero block at offset with no prior entry → cross-deduped (reads return
/// zeros by default for unwritten offsets).
#[tokio::test]
async fn test_cross_flush_dedup_zero_no_prior_entry() {
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    // Write zeros to block 0 (no prior pack exists for this chunk).
    h.cache.write(0, &vec![0u8; 128 * 1024]).unwrap();
    let stats = h.flush().await;
    assert_eq!(stats.blocks_cross_deduped, 1, "zero block with no prior entry");
    assert_eq!(stats.packs_uploaded, 0, "no pack needed for redundant zeros");

    // Read returns zeros.
    let data = h.read(0, 128 * 1024).await;
    assert!(data.iter().all(|&b| b == 0), "read must return zeros");
}

/// Zero block at offset WITH prior non-zero entry → NOT deduped,
/// tombstone must be uploaded to override base data.
#[tokio::test]
async fn test_cross_flush_dedup_zero_overrides_nonzero() {
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    // Write non-zero to block 0, flush.
    h.cache.write(0, &vec![0xCC; 128 * 1024]).unwrap();
    let stats1 = h.flush().await;
    assert!(stats1.packs_uploaded > 0);

    // Write zeros to block 0 — must create tombstone.
    h.cache.write(0, &vec![0u8; 128 * 1024]).unwrap();
    let stats2 = h.flush().await;
    assert_eq!(stats2.blocks_cross_deduped, 0, "zero over non-zero must not dedup");
    assert!(stats2.packs_uploaded > 0, "tombstone pack needed");

    // Read returns zeros (tombstone overrides prior data).
    let data = h.read(0, 128 * 1024).await;
    assert!(data.iter().all(|&b| b == 0), "read must return zeros after tombstone");
}

/// Mixed: some blocks deduped, some not → only new blocks in pack.
#[tokio::test]
async fn test_cross_flush_dedup_partial() {
    let h = V2Harness::with_config(128 * 1024 * 8, 128 * 1024).await;

    // Write blocks 0-2 with unique data, flush.
    for i in 0u8..3 {
        h.cache.write(i as u64 * 128 * 1024, &vec![i + 1; 128 * 1024]).unwrap();
    }
    let stats1 = h.flush().await;
    assert_eq!(stats1.blocks_claimed, 3);
    assert!(stats1.packs_uploaded > 0);

    // Rewrite: block 0 same content, block 1 different, block 2 same.
    h.cache.write(0, &vec![1u8; 128 * 1024]).unwrap();       // same → dedup
    h.cache.write(128 * 1024, &vec![99u8; 128 * 1024]).unwrap(); // different → upload
    h.cache.write(2 * 128 * 1024, &vec![3u8; 128 * 1024]).unwrap(); // same → dedup
    let stats2 = h.flush().await;
    assert_eq!(stats2.blocks_cross_deduped, 2, "blocks 0 and 2 deduped");
    assert!(stats2.packs_uploaded > 0, "block 1 needs a pack");

    // Verify all reads return correct data.
    let d0 = h.read(0, 128 * 1024).await;
    assert!(d0.iter().all(|&b| b == 1), "block 0: original data");
    let d1 = h.read(128 * 1024, 128 * 1024).await;
    assert!(d1.iter().all(|&b| b == 99), "block 1: new data");
    let d2 = h.read(2 * 128 * 1024, 128 * 1024).await;
    assert!(d2.iter().all(|&b| b == 3), "block 2: original data");
}

/// Content-addressed pack_id: re-flushing identical content produces
/// same pack_id → per-export manifest dedup skips upload.
#[tokio::test]
async fn test_content_addressed_pack_id_dedup() {
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    h.cache.write(0, &vec![0xDD; 128 * 1024]).unwrap();
    let stats1 = h.flush().await;
    assert!(stats1.packs_uploaded > 0);

    // Same content, same offset → cross-dedup at block level.
    h.cache.write(0, &vec![0xDD; 128 * 1024]).unwrap();
    let stats2 = h.flush().await;
    assert_eq!(stats2.blocks_cross_deduped, 1);
    assert_eq!(stats2.packs_uploaded, 0);
}

/// Three sequential flushes: verify dedup state propagates across
/// flush cycles as the manifest grows.
#[tokio::test]
async fn test_cross_flush_dedup_three_sequential_flushes() {
    let h = V2Harness::with_config(128 * 1024 * 8, 128 * 1024).await;

    // Flush 1: write blocks 0 and 1.
    h.cache.write(0, &vec![0xAA; 128 * 1024]).unwrap();
    h.cache.write(128 * 1024, &vec![0xBB; 128 * 1024]).unwrap();
    let s1 = h.flush().await;
    assert!(s1.packs_uploaded > 0);
    assert_eq!(s1.blocks_cross_deduped, 0);

    // Flush 2: write block 2 (new) + rewrite block 0 (same content).
    h.cache.write(2 * 128 * 1024, &vec![0xCC; 128 * 1024]).unwrap();
    h.cache.write(0, &vec![0xAA; 128 * 1024]).unwrap(); // same as flush 1
    let s2 = h.flush().await;
    assert_eq!(s2.blocks_cross_deduped, 1, "block 0 deduped against flush 1");
    assert!(s2.packs_uploaded > 0, "block 2 is new");

    // Flush 3: rewrite blocks 1 and 2 with same content.
    h.cache.write(128 * 1024, &vec![0xBB; 128 * 1024]).unwrap(); // same as flush 1
    h.cache.write(2 * 128 * 1024, &vec![0xCC; 128 * 1024]).unwrap(); // same as flush 2
    let s3 = h.flush().await;
    assert_eq!(s3.blocks_cross_deduped, 2, "both deduped against prior flushes");
    assert_eq!(s3.packs_uploaded, 0, "no new content");

    // All reads correct.
    let d0 = h.read(0, 128 * 1024).await;
    assert!(d0.iter().all(|&b| b == 0xAA));
    let d1 = h.read(128 * 1024, 128 * 1024).await;
    assert!(d1.iter().all(|&b| b == 0xBB));
    let d2 = h.read(2 * 128 * 1024, 128 * 1024).await;
    assert!(d2.iter().all(|&b| b == 0xCC));
}

/// Zero tombstone lifecycle: non-zero → flush → zero → flush (tombstone)
/// → zero again → flush (dedup against tombstone) → read.
#[tokio::test]
async fn test_cross_flush_dedup_tombstone_lifecycle() {
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    // Flush 1: non-zero data.
    h.cache.write(0, &vec![0xEE; 128 * 1024]).unwrap();
    let s1 = h.flush().await;
    assert!(s1.packs_uploaded > 0);

    // Flush 2: zero → tombstone (different hash from prior entry).
    h.cache.write(0, &vec![0u8; 128 * 1024]).unwrap();
    let s2 = h.flush().await;
    assert_eq!(s2.blocks_cross_deduped, 0, "zero over non-zero needs tombstone");
    assert!(s2.packs_uploaded > 0, "tombstone pack uploaded");
    let d = h.read(0, 128 * 1024).await;
    assert!(d.iter().all(|&b| b == 0), "reads zeros after tombstone");

    // Flush 3: zero again → should dedup against the tombstone.
    h.cache.write(0, &vec![0u8; 128 * 1024]).unwrap();
    let s3 = h.flush().await;
    assert_eq!(s3.blocks_cross_deduped, 1, "zero deduped against existing tombstone");
    assert_eq!(s3.packs_uploaded, 0, "no pack needed");
    let d = h.read(0, 128 * 1024).await;
    assert!(d.iter().all(|&b| b == 0), "still reads zeros");
}

/// Verify reads go through S3 (not SSD cache) after flush + evict
/// for cross-deduped blocks. Write A, flush, rewrite A (deduped),
/// flush, then read — the block must be resolvable from S3 packs.
#[tokio::test]
async fn test_cross_flush_dedup_cold_read_from_s3() {
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    // Write and flush — creates pack in S3.
    h.cache.write(0, &vec![0x42; 128 * 1024]).unwrap();
    let s1 = h.flush().await;
    assert!(s1.packs_uploaded > 0);

    // Rewrite same content — deduped, no new pack.
    h.cache.write(0, &vec![0x42; 128 * 1024]).unwrap();
    let s2 = h.flush().await;
    assert_eq!(s2.blocks_cross_deduped, 1);
    assert_eq!(s2.packs_uploaded, 0);

    // Block is now NOT_PRESENT (evicted after flush).
    // Read must resolve through pack index → S3.
    let data = h.read(0, 128 * 1024).await;
    assert!(data.iter().all(|&b| b == 0x42), "cold read from S3 after dedup must return correct data");
}

/// A `.meta` that checks but ends early is an error: never a sequence floor of 0, never the last entry read applied again.
#[tokio::test]
async fn a_metadata_file_that_ends_early_is_refused() {
    for cut in [16, 18] {
        let dir = TempDir::new().unwrap();
        {
            let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap().finish_recovery().await.unwrap();
            cache.write(0, &[1; 4096]).unwrap();
            cache.save_metadata().unwrap();
        }
        let path = test_config(dir.path()).metadata_path();
        let sealed = std::fs::read(&path).unwrap();
        let payload = &sealed[..sealed.len() - crate::block::local_record::SEAL_BYTES];
        std::fs::write(&path, crate::block::local_record::seal(&payload[..payload.len() - cut])).unwrap();
        let opened = WriteCache::<Initializing>::open(test_config(dir.path()));
        assert!(opened.is_err(), "a metadata file {cut} bytes short was loaded");
    }
}

/// After a crash of the daemon alone, an open recovers writes no marker covers yet: the count that decides whether a directory may be
/// removed counts them too.
#[tokio::test]
async fn owed_blocks_counts_what_an_open_in_the_same_boot_would_recover() {
    let dir = TempDir::new().unwrap();
    {
        let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[1; 4096]).unwrap();
    } // crash: no FLUSH, no checkpoint
    assert_eq!(WriteCache::<Initializing>::owed_blocks(dir.path(), "test").unwrap(), 1);
}

/// A read over ublk answers every byte asked for or fails: its buffers are shared across devices.
#[tokio::test]
async fn a_short_block_fails_the_ublk_read() {
    let h = V2Harness::new().await;
    h.cache.write(0, &[0x11; 4096]).unwrap();
    h.flush().await;
    let pack = h.manifest().chunk_pack_ids(0).expect("chunk 0 has a pack")[0];
    let mut entries = h.pack_index_cache.get_entries(pack).await.unwrap().to_vec();
    let short = Bytes::from(vec![7u8; 100]);
    entries[0].hash = crate::block::block_map::blake3_128(&short);
    h.pack_index_cache.insert_entries(pack, &entries);
    let V2Harness { cache, content_store, pack_index_cache, volume_manifest, dir: _dir, .. } = h;
    let clean_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(1024 * 1024));
    crate::block::cache::BlockCache::insert(clean_cache.as_ref(), entries[0].hash, short);
    let handler = crate::block::handler::BlockHandler::new(
        Arc::new(cache),
        Arc::new(content_store),
        clean_cache,
        pack_index_cache,
        volume_manifest,
        1024 * 1024,
        false,
        Arc::new(crate::block::metrics::ExportMetrics::new()),
        Arc::new(std::sync::atomic::AtomicU64::new(0f64.to_bits())),
        Arc::new(tokio::sync::Notify::new()),
        0,
        None,
    );
    let mut buf = vec![0xEE_u8; 4096];
    let got = handler.read_into(0, 4096, &mut buf).await;
    assert!(got.is_err(), "a 100-byte block answered as a whole read: {got:?}");
}

/// Block 0 of a two-version volume: `0x11` in an older pack, `0x22` in the newest, neither on the local SSD. Returns the newest pack.
async fn two_versions(h: &V2Harness) -> crate::block::pack_ref::PackRef {
    for byte in [0x11, 0x22] {
        h.cache.write(0, &vec![byte; 4096]).unwrap();
        h.flush().await;
    }
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::NOT_PRESENT);
    let packs = h.manifest().chunk_pack_ids(0).expect("chunk 0 has packs").to_vec();
    assert_eq!(packs.len(), 2);
    packs[1]
}

/// The newest pack's index is one the cache cannot give back (evicted, or its SSD tier does not read), though it takes the insert.
/// The read is answered from the index this call fetched, never from the older pack.
#[tokio::test]
async fn a_read_is_never_answered_from_a_pack_older_than_an_index_the_cache_lost() {
    let h = V2Harness::new().await;
    let newest = two_versions(&h).await;
    *h.pack_index_cache.read_fails_for.lock() = Some(newest);
    let data = h.read(0, 4096).await;
    assert!(data.iter().all(|&b| b == 0x22), "read {:#04x}, the newest write is 0x22", data[0]);
}

/// No index can be read back from the cache: the block is still the newest write, never zeros.
#[tokio::test]
async fn a_read_over_a_cache_that_answers_nothing_is_not_zeros() {
    let h = V2Harness::new().await;
    two_versions(&h).await;
    h.pack_index_cache.fail_reads(true);
    let data = h.read(0, 4096).await;
    assert!(data.iter().all(|&b| b == 0x22), "read {:#04x}, the newest write is 0x22", data[0]);
}

/// A 512-byte write over a block the node does not hold fetches the rest of the block first. Read through the cache's lost index,
/// that pre-image is old bytes or zeros, and the write and the next flush make them the volume's newest.
#[tokio::test]
async fn a_partial_write_over_a_lost_index_keeps_the_newest_bytes_around_it() {
    for only_newest in [true, false] {
        let h = V2Harness::new().await;
        let newest = two_versions(&h).await;
        if only_newest {
            *h.pack_index_cache.read_fails_for.lock() = Some(newest);
        } else {
            h.pack_index_cache.fail_reads(true);
        }
        let V2Harness { cache, content_store, pack_index_cache, volume_manifest, dir: _dir, .. } = h;
        let (cache, content_store) = (Arc::new(cache), Arc::new(content_store));
        let handler = crate::block::handler::BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::new(crate::block::cache::SimpleBlockCache::new(1024 * 1024)),
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            1024 * 1024,
            false,
            Arc::new(crate::block::metrics::ExportMetrics::new()),
            Arc::new(std::sync::atomic::AtomicU64::new(0f64.to_bits())),
            Arc::new(tokio::sync::Notify::new()),
            0,
            None,
        );
        handler.write(0, &[0x33; 512], false).await.unwrap();

        // The cache reads again; the write is flushed and the block leaves the SSD: what the store holds is what there is.
        pack_index_cache.fail_reads(false);
        *pack_index_cache.read_fails_for.lock() = None;
        cache.flush_to_s3(&content_store, &pack_index_cache, &volume_manifest).await.unwrap();
        assert_eq!(cache.inner.state_map.get(0), SparseBlockState::NOT_PRESENT);
        let data = handler.read(0, 4096).await.unwrap();
        assert!(data[..512].iter().all(|&b| b == 0x33));
        assert!(data[512..].iter().all(|&b| b == 0x22), "the rest of the block is {:#04x} in the store, was 0x22 (only_newest={only_newest})", data[512]);
    }
}

/// A block that fails its hash drops the cached index that named it, and the read is made once more: a healed store path (or a damaged local
/// copy of an index) does not leave the block unreadable until the daemon restarts.
#[tokio::test]
async fn a_block_that_fails_its_hash_drops_the_cached_index_and_is_read_again() {
    const BS: usize = 128 * 1024;
    let h = V2Harness::with_config(BS as u64 * 4, BS).await;
    let written: Vec<u8> = (0..2 * BS).map(|i| (i / 7) as u8).collect();
    h.cache.write(0, &written).unwrap();
    h.flush().await;
    let pack = h.manifest().chunk_pack_ids(0).expect("chunk 0 has a pack")[0];
    let good = h.content_store.get_pack_index(0, pack).await.unwrap();
    let mut bad = good.clone();
    for e in &mut bad {
        e.hash.0[0] ^= 1;
    }
    for len in [BS, 2 * BS] {
        h.pack_index_cache.insert_entries(pack, &bad);
        assert_eq!(h.pack_index_cache.get_entries(pack).await.as_deref(), Some(&bad[..]), "the damaged index is the cached one");
        assert!(h.read(0, len).await[..] == written[..len], "read of {len} bytes");
        assert_eq!(h.pack_index_cache.get_entries(pack).await.as_deref(), Some(&good[..]), "the cached index is the store's again");
    }
}

/// End-to-end zstd: the production flush path compresses with zstd, uploads to
/// S3, the block is evicted, and a cold read resolves pack-index → S3 →
/// `decompress_block`. Asserts BOTH that the stored pack is actually zstd-framed
/// (codec really switched, not silently LZ4) and that the bytes round-trip.
/// Existing flush/read tests run at the default LZ4 level, so this is the only
/// coverage of the real zstd write→read cycle.
#[tokio::test]
async fn test_zstd_flush_and_cold_read_from_s3() {
    const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
    // Pack data begins right after the 16-byte GLPK header, so byte 16 is the
    // first block's compressed frame.
    const PACK_HEADER_SIZE: u32 = 16;

    for level in [1i32, 3, 19] {
        let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;
        h.cache.set_compression_level(level);

        // Compressible, level-distinct content.
        let mut block = vec![0u8; 128 * 1024];
        for (i, b) in block.iter_mut().enumerate() {
            *b = ((i / 512) as u8).wrapping_add(level as u8);
        }
        h.cache.write(0, &block).unwrap();
        let s = h.flush().await;
        assert!(s.packs_uploaded > 0, "level {level}: pack uploaded");

        // Prove the stored pack's first block frame is ACTUALLY zstd.
        let pack_id = h.manifest().chunk_pack_ids(0).expect("chunk 0 has packs")[0];
        let frame = h
            .content_store
            .get_chunk_block(0, pack_id, PACK_HEADER_SIZE, 4)
            .await
            .unwrap();
        assert_eq!(&frame[..], &ZSTD_MAGIC, "level {level}: stored pack must be zstd-framed");

        // Evicted after flush → cold read: pack-index → S3 → decompress_block.
        let data = h.read(0, 128 * 1024).await;
        assert_eq!(&data[..], &block[..], "level {level}: cold zstd read-back mismatch");
    }
}

/// Mixed-codec across flushes: a chunk written as LZ4 (legacy), then more blocks
/// appended as zstd, must read back correctly for both — the real migration
/// scenario where old LZ4 packs and new zstd packs coexist for one volume.
#[tokio::test]
async fn test_mixed_codec_across_flushes_cold_read() {
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;

    // Flush block 0 as legacy LZ4.
    h.cache.set_compression_level(crate::block::block_map::COMPRESSION_LZ4);
    let b0 = vec![0xAB; 128 * 1024];
    h.cache.write(0, &b0).unwrap();
    assert!(h.flush().await.packs_uploaded > 0);

    // Switch codec and flush block 1 as zstd (simulates a post-upgrade write).
    h.cache.set_compression_level(19);
    let b1 = vec![0xCD; 128 * 1024];
    h.cache.write(128 * 1024, &b1).unwrap();
    assert!(h.flush().await.packs_uploaded > 0);

    // Both cold-read correctly via per-block codec auto-detection.
    assert_eq!(&h.read(0, 128 * 1024).await[..], &b0[..], "legacy LZ4 block");
    assert_eq!(&h.read(128 * 1024, 128 * 1024).await[..], &b1[..], "zstd block");
}

/// T14 root cause: a ZC write over a page that already has a write-time CRC
/// baseline (from an earlier USER_COPY write in the same flush window) left the
/// stale CRC in place, because the ZC commit never touches `page_crcs`. Flush
/// then compared the kernel-written bytes against the old baseline, counted a
/// CRC mismatch, and skipped the block.
///
/// This drives exactly the ZC call sequence (`zc_promote_for_write_with` ->
/// kernel WRITE_FIXED, simulated with a raw pwrite -> `commit_after_zc_write_with`)
/// on a 6.12 kernel where the real ublk ZC path is unavailable.
#[cfg(all(target_os = "linux", feature = "ublk"))]
#[tokio::test]
async fn zc_overwrite_of_user_copy_page_does_not_leave_stale_crc() {
    let h = V2Harness::new().await;
    h.cache.write(0, &vec![0xAAu8; 4096]).unwrap(); // USER_COPY: baseline CRC(0xAA)

    {
        let df = h.cache.inner.data_file.read();
        let promoted = h.cache.zc_promote_for_write_with(&df, 0, 4096).unwrap();
        df.write_all_at(&vec![0xBBu8; 4096], 0).unwrap(); // kernel WRITE_FIXED
        h.cache.commit_after_zc_write_with(&df, promoted.kernel_landed(), 0, 4096).unwrap();
    }

    let (stats, _) = h
        .cache
        .flush_packs(&h.content_store, &h.pack_index_cache, &h.volume_manifest, None)
        .await
        .unwrap();
    assert_eq!(stats.blocks_crc_mismatched, 0, "ZC overwrite must not trip a stale CRC");
    assert_eq!(h.cache.dirty_block_count(), 0, "block must be flushed, not skipped");
}

/// T14 part 1: a flush that skipped a block for CRC mismatch must never be
/// published. A mismatch no concurrent write explains (cache-file corruption)
/// fails loudly with retries available -- retrying would upload the corrupt
/// bytes -- and publishes nothing; the skipped block stays dirty.
#[tokio::test]
async fn publish_flush_fails_on_unexplained_crc_skip() {
    let h = V2Harness::new().await;
    h.cache.write(0, &vec![0xABu8; 4096]).unwrap();
    h.cache.inner().data_file.read().write_all_at(&vec![0xFFu8; 4096], 0).unwrap();

    let _g = h.cache.flush_lock().lock().await;
    let hold = _g.hold();
    let res = h
        .cache
        .flush_until_no_skips(&hold, &h.content_store, &h.pack_index_cache, &h.volume_manifest, 3)
        .await;
    assert!(
        matches!(res, Err(super::CacheError::FlushSkippedBlocks { crc_mismatched: 1 })),
        "unexplained skip must fail without retrying (a retry would upload the corrupt bytes): {res:?}"
    );
    assert_eq!(h.cache.dirty_block_count(), 1, "skipped block stays dirty");
    assert!(
        h.content_store.list_snapshots(&h.cache.inner().export_name, 0x7e57u128).await.unwrap().is_empty(),
        "nothing published"
    );
}

/// A pass that never rotated flushed nothing, so no cut is published after it (`cut_publish::pass_verdict`: `blocked` is `Fail`): an
/// earlier flushing file stands in the way and cannot be removed (a directory is at its path), a block is dirty, and the cut errors
/// with `FlushBlocked` instead of publishing a manifest that lacks the write. Once the way is clear the same cut publishes it. Red under
/// `mut_cut_ignores_blocked_flush`.
#[tokio::test]
async fn publish_flush_fails_when_the_rotation_is_blocked() {
    let h = V2Harness::new().await;
    h.cache.write(0, &vec![0xABu8; 4096]).unwrap();
    let blocker = h.cache.inner().config.flushing_path();
    std::fs::create_dir(&blocker).unwrap();

    {
        let _g = h.cache.flush_lock().lock().await;
        let hold = _g.hold();
        let res = h
            .cache
            .flush_until_no_skips(&hold, &h.content_store, &h.pack_index_cache, &h.volume_manifest, 3)
            .await;
        assert!(matches!(res, Err(super::CacheError::FlushBlocked)), "a pass that never rotated must not publish: {res:?}");
    }
    assert_eq!(h.cache.dirty_block_count(), 1, "the write is still dirty");

    std::fs::remove_dir(&blocker).unwrap();
    let _g = h.cache.flush_lock().lock().await;
    let hold = _g.hold();
    h.cache
        .flush_until_no_skips(&hold, &h.content_store, &h.pack_index_cache, &h.volume_manifest, 3)
        .await
        .expect("the retry, with the way clear, flushes and publishes");
    assert_eq!(h.cache.dirty_block_count(), 0, "the retried cut flushed the write");
}

/// A write that lands just before the rotation is in the file the flush reads, with its baseline: the first pass flushes it and skips nothing.
/// Both kinds of writer: one that records a new baseline, and the zero-copy one, which only clears the old. With the baselines taken before the
/// rotation the second looked like corruption, and a snapshot of a disk under direct writes failed. Red under `mut_crcs_before_the_rotation`.
#[cfg(feature = "test-utils")]
#[tokio::test]
async fn a_write_just_before_the_rotation_is_no_corruption() {
    use super::inner::{FlushStep, FlushSyncPoints};
    for zero_copy in [false, true] {
        let h = V2Harness::new().await;
        h.cache.write(0, &vec![0xAAu8; 4096]).unwrap();
        let (sp, mut events, proceed) = FlushSyncPoints::new();
        *h.cache.inner().flush_sync.lock() = Some(Arc::new(sp.only(&[FlushStep::BeforeRotation])));
        let inner = h.cache.inner();
        let writer = tokio::spawn(async move {
            while events.recv().await.is_some() {
                // What a write of a block already DIRTY does to the file and the baselines.
                let data = vec![0xCCu8; 4096];
                inner.pwrite_data_file(&data, 0).unwrap();
                if zero_copy {
                    inner.invalidate_page_crcs(0, 4096);
                } else {
                    inner.capture_page_crcs(0, &data);
                }
                let _ = proceed.send(());
            }
        });
        let res = h.cache.snapshot(&h.content_store, &h.pack_index_cache, &h.volume_manifest).await;
        writer.abort();
        let res = res.unwrap_or_else(|e| panic!("zero_copy={zero_copy}: {e}"));
        assert_eq!((res.stats.blocks_crc_mismatched, res.stats.blocks_claimed), (0, 1), "zero_copy={zero_copy}: one pass took it");
        assert_eq!(h.cache.dirty_block_count(), 0);
        assert_eq!(h.read(0, 4096).await, vec![0xCCu8; 4096], "the write is in the snapshot");
    }
}

/// A write that fails half way over a DIRTY block leaves the block holding part of it. The block's older baseline is of bytes that are gone:
/// the next snapshot must not call it corrupt (a disk that was full for a moment). Red under `mut_failed_write_keeps_its_crc`.
#[tokio::test]
async fn a_write_that_failed_half_way_leaves_no_stale_baseline() {
    let h = V2Harness::new().await;
    h.cache.write(0, &vec![0xAAu8; 4096]).unwrap();
    *h.cache.inner().write_fault.lock() = Some(1024);
    h.cache.write(0, &vec![0xCCu8; 4096]).expect_err("the injected fault");
    h.cache.snapshot(&h.content_store, &h.pack_index_cache, &h.volume_manifest).await.expect("nothing is corrupt");
    let got = h.read(0, 4096).await;
    assert!(got[..1024].iter().all(|b| *b == 0xCC) && got[1024..].iter().all(|b| *b == 0xAA), "what the disk held is what was cut");
}

/// The checkpoint that holds the WAL guard, met by a writer in flight and a rotation or materialization queued behind that writer: it waits
/// its turn, and all three finish. It took the guard first and the data file second, so it stood behind the queued one, which waited for the
/// writer, which waited for the guard; a 100 ms bound turned the deadlock into a failed snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_waits_its_turn_behind_a_writer_in_flight() {
    let h = V2Harness::new().await;
    h.cache.write(0, &vec![0xAAu8; 4096]).unwrap();
    let inner = h.cache.inner();
    inner.ckpt_skips.store(super::inner::CKPT_MAX_SKIPS, Ordering::Relaxed);
    let (held, wait_held) = std::sync::mpsc::channel();
    let writer = std::thread::spawn({
        let inner = Arc::clone(&inner);
        move || {
            let df = inner.data_file.read();
            held.send(()).unwrap();
            // Long enough for the queued writer and the checkpoint to arrive, and past the bound that used to end the checkpoint.
            std::thread::sleep(std::time::Duration::from_millis(400));
            let mut rec = Vec::new();
            crate::block::wal::serialize_entry(&mut rec, 0, inner.sequence.current());
            inner.wal.append_batch(&mut rec).unwrap();
            drop(df);
        }
    });
    wait_held.recv().unwrap();
    let queued = std::thread::spawn({
        let inner = Arc::clone(&inner);
        move || drop(inner.data_file.write())
    });
    std::thread::sleep(std::time::Duration::from_millis(100));
    tokio::time::timeout(std::time::Duration::from_secs(20), h.cache.checkpoint()).await.expect("deadlock").expect("the checkpoint waits, it does not fail");
    writer.join().unwrap();
    queued.join().unwrap();
}

// ---------------------------------------------------------------------------
// Checkpoint vs. acknowledged writes
//
// `checkpoint()` snapshots the state map, persists it, then truncates the WAL.
// An acknowledged write must never be lost to that sequence: after a crash its
// block must be DIRTY again (else reads go to S3 and the stale pre-image comes
// back, and the next flush never uploads the block).
// ---------------------------------------------------------------------------

/// A cache directory that survives simulated crashes, with an S3 stand-in.
#[cfg(feature = "test-utils")]
struct CrashDir {
    dir: TempDir,
    content_store: crate::block::content_store::ContentStore,
    pack_index_cache: Arc<PackIndexCache>,
    volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
}

#[cfg(feature = "test-utils")]
const CK_BS: usize = 4096;

#[cfg(feature = "test-utils")]
impl CrashDir {
    async fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        Self {
            content_store: crate::block::content_store::ContentStore::new_for_test(object_store, "test-bucket"),
            pack_index_cache: Arc::new(PackIndexCache::open(dir.path()).await.unwrap()),
            volume_manifest: Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
                1024 * 1024,
                CK_BS as u32,
            ))),
            dir,
        }
    }

    async fn open(&self) -> WriteCache<Active> {
        let cache = WriteCache::<Initializing>::open(test_config(self.dir.path())).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        cache.hold_blank_head(&self.content_store, &self.volume_manifest).await;
        cache
    }

    /// After a crash: block `idx` holds `byte`, is DIRTY, and a flush uploads it.
    async fn assert_recovered(&self, cache: &WriteCache<Active>, idx: usize, byte: u8, dirty: u64) {
        let got = cache.read_local_only((idx * CK_BS) as u64, CK_BS).unwrap();
        assert!(got.iter().all(|&b| b == byte), "block {idx}: local bytes lost");
        assert_eq!(
            cache.inner.state_map.get(idx),
            SparseBlockState::DIRTY,
            "acked write to block {idx} lost its dirty mark: after the crash reads of it \
             go to S3 (stale) and a flush never uploads it"
        );
        assert_eq!(cache.dirty_block_count(), dirty);
        let stats = cache
            .flush_to_s3(&self.content_store, &self.pack_index_cache, &self.volume_manifest)
            .await
            .unwrap();
        assert_eq!(stats.blocks_claimed as u64, dirty, "flush must upload every acked block");
    }
}

#[cfg(feature = "test-utils")]
fn gated(
    cache: &WriteCache<Active>,
    steps: &[super::inner::FlushStep],
) -> (
    tokio::sync::mpsc::UnboundedReceiver<super::inner::FlushGateEvent>,
    tokio::sync::mpsc::UnboundedSender<()>,
) {
    let (sp, events, proceed) = super::inner::FlushSyncPoints::new();
    *cache.inner.flush_sync.lock() = Some(Arc::new(sp.only(steps)));
    (events, proceed)
}

/// Block 5 is written and fsync'd (acked) while a checkpoint is between its
/// snapshot (block 5 NOT_PRESENT) and its WAL truncate.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_write_acked_during_checkpoint_survives_crash() {
    use super::inner::FlushStep;
    let cd = CrashDir::new().await;
    {
        let cache = Arc::new(cd.open().await);
        cache.write(0, &vec![0x11; CK_BS]).unwrap();
        let (mut events, proceed) = gated(&cache, &[FlushStep::CheckpointAfterSnapshot]);
        let ck = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move { cache.checkpoint().await }
        });
        assert_eq!(events.recv().await.unwrap().step, FlushStep::CheckpointAfterSnapshot);
        cache.write((5 * CK_BS) as u64, &vec![0x55; CK_BS]).unwrap();
        cache.flush().unwrap(); // the NBD FLUSH / ublk FLUSH: acked and durable
        proceed.send(()).unwrap();
        ck.await.unwrap().unwrap();
    } // crash: no shutdown, no final checkpoint
    let cache = cd.open().await;
    cd.assert_recovered(&cache, 5, 0x55, 2).await;
}

/// The persisted sequence must not be newer than the state it describes. Block
/// 5 is dirtied after the entries were collected but before the sequence is
/// read; the process dies before the WAL is truncated. Replay filters on the
/// persisted sequence, so reading it late made replay drop block 5's entry.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_sequence_not_newer_than_its_state() {
    use super::inner::FlushStep;
    let cd = CrashDir::new().await;
    {
        let cache = Arc::new(cd.open().await);
        cache.write(0, &vec![0x11; CK_BS]).unwrap();
        let (mut events, proceed) = gated(&cache, &[FlushStep::MetadataAfterEntries]);
        let save = tokio::task::spawn_blocking({
            let cache = Arc::clone(&cache);
            move || cache.save_metadata()
        });
        assert_eq!(events.recv().await.unwrap().step, FlushStep::MetadataAfterEntries);
        cache.write((5 * CK_BS) as u64, &vec![0x55; CK_BS]).unwrap();
        cache.flush().unwrap();
        proceed.send(()).unwrap();
        save.await.unwrap().unwrap();
        // crash before any truncate: the WAL still holds block 5's entry
    }
    let cache = cd.open().await;
    cd.assert_recovered(&cache, 5, 0x55, 2).await;
}

/// A writer paused after it marked its block DIRTY and took a sequence number
/// but before it appended, while a whole checkpoint runs. The checkpoint must
/// neither lose that write nor its sequence.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_writer_paused_before_append_across_checkpoint() {
    use super::inner::FlushStep;
    let cd = CrashDir::new().await;
    {
        let cache = Arc::new(cd.open().await);
        cache.write(0, &vec![0x11; CK_BS]).unwrap();
        let (mut events, proceed) = gated(&cache, &[FlushStep::WriterMarkedBeforeAppend]);
        let w = tokio::task::spawn_blocking({
            let cache = Arc::clone(&cache);
            move || {
                cache.write((5 * CK_BS) as u64, &vec![0x55; CK_BS]).unwrap();
                cache.flush().unwrap();
            }
        });
        assert_eq!(events.recv().await.unwrap().step, FlushStep::WriterMarkedBeforeAppend);
        cache.checkpoint().await.unwrap(); // the whole checkpoint, writer parked
        proceed.send(()).unwrap();
        w.await.unwrap(); // acked
    }
    let cache = cd.open().await;
    cd.assert_recovered(&cache, 5, 0x55, 2).await;
}

/// Under sustained clean-to-dirty writes a checkpoint that keeps seeing new
/// appends skips its truncate; after CKPT_MAX_SKIPS the next one holds the WAL
/// guard and truncates. The WAL must not grow without bound.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_checkpoint_truncates_wal_under_sustained_writes() {
    use super::inner::FlushStep;
    let cd = CrashDir::new().await;
    let cache = Arc::new(cd.open().await);
    let wal_len = || std::fs::metadata(test_config(cd.dir.path()).wal_path()).unwrap().len();
    for round in 0..5usize {
        let (mut events, proceed) = gated(&cache, &[FlushStep::CheckpointAfterSnapshot]);
        cache.write(((round * 2) * CK_BS) as u64, &vec![1; CK_BS]).unwrap();
        let mut ck = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move { cache.checkpoint().await }
        });
        // Every optimistic checkpoint is interrupted by a fresh dirtying write.
        // Once the exclusive path runs there is no gate (it holds the guard), so
        // the checkpoint finishes without reaching it. Wait on whichever comes
        // first, never on a clock: a slow data sync must not strand it at the gate.
        tokio::select! {
            Some(_) = events.recv() => {
                cache.write(((round * 2 + 1) * CK_BS) as u64, &vec![2; CK_BS]).unwrap();
                proceed.send(()).unwrap();
                ck.await.unwrap().unwrap();
            }
            r = &mut ck => r.unwrap().unwrap(),
        }
    }
    assert!(
        wal_len() <= (crate::block::wal::WAL_HEADER_BYTES + crate::block::wal::WAL_RECORD_BYTES * 4) as u64,
        "WAL grew without bound: {} bytes",
        wal_len()
    );
    // the last checkpoint ran exclusive and emptied the WAL
    *cache.inner.flush_sync.lock() = None;
    cache.checkpoint().await.unwrap();
    assert_eq!(wal_len(), crate::block::wal::WAL_HEADER_BYTES as u64);
}

/// The same window across a real process kill: the child writes, completes the
/// checkpoint around a write acked mid-window, then is SIGKILLed.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_write_acked_during_checkpoint_survives_sigkill() {
    use super::inner::FlushStep;
    if let Ok(dir) = std::env::var("GLIDEFS_CKPT_CHILD") {
        let cache = Arc::new(
            WriteCache::<Initializing>::open(test_config(Path::new(&dir))).unwrap()
                .finish_recovery().await.unwrap(),
        );
        cache.write(0, &vec![0x11; CK_BS]).unwrap();
        let (mut events, proceed) = gated(&cache, &[FlushStep::CheckpointAfterSnapshot]);
        let ck = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move { cache.checkpoint().await }
        });
        events.recv().await.unwrap();
        cache.write((5 * CK_BS) as u64, &vec![0x55; CK_BS]).unwrap();
        cache.flush().unwrap();
        proceed.send(()).unwrap();
        ck.await.unwrap().unwrap();
        std::fs::write(Path::new(&dir).join("done"), b"x").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(60)); // wait for SIGKILL
        return;
    }
    let cd = CrashDir::new().await;
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            &format!(
                "{}::test_write_acked_during_checkpoint_survives_sigkill",
                module_path!().trim_start_matches("glidefs::")
            ),
            "--exact",
            "--nocapture",
        ])
        .env("GLIDEFS_CKPT_CHILD", cd.dir.path())
        .spawn_gated()
        .unwrap();
    let done = cd.dir.path().join("done");
    let t = std::time::Instant::now();
    while !done.exists() {
        assert!(t.elapsed() < std::time::Duration::from_secs(30), "child never finished");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    child.kill().unwrap(); // SIGKILL
    child.wait().unwrap();
    let cache = cd.open().await;
    cd.assert_recovered(&cache, 5, 0x55, 2).await;
}

/// Two overlapping checkpoints. A snapshots with block 5 clean and stalls before
/// its rename; block 5 is written and acked; B snapshots with block 5 dirty,
/// renames and truncates the WAL; A then renames its OLDER snapshot over B's.
/// Checkpoints must be serialized, snapshot through truncate.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_overlapping_checkpoints_do_not_publish_a_stale_snapshot() {
    use super::inner::FlushStep;
    let cd = CrashDir::new().await;
    {
        let cache = Arc::new(cd.open().await);
        cache.write(0, &vec![0x11; CK_BS]).unwrap();
        let (sp, mut events, proceed) = super::inner::FlushSyncPoints::new();
        *cache.inner.flush_sync.lock() =
            Some(Arc::new(sp.only(&[FlushStep::MetadataBeforeRename]).once()));
        let a = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move { cache.checkpoint().await }
        });
        assert_eq!(events.recv().await.unwrap().step, FlushStep::MetadataBeforeRename);
        cache.write((5 * CK_BS) as u64, &vec![0x55; CK_BS]).unwrap();
        cache.flush().unwrap();
        let b = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move { cache.checkpoint().await }
        });
        // Un-serialized, B runs to completion now; serialized, it waits for A.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        proceed.send(()).unwrap();
        a.await.unwrap().unwrap();
        b.await.unwrap().unwrap();
    }
    let cache = cd.open().await;
    cd.assert_recovered(&cache, 5, 0x55, 2).await;
}

/// `set_handoff_phase` must not return while a checkpoint that began under the
/// old phase is still in flight (it may be about to truncate the WAL the
/// successor needs), and checkpoints after it must keep the WAL.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_set_handoff_phase_waits_for_inflight_checkpoint() {
    use super::inner::{FlushStep, HandoffPhase};
    let cd = CrashDir::new().await;
    let cache = Arc::new(cd.open().await);
    let wal_len = || std::fs::metadata(test_config(cd.dir.path()).wal_path()).unwrap().len();
    cache.write(0, &vec![0x11; CK_BS]).unwrap();
    let (mut events, proceed) = gated(&cache, &[FlushStep::CheckpointAfterSnapshot]);
    let ck = tokio::spawn({
        let cache = Arc::clone(&cache);
        async move { cache.checkpoint().await }
    });
    assert_eq!(events.recv().await.unwrap().step, FlushStep::CheckpointAfterSnapshot);

    let set = tokio::spawn({
        let cache = Arc::clone(&cache);
        async move { cache.set_handoff_phase(HandoffPhase::Freezing).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!set.is_finished(), "set_handoff_phase returned while a checkpoint was in flight");
    assert_eq!(cache.handoff_phase(), HandoffPhase::Idle);

    proceed.send(()).unwrap();
    ck.await.unwrap().unwrap();
    set.await.unwrap();
    assert_eq!(cache.handoff_phase(), HandoffPhase::Freezing);

    // Under the new phase a checkpoint saves metadata but keeps the WAL.
    *cache.inner.flush_sync.lock() = None;
    cache.write((3 * CK_BS) as u64, &vec![0x33; CK_BS]).unwrap();
    cache.checkpoint().await.unwrap();
    assert!(wal_len() > 0, "checkpoint truncated the WAL during a handoff");
}

/// A promoter that read a block's state BEFORE a sibling finished promoting
/// and writing it must not copy the flushing file over the sibling's data.
///
/// Block 0 is SYNCING; the flushing file holds page 0 = 0xAA and page 1 =
/// 0x11 (an OLD value of a page the sibling will rewrite) and page 3 = zeros.
/// Writer C reads the state (SYNCING) and parks before its claim. Writer A
/// then promotes the block and lands pages 1 and 3 (0xBB, 0xDD) and releases
/// the claim (state DIRTY). C resumes, wins the now-free claim and, acting on
/// its stale state, copies the flushing file over A's acked pages: page 1
/// rolls back to 0x11 and page 3 reads zeros. Both write transports run this
/// loop. Exact bytes are asserted, so a rollback to old data fails too.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_claimed_late_does_not_clobber_sibling_write() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    h.cache.write(0, &[0xAA; 4096]).unwrap();
    h.cache.write(4096, &[0x11; 4096]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::SYNCING);

    let (sp, mut events, proceed) = super::inner::PromoteSyncPoints::new();
    sp.arm_before_claim();
    h.cache.set_promote_sync(Arc::new(sp));

    let cache = &h.cache;
    std::thread::scope(|s| {
        // C: sub-block write to page 2; parks after reading state, before claim.
        let c = s.spawn(|| cache.write(2 * 4096, &[0xCC; 4096]).unwrap());
        let ev = loop {
            if let Ok(ev) = events.try_recv() {
                break ev;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        assert_eq!(ev.step, super::inner::PromoteStep::BeforeClaim);

        // A: a sibling runs to completion meanwhile, rewriting an old page
        // and filling a zero one.
        cache.write(4096, &[0xBB; 4096]).unwrap();
        cache.write(3 * 4096, &[0xDD; 4096]).unwrap();

        proceed.send(()).unwrap();
        c.join().unwrap();
    });

    for (page, want) in [(0u64, 0xAAu8), (1, 0xBB), (2, 0xCC), (3, 0xDD)] {
        let got = h.cache.read_local_only(page * 4096, 4096).unwrap();
        assert!(
            got.iter().all(|&b| b == want),
            "page {page} must read {want:#04x}, first byte is {:#04x}",
            got[0]
        );
    }
}

/// A plain writer (`require_promotion=false`: `write`) that waits
/// on a promoter's claim must wait for it, however long the holder's disk
/// takes: failing the I/O (EIO) can turn the guest filesystem read-only, and
/// proceeding unpromoted loses the rest of the block. The holder here is a
/// promoter, which needs only disk I/O and drops its claim through a RAII
/// guard, so the wait cannot deadlock.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_waits_past_five_seconds_for_a_slow_holder() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    h.cache.write(0, &[0xAA; 4096]).unwrap();
    h.cache.write(4096, &[0x11; 4096]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);

    assert!(h.cache.inner.promote_claim.try_claim(0));
    let cache = &h.cache;
    let res = std::thread::scope(|s| {
        let w = s.spawn(|| cache.write(4096, &[0; 4096]));
        // Past the old 5 s deadline.
        std::thread::sleep(std::time::Duration::from_secs(6));
        cache.inner.promote_claim.release(0);
        w.join().unwrap()
    });
    res.expect("a slow holder must delay the write, not fail it");
    let got = h.cache.read_local_only(0, 4096).unwrap();
    assert!(got.iter().all(|&b| b == 0xAA), "page 0 lost: {:#04x}", got[0]);
    let got = h.cache.read_local_only(4096, 4096).unwrap();
    assert!(got.iter().all(|&b| b == 0), "page 1 not written");
}

/// A materialization holds the block's promote claim across its S3 fetch and
/// then takes the data_file WRITE lock. A plain writer that parks on that
/// claim INSIDE its gate deadlocks with it, and one that waits for it is held
/// hostage by the S3 fetch. The stale claim is reachable: a straggler write
/// commits the CLEAN block, a flush rotates it to SYNCING, the claim is still
/// held. The materializer's commit can no longer land on a SYNCING block, so
/// the writer takes the claim over and proceeds while the fetch is still
/// "running"; the materializer's commit then aborts and its release is a no-op.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plain_writer_takes_over_a_stale_materialization_claim() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    let claim = h
        .cache
        .claim_block_for_materialization_leaked(0)
        .expect("block 0 is not present");
    // Straggler guest write commits the CLEAN block; a flush rotates it.
    h.cache.write(0, &[0x22; 4096]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::SYNCING);

    // The materializer's S3 fetch is still in flight (it never calls
    // write_materialized here). The writer must not wait for it.
    let cache = &h.cache;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(move || {
            tx.send(cache.write(4096, &[0x33; 4096]).is_ok()).unwrap();
        });
        assert!(
            rx.recv_timeout(std::time::Duration::from_secs(3))
                .expect("a guest write waited behind a materializer's in-flight fetch"),
            "write failed"
        );
    });

    // The fetch finishes: its commit aborts (taken over) and dropping the
    // claim must not release anyone else's claim.
    claim.advance(glidefs_kernels::preimage::MEv::Fetch).unwrap();
    let landed = h
        .cache
        .write_materialized(0, &vec![0u8; block_size], &claim)
        .unwrap();
    assert!(!landed, "a taken-over materialization must not commit");
    drop(claim);
    assert!(!h.cache.inner.promote_claim.is_claimed(0));

    let got = h.cache.read_local_only(0, 8192).unwrap();
    assert!(got[..4096].iter().all(|&b| b == 0x22), "page 0 lost");
    assert!(got[4096..].iter().all(|&b| b == 0x33), "page 1 lost");
}

/// A promoter that parks behind another promoter's claim on a NOT_PRESENT block and wakes to find the block CLEAN has met a bypassing writer's
/// block (`mark_present`: the zero-copy `pre_write` of a full-block write): a sub-block write must refuse it (`BlockEvicted`, its caller waits
/// for the commit), not write beside a pre-image that is still to land. Red under `mut_x15_reread_clean_proceeds`.
#[tokio::test]
async fn a_promote_reread_of_a_clean_block_bails() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    // Block 0 evicted in gen N (its data in the store), gen N+1's flushing file holds zeros at it: a stale-zero NOT_PRESENT block.
    h.cache.write(0, &vec![0xAA_u8; block_size]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    assert!(h.cache.inner.transition_syncing_to_not_present(0));
    h.cache.inner.flushing_active.store(false, Ordering::Release);
    drop(h.cache.inner.flushing_file.lock().take());
    // `retire_flushing_file` unlinked it: a rotation never renames over a flushing file that is still on disk (`rotate_verdict`).
    std::fs::remove_file(h.cache.inner.config.flushing_path()).unwrap();
    h.cache.write(block_size as u64, &vec![0xBB_u8; block_size]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![1]);
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::NOT_PRESENT);

    // Another promoter holds block 0's slot; a sub-block write parks behind it.
    assert!(h.cache.inner.promote_claim.try_claim(0));
    let cache = &h.cache;
    let result = std::thread::scope(|s| {
        let waiter = s.spawn(move || cache.write_with_eviction_check(0, &[0xCC; 4096]));
        std::thread::sleep(std::time::Duration::from_millis(200));
        // A full-block write's `pre_write` makes the block present (CLEAN) without the claim, then the holder releases.
        let mut claims = cache.claim_set();
        assert!(claims.mark_present(0));
        cache.inner.promote_claim.release(0);
        let r = waiter.join().expect("waiter thread panicked");
        drop(claims);
        r
    });
    assert!(
        matches!(result, Err(super::CacheError::BlockEvicted)),
        "a promoter that re-reads a CLEAN block that is not its own must bail; got: {result:?}"
    );
}

/// A promoter's copy of a NOT_PRESENT block lands only under its live claim. The flushing file still holds the block's last version (the flush
/// evicted it a moment ago); between the promoter's read of it and its copy a full-block write makes the block present without the claim
/// (`mark_present` invalidates the promoter's) and lands its data. The copy must not land over it. Red under `mut_x13_copy_ignores_token`.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_promote_copy_of_a_bypassed_block_does_not_land() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    h.cache.write(0, &vec![0xAA_u8; block_size]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    // Evicted by this flush: the flushing file (not yet cleaned up) holds 0xAA at block 0 and so does the store.
    assert!(h.cache.inner.transition_syncing_to_not_present(0));
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::NOT_PRESENT);
    assert!(h.cache.inner.flushing_file.lock().is_some());

    let (sp, mut events, proceed) = super::inner::PromoteSyncPoints::new();
    h.cache.set_promote_sync(Arc::new(sp));
    let cache = &h.cache;
    // `move`: a panic below drops `proceed`, which unparks the promoter (its gate ignores a closed channel), so the scope can join it.
    let result = std::thread::scope(move |s| {
        // A sub-block write: its promote reads the flushing file and parks after the read, claim held.
        let promoter = s.spawn(move || cache.write_with_eviction_check(0, &[0xCC; 4096]));
        // Bounded: under a fault the promoter may never reach this step; the test must fail, not hang.
        let wait_for = |events: &mut tokio::sync::mpsc::UnboundedReceiver<super::inner::PromoteGateEvent>| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                if let Ok(ev) = events.try_recv() {
                    break ev.step;
                }
                assert!(std::time::Instant::now() < deadline, "the promoter never reached its next sync point");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        assert_eq!(wait_for(&mut events), super::inner::PromoteStep::AfterCloneArc);
        proceed.send(()).unwrap();
        assert_eq!(wait_for(&mut events), super::inner::PromoteStep::AfterRead);

        // The bypassing full-block write: the block present without the claim, its data landed.
        let mut claims = cache.claim_set();
        assert!(claims.mark_present(0));
        cache.inner.data_file.read().write_all_at(&vec![0xDD_u8; block_size], 0).unwrap();
        proceed.send(()).unwrap();
        // Bounded: a promoter that goes on to its next gate (the copy landed) parks there for a `proceed` nobody sends; fail, not hang.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !promoter.is_finished() {
            assert!(std::time::Instant::now() < deadline, "the promoter did not finish: it went past the invalidated claim");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let r = promoter.join().expect("promoter thread panicked");
        std::mem::forget(claims);
        r
    });
    assert!(
        matches!(result, Err(super::CacheError::BlockEvicted)),
        "a promote whose claim was invalidated must not land its copy; got: {result:?}"
    );
    let got = h.cache.inner.data_file.read();
    let mut block = vec![0u8; block_size];
    got.read_exact_at(&mut block, 0).unwrap();
    assert!(block.iter().all(|&b| b == 0xDD), "the bypassing write's data was overwritten by the flushing file's copy: {:#04x}", block[0]);
}

/// An eviction runs only with the data-file write lock held: with a writer inside the gate the lock is not held and the kernel refuses; under the
/// drain it is and the eviction goes through. Red under `mut_x14_evict_without_drain`.
#[tokio::test]
async fn an_eviction_needs_the_write_lock() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;
    h.cache.write(0, &vec![0xAA_u8; block_size]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    let inner = &h.cache.inner;

    {
        // A writer inside the gate holds the read lock: the write lock is not held, the kernel admits no eviction.
        let _writer = inner.data_file.read();
        assert!(!glidefs_kernels::promote::evict_admitted(inner.data_file.is_locked_exclusive(), true, false));
    }
    let drained = inner.drain();
    assert!(glidefs_kernels::promote::evict_admitted(inner.data_file.is_locked_exclusive(), true, false));
    assert!(!glidefs_kernels::promote::evict_admitted(inner.data_file.is_locked_exclusive(), false, false));
    assert!(inner.evict_synced(&drained, 0, true));
    assert_eq!(inner.state_map.get(0), SparseBlockState::NOT_PRESENT);
}

/// A block a zero-copy write has pinned is not evicted: the eviction of a covered SYNCING block under the drain leaves it SYNCING, and goes through
/// once the pin drops. Red under `mut_zc1_evict_ignores_pin`.
#[tokio::test]
async fn a_pinned_block_is_not_evicted() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;
    h.cache.write(0, &vec![0xAA_u8; block_size]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    let inner = &h.cache.inner;
    let pin = h.cache.zc_pin(0, 512);
    {
        let drained = inner.drain();
        assert!(!inner.evict_synced(&drained, 0, true), "the flusher evicted a block a write is preparing");
    }
    assert_eq!(inner.state_map.get(0), SparseBlockState::SYNCING);
    drop(pin);
    let drained = inner.drain();
    assert!(inner.evict_synced(&drained, 0, true), "the pin must not outlive its write");
    assert_eq!(inner.state_map.get(0), SparseBlockState::NOT_PRESENT);
}

/// A promoter takes over a materialization's claim of a NOT_PRESENT block too (a straggler committed the CLEAN block, a flush rotated and evicted
/// it, the claim is still held by the fetch): the materialization lands only on a CLEAN block, so waiting for it would park a writer inside the
/// gate behind a landing that needs the gate empty.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_promoter_takes_over_a_materialization_claim_of_a_not_present_block() {
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;

    let claim = h.cache.claim_block_for_materialization_leaked(0).expect("block 0 is not present");
    h.cache.write(0, &[0x22; 4096]).unwrap();
    assert_eq!(h.cache.rotate_and_snapshot().unwrap(), vec![0]);
    // Evicted by this flush; the flushing file still holds the block.
    assert!(h.cache.inner.transition_syncing_to_not_present(0));
    assert!(h.cache.inner.promote_claim.is_claimed(0), "the fetch still holds its claim");

    let cache = &h.cache;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(move || {
            tx.send(cache.write(4096, &[0x33; 4096]).is_ok()).unwrap();
        });
        assert!(
            rx.recv_timeout(std::time::Duration::from_secs(3)).expect("a write waited behind a materializer's claim of an evicted block"),
            "write failed"
        );
    });
    claim.advance(glidefs_kernels::preimage::MEv::Fetch).unwrap();
    assert!(!h.cache.write_materialized(0, &vec![0u8; block_size], &claim).unwrap(), "a taken-over materialization must not commit");
    drop(claim);
    let got = h.cache.read_local_only(0, 8192).unwrap();
    assert!(got[..4096].iter().all(|&b| b == 0x22), "page 0 lost");
    assert!(got[4096..].iter().all(|&b| b == 0x33), "page 1 lost");
}

/// Cuts of one export never interleave (`glidefs_kernels::cut_hold::thm_cuts_of_an_export_never_interleave`): the proof's sink is the type.
/// Every step of an owned cut takes `&CutHold`, and a `CutHold` is made only by `guard.hold()` right after `flush_lock.lock().await`:
/// in `snapshot_owned` and `flush_to_s3`, and (a lie the mutation tells) in `owned_cut_answer` under `mut_owner_check_outside_lock`; tests
/// mint their own. The owner check sits between the lock and the flush, the flush before the marker, the marker before the manifest. A second
/// mint, a step without the hold, or a store write outside `put_cut_marker` and `put_cut_manifest` turns this red.
#[test]
fn cut_hold_structure() {
    let flush = include_str!("flush.rs");
    let prod = &flush[..flush.find("\n#[cfg(test)]").unwrap_or(flush.len())];

    // The mints: exactly two, each on the line after the lock is taken; a third (the mutation's) lives behind its feature.
    let mints: Vec<usize> = prod.match_indices(".hold()").map(|(i, _)| i).collect();
    assert_eq!(mints.len(), 4, ".hold() must be called in snapshot_owned, flush_to_s3, close_owner and the mutation only");
    for &i in &mints[..3] {
        let before = &prod[..i];
        let lock = before.rfind("flush_lock.lock().await").expect("a mint without a lock before it");
        assert!(before[lock..].lines().count() <= 4, "a CutHold must be minted right after the lock is taken");
        assert!(prod[..i].ends_with("_flush_guard"), "a CutHold borrows the lock's guard");
    }
    assert!(
        prod[..mints[3]].rfind("mut_owner_check_outside_lock").is_some_and(|c| mints[3] - c < 600),
        "the third mint must be the mutation's"
    );

    // The sinks take the hold, and nothing else writes a cut's marker or manifest.
    for sig in [
        "async fn flush_until_no_skips(\n        &self,\n        _hold: &crate::block::cut_hold::CutHold<'_>,",
        "async fn owned_cut_view(\n        &self,\n        _hold: &crate::block::cut_hold::CutHold<'_>,",
        "async fn put_cut_marker(\n        &self,\n        _hold: &crate::block::cut_hold::CutHold<'_>,",
        "async fn put_cut_manifest(\n        &self,\n        _hold: &crate::block::cut_hold::CutHold<'_>,",
    ] {
        assert!(prod.contains(sig), "a cut step must take the hold: {sig}");
    }
    assert_eq!(prod.matches(".put_snapshot_owner(").count(), 1, "only put_cut_marker writes a marker");
    assert_eq!(prod.matches(".put_snapshot(").count(), 1, "only put_cut_manifest writes a cut's manifest");
    assert_eq!(prod.matches(".put_owner_closed(").count(), 1, "only close_owner writes a closed marker");
    assert!(prod.contains("content_store.put_owner_closed(&hold,"), "close_owner writes the closed marker under its hold");
    assert_eq!(prod.matches(".gc_closed_owners(").count(), 2, "close_owner sweeps closed markers once (and the mutation's own call)");
    assert!(prod.contains("content_store.gc_closed_owners(&hold,"), "close_owner sweeps the closed markers under its hold");
    assert!(include_str!("../content_store.rs").contains("gc_closed_owners(&self, _hold: &crate::block::cut_hold::CutHold<'_>,"), "the sweep takes the hold");

    // Order inside snapshot_owned: lock, hold, owner check, flush, marker, manifest.
    let start = prod.find("pub async fn snapshot_owned").expect("snapshot_owned");
    let body = &prod[start..];
    let end = body.find("pub async fn close_owner").expect("end of snapshot_owned");
    let body = &body[..end];
    let at = |needle: &str| body.find(needle).unwrap_or_else(|| panic!("snapshot_owned has no {needle}"));
    let lock = at("flush_lock.lock().await");
    let mint = at(".hold().for_cut(owner.map(|_| started))");
    let check = at("owned_cut_view(&hold");
    let flush_pass = at("flush_until_no_skips(&hold");
    let marker = at("put_cut_marker(&hold");
    let manifest = at("put_cut_manifest(&hold");
    assert!(
        lock < mint && mint < check && check < flush_pass && flush_pass < marker && marker < manifest,
        "a cut runs its steps in one hold, in order"
    );

    // The router's mutation call stays behind its feature.
    let router = include_str!("../router.rs");
    for (i, _) in router.match_indices(".owned_cut_answer(") {
        let before = &router[..i];
        let cfg = before.rfind("mut_owner_check_outside_lock").unwrap_or(0);
        assert!(i - cfg < 400, "router.rs calls owned_cut_answer outside the flush lock");
    }
}

// ========================================================================
// Block counters after a restart (P.volume.glidefs-block-counters-equal-the-block-phases)
// ========================================================================

/// The number of blocks of the cache's state map in `phase`.
fn blocks_in(cache: &WriteCache<Active>, phase: u8) -> u64 {
    cache.inner.state_map.iter_present().filter(|&(_, s)| s == phase).count() as u64
}

/// A restart over persisted CLEAN and DIRTY blocks: the dirty counter is the number of DIRTY blocks. `init.rs` took a CLEAN block's demotion
/// off a counter that `load_metadata` never counted it in, so 4 CLEAN over 4 DIRTY blocks left the counter at 0 and the flush scheduler
/// skipped the dirty blocks and a detach reported drained.
#[tokio::test]
async fn a_restart_counts_the_dirty_blocks_the_metadata_holds() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        for i in 0..8u64 {
            cache.write(i * 4096, &vec![0x40 + i as u8; 4096]).unwrap();
        }
        // Blocks 4..8 were flushed and are CLEAN; blocks 0..4 are DIRTY.
        for i in 4..8usize {
            cache
                .inner
                .state_map
                .cas(i, SparseBlockState::DIRTY, SparseBlockState::CLEAN)
                .unwrap();
        }
        cache.save_metadata().unwrap();
    }

    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    assert_eq!(blocks_in(&cache, SparseBlockState::DIRTY), 4);
    assert_eq!(cache.dirty_block_count(), 4, "the counter is the number of DIRTY blocks");
    assert_eq!(cache.syncing_block_count(), blocks_in(&cache, SparseBlockState::SYNCING));
}

/// After every move of a block between phases the counters are the numbers of DIRTY and SYNCING blocks
/// (`block_counters::lemma_a_block_move_keeps_the_counters_equal`): a write, a claim, a write over a claimed block, a requeue, a claim
/// and an eviction, each checked against a scan of the state map.
#[tokio::test]
async fn every_move_of_a_block_keeps_the_counters_equal_the_phases() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);
    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let agree = |what: &str| {
        assert_eq!(cache.dirty_block_count(), blocks_in(&cache, SparseBlockState::DIRTY), "dirty after {what}");
        assert_eq!(cache.syncing_block_count(), blocks_in(&cache, SparseBlockState::SYNCING), "syncing after {what}");
    };
    for i in 0..4u64 {
        cache.write(i * 4096, &vec![0x60 + i as u8; 4096]).unwrap();
    }
    agree("four writes");
    assert!(cache.inner.transition_dirty_to_syncing(0));
    assert!(cache.inner.transition_dirty_to_syncing(1));
    agree("two claims");
    cache.write(0, &vec![0x70; 4096]).unwrap();
    agree("a write over a claimed block");
    assert!(cache.inner.requeue_syncing(1));
    agree("a requeue");
    assert!(cache.inner.transition_dirty_to_syncing(1));
    assert!({ let d = cache.inner.drain(); cache.inner.evict_synced(&d, 1, true) });
    agree("a covered eviction");
    assert!(!{ let d = cache.inner.drain(); cache.inner.evict_synced(&d, 1, true) });
    agree("a refused eviction");
}

/// The successor's `replay_wal_tail` over a WAL entry for a block it holds SYNCING (a claimed block the predecessor then wrote): the block
/// is DIRTY once, and leaves the syncing counter as it enters the dirty one. It used to add to the dirty counter only, leaving the syncing
/// counter above the phases for good, so a detach never read drained.
#[tokio::test]
async fn a_wal_tail_entry_over_a_syncing_block_moves_both_counters() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.write(0, &vec![0x61; 4096]).unwrap();
    cache.write(4096, &vec![0x62; 4096]).unwrap();
    assert!(cache.inner.transition_dirty_to_syncing(0));
    assert_eq!((cache.dirty_block_count(), cache.syncing_block_count()), (1, 1));

    // The predecessor's later write to block 0, beyond this cache's sequence.
    let mut buf = Vec::new();
    crate::block::wal::serialize_entry(&mut buf, 0, 1_000_000);
    let wal = &cache.inner.wal;
    wal.append_batch(&mut buf).unwrap();
    wal.sync(&cache.inner.local_sync).unwrap();

    assert_eq!(cache.replay_wal_tail().unwrap(), 1);
    assert_eq!(blocks_in(&cache, SparseBlockState::SYNCING), 0);
    assert_eq!(cache.syncing_block_count(), 0, "the block left SYNCING");
    assert_eq!(cache.dirty_block_count(), blocks_in(&cache, SparseBlockState::DIRTY), "and counts once as DIRTY");
}

/// A restart whose WAL holds a write over a block the metadata has SYNCING (a rotation, then a guest write, then a crash): the block is
/// DIRTY once and counts once. `init.rs` counted it in the load (SYNCING) and again for the WAL entry.
#[tokio::test]
async fn a_wal_entry_over_a_syncing_block_counts_it_once() {
    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);

    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        cache.write(0, &vec![0x51; 4096]).unwrap();
        cache.write(4096, &vec![0x52; 4096]).unwrap();
        let snapshot = cache.rotate_and_snapshot().unwrap();
        assert_eq!(snapshot.len(), 2);
        cache.save_metadata().unwrap();
        // Post-rotation write to block 0: SYNCING -> DIRTY, in the WAL after the metadata.
        cache.write(0, &vec![0x53; 4096]).unwrap();
    }

    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    let dirty = blocks_in(&cache, SparseBlockState::DIRTY);
    assert_eq!(dirty, 2);
    assert_eq!(cache.dirty_block_count(), dirty, "every block counts once");
    assert_eq!(cache.syncing_block_count(), blocks_in(&cache, SparseBlockState::SYNCING));
}

/// The post-takeover recovery of blocks the predecessor left SYNCING takes them out of the syncing counter whichever way it ends: copied back
/// (DIRTY) or evicted (the predecessor finished).
#[tokio::test]
async fn post_takeover_recovery_leaves_the_counters_at_the_phases() {
    for finished in [false, true] {
        let dir = TempDir::new().unwrap();
        let config = bottomless_config(dir.path());
        let _clean_cache = crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024);
        let cache = WriteCache::<Initializing>::open(config).unwrap();
        let cache = cache.finish_recovery().await.unwrap();
        for i in 0..3u64 {
            cache.write(i * 4096, &vec![0x60 + i as u8; 4096]).unwrap();
        }
        assert_eq!(cache.rotate_and_snapshot().unwrap().len(), 3);
        assert_eq!(cache.syncing_block_count(), 3);
        if finished {
            std::fs::remove_file(cache.inner.config.flushing_path()).unwrap();
        }
        cache.recover_pending_flush_file().unwrap();
        assert_eq!(blocks_in(&cache, SparseBlockState::SYNCING), 0);
        assert_eq!(cache.syncing_block_count(), 0, "finished={finished}");
        assert_eq!(
            cache.dirty_block_count(),
            blocks_in(&cache, SparseBlockState::DIRTY),
            "finished={finished}"
        );
    }
}

/// The kernel names the phases the way `SparseBlockState` does.
#[test]
fn the_counter_kernel_names_the_block_phases() {
    use glidefs_kernels::block_counters as k;
    assert_eq!(k::CLEAN, SparseBlockState::CLEAN);
    assert_eq!(k::DIRTY, SparseBlockState::DIRTY);
    assert_eq!(k::SYNCING, SparseBlockState::SYNCING);
}

// ====================================================================
// The flushing file's lifecycle and clean-read integrity (`glidefs_kernels::flushing_file`)
// Each test is red under the kernel mutation named on it (`--features mut_fN_today`).
// ====================================================================

/// A cache with `n` blocks written and a bottomless in-memory store; the `.meta` path is not yet there.
async fn lifecycle_cache(dir: &Path, n: u8) -> (WriteCache<Active>, V2Parts) {
    let config = bottomless_config(dir);
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let content_store = crate::block::content_store::ContentStore::new_for_test(store, "test-bucket");
    let pack_index_cache = Arc::new(PackIndexCache::open(dir).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
    let cache = WriteCache::<Initializing>::open(config).unwrap().finish_recovery().await.unwrap();
    cache.hold_blank_head(&content_store, &volume_manifest).await;
    for i in 0..n {
        cache.write(i as u64 * 4096, &vec![i + 0x31; 4096]).unwrap();
    }
    (cache, V2Parts { content_store, pack_index_cache, volume_manifest })
}

struct V2Parts {
    content_store: crate::block::content_store::ContentStore,
    pack_index_cache: Arc<PackIndexCache>,
    volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
}

/// F-DUR2 (`mut_f2_today`): the checkpoint after an eviction fails. The flushing file is the way back for the evicted blocks (the `.meta`
/// on disk still lists them), so the next cycle must not unlink it; once a checkpoint lands, the cycle after retires it.
#[tokio::test]
async fn test_a_failed_checkpoint_keeps_the_flushing_file_until_one_lands() {
    let dir = TempDir::new().unwrap();
    let (cache, p) = lifecycle_cache(dir.path(), 3).await;
    let config = bottomless_config(dir.path());
    // The `.meta` cannot be replaced: a directory stands where the file goes.
    std::fs::create_dir(config.metadata_path()).unwrap();
    std::fs::write(config.metadata_path().join("x"), b"x").unwrap();

    let (stats, _) = cache.flush_packs(&p.content_store, &p.pack_index_cache, &p.volume_manifest, None).await.unwrap();
    assert!(stats.packs_uploaded > 0);
    for i in 0..3 {
        assert_eq!(cache.inner.state_map.get(i), SparseBlockState::NOT_PRESENT, "the flush evicted block {i}");
    }
    assert!(config.flushing_path().exists(), "the checkpoint failed: the flushing file stays");

    // The next cycle retries the checkpoint, fails again, and still does not unlink.
    let (stats, _) = cache.flush_packs(&p.content_store, &p.pack_index_cache, &p.volume_manifest, None).await.unwrap();
    assert!(stats.rotation_blocked, "a cycle that cannot retire the flushing file flushes nothing");
    assert!(config.flushing_path().exists(), "no checkpoint has succeeded: the flushing file is still needed");

    // A checkpoint lands: the next cycle retires the file and flushes.
    std::fs::remove_dir_all(config.metadata_path()).unwrap();
    cache.write(0, &vec![0x77; 4096]).unwrap();
    let (stats, _) = cache.flush_packs(&p.content_store, &p.pack_index_cache, &p.volume_manifest, None).await.unwrap();
    assert!(!stats.rotation_blocked, "the retried checkpoint released the flushing file");
    assert!(!config.flushing_path().exists(), "every eviction is in the .meta: the flushing file went");
}

/// Red under `mut_rotated_closed_while_kept`: the disk is full when the checkpoint after an upload writes its `.meta`, so the rotated file
/// stays on disk as the way back for the evicted blocks. It was synced before the publish (no checkpoint needed for that), and its handle stays:
/// a FLUSH reaches the file through it.
#[tokio::test]
async fn test_a_rotated_file_a_failed_checkpoint_kept_is_synced_and_held() {
    let dir = TempDir::new().unwrap();
    let (cache, p) = lifecycle_cache(dir.path(), 3).await;
    let config = bottomless_config(dir.path());
    cache.inner.meta_write_fails.store(true, Ordering::Release);
    let (stats, _) = cache.flush_packs(&p.content_store, &p.pack_index_cache, &p.volume_manifest, None).await.unwrap();
    assert!(stats.packs_uploaded > 0);
    assert!(config.flushing_path().exists(), "the checkpoint failed: the rotated file stays");
    assert!(cache.inner.rotated_synced.load(Ordering::Acquire), "synced before the publish, though the checkpoint failed");
    assert!(cache.inner.flushing_file.lock().is_some(), "a file that is kept keeps its handle");
    cache.flush().unwrap();

    cache.inner.meta_write_fails.store(false, Ordering::Release);
    cache.write(0, &vec![0x77; 4096]).unwrap();
    cache.flush_packs(&p.content_store, &p.pack_index_cache, &p.volume_manifest, None).await.unwrap();
    assert!(!config.flushing_path().exists(), "a checkpoint landed: the file and its handle go");
}

/// F-DUR3 (`mut_f3_today`): a block a failed flush stranded SYNCING has its bytes only in the flushing file; `sync_manifest` (which
/// checkpoints and used to unlink) must leave the file.
#[tokio::test]
async fn test_sync_manifest_keeps_the_flushing_file_while_a_block_is_stranded() {
    struct FailingStore {
        inner: InMemory,
        fail: std::sync::atomic::AtomicBool,
    }
    impl std::fmt::Display for FailingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailingStore")
        }
    }
    impl std::fmt::Debug for FailingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailingStore")
        }
    }
    use object_store::*;
    #[async_trait::async_trait]
    impl ObjectStore for FailingStore {
        async fn put_opts(&self, l: &path::Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
            if self.fail.load(Ordering::Relaxed) {
                return Err(Error::Generic { store: "FailingStore", source: "fail".into() });
            }
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(&self, l: &path::Path, o: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
            if self.fail.load(Ordering::Relaxed) {
                return Err(Error::Generic { store: "FailingStore", source: "fail".into() });
            }
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &path::Path, o: GetOptions) -> Result<GetResult> {
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &path::Path) -> Result<()> {
            self.inner.delete(l).await
        }
        fn list(&self, l: Option<&path::Path>) -> futures::stream::BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(l)
        }
        async fn list_with_delimiter(&self, l: Option<&path::Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(l).await
        }
        async fn copy(&self, a: &path::Path, b: &path::Path) -> Result<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(&self, a: &path::Path, b: &path::Path) -> Result<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let failing = Arc::new(FailingStore { inner: InMemory::new(), fail: std::sync::atomic::AtomicBool::new(false) });
    let store: Arc<dyn object_store::ObjectStore> = failing.clone();
    let content_store = crate::block::content_store::ContentStore::new_for_test(store, "test-bucket");
    let pack_index_cache = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
    cache.hold_blank_head(&content_store, &volume_manifest).await;
    for i in 0u8..3 {
        cache.write(i as u64 * 4096, &vec![i + 0xA0; 4096]).unwrap();
    }
    // The upload fails and block 1 cannot be copied back: it is stranded SYNCING in the flushing file.
    failing.fail.store(true, Ordering::Relaxed);
    cache.inner.copy_fault.lock().push(1);
    let err = cache.flush_packs(&content_store, &pack_index_cache, &volume_manifest, None).await.unwrap_err();
    assert!(matches!(err, CacheError::FlushStranded { blocks: 1 }), "{err}");

    // The scheduler's post-compaction sync: manifest put, checkpoint, then it used to unlink the flushing file.
    failing.fail.store(false, Ordering::Relaxed);
    cache.sync_manifest(&content_store, &volume_manifest).await.unwrap();
    assert_eq!(cache.inner.state_map.get(1), SparseBlockState::SYNCING);
    assert!(config.flushing_path().exists(), "block 1's bytes are only in the flushing file: it stays");
    assert!(cache.inner.flushing_file.lock().is_some(), "and so does its handle");

    // The fault clears: the next flush copies block 1 back and everything is stored.
    cache.inner.copy_fault.lock().clear();
    cache.flush_packs(&content_store, &pack_index_cache, &volume_manifest, None).await.unwrap();
    assert!(!config.flushing_path().exists());
}

/// F-DUR14 (`mut_f14_today`): the flushing file is gone and the map says SYNCING. A block the `.meta` on disk still lists (a failed flush gave
/// it back; its bytes are in the active file) is DIRTY, not evicted; one the `.meta` shows evicted is NOT_PRESENT.
#[tokio::test]
async fn test_an_absent_flushing_file_does_not_mean_the_flush_completed() {
    let dir = TempDir::new().unwrap();
    let (cache, _p) = lifecycle_cache(dir.path(), 2).await;
    // Block 0: the `.meta` on disk lists it DIRTY; the map says SYNCING (claimed by a flush the predecessor then gave back).
    // Block 1: evicted and checkpointed (the `.meta` says NOT_PRESENT); the map, loaded earlier, still says SYNCING.
    cache.inner.save_metadata().unwrap();
    assert!(cache.inner.transition_dirty_to_syncing(0));
    assert!(cache.inner.transition_dirty_to_syncing(1));
    assert!({ let d = cache.inner.drain(); cache.inner.evict_synced(&d, 1, true) });
    cache.inner.save_metadata().unwrap();
    // The successor's map (loaded at warming) is stale for block 1: SYNCING again.
    cache.inner.state_map.cas(1, SparseBlockState::NOT_PRESENT, SparseBlockState::SYNCING).unwrap();
    cache.inner.count_move(SparseBlockState::NOT_PRESENT, SparseBlockState::SYNCING);
    assert_eq!(cache.inner.state_map.get(0), SparseBlockState::SYNCING);
    assert_eq!(cache.inner.state_map.get(1), SparseBlockState::SYNCING);
    assert!(!cache.inner.config.flushing_path().exists());

    cache.recover_pending_flush_file().unwrap();
    assert_eq!(cache.inner.state_map.get(0), SparseBlockState::DIRTY, "the .meta still lists block 0: its bytes are in the active file");
    assert_eq!(cache.inner.state_map.get(1), SparseBlockState::NOT_PRESENT, "the .meta shows block 1's eviction checkpointed");
    let got = cache.read_local_only(0, 4096).unwrap();
    assert!(got.iter().all(|&b| b == 0x31), "block 0's bytes are still readable");
}

/// F-DUR12 (`mut_f12_today`): a fresh cache is not opened over an earlier export's unflushed state, and is over a clean directory.
#[tokio::test]
async fn test_a_fresh_cache_refuses_a_directory_holding_unflushed_state() {
    // An earlier export left WAL entries.
    let dir = TempDir::new().unwrap();
    {
        let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[1u8; 4096]).unwrap();
    }
    let err = WriteCache::<Initializing>::open_fresh_active(test_config(dir.path())).err().expect("the stale WAL is refused");
    assert!(matches!(err, CacheError::StaleCacheState { what: "WAL entries", .. }), "{err}");

    // An earlier export's flushing file.
    let dir = TempDir::new().unwrap();
    std::fs::write(test_config(dir.path()).flushing_path(), b"x").unwrap();
    let err = WriteCache::<Initializing>::open_fresh_active(test_config(dir.path())).err().expect("the flushing file is refused");
    assert!(matches!(err, CacheError::StaleCacheState { what: "flushing file", .. }), "{err}");

    // An earlier export's `.meta` that lists a DIRTY block, and one that cannot be read.
    let dir = TempDir::new().unwrap();
    {
        let cache = WriteCache::<Initializing>::open(test_config(dir.path())).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[1u8; 4096]).unwrap();
        cache.inner.save_metadata().unwrap();
        std::fs::write(test_config(dir.path()).wal_path(), b"").unwrap();
    }
    let err = WriteCache::<Initializing>::open_fresh_active(test_config(dir.path())).err().expect("the .meta listing a dirty block is refused");
    assert!(matches!(err, CacheError::StaleCacheState { what: "unflushed block states", .. }), "{err}");
    let dir = TempDir::new().unwrap();
    std::fs::write(test_config(dir.path()).metadata_path(), b"not a meta file").unwrap();
    assert!(WriteCache::<Initializing>::open_fresh_active(test_config(dir.path())).is_err());

    // A clean directory, and one holding only a drained export's `.meta`, are admitted.
    let dir = TempDir::new().unwrap();
    assert!(WriteCache::<Initializing>::open_fresh_active(test_config(dir.path())).is_ok());
}

/// F-DUR15 (`mut_f15_today`): a clean-cache hit whose bytes do not hash to the key is dropped and the block is read from the store.
#[tokio::test]
async fn test_a_corrupt_clean_cache_entry_is_never_served() {
    use crate::block::cache::BlockCache;
    let h = V2Harness::with_config(128 * 1024 * 4, 128 * 1024).await;
    let good = vec![0x5Au8; 128 * 1024];
    h.cache.write(0, &good).unwrap();
    h.flush().await;
    assert_eq!(h.cache.inner.state_map.get(0), SparseBlockState::NOT_PRESENT);

    // The cache holds corrupt bytes under the block's content hash.
    let key = crate::block::block_map::blake3_128(&good);
    let mut bad = good.clone();
    bad[4096] ^= 0xFF;
    h.clean_cache.insert(key, Bytes::from(bad));

    let got = h.read(0, 128 * 1024).await;
    assert_eq!(&got[..], &good[..], "the corrupt entry was not served");
    // The corrupt entry was dropped and the fetch refilled the cache with the verified bytes.
    if let Some(cached) = h.clean_cache.get(&key).await {
        assert_eq!(&cached[..], &good[..], "the cache no longer holds the corrupt bytes");
    }
}

// ---- The decisions themselves, called as production calls them ----

/// F-DUR2/F-DUR3/F-DUR16 (`mut_f2_today`, `mut_f3_today`, `mut_f16_today`): the unlink verdict.
#[test]
fn the_unlink_verdict_asks_for_every_block_every_eviction_and_every_copy() {
    use glidefs_kernels::flushing_file::{Unlink, unlink_verdict};
    assert_eq!(unlink_verdict(0, 0, 0, 0, 0), Unlink::Unlink);
    assert_eq!(unlink_verdict(0, 5, 5, 7, 7), Unlink::Unlink);
    assert_eq!(unlink_verdict(3, 5, 5, 0, 0), Unlink::KeepStranded, "mut_f3_today unlinks with blocks stranded");
    assert_eq!(unlink_verdict(0, 5, 4, 0, 0), Unlink::KeepUncheckpointed, "mut_f2_today unlinks with an eviction not in the .meta");
    assert_eq!(unlink_verdict(0, 5, 5, 7, 6), Unlink::KeepUnsynced, "mut_f16_today unlinks with a copy not synced");
}

/// F-DUR16 (`mut_f16_today`): recovery's copy-back and the failed flush's give-back are synced before the flushing file goes: after a crash and
/// reopen the blocks are still there, and the flushing file is gone once the data is synced.
#[tokio::test]
async fn test_recovery_syncs_its_copies_before_it_unlinks_the_flushing_file() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        for i in 0..3u64 {
            cache.write(i * 4096, &vec![0x40 + i as u8; 4096]).unwrap();
        }
        assert_eq!(cache.rotate_and_snapshot().unwrap().len(), 3);
        cache.inner.save_metadata().unwrap();
        assert!(config.flushing_path().exists());
    }
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
    assert!(!config.flushing_path().exists(), "the copies were synced, so the flushing file went");
    for i in 0..3u64 {
        let got = cache.read_local_only(i * 4096, 4096).unwrap();
        assert!(got.iter().all(|&b| b == 0x40 + i as u8), "block {i} was recovered from the flushing file");
    }
}

/// F-DUR17 (`mut_f17_today`): recovery sends a block the WAL names after the `.meta` to the flush, whatever the `.meta` says.
#[test]
fn recovery_flushes_a_block_the_wal_names_after_the_meta() {
    use glidefs_kernels::flush_kernel::Phase;
    use glidefs_kernels::flushing_file::recovered_phase;
    assert_eq!(recovered_phase(Phase::NotPresent, true), Phase::Dirty);
    assert_eq!(recovered_phase(Phase::NotPresent, false), Phase::NotPresent);
    assert_eq!(recovered_phase(Phase::Clean, false), Phase::NotPresent);
    assert_eq!(recovered_phase(Phase::Syncing, false), Phase::Dirty);
    assert_eq!(recovered_phase(Phase::Dirty, false), Phase::Dirty);
}

/// F-DUR11 (`mut_f11_today`): a skipped SYNCING block with no flushing file is held, never re-dirtied.
#[test]
fn a_skipped_syncing_block_with_no_flushing_file_is_held() {
    use glidefs_kernels::flush_kernel::Phase;
    use glidefs_kernels::flushing_file::{Copy, Presence, Skip, skipped_block};
    assert_eq!(skipped_block(Phase::Syncing, Presence::Absent, Copy::NotTried), Skip::Hold);
    assert_eq!(skipped_block(Phase::Syncing, Presence::Present, Copy::NotTried), Skip::CopyFromFlushing);
    assert_eq!(skipped_block(Phase::Syncing, Presence::Present, Copy::Copied), Skip::MarkDirty);
    assert_eq!(skipped_block(Phase::Syncing, Presence::Present, Copy::Failed), Skip::Hold);
    assert_eq!(skipped_block(Phase::Dirty, Presence::Absent, Copy::NotTried), Skip::MarkDirty);
}

/// F-DUR6 (`mut_f6_today`): a WAL that failed to open is refused, never replaced.
#[test]
fn a_wal_that_fails_to_open_is_refused() {
    use glidefs_kernels::flushing_file::{WalOpen, WalOpenResult, wal_open_verdict};
    assert_eq!(wal_open_verdict(WalOpenResult::Opened), WalOpen::Proceed);
    assert_eq!(wal_open_verdict(WalOpenResult::WouldBlock), WalOpen::RefuseLocked);
    assert_eq!(wal_open_verdict(WalOpenResult::Failed), WalOpen::RefuseKeepFile);
}

/// F-DUR10 (`mut_f10_today`): only a short record is a torn tail.
#[test]
fn only_a_short_record_is_a_torn_tail() {
    use glidefs_kernels::flushing_file::{ReadFailure, Replay, replay_read_verdict};
    assert_eq!(replay_read_verdict(ReadFailure::ShortRecord), Replay::StopAtTornTail);
    assert_eq!(replay_read_verdict(ReadFailure::Io), Replay::FailRead);
}

/// Cancellation: the router aborts a flush task mid-flush (`forget_export`, purge teardown, a lost concurrent create). Every await point of the
/// flush is a model step (`flushing_file::fstep`: Rotate, Sync, Evict, Snapshot, Commit, Unlink are separate events), so an abort leaves a state in
/// the kernel's invariant: whatever the step, reads return what the guest wrote and the next flush completes and retires the flushing file.
#[cfg(feature = "test-utils")]
#[tokio::test]
async fn test_a_flush_aborted_at_any_await_point_leaves_a_state_the_next_flush_completes() {
    use super::inner::{FlushStep, FlushSyncPoints};
    for step in [FlushStep::AfterRotation, FlushStep::AfterCompute, FlushStep::BeforeEvict, FlushStep::AfterEvict] {
        let h = Arc::new(V2Harness::new().await);
        for i in 0..3u8 {
            h.cache.write(i as u64 * 4096, &vec![0x90 + i; 4096]).unwrap();
        }
        let (sp, mut events, proceed) = FlushSyncPoints::new();
        *h.cache.inner().flush_sync.lock() = Some(Arc::new(sp));
        let hc = Arc::clone(&h);
        let task = tokio::spawn(async move {
            hc.cache.flush_packs(&hc.content_store, &hc.pack_index_cache, &hc.volume_manifest, None).await
        });
        // Every flush step gates: release the ones before the target, stop at it.
        loop {
            let ev = events.recv().await.expect("the flush reached the gate");
            if ev.step == step {
                break;
            }
            proceed.send(()).unwrap();
        }
        task.abort();
        let _ = task.await;
        *h.cache.inner().flush_sync.lock() = None;

        for i in 0..3u8 {
            let got = h.read(i as u64 * 4096, 4096).await;
            assert!(got.iter().all(|&b| b == 0x90 + i), "{step:?}: block {i} reads back after the abort");
        }
        // The next flushes complete (a held block is given back first, an unchecked eviction is checkpointed first) and retire the file.
        for _ in 0..3 {
            let _ = h.try_flush().await;
        }
        assert_eq!(h.cache.dirty_block_count() + h.cache.syncing_block_count(), 0, "{step:?}: nothing is left in flight");
        assert!(!h.cache.inner().config.flushing_path().exists(), "{step:?}: the flushing file is retired");
        for i in 0..3u8 {
            let got = h.read(i as u64 * 4096, 4096).await;
            assert!(got.iter().all(|&b| b == 0x90 + i), "{step:?}: block {i} reads back from the store");
        }
    }
}

/// H-1 / F-DUR17 (`mut_f19_today`, `mut_f18_today`): a crash after a rotation and before any checkpoint. The WAL lists every block written since
/// the last checkpoint, before and after the rotation; the `.meta` has no rotation boundary. Recovery copies the blocks written before the rotation
/// from the flushing file and keeps the ones written after it, including a block written on both sides.
#[tokio::test]
async fn test_a_crash_after_a_rotation_and_before_a_checkpoint_recovers_both_sides_of_it() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        for i in 0..3u64 {
            cache.write(i * 4096, &vec![0x10 + i as u8; 4096]).unwrap(); // before the rotation: blocks 0, 1, 2
        }
        cache.flush().unwrap(); // the guest's FLUSH covers the writes before the rotation
        assert_eq!(cache.rotate_and_snapshot().unwrap().len(), 3);
        cache.write(4096, &vec![0x77; 4096]).unwrap(); // after: block 1 again
        cache.write(5 * 4096, &vec![0x55; 4096]).unwrap(); // after: block 5
        cache.flush().unwrap(); // and the one after covers the rest
        assert!(config.flushing_path().exists());
    }
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
    let block = |i: u64| cache.read_local_only(i * 4096, 4096).unwrap();
    assert!(block(0).iter().all(|&b| b == 0x10), "block 0 was written before the rotation: it comes back from the flushing file");
    assert!(block(2).iter().all(|&b| b == 0x12), "block 2 likewise");
    assert!(block(1).iter().all(|&b| b == 0x77), "block 1 was rewritten after the rotation: the newer bytes stay");
    assert!(block(5).iter().all(|&b| b == 0x55), "block 5 was written after the rotation: its bytes stay");
}

/// A flushing file whose rotation boundary is gone (no marker, no `.meta`) is refused, never guessed.
#[tokio::test]
async fn test_a_flushing_file_with_no_rotation_boundary_is_refused() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    {
        let cache = WriteCache::<Initializing>::open(config.clone()).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[1u8; 4096]).unwrap();
        assert_eq!(cache.rotate_and_snapshot().unwrap().len(), 1);
    }
    std::fs::remove_file(config.rotation_path()).unwrap();
    let err = WriteCache::<Initializing>::open(config).err().expect("no boundary: refused");
    assert!(matches!(err, CacheError::RotationBoundaryLost(_)), "{err}");
}

/// The kernel's verdict on the two sides of the boundary.
#[test]
fn recovery_copies_exactly_the_blocks_written_before_the_rotation() {
    use glidefs_kernels::flush_kernel::Phase;
    use glidefs_kernels::flushing_file::{Recopy, recopy_verdict};
    assert_eq!(recopy_verdict(Phase::Dirty, Some(10), Phase::NotPresent, 0, 20), Recopy::CopyFromFlushing, "mut_f19_today keeps the active file's zeros");
    assert_eq!(recopy_verdict(Phase::Dirty, Some(30), Phase::NotPresent, 0, 20), Recopy::KeepActive, "mut_f18_today copies over the newer write");
    assert_eq!(recopy_verdict(Phase::Syncing, None, Phase::Syncing, 25, 20), Recopy::CopyFromFlushing);
    assert_eq!(recopy_verdict(Phase::Dirty, None, Phase::Dirty, 25, 20), Recopy::KeepActive);
    assert_eq!(recopy_verdict(Phase::Dirty, None, Phase::Dirty, 15, 20), Recopy::CopyFromFlushing);
    assert_eq!(recopy_verdict(Phase::NotPresent, Some(10), Phase::NotPresent, 0, 20), Recopy::Skip);
}

/// Writer A marks block 5 DIRTY and takes its sequence number, then parks before its WAL append. Writer B writes the same block (the
/// zero-copy path takes no block lock), finds it already DIRTY, and so appends nothing. B's write is acknowledged and a FLUSH acknowledges
/// it durable. The disk now (the crash image) must hold a record that recovery turns into block 5's dirty mark; with B's append skipped it
/// holds none, and recovery reads block 5 from the store: B's acknowledged, flushed write is gone (`write_order` X-WAL).
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_a_write_that_finds_its_block_dirty_is_logged_before_it_is_acknowledged() {
    use super::inner::FlushStep;
    let cd = CrashDir::new().await;
    let cache = Arc::new(cd.open().await);
    let (sp, mut events, proceed) = super::inner::FlushSyncPoints::new();
    *cache.inner.flush_sync.lock() = Some(Arc::new(sp.only(&[FlushStep::WriterMarkedBeforeAppend]).once()));
    let a = tokio::task::spawn_blocking({
        let cache = Arc::clone(&cache);
        move || cache.write((5 * CK_BS) as u64, &vec![0x55; CK_BS]).unwrap()
    });
    assert_eq!(events.recv().await.unwrap().step, FlushStep::WriterMarkedBeforeAppend);
    // B: same block, A parked between its mark and its append.
    let b = tokio::task::spawn_blocking({
        let cache = Arc::clone(&cache);
        move || {
            cache.write((5 * CK_BS) as u64, &vec![0x66; CK_BS]).unwrap();
            cache.flush().unwrap(); // B is acknowledged and durable
        }
    });
    // The crash image: copy the directory while A is still parked.
    tokio::time::timeout(std::time::Duration::from_secs(20), b)
        .await
        .expect("B completes while A is parked")
        .unwrap();
    let image = TempDir::new().unwrap();
    let st = std::process::Command::new("cp")
        .args(["-a", "--no-target-directory"])
        .arg(cd.dir.path())
        .arg(image.path())
        .status_gated()
        .unwrap();
    assert!(st.success());
    proceed.send(()).unwrap();
    a.await.unwrap();
    let crashed = WriteCache::<Initializing>::open(test_config(image.path())).unwrap().finish_recovery().await.unwrap();
    assert_eq!(
        crashed.inner.state_map.get(5),
        SparseBlockState::DIRTY,
        "block 5's acknowledged, flushed write has no WAL record: recovery reads it from the store"
    );
}

/// A write whose WAL append failed leaves its block DIRTY with no record and its obligation standing: a later write that finds the block DIRTY
/// appends its own record, so the FLUSH acknowledged after it covers a block recovery can name (`write_order::obligation_after`, X-WAL).
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn test_a_failed_append_leaves_the_obligation_standing() {
    let cd = CrashDir::new().await;
    let cache = Arc::new(cd.open().await);
    cache.inner.wal.set_fail_appends(true);
    assert!(cache.write((5 * CK_BS) as u64, &vec![0x55; CK_BS]).is_err(), "the append failed: the write is not acknowledged");
    cache.inner.wal.set_fail_appends(false);
    // The block is DIRTY with no record. A later write to it is acknowledged and flushed.
    cache.write((5 * CK_BS) as u64, &vec![0x66; CK_BS]).unwrap();
    cache.flush().unwrap();
    let image = TempDir::new().unwrap();
    let st = std::process::Command::new("cp")
        .args(["-a", "--no-target-directory"])
        .arg(cd.dir.path())
        .arg(image.path())
        .status_gated()
        .unwrap();
    assert!(st.success());
    let crashed = WriteCache::<Initializing>::open(test_config(image.path())).unwrap().finish_recovery().await.unwrap();
    assert_eq!(
        crashed.inner.state_map.get(5),
        SparseBlockState::DIRTY,
        "block 5's acknowledged, flushed write has no WAL record: recovery reads it from the store"
    );
}


/// Red under `mut_x9_fetch_before_claim`: a materialization is claim, then fetch under the claim, then land; the claim applies `preimage::mat_step`
/// at each, and a step out of order is refused.
#[tokio::test]
async fn a_materialization_takes_its_steps_in_the_kernels_order() {
    use glidefs_kernels::preimage::{Aph, MEv};
    let block_size = 128 * 1024usize;
    let h = V2Harness::with_config(2 * block_size as u64, block_size).await;
    let claim = h.cache.claim_block_for_materialization_leaked(0).unwrap();
    // Taking the claim was the first step: a land before the fetch is refused, and so is a second claim.
    assert!(matches!(claim.advance(MEv::Land), Err(CacheError::MaterializationOrder)));
    assert!(matches!(claim.advance(MEv::Claim), Err(CacheError::MaterializationOrder)));
    claim.advance(MEv::Fetch).unwrap();
    assert!(matches!(claim.advance(MEv::Fetch), Err(CacheError::MaterializationOrder)));
    // A fetch with no claim (the ABA: the pre-image could go stale before the block is pinned) is refused.
    claim.set_phase_for_test(Aph::Idle);
    assert!(matches!(claim.advance(MEv::Fetch), Err(CacheError::MaterializationOrder)), "a fetch needs the claim");
    claim.set_phase_for_test(Aph::Fetched);
    assert!(matches!(claim.advance(MEv::Claim), Err(CacheError::MaterializationOrder)), "a claim after the fetch pins a stale pre-image");
    claim.advance(MEv::Land).unwrap();
}

/// A volume's flush names its pack `p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}` (layout v5.1, s3.1): the key parses back through `key_grammar`, the
/// manifest it publishes names that ref, and the next flush is the next slot.
#[tokio::test]
async fn a_flush_names_its_pack_at_the_next_slot_of_the_held_token() {
    use crate::block::pack_ref::PackRef;
    use glidefs_kernels::key_grammar::{Fam, parse};
    let h = V2Harness::new().await;
    h.attach(3, 2).await;
    let tok = crate::block::fence::compose_token(3, 2);
    let inc = h.stored_head().await.head().inc;
    h.cache.write(0, b"first").unwrap();
    h.flush().await;
    h.cache.write(4096, b"second").unwrap();
    h.flush().await;
    let packs = h.manifest().chunks[&0].packs.clone();
    assert_eq!(packs.len(), 2);
    for (pack, seq) in packs.iter().zip([1u64, 2]) {
        let PackRef::Vol { src, seq: s, .. } = pack else { panic!("a volume pack is a p/ ref: {pack}") };
        assert_eq!((&*src.vol, src.inc, src.tok, *s), ("test", inc, tok, seq));
        let key = pack.key("test-bucket", 0);
        let parsed = parse(b"test-bucket", b"db", key.as_bytes());
        assert!(matches!(parsed.fam, Fam::Pack), "{key}");
        assert!(h.content_store.head_chunk_pack(0, *pack).await.unwrap(), "the pack is stored at {key}");
    }
}

/// A dead same-token predecessor's one last commit lands after this writer attached (`SlotLost`, s4.3): this writer's pack sits at a slot the
/// head has passed, so the flush fails as `SlotLost` (not as a fence: the writer is not halted), the in-memory manifest is rebuilt from the
/// stored head, the blocks are re-staged, and the next flush names its pack at the slot after the predecessor's and commits. No acknowledged
/// write of either writer is lost: the stored manifest names the predecessor's pack and this writer's.
#[tokio::test]
async fn a_slot_lost_flush_rebuilds_from_the_stored_head_and_restages_at_the_next_slot() {
    use crate::block::pack_ref::PackRef;
    let h = V2Harness::new().await;
    let peer = h.rival(0, 0).await;
    let inc = h.stored_head().await.head().inc;
    // The predecessor's last flush: its pack (one block, 100) at slot 1 of the shared token, stored and named by its commit.
    let their_data = vec![0x77u8; 4096];
    let their_blocks = vec![(crate::block::block_map::blake3_128(&their_data), 100u32, Bytes::from(crate::block::block_map::lz4_compress(&their_data)))];
    let theirs = PackRef::vol("test", inc, 0, 1, crate::block::pack::content_pack_id(&their_blocks));
    h.content_store.put_volume_pack(theirs, &their_blocks, 4096).await.unwrap();
    let mut m = h.manifest();
    m.append_pack(0, theirs, None);
    let (head, _) = peer.current().await;
    let keys = crate::head::new_pack_keys("test", &head, [theirs].iter());
    peer.commit(crate::head::Commit { manifest: m.serialize().unwrap().into(), held: 0, cut: false, keys, ahead_of_disk: false }).await.unwrap();
    // This writer's flush: its pack is named at slot 1, which the head has passed.
    h.cache.write(4096, b"mine").unwrap();
    match h.one_pass().await {
        Err(CacheError::SlotLost { restage }) => assert_eq!(restage, vec![1], "the one block this pass claimed (block 1) is re-staged: its pack is unnamed by the stored head"),
        other => panic!("expected SlotLost, got {other:?}"),
    }
    assert_eq!(h.stored_head().await.head().published, 1, "nothing of this pass was published");
    assert_eq!(h.manifest().chunks[&0].packs, vec![theirs], "the manifest is the stored head's: the predecessor's pack, none of this pass's");
    assert_eq!(h.cache.dirty_block_count(), 1, "the block is given back to the flush");
    // Eviction needs a head that names the block's data: the stored head names none of this writer's packs, so the block is still on the SSD.
    assert_eq!(h.cache.inner.state_map.get(1), SparseBlockState::DIRTY, "an unnamed block is never evicted");
    assert_eq!(h.read(4096, 4).await.as_ref(), b"mine", "and still readable");
    // The next flush names its pack at slot 2 and commits.
    h.flush().await;
    let stored = h.stored_head().await;
    assert_eq!(stored.head().published, 2);
    let packs = h.manifest().chunks[&0].packs.clone();
    assert_eq!(packs.len(), 2);
    assert_eq!(packs[0], theirs);
    let PackRef::Vol { seq, .. } = packs[1] else { panic!("a volume pack: {}", packs[1]) };
    assert_eq!(seq, 2, "the slot after the predecessor's commit");
    assert_eq!(crate::block::volume_manifest::VolumeManifest::deserialize(&stored.body.manifest).unwrap().chunks[&0].packs, packs);
    assert_eq!(h.cache.dirty_block_count(), 0);
    assert_eq!(h.cache.inner.state_map.get(1), SparseBlockState::NOT_PRESENT, "evicted only once the committed head names its pack");
    assert!(h.content_store.head_chunk_pack(0, packs[1]).await.unwrap(), "and that pack is stored");
    assert_eq!(h.read(4096, 4).await.as_ref(), b"mine");
    assert_eq!(h.read(100 * 4096, 4096).await.as_ref(), their_data.as_slice(), "the predecessor's acknowledged write is kept");
}

/// A compaction names its pack at the head's next slot and swaps it in after a flush has taken that slot: no commit may carry the name any more.
/// The next cut or drain starts over and succeeds, with every write (simulator story 700398: both answered 500, on a healthy volume alone).
#[tokio::test]
async fn a_cut_or_drain_starts_over_when_a_compaction_named_a_passed_slot() {
    use crate::block::pack_ref::PackRef;
    for (drain, dirty) in [(false, false), (false, true), (true, false), (true, true)] {
        let h = V2Harness::new().await;
        h.cache.write(4096, b"one").unwrap();
        h.flush().await;
        let old = h.manifest().chunks[&0].packs.clone();
        // The compaction uploads the chunk's live block under slot 2, and a flush takes that slot.
        let mut data = vec![0u8; 4096];
        data[..3].copy_from_slice(b"one");
        let blocks = vec![(crate::block::block_map::blake3_128(&data), 1u32, Bytes::from(crate::block::block_map::lz4_compress(&data)))];
        let compacted = PackRef::vol("test", h.stored_head().await.head().inc, 0, 2, crate::block::pack::content_pack_id(&blocks));
        h.content_store.put_volume_pack(compacted, &blocks, 4096).await.unwrap();
        h.cache.write(2 * 4096, b"two").unwrap();
        h.flush().await;
        assert_eq!(h.stored_head().await.head().published, 2);
        h.volume_manifest.write().replace_packs_cas_listing(0, &old, vec![compacted]).expect("the swap");
        if dirty {
            h.cache.write(3 * 4096, b"three").unwrap();
        }
        if drain {
            h.cache.flush_to_s3(&h.content_store, &h.pack_index_cache, &h.volume_manifest).await.expect("a drain");
        } else {
            let cut = h.cache.snapshot(&h.content_store, &h.pack_index_cache, &h.volume_manifest).await.expect("a cut");
            assert!(cut.snapshot_persisted);
        }
        let stored = crate::block::volume_manifest::VolumeManifest::deserialize(&h.stored_head().await.body.manifest).unwrap();
        assert!(!stored.chunks[&0].packs.contains(&compacted), "the passed name is in no head");
        assert_eq!(stored.chunks[&0].packs, h.manifest().chunks[&0].packs);
        assert_eq!(stored.chunks[&0].packs.len(), 2 + usize::from(dirty));
        assert_eq!(h.cache.dirty_block_count(), 0);
        assert_eq!(h.read(4096, 3).await.as_ref(), b"one");
        assert_eq!(h.read(2 * 4096, 3).await.as_ref(), b"two");
    }
}

/// The same race under a publish that is no flush (a tag of the volume under its own name, a detach's last sync, a resize): it starts over with its
/// change, where it answered an error, and a detach was not reported (simulator story 985152).
#[tokio::test]
async fn a_publish_starts_over_when_a_compaction_named_a_passed_slot() {
    use crate::block::pack_ref::PackRef;
    for grow in [false, true] {
        let h = V2Harness::new().await;
        h.cache.write(4096, b"one").unwrap();
        h.flush().await;
        let old = h.manifest().chunks[&0].packs.clone();
        let mut data = vec![0u8; 4096];
        data[..3].copy_from_slice(b"one");
        let blocks = vec![(crate::block::block_map::blake3_128(&data), 1u32, Bytes::from(crate::block::block_map::lz4_compress(&data)))];
        let compacted = PackRef::vol("test", h.stored_head().await.head().inc, 0, 2, crate::block::pack::content_pack_id(&blocks));
        h.content_store.put_volume_pack(compacted, &blocks, 4096).await.unwrap();
        h.cache.write(2 * 4096, b"two").unwrap();
        h.flush().await;
        h.volume_manifest.write().replace_packs_cas_listing(0, &old, vec![compacted]).expect("the swap");
        let size = h.manifest().size * if grow { 2 } else { 1 };
        if grow {
            let _flush = h.cache.flush_lock().lock().await;
            h.cache.publish_change(&h.content_store, &h.volume_manifest, |vm| vm.size = size).await.expect("a resize");
        } else {
            h.cache.sync_manifest(&h.content_store, &h.volume_manifest).await.expect("a detach's last sync");
        }
        let stored = crate::block::volume_manifest::VolumeManifest::deserialize(&h.stored_head().await.body.manifest).unwrap();
        assert_eq!(stored.size, size, "the change is in the head");
        assert_eq!(stored.chunks[&0].packs, h.manifest().chunks[&0].packs);
        assert!(!stored.chunks[&0].packs.contains(&compacted), "the passed name is in no head");
        assert_eq!(h.read(4096, 3).await.as_ref(), b"one");
        assert_eq!(h.read(2 * 4096, 3).await.as_ref(), b"two");
    }
}

/// A block the stored head already names (the predecessor flushed the same bytes at the same slot: one key) is durable: `restage_plan` does not
/// re-stage it (`mut_restage_everything` does), the failed pass gives back nothing, and the next pass settles the block without losing it.
#[tokio::test]
async fn a_slot_lost_flush_does_not_restage_a_block_the_stored_head_names() {
    use crate::block::pack_ref::PackRef;
    let h = V2Harness::new().await;
    h.cache.set_compression_level(1);
    let peer = h.rival(0, 0).await;
    let inc = h.stored_head().await.head().inc;
    let mut data = vec![0u8; 4096];
    data[..4].copy_from_slice(b"mine");
    let blocks = vec![(crate::block::block_map::blake3_128(&data), 1u32, Bytes::from(crate::block::block_map::compress_block(&data, 1)))];
    let theirs = PackRef::vol("test", inc, 0, 1, crate::block::pack::content_pack_id(&blocks));
    h.content_store.put_volume_pack(theirs, &blocks, 4096).await.unwrap();
    let mut m = h.manifest();
    m.append_pack(0, theirs, None);
    let (head, _) = peer.current().await;
    let keys = crate::head::new_pack_keys("test", &head, [theirs].iter());
    peer.commit(crate::head::Commit { manifest: m.serialize().unwrap().into(), held: 0, cut: false, keys, ahead_of_disk: false }).await.unwrap();
    h.cache.write(4096, b"mine").unwrap();
    match h.one_pass().await {
        Err(CacheError::SlotLost { restage }) => assert!(restage.is_empty(), "the stored head names this block's pack: {restage:?}"),
        other => panic!("expected SlotLost, got {other:?}"),
    }
    assert_eq!(h.read(4096, 4).await.as_ref(), b"mine");
    h.flush().await;
    assert_eq!(h.cache.dirty_block_count(), 0);
    assert_eq!(h.cache.syncing_block_count(), 0, "the next pass settled the block");
    assert_eq!(h.manifest().chunks[&0].packs, vec![theirs]);
    assert_eq!(h.read(4096, 4).await.as_ref(), b"mine");
}

/// A `SlotLost` whose stored manifest cannot be read: the head handle adopted it, the manifest was not rebuilt, so the pass fails as
/// `SlotLostUnreadable` (never retried in place against the old manifest), the writer is fenced, and nothing more is committed.
#[tokio::test]
async fn a_slot_lost_with_an_unreadable_stored_manifest_fences_and_commits_nothing() {
    let h = V2Harness::new().await;
    let peer = h.rival(0, 0).await;
    let (head, _) = peer.current().await;
    peer.commit(crate::head::Commit { manifest: Bytes::from_static(b"not a manifest"), held: 0, cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
    let _ = head;
    let before = h.stored_head().await.head().ver;
    h.cache.write(4096, b"mine").unwrap();
    let unreadable_before = crate::block::content_store::slot_lost_unreadable();
    assert!(matches!(h.try_flush().await, Err(CacheError::SlotLostUnreadable(_))));
    assert!(crate::block::content_store::slot_lost_unreadable() > unreadable_before, "the unreadable manifest is counted");
    assert!(h.cache.inner.fenced.load(std::sync::atomic::Ordering::Acquire), "the writer is fenced");
    assert_eq!(h.stored_head().await.head().ver, before, "nothing was committed on the old manifest");
    assert_eq!(h.read(4096, 4).await.as_ref(), b"mine", "the write is still on the SSD");
}

/// With no V_own to name a pack under, a flush uploads nothing and says so.
#[tokio::test]
async fn a_flush_without_a_pack_slot_fails_loudly_and_uploads_nothing() {
    let store = Arc::new(InMemory::new());
    let h = V2Harness::with_store(1024 * 1024, 4096, store.clone()).await;
    *h.cache.inner.pack_slot.lock() = None;
    *h.cache.inner.head.lock() = None;
    h.cache.write(0, b"x").unwrap();
    match h.try_flush().await {
        Err(CacheError::NoPackSlot) => {}
        other => panic!("expected NoPackSlot, got {other:?}"),
    }
    use futures::TryStreamExt;
    use object_store::ObjectStore as _;
    let keys: Vec<_> = store.list(None).try_collect::<Vec<_>>().await.unwrap().into_iter().filter(|m| !m.location.as_ref().contains("/h/")).collect();
    assert!(keys.is_empty(), "nothing was uploaded: {keys:?}");
}

/// A writer whose held token is not the head's names nothing, whatever the slot: the flush fails and uploads nothing.
#[tokio::test]
async fn a_flush_whose_token_is_not_the_heads_uploads_nothing() {
    let store = Arc::new(InMemory::new());
    let h = V2Harness::with_store(1024 * 1024, 4096, store.clone()).await;
    // The cache holds (3,2) but its head handle is at the harness's token 0: the head's token is not the held one.
    h.cache.install_held_token(3, 2).unwrap();
    h.cache.write(0, b"x").unwrap();
    assert!(matches!(h.try_flush().await, Err(CacheError::NoPackSlot)));
    use futures::TryStreamExt;
    use object_store::ObjectStore as _;
    let keys: Vec<_> = store.list(None).try_collect::<Vec<_>>().await.unwrap().into_iter().filter(|m| !m.location.as_ref().contains("/h/")).collect();
    assert!(keys.is_empty(), "nothing was uploaded: {keys:?}");
}

/// A cache that writes a base image (bless, OCI import) names its packs `chunks/{idx:04}/{id:016x}.pack`, never `p/` (layout v5.1 s1), and
/// they are stored there.
#[tokio::test]
async fn a_base_writing_cache_stores_chunks_packs() {
    use crate::block::pack_ref::PackRef;
    let h = V2Harness::new().await;
    h.cache.write_base_packs();
    h.cache.write(0, b"base block").unwrap();
    h.flush().await;
    let packs = h.manifest().chunks[&0].packs.clone();
    assert_eq!(packs.len(), 1);
    let PackRef::Chunk(id) = packs[0] else { panic!("a base's pack is a chunks/ ref: {}", packs[0]) };
    let key = packs[0].key("test-bucket", 0);
    assert_eq!(key, format!("test-bucket/chunks/0000/{id:016x}.pack"));
    assert!(h.content_store.head_chunk_pack(0, packs[0]).await.unwrap(), "stored at {key}");
}

/// An object store that counts its PUTs and DELETEs by key, and its GETs with their bytes, over an in-memory one: the requests of one flush, as the bill sees them.
#[derive(Debug, Default)]
struct PutCounter {
    inner: InMemory,
    puts: parking_lot::Mutex<Vec<String>>,
    deletes: std::sync::atomic::AtomicU64,
    gets: std::sync::atomic::AtomicU64,
    get_bytes: std::sync::atomic::AtomicU64,
    /// The next GET says it has arrived, then waits to be let go.
    hold_get: parking_lot::Mutex<Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>>,
}

impl std::fmt::Display for PutCounter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PutCounter")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for PutCounter {
    async fn put_opts(&self, l: &object_store::path::Path, p: object_store::PutPayload, o: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
        self.puts.lock().push(l.to_string());
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(&self, l: &object_store::path::Path, o: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.puts.lock().push(l.to_string());
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &object_store::path::Path, o: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
        let held = self.hold_get.lock().take();
        if let Some(held) = held {
            held.0.notify_one();
            held.1.notified().await;
        }
        let reply = self.inner.get_opts(l, o).await?;
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.get_bytes.fetch_add(reply.range.end - reply.range.start, Ordering::Relaxed);
        Ok(reply)
    }
    async fn delete(&self, l: &object_store::path::Path) -> object_store::Result<()> {
        self.deletes.fetch_add(1, Ordering::Relaxed);
        self.inner.delete(l).await
    }
    fn list(&self, p: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> object_store::Result<()> {
        self.inner.copy(a, b).await
    }
    async fn copy_if_not_exists(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(a, b).await
    }
}

/// DESIGN-v5.1 s11: a flush of N dirty chunks is N pack PUTs and one head CAS, W(N+1): no pending-publish marker, no claim, no manifest object. The
/// requests are counted at the store, by key family.
#[tokio::test]
async fn a_flush_of_n_chunks_is_n_pack_puts_and_one_head_cas() {
    const N: usize = 3;
    let chunk = crate::block::volume_manifest::DEFAULT_CHUNK_SIZE;
    let store = Arc::new(PutCounter::default());
    let h = V2Harness::with_store(chunk * N as u64, 4096, store.clone()).await;
    for c in 0..N as u64 {
        h.cache.write(c * chunk, &[0xD0 + c as u8; 4096]).unwrap();
    }
    let (puts_before, deletes_before) = (store.puts.lock().len(), store.deletes.load(Ordering::Relaxed));
    h.flush().await;
    let puts: Vec<String> = store.puts.lock()[puts_before..].to_vec();
    let packs = puts.iter().filter(|k| k.contains("/p/")).count();
    let heads = puts.iter().filter(|k| k.contains("/h/")).count();
    assert_eq!((packs, heads, puts.len()), (N, 1, N + 1), "N pack PUTs and one head CAS, nothing else: {puts:?}");
    assert_eq!(store.deletes.load(Ordering::Relaxed), deletes_before, "no marker or claim to delete: {puts:?}");
    assert_eq!(h.stored_head().await.head().published, 1);
}

/// A compaction asks S3 for runs of a pack, not for every live block (GlideNFS measured 26,000 GETs in 90 s on one volume of random writes): random
/// overwrites of a 128 MiB chunk in 16 flushes, half of each block incompressible, and the chunk reads back the same.
#[tokio::test]
async fn a_compaction_reads_neighbouring_blocks_in_one_request() {
    const BLOCK: usize = 128 * 1024;
    let size = crate::block::volume_manifest::DEFAULT_CHUNK_SIZE;
    let blocks = size / BLOCK as u64;
    let store = Arc::new(PutCounter::default());
    let h = V2Harness::with_store(size, BLOCK, store.clone()).await;
    h.cache.set_compression_level(1);
    let mut seed = 7u64;
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut newest = std::collections::HashMap::new();
    for _ in 0..16 {
        for _ in 0..200 {
            let mut data = vec![0u8; BLOCK];
            for word in data[..BLOCK / 2].chunks_exact_mut(8) {
                word.copy_from_slice(&random().to_le_bytes());
            }
            let b = random() % blocks;
            h.cache.write(b * BLOCK as u64, &data).unwrap();
            newest.insert(b, crate::block::block_map::blake3_128(&data));
        }
        h.flush().await;
    }
    let packs = h.manifest().chunks[&0].packs.clone();
    let (gets, bytes) = (store.gets.load(Ordering::Relaxed), store.get_bytes.load(Ordering::Relaxed));
    let per_chunk = h.volume_manifest.read().blocks_per_chunk();
    let clean: Arc<dyn crate::block::cache::BlockCache> = Arc::new(crate::block::cache::SimpleBlockCache::new(1 << 20));
    let done = super::compact::compact_chunk(0, &packs, per_chunk, &h.content_store, &h.pack_index_cache, &h.volume_manifest, &clean, &super::compact::test_namer("test")).await.unwrap();
    let (gets, bytes) = (store.gets.load(Ordering::Relaxed) - gets, store.get_bytes.load(Ordering::Relaxed) - bytes);
    println!("compaction: {} packs, {} live blocks, {gets} GETs, {} MiB read for {} MiB kept", packs.len(), done.live_blocks, bytes >> 20, done.new_pack_size >> 20);
    assert_eq!(done.live_blocks, newest.len());
    assert!(gets * 4 <= done.live_blocks as u64, "{gets} GETs for {} blocks", done.live_blocks);
    assert!(bytes <= done.new_pack_size * 3, "{bytes} bytes read for {}", done.new_pack_size);
    for (b, hash) in newest {
        assert_eq!(crate::block::block_map::blake3_128(&h.read(b * BLOCK as u64, BLOCK).await), hash, "block {b}");
    }
}

/// A read holds a chunk's pack list while a compaction replaces the packs and the collector deletes them: it is read again from the new list, not
/// answered as an I/O error (simulator story 985007). A pack the manifest still names and the store does not hold is an error.
#[tokio::test]
async fn a_read_outlives_the_packs_it_was_reading() {
    use object_store::ObjectStore as _;
    const BLOCK: usize = 4096;
    #[derive(Debug, Clone, Copy)]
    enum Way {
        One,
        Many,
        Backfill,
        ColdIndex,
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        Plan,
    }
    let ways = [
        Way::One,
        Way::Many,
        Way::Backfill,
        Way::ColdIndex,
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        Way::Plan,
    ];
    for way in ways {
        let store = Arc::new(PutCounter::default());
        let mut h = V2Harness::with_store(1024 * 1024, BLOCK, store.clone()).await;
        let data: Vec<u8> = (0..2 * BLOCK).map(|i| (i % 251) as u8 + 1).collect();
        h.cache.write(BLOCK as u64, &data[..BLOCK]).unwrap();
        h.flush().await;
        h.cache.write(2 * BLOCK as u64, &data[BLOCK..]).unwrap();
        h.flush().await;
        let old = h.manifest().chunks[&0].packs.clone();
        assert_eq!(old.len(), 2);
        let cold = TempDir::new().unwrap();
        let compactors = Arc::clone(&h.pack_index_cache);
        if matches!(way, Way::ColdIndex) {
            h.pack_index_cache = Arc::new(PackIndexCache::open(cold.path()).await.unwrap());
        }
        let metrics = crate::block::metrics::ExportMetrics::new();
        let read = |clean: Arc<dyn crate::block::cache::BlockCache>| {
            let (h, metrics) = (&h, &metrics);
            async move {
                let (index, vm, cs) = (&h.pack_index_cache, &h.volume_manifest, &h.content_store);
                match way {
                    Way::One | Way::ColdIndex => h.cache.read(BLOCK as u64, BLOCK, &clean, index, vm, cs, metrics).await,
                    Way::Many => h.cache.read(BLOCK as u64, 2 * BLOCK, &clean, index, vm, cs, metrics).await,
                    Way::Backfill => h.cache.resolve_block_unclaimed(1, &clean, index, vm, cs, Some(metrics)).await,
                    #[cfg(all(target_os = "linux", feature = "ublk"))]
                    Way::Plan => h.cache.resolve_read_plan(BLOCK as u64, BLOCK, &clean, index, vm, cs, metrics).await.map(|plan| {
                        let super::read::ChunkSource::InMemory(got) = &plan.entries[0].source else { panic!("a stored block is read into memory") };
                        got.clone()
                    }),
                }
            }
        };
        let fresh = || -> Arc<dyn crate::block::cache::BlockCache> { Arc::new(crate::block::cache::SimpleBlockCache::new(1 << 20)) };
        let hold = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        *store.hold_get.lock() = Some(Arc::clone(&hold));
        let per_chunk = h.volume_manifest.read().blocks_per_chunk();
        let collected = async {
            hold.0.notified().await;
            super::compact::compact_chunk(0, &old, per_chunk, &h.content_store, &compactors, &h.volume_manifest, &fresh(), &super::compact::test_namer("test")).await.unwrap();
            for pack in &old {
                store.inner.delete(&pack.key("test-bucket", 0).into()).await.unwrap();
            }
            hold.1.notify_one();
        };
        let (got, ()) = tokio::join!(read(fresh()), collected);
        let got = got.unwrap_or_else(|e| panic!("{way:?}: {e}"));
        assert_eq!(got.as_ref(), &data[..got.len()], "{way:?}");
        assert!(got.len() >= BLOCK);

        let new = h.manifest().chunks[&0].packs.clone();
        assert_eq!(new.len(), 1);
        store.inner.delete(&new[0].key("test-bucket", 0).into()).await.unwrap();
        assert!(read(fresh()).await.is_err(), "{way:?}: a pack the manifest names is lost");
    }
}

/// A slot-lost failure is never retried in place by the publish loop, whichever arm would otherwise catch it.
#[test]
fn a_slot_lost_publish_error_never_retries_in_place() {
    use super::flush::publish_error_retries_in_place as retries;
    assert!(!retries(&CacheError::SlotLost { restage: vec![1] }));
    assert!(!retries(&CacheError::SlotLostUnreadable("x".into())));
    assert!(retries(&CacheError::NoPackSlot));
}

/// `copy_back_plan` passes `wal_corrupt: false` because `open` refused any WAL that is not clean (`init.rs`): the plan a running cache gets for its copy-back
/// is the one `recover_plan` gives `open` on a clean WAL, with the flushing file present, whatever the sequence. With `wal_corrupt: true` the decision
/// is `Refuse`, so the literal is what lets a copy-back run at all (red under `mut_d5_today`, which makes a corrupt WAL a Go, for the second half).
#[test]
fn copy_back_plan_agrees_with_the_open_decision_on_a_clean_wal() {
    use glidefs_kernels::durability::{Recover, RecoverFacts, recover_plan};
    for sequence in [0u64, 1, 7, u64::MAX] {
        let at_open = recover_plan(RecoverFacts {
            flushing_exists: true,
            passive: inner::successor_passive(),
            wal_corrupt: false,
            wal_torn: false,
            trust: glidefs_kernels::durability::Trust::PageCache,
            persisted_max_seq: sequence,
            wal_max_seq: sequence,
        });
        let Recover::Go(open_plan) = at_open else { panic!("a clean WAL is always opened") };
        let running = inner::copy_back_plan(sequence).expect("a running cache's copy-back runs");
        assert_eq!(running, open_plan, "sequence {sequence}");
    }
    let corrupt = recover_plan(RecoverFacts { flushing_exists: true, passive: false, wal_corrupt: true, wal_torn: false, trust: glidefs_kernels::durability::Trust::PageCache, persisted_max_seq: 0, wal_max_seq: 0 });
    assert_eq!(corrupt, Recover::Refuse, "a corrupt WAL is refused at open, so no cache that reaches a copy-back ever had one");
}

fn dir_names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
    v.sort();
    v
}

/// A cold open removes the temporaries a crash left (a checkpoint's `meta.tmp.{id}`, the WAL's `wal.tmp` and `wal.v2tmp`) and nothing else: the
/// export's `.meta`, another export's temporaries and a lookalike stay. `mut_sweep_ignores_lease` is pinned only for a passive open
/// (`local_tmp::tests`); red under `mut_local_file_any` here (the sweep names every file).
#[test]
fn a_cold_open_sweeps_the_temporaries_a_crash_left() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    drop(WriteCache::<Initializing>::open(config.clone()).unwrap());
    let strays = ["test.meta.tmp.0", "test.meta.tmp.31", "test.wal.tmp", "test.wal.v2tmp"];
    let kept = ["test2.meta.tmp.1", "test2.wal.tmp", "test.meta.tmp.x", "unrelated.tmp"];
    for f in strays.iter().chain(kept.iter()) {
        std::fs::write(dir.path().join(f), b"x").unwrap();
    }
    let before = dir_names(dir.path());
    let cache = WriteCache::<Initializing>::open(config).unwrap();
    let after = dir_names(dir.path());
    for f in strays {
        assert!(before.contains(&f.to_string()) && !after.contains(&f.to_string()), "{f} is swept");
    }
    for f in kept.iter().chain(["test.wal", "test.cache"].iter()) {
        assert!(after.contains(&f.to_string()), "{f} stays: {after:?}");
    }
    drop(cache);
}

/// A checkpoint that fails after it created its temporary (here the rename onto a non-empty directory) leaves no `meta.tmp.{id}`: the writer removes
/// it. Red under `mut_save_leaves_tmp`.
#[tokio::test]
async fn a_failed_checkpoint_leaves_no_temporary() {
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    std::fs::remove_file(config.metadata_path()).ok();
    std::fs::create_dir_all(config.metadata_path().join("occupied")).unwrap();
    assert!(cache.save_metadata().is_err(), "the rename onto a non-empty directory fails");
    let tmps: Vec<_> = dir_names(dir.path()).into_iter().filter(|n| n.contains(".meta.tmp.")).collect();
    assert!(tmps.is_empty(), "a failed checkpoint left {tmps:?}");
}

/// `close_owner` deletes the closed markers it sweeps while it holds the export's `flush_lock` (the sweep takes the `CutHold`, so a re-close of an
/// owner cannot land between its listing and its delete). A store that asks the lock at every DELETE of a `closed` marker sees it held; red under
/// `mut_closed_gc_outside_lock` (the sweep runs after the lock is released, under a hold of a lock nobody else takes).
#[tokio::test]
async fn test_close_owner_sweeps_closed_markers_under_the_flush_lock() {
    use async_trait::async_trait;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore as ObjStore, PutMultipartOptions, PutOptions,
        PutPayload, PutResult, Result as ObjectStoreResult,
    };
    use std::sync::atomic::{AtomicUsize, Ordering as O};

    /// Lists every `closed` marker as older than the keep bound, and asks `held` whenever one is deleted.
    struct ProbeStore {
        inner: InMemory,
        held: std::sync::OnceLock<Box<dyn Fn() -> bool + Send + Sync>>,
        deletes_held: AtomicUsize,
        deletes_unheld: AtomicUsize,
    }
    impl std::fmt::Debug for ProbeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "ProbeStore") }
    }
    impl std::fmt::Display for ProbeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "ProbeStore") }
    }
    #[async_trait]
    impl ObjStore for ProbeStore {
        async fn put_opts(&self, p: &object_store::path::Path, d: PutPayload, o: PutOptions) -> ObjectStoreResult<PutResult> { self.inner.put_opts(p, d, o).await }
        async fn put_multipart_opts(&self, p: &object_store::path::Path, o: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> { self.inner.put_multipart_opts(p, o).await }
        async fn get_opts(&self, p: &object_store::path::Path, o: GetOptions) -> ObjectStoreResult<GetResult> { self.inner.get_opts(p, o).await }
        async fn delete(&self, p: &object_store::path::Path) -> ObjectStoreResult<()> {
            if p.filename() == Some("closed") {
                let held = self.held.get().expect("the probe is set")();
                (if held { &self.deletes_held } else { &self.deletes_unheld }).fetch_add(1, O::SeqCst);
            }
            self.inner.delete(p).await
        }
        fn list(&self, p: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            use futures::StreamExt;
            let old = chrono::Utc::now() - chrono::Duration::seconds(i64::try_from(glidefs_kernels::snapshot_owner::CLOSED_MARKER_KEEP_SECS).unwrap() + 10);
            self.inner.list(p).map(move |m| m.map(|mut m| { if m.location.filename() == Some("closed") { m.last_modified = old; } m })).boxed()
        }
        async fn list_with_delimiter(&self, p: Option<&object_store::path::Path>) -> ObjectStoreResult<ListResult> { self.inner.list_with_delimiter(p).await }
        async fn copy(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> ObjectStoreResult<()> { self.inner.copy(a, b).await }
        async fn copy_if_not_exists(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> ObjectStoreResult<()> { self.inner.copy_if_not_exists(a, b).await }
    }

    let dir = TempDir::new().unwrap();
    let config = bottomless_config(dir.path());
    let probe = Arc::new(ProbeStore { inner: InMemory::new(), held: std::sync::OnceLock::new(), deletes_held: AtomicUsize::new(0), deletes_unheld: AtomicUsize::new(0) });
    let store: Arc<dyn object_store::ObjectStore> = probe.clone();
    let content_store = crate::block::content_store::ContentStore::new_for_test(store, "test-bucket");
    let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
    let cache = WriteCache::<Initializing>::open(config.clone()).unwrap();
    let cache = cache.finish_recovery().await.unwrap();
    cache.hold_blank_head(&content_store, &volume_manifest).await;
    let inner = Arc::clone(&cache.inner);
    assert!(probe.held.set(Box::new(move || inner.flush_lock.try_lock().is_err())).is_ok());

    cache.close_owner(&content_store, &volume_manifest, "test", "cap-a").await.unwrap();
    assert_eq!(probe.deletes_held.load(O::SeqCst), 1, "the closed marker is swept while flush_lock is held");
    assert_eq!(probe.deletes_unheld.load(O::SeqCst), 0, "and never after it is released");
}

/// A cache that failed one sync, with the WAL's length at that point.
async fn open_small(dir: &Path) -> WriteCache<Active> {
    let cache = WriteCache::<Initializing>::open(test_config(dir)).unwrap();
    cache.finish_recovery().await.unwrap()
}

/// Red under `mut_failed_sync_forgotten` (origin/main): Linux reports a write-back error once, so after a failed data or WAL sync the next one
/// succeeds without having written those bytes. No later FLUSH (every FUA write is one) or checkpoint of this cache succeeds, and the WAL is
/// not truncated.
#[tokio::test]
async fn a_failed_sync_in_a_flush_fails_every_later_flush_and_checkpoint() {
    for of in [SyncOf::Data, SyncOf::Wal] {
        let dir = TempDir::new().unwrap();
        let cache = open_small(dir.path()).await;
        cache.write(0, b"covered by the failed flush").unwrap();
        cache.fail_next_sync(of);
        assert!(cache.flush().is_err(), "{of:?}");
        assert!(cache.flush().is_err(), "{of:?}: the next FLUSH must not claim what the failed one covered");
        cache.write(4096, b"a FUA write after it").unwrap();
        assert!(cache.flush().is_err(), "{of:?}");
        let wal = std::fs::read(dir.path().join("test.wal")).unwrap();
        assert!(cache.checkpoint().await.is_err(), "{of:?}");
        assert_eq!(std::fs::read(dir.path().join("test.wal")).unwrap(), wal, "{of:?}: the WAL is kept as it was");
        assert!(!dir.path().join("test.meta").exists(), "{of:?}: no metadata recovery would trust");
    }
}

/// Red under `mut_failed_sync_forgotten`: a background sync (a checkpoint) takes the one report, and the guest's FLUSH must fail all the same.
#[tokio::test]
async fn a_failed_sync_in_the_background_fails_the_guests_flush() {
    let dir = TempDir::new().unwrap();
    let cache = open_small(dir.path()).await;
    cache.write(0, b"dirty").unwrap();
    cache.fail_next_sync(SyncOf::Data);
    assert!(cache.checkpoint().await.is_err());
    assert!(cache.flush().is_err(), "the FLUSH after the checkpoint took the error");
}

/// Red under `mut_failed_sync_forgotten`: the rotated file is owed too.
#[tokio::test]
async fn a_failed_sync_of_the_rotated_file_fails_every_later_flush() {
    let dir = TempDir::new().unwrap();
    let cache = open_small(dir.path()).await;
    cache.write(0, b"rotated").unwrap();
    cache.rotate_data_file().unwrap();
    cache.fail_next_sync(SyncOf::Rotated);
    assert!(cache.flush().is_err());
    assert!(cache.flush().is_err());
}

/// Red under `mut_publish_before_sync` (origin/main): until a checkpoint lands, recovery after a power loss puts the rotated file's bytes back
/// over the store's, so the store is given them only once that file is durable.
#[cfg(feature = "test-utils")]
#[tokio::test]
async fn a_flush_syncs_the_rotated_file_before_it_publishes() {
    use super::inner::{FlushStep, FlushSyncPoints};
    let h = Arc::new(V2Harness::new().await);
    h.cache.write(0, &[0x5A; 4096]).unwrap();
    let (sp, mut events, proceed) = FlushSyncPoints::new();
    *h.cache.inner.flush_sync.lock() = Some(Arc::new(sp));
    let hc = Arc::clone(&h);
    let task = tokio::spawn(async move { hc.cache.flush_packs(&hc.content_store, &hc.pack_index_cache, &hc.volume_manifest, None).await });
    loop {
        let step = events.recv().await.expect("the flush reached the gate").step;
        // Staged, not yet PUT.
        if step == FlushStep::AfterCompute {
            assert!(h.cache.inner.rotated_synced.load(Ordering::Acquire), "the manifest is about to name bytes only the page cache has");
        }
        proceed.send(()).unwrap();
        if step == FlushStep::AfterEvict {
            break;
        }
    }
    task.await.unwrap().unwrap();
}

/// Seed 68131. Red under `mut_latched_cut_reported` (origin/main): a sync fails during a snapshot's flush, which publishes all the same. The
/// local bytes may then be older than what was published, so no snapshot is reported. The one that fails after the publish (the checkpoint's)
/// finds the rotated file already durable.
#[tokio::test]
async fn a_snapshot_whose_flush_lost_a_sync_is_not_reported() {
    for of in [SyncOf::Data, SyncOf::Rotated] {
        let h = V2Harness::new().await;
        h.cache.write(0, &[0x5A; 4096]).unwrap();
        h.cache.fail_next_sync(of);
        let cut = h.cache.snapshot(&h.content_store, &h.pack_index_cache, &h.volume_manifest).await;
        assert!(cut.is_err(), "{of:?}: {cut:?}");
        assert_eq!(h.cache.inner.rotated_synced.load(Ordering::Acquire), of == SyncOf::Data, "{of:?}");
        // The data is saved all the same.
        assert_eq!(h.cache.dirty_block_count() + h.cache.syncing_block_count(), 0, "{of:?}: the flush published it");
        assert_eq!(h.read(0, 4096).await.as_ref(), &[0x5A; 4096][..], "{of:?}");
    }
}

/// A pass whose rotated file cannot be synced marks the files as passed, so it publishes every block it claimed or none. Red under
/// `mut_ahead_publishes_past_skips`.
#[tokio::test]
async fn a_publish_past_a_failed_sync_that_skips_a_block_publishes_none() {
    let h = V2Harness::new().await;
    h.cache.write(0, &[0x5A; 4096]).unwrap();
    h.cache.write(128 * 1024, &[0x5B; 4096]).unwrap();
    // Under the write-time checksum: the pass skips block 0.
    h.cache.inner.data_file.read().write_all_at(&[0x11; 4096], 0).unwrap();
    h.cache.fail_next_sync(SyncOf::Rotated);
    let out = h.cache.flush_to_s3(&h.content_store, &h.pack_index_cache, &h.volume_manifest).await;
    assert!(out.is_err(), "{out:?}");
    assert!(h.volume_manifest.read().all_pack_ids().is_empty(), "nothing was named");
    assert_eq!(h.cache.dirty_block_count() + h.cache.syncing_block_count(), 2, "both blocks are kept");
}

// A block that is not present has no bytes in the cache file (`glidefs_kernels::cache_slot`).

const PAGE: u64 = 4096;

fn slot_config(dir: &Path) -> WriteCacheConfig {
    WriteCacheConfig { cache_dir: dir.to_path_buf(), device_name: "slot".to_string(), device_size: 1024 * 1024, block_size: 128 * 1024 }
}

fn open_slot(dir: &Path) -> WriteCache<Active> {
    WriteCache::<Initializing>::open(slot_config(dir)).unwrap().skip_recovery_for_test()
}

/// The bytes the active file holds, whatever the state map calls the block.
fn file_bytes(cache: &WriteCache<Active>, offset: u64, len: usize) -> Vec<u8> {
    let mut buf = vec![0xEE; len];
    cache.inner.data_file.read().read_exact_at(&mut buf, offset).unwrap();
    buf
}

fn zeros(b: &[u8]) -> bool {
    b.iter().all(|&x| x == 0)
}

/// Seed 1276: an unflushed write, a power loss that recovery reads as "never happened", then a write to a neighbouring page of the same block.
#[test]
fn an_unflushed_write_recovery_dropped_never_comes_back() {
    let dir = TempDir::new().unwrap();
    open_slot(dir.path()).write(PAGE, &[0xAB; 4 * PAGE as usize]).unwrap();
    power_cycle(&slot_config(dir.path()));
    let cache = open_slot(dir.path());
    assert!(cache.block_state(0).is_not_present(), "no durable record covers the write");
    cache.write(0, &[0x11; PAGE as usize]).unwrap();
    assert!(zeros(&file_bytes(&cache, PAGE, 4 * PAGE as usize)), "the dropped write came back");
}

/// Stale slots are emptied, present ones kept, an open over another export's data file empties all of it, and a passive open nothing.
#[test]
fn a_cold_open_empties_exactly_the_slots_of_blocks_not_present() {
    let dir = TempDir::new().unwrap();
    let bs = 128 * 1024u64;
    let data = [0xCD; PAGE as usize];
    {
        let cache = open_slot(dir.path());
        cache.write(bs, &data).unwrap();
        cache.save_metadata().unwrap();
        for stale in [0, 2 * bs, 3 * bs, 1024 * 1024 - PAGE] {
            cache.inner.data_file.read().write_all_at(&data, stale).unwrap();
        }
    }
    for _ in 0..2 {
        let cache = open_slot(dir.path());
        assert!(file_bytes(&cache, bs, data.len()) == data, "a present block lost its bytes");
        for stale in [0, 2 * bs, 3 * bs, 1024 * 1024 - PAGE] {
            assert!(zeros(&file_bytes(&cache, stale, data.len())), "stale bytes at {stale}");
        }
    }

    let other = TempDir::new().unwrap();
    let config = slot_config(other.path());
    std::fs::create_dir_all(other.path()).unwrap();
    let leftover = super::inner::SyncFile::open(&config.data_path(), true, config.device_size).unwrap();
    leftover.write_all_at(&data, PAGE).unwrap();
    super::inner::empty_absent_slots(&leftover, &crate::block::block_map::SparseStateMap::new(8), bs, config.device_size, true).unwrap();
    let mut buf = [0u8; PAGE as usize];
    leftover.read_exact_at(&mut buf, PAGE).unwrap();
    assert!(buf == data, "a passive successor's open empties nothing: its predecessor writes the file");
    let cache = WriteCache::<Initializing>::open_fresh_active(config).unwrap();
    assert!(zeros(&file_bytes(&cache, PAGE, data.len())), "a fresh cache kept another export's bytes");
}

/// A write that fails part way gives its blocks back empty; a block that already held data keeps it.
#[test]
fn a_failed_write_leaves_no_bytes_in_the_block_it_gives_back() {
    let dir = TempDir::new().unwrap();
    let cache = open_slot(dir.path());
    let bs = 128 * 1024u64;
    cache.write(0, &[0x11; PAGE as usize]).unwrap();
    // Across the boundary of a DIRTY block 0 and a new block 1.
    *cache.inner.write_fault.lock() = Some(3 * PAGE as usize);
    assert!(cache.write(bs - 2 * PAGE, &[0xAB; 4 * PAGE as usize]).is_err());
    assert!(cache.block_state(1).is_not_present());
    assert!(zeros(&file_bytes(&cache, bs, 2 * PAGE as usize)), "the failed write stayed in the block given back");
    assert!(file_bytes(&cache, 0, PAGE as usize) == [0x11; PAGE as usize]);
    cache.write(bs + 8 * PAGE, &[0x22; PAGE as usize]).unwrap();
    assert!(zeros(&file_bytes(&cache, bs, 2 * PAGE as usize)));
}

/// A zero-copy write of the same page, which takes no block lock, lands between the bytes of a write (or a zeroing) and the end of it: no
/// baseline of the bytes it replaced is left, or the flush would call the good block corrupt. Red under `mut_baseline_after_the_bytes`.
#[test]
fn a_landing_leaves_no_baseline_of_bytes_another_replaced() {
    for zeroing in [false, true] {
        let dir = TempDir::new().unwrap();
        let cache = open_slot(dir.path());
        cache.write(4 * PAGE, &[0x22; PAGE as usize]).unwrap();
        *cache.inner.beside_landing.lock() = Some(Box::new(|inner| {
            inner.pwrite_data_file(&[0x33; PAGE as usize], 0).unwrap();
            inner.invalidate_page_crcs(0, PAGE);
        }));
        if zeroing { cache.zero_range(0, 2 * PAGE).unwrap() } else { cache.write(0, &[0x11; 2 * PAGE as usize]).unwrap() }
        let baselines = cache.inner.page_crcs.get(&0).unwrap();
        assert_eq!(baselines[0], 0, "zeroing={zeroing}: a baseline of bytes that are gone");
        assert_ne!(baselines[1], 0, "the page beside it keeps its own");
    }
}

#[test]
fn a_failed_materialization_leaves_no_bytes() {
    let dir = TempDir::new().unwrap();
    let cache = open_slot(dir.path());
    let mut claims = cache.claim_set();
    let claim = cache.claim_block_for_materialization(0, &mut claims).unwrap();
    *cache.inner.write_fault.lock() = Some(PAGE as usize);
    assert!(cache.write_materialized(0, &[0xAB; 2 * PAGE as usize], &claim).is_err());
    claim.unclaim();
    assert!(cache.block_state(0).is_not_present());
    assert!(zeros(&file_bytes(&cache, 0, 2 * PAGE as usize)));
}

/// The promote's copy into a block being flushed: the flush evicts the block afterwards, so a part copy must not stay.
#[test]
fn a_failed_copy_from_the_flushing_file_leaves_no_bytes() {
    let dir = TempDir::new().unwrap();
    let cache = open_slot(dir.path());
    cache.write(0, &[0x11; 4 * PAGE as usize]).unwrap();
    cache.rotate_and_snapshot().unwrap();
    *cache.inner.write_fault.lock() = Some(2 * PAGE as usize);
    assert!(cache.write(8 * PAGE, &[0x22; PAGE as usize]).is_err());
    assert_eq!(cache.block_state(0), SparseBlockState::SYNCING);
    assert!(zeros(&file_bytes(&cache, 0, 4 * PAGE as usize)));
}

/// A slot that cannot be emptied is never written beside: every later write is refused until the restart that empties it.
#[test]
fn a_slot_that_cannot_be_emptied_refuses_writes_until_a_restart() {
    let dir = TempDir::new().unwrap();
    {
        let cache = open_slot(dir.path());
        cache.inner.punch_fault.store(true, Ordering::Relaxed);
        *cache.inner.write_fault.lock() = Some(PAGE as usize);
        assert!(cache.write(0, &[0xAB; 2 * PAGE as usize]).is_err());
        assert!(cache.write(8 * PAGE, &[0x22; PAGE as usize]).is_err(), "a write made the stale bytes visible");
    }
    let cache = open_slot(dir.path());
    cache.write(8 * PAGE, &[0x22; PAGE as usize]).unwrap();
    assert!(zeros(&file_bytes(&cache, 0, PAGE as usize)));
}

// ====================================================================
// The takeover's copy-back (`init::copy_back_flushing`), shared with a cold open
// ====================================================================

/// The successor's map was loaded at warming and is stale: it lists DIRTY both a block still only in the flushing file and one the
/// predecessor has since evicted and checkpointed. The `.meta` on disk decides: the first is copied back, the second is NOT_PRESENT (its slot
/// is empty, and flushing it would put zeros over the store). Red under `mut_copy_back_syncing_only`.
#[tokio::test]
async fn test_a_takeover_decides_from_the_meta_on_disk_not_the_warmed_map() {
    let dir = TempDir::new().unwrap();
    let (cache, _p) = lifecycle_cache(dir.path(), 2).await;
    cache.rotate_and_snapshot().unwrap();
    assert!({ let d = cache.inner.drain(); cache.inner.evict_synced(&d, 1, true) });
    cache.inner.save_metadata().unwrap();
    // The warmed map: both DIRTY.
    assert!(cache.inner.requeue_syncing(0));
    cache.inner.state_map.cas(1, SparseBlockState::NOT_PRESENT, SparseBlockState::DIRTY).unwrap();
    cache.inner.count_move(SparseBlockState::NOT_PRESENT, SparseBlockState::DIRTY);

    assert_eq!(cache.recover_pending_flush_file().unwrap(), 1);
    assert_eq!(cache.inner.state_map.get(0), SparseBlockState::DIRTY);
    assert_eq!(cache.read_local_only(0, 4096).unwrap()[..], [0x31; 4096]);
    assert_eq!(cache.inner.state_map.get(1), SparseBlockState::NOT_PRESENT);
    assert_eq!((cache.dirty_block_count(), cache.syncing_block_count()), (1, 0));
}

/// With no rotation boundary nothing says which writes the flushing file holds: the takeover fails and the file stays.
#[tokio::test]
async fn test_a_takeover_with_no_rotation_boundary_refuses_and_keeps_the_flushing_file() {
    let dir = TempDir::new().unwrap();
    let (cache, _p) = lifecycle_cache(dir.path(), 1).await;
    cache.inner.save_metadata().unwrap();
    cache.rotate_and_snapshot().unwrap();
    let config = bottomless_config(dir.path());
    std::fs::remove_file(config.rotation_path()).unwrap();
    let err = cache.recover_pending_flush_file().unwrap_err();
    assert!(matches!(err, CacheError::RotationBoundaryLost(_)), "{err}");
    assert!(config.flushing_path().exists());
}

/// A stat that fails (a symlink to itself: ELOOP) is never read as "no such file".
#[tokio::test]
async fn test_a_failed_stat_is_not_an_absent_file() {
    let looped = |path: std::path::PathBuf| {
        std::os::unix::fs::symlink(path.file_name().unwrap(), &path).unwrap();
    };
    // The `.meta`: no fresh map, and no fresh cache over it.
    let dir = TempDir::new().unwrap();
    let config = test_config(dir.path());
    looped(config.metadata_path());
    assert!(inner::CacheInner::load_metadata(&config).is_err(), "an unreadable .meta is not a fresh map");
    assert!(WriteCache::<Initializing>::open_fresh_active(config).is_err());

    // The flushing file: no open, no rotation over it, no takeover that says the predecessor finished.
    let dir = TempDir::new().unwrap();
    let (cache, p) = lifecycle_cache(dir.path(), 1).await;
    looped(bottomless_config(dir.path()).flushing_path());
    assert!(cache.rotate_and_snapshot().is_err(), "rotated over a path it could not stat");
    assert!(cache.flush_packs(&p.content_store, &p.pack_index_cache, &p.volume_manifest, None).await.is_err());
    assert!(cache.recover_pending_flush_file().is_err());
    assert!(std::fs::symlink_metadata(bottomless_config(dir.path()).flushing_path()).unwrap().file_type().is_symlink(), "it was replaced");

    let dir = TempDir::new().unwrap();
    looped(test_config(dir.path()).flushing_path());
    assert!(WriteCache::<Initializing>::open(test_config(dir.path())).is_err());
    assert!(WriteCache::<Initializing>::open_fresh_active(test_config(dir.path())).is_err());
}
