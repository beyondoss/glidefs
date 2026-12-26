//! A daemon restart is not a power loss (`durability::open_trust`). The first test kills a real process; the others reopen in this one, which
//! the cache cannot tell apart: it goes by the boot id its `.boot` record holds. A power loss is another boot's id in that record.

#![cfg(feature = "test-utils")]

use std::path::Path;

use glidefs::block::local_sync::SyncOf;
use glidefs::block::state::{Active, Initializing};
use glidefs::block::write_cache::{WriteCache, WriteCacheConfig};

const BLOCK: usize = 4096;
const CHILD: &str = "GLIDEFS_RESTART_CHILD";

fn config(dir: &Path) -> WriteCacheConfig {
    WriteCacheConfig { cache_dir: dir.to_path_buf(), device_name: "v".to_string(), device_size: 1024 * 1024, block_size: BLOCK }
}

async fn open(dir: &Path) -> WriteCache<Active> {
    WriteCache::<Initializing>::open(config(dir)).unwrap().finish_recovery().await.unwrap()
}

/// The next open is another boot's: with no record, the running boot is not named.
fn power_cycle(dir: &Path) {
    std::fs::remove_file(dir.join("v.boot")).unwrap();
}

fn holds(cache: &WriteCache<Active>, block: usize, byte: u8) {
    assert_eq!(cache.read_local_only((block * BLOCK) as u64, BLOCK).unwrap(), vec![byte; BLOCK], "block {block}");
}

/// The child half of the kill test: two flushed writes, an unflushed one and an unflushed trim, then `SIGKILL` with the cache open.
#[tokio::test]
async fn child_writes_and_is_killed() {
    let Ok(dir) = std::env::var(CHILD) else { return };
    let cache = open(Path::new(&dir)).await;
    cache.write(0, &[0xAA; BLOCK]).unwrap();
    cache.write(2 * BLOCK as u64, &[0xCC; BLOCK]).unwrap();
    cache.flush().unwrap();
    cache.write(BLOCK as u64, &[0xBB; BLOCK]).unwrap();
    cache.zero_range(2 * BLOCK as u64, BLOCK as u64).unwrap();
    // SAFETY: raising a signal in this process.
    unsafe { libc::raise(libc::SIGKILL) };
}

/// Red before this rule: the reopen dropped the unflushed write, and the FLUSH that followed was acknowledged without it.
#[tokio::test]
async fn an_unflushed_write_survives_a_killed_process_and_the_next_flush_covers_it() {
    let dir = tempfile::TempDir::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_writes_and_is_killed"])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    assert_eq!(std::os::unix::process::ExitStatusExt::signal(&status), Some(libc::SIGKILL), "{status}");

    let cache = open(dir.path()).await;
    assert_eq!(cache.dirty_block_count(), 3, "every write is replayed");
    holds(&cache, 1, 0xBB);
    holds(&cache, 2, 0);
    cache.flush().unwrap();
    drop(cache);
    power_cycle(dir.path());
    let cache = open(dir.path()).await;
    assert_eq!(cache.dirty_block_count(), 3, "the FLUSH after the restart made the write durable");
    holds(&cache, 1, 0xBB);
    holds(&cache, 2, 0);
}

/// Another boot keeps today's rule: only what a durable marker covers.
#[tokio::test]
async fn after_a_power_loss_only_what_a_marker_covers_is_replayed() {
    let dir = tempfile::TempDir::new().unwrap();
    let cache = open(dir.path()).await;
    cache.write(0, &[0xAA; BLOCK]).unwrap();
    cache.flush().unwrap();
    cache.write(BLOCK as u64, &[0xBB; BLOCK]).unwrap();
    drop(cache);
    power_cycle(dir.path());
    assert_eq!(open(dir.path()).await.dirty_block_count(), 1);
}

/// Red before this rule: a data sync fails, the daemon restarts, the open rewrites the WAL, its sync succeeds because the kernel marked the pages
/// clean, and a marker claims the records; the next FLUSH is acknowledged too.
#[tokio::test]
async fn a_restart_after_a_failed_sync_claims_nothing() {
    let dir = tempfile::TempDir::new().unwrap();
    let cache = open(dir.path()).await;
    cache.write(0, &[0xAA; BLOCK]).unwrap();
    cache.flush().unwrap();
    cache.write(BLOCK as u64, &[0xBB; BLOCK]).unwrap();
    cache.fail_next_sync(SyncOf::Data);
    cache.flush().unwrap_err();
    drop(cache);

    for _ in 0..2 {
        let cache = open(dir.path()).await;
        assert!(cache.local_sync_failed(), "the restart remembers the failure");
        assert_eq!(cache.dirty_block_count(), 2, "reads and a drain still have both writes");
        holds(&cache, 1, 0xBB);
        cache.flush().unwrap_err();
        cache.write(BLOCK as u64, &[0xBB; BLOCK]).unwrap();
        cache.flush().unwrap_err();
    }

    power_cycle(dir.path());
    let cache = open(dir.path()).await;
    assert!(!cache.local_sync_failed(), "a new boot reads what the disk holds");
    assert_eq!(cache.dirty_block_count(), 1, "no marker was appended over the records after the failure");
    holds(&cache, 0, 0xAA);
}

/// A record that does not read back after a failed sync may be one the disk never got: the open refuses.
#[tokio::test]
async fn after_a_failed_sync_a_torn_record_refuses_the_open() {
    use std::io::Write;
    let dir = tempfile::TempDir::new().unwrap();
    let cache = open(dir.path()).await;
    cache.write(0, &[0xAA; BLOCK]).unwrap();
    cache.fail_next_sync(SyncOf::Data);
    cache.flush().unwrap_err();
    drop(cache);
    std::fs::OpenOptions::new().append(true).open(dir.path().join("v.wal")).unwrap().write_all(&[0u8; 36]).unwrap();
    let err = WriteCache::<Initializing>::open(config(dir.path())).err().expect("refused");
    assert!(err.to_string().contains("refusing to open"), "{err}");
    power_cycle(dir.path());
    assert!(WriteCache::<Initializing>::open(config(dir.path())).is_ok());
}
