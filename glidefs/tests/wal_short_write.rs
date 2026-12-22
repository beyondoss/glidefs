//! A record acknowledged behind what a short WAL append (a full disk, a quota) left is read back.
//!
//! The short write is Linux's own: `RLIMIT_FSIZE` ends a write at the limit. The limit and the handoff flag are process-global, so these
//! tests run one at a time and have a test binary to themselves.

use glidefs::block::state::{Active, Initializing};
use glidefs::block::write_cache::{WriteCache, WriteCacheConfig, set_successor_passive};

const BLOCK: usize = 4096;
static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn config(dir: &std::path::Path) -> WriteCacheConfig {
    WriteCacheConfig { cache_dir: dir.to_path_buf(), device_name: "v".to_string(), device_size: 1024 * 1024, block_size: BLOCK }
}

async fn open(dir: &std::path::Path) -> WriteCache<Active> {
    WriteCache::<Initializing>::open(config(dir)).unwrap().finish_recovery().await.unwrap()
}

fn fsize_limit(bytes: libc::rlim_t) -> libc::rlim_t {
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: `limit` is a valid rlimit for both calls, and ignoring SIGXFSZ makes a write past the limit an error rather than a kill.
    unsafe {
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
        assert_eq!(libc::getrlimit(libc::RLIMIT_FSIZE, &mut limit), 0);
        let was = limit.rlim_cur;
        limit.rlim_cur = bytes;
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &limit), 0);
        was
    }
}

/// Enough records that the WAL is longer than block 0's end in the data file, then one append cut 10 bytes into its record.
async fn cut_one_append_short(dir: &std::path::Path) -> WriteCache<Active> {
    let cache = open(dir).await;
    for block in 1..=200u64 {
        cache.write(block * BLOCK as u64, &[1; BLOCK]).unwrap();
    }
    let wal = dir.join("v.wal");
    let whole = std::fs::metadata(&wal).unwrap().len();
    let was = fsize_limit(whole + 10);
    let short = cache.write(0, &[2; BLOCK]);
    fsize_limit(was);
    assert!(short.is_err(), "the append that ended short was acknowledged");
    assert_eq!(std::fs::metadata(&wal).unwrap().len(), whole + 10, "the write did not end short");
    cache
}

/// The daemon killed and started again in the same boot.
async fn read_after_restart(dir: &std::path::Path, block: u64) -> u8 {
    open(dir).await.read_local_only(block * BLOCK as u64, BLOCK).unwrap()[0]
}

#[tokio::test]
async fn a_write_acknowledged_after_a_short_append_survives_a_restart() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::TempDir::new().unwrap();
    let cache = cut_one_append_short(dir.path()).await;
    cache.write(201 * BLOCK as u64, &[3; BLOCK]).unwrap();
    drop(cache);
    assert_eq!(read_after_restart(dir.path(), 201).await, 3);
}

/// Two appends cut short one after the other, 20 bytes each: together more than a record, and neither acknowledged. The write behind them is
/// read back, and so is the volume when nothing follows them.
#[tokio::test]
async fn two_short_appends_in_a_row_lose_and_refuse_nothing() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    for write_after in [true, false] {
        let dir = tempfile::TempDir::new().unwrap();
        let cache = open(dir.path()).await;
        for block in 1..=200u64 {
            cache.write(block * BLOCK as u64, &[1; BLOCK]).unwrap();
        }
        let wal = dir.path().join("v.wal");
        for _ in 0..2 {
            let whole = std::fs::metadata(&wal).unwrap().len();
            let was = fsize_limit(whole + 20);
            let short = cache.write(0, &[2; BLOCK]);
            fsize_limit(was);
            assert!(short.is_err(), "the append that ended short was acknowledged");
            assert_eq!(std::fs::metadata(&wal).unwrap().len(), whole + 20, "the write did not end short");
        }
        if write_after {
            cache.write(201 * BLOCK as u64, &[3; BLOCK]).unwrap();
        }
        drop(cache);
        let block = if write_after { 201 } else { 200 };
        assert_eq!(read_after_restart(dir.path(), block).await, if write_after { 3 } else { 1 });
    }
}

#[tokio::test]
async fn a_successors_write_behind_a_short_append_survives_a_restart() {
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::TempDir::new().unwrap();
    // The predecessor dies with the part of a record at the end of the file.
    drop(cut_one_append_short(dir.path()).await);
    set_successor_passive(true);
    let cache = open(dir.path()).await;
    cache.replay_wal_tail().unwrap();
    set_successor_passive(false);
    cache.write(201 * BLOCK as u64, &[3; BLOCK]).unwrap();
    drop(cache);
    assert_eq!(read_after_restart(dir.path(), 201).await, 3);
}
