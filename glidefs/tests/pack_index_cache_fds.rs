//! A PackIndexCache costs O(1) fds whatever its SSD capacity, and gives every fd back when
//! it is dropped. Own test binary = own process, so /proc/self/fd is not perturbed by other tests.
#![cfg(target_os = "linux")]

use glidefs::block::pack_index_cache::PackIndexCache;

/// The tests count this process's fds, so they must not overlap (the harness runs them in parallel).
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").unwrap().count()
}

async fn until_back_to(base: usize) -> usize {
    let t = std::time::Instant::now();
    while fds() > base && t.elapsed().as_secs() < 20 {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    fds()
}

/// The production default (2 GiB SSD tier) is the shape that cost 128 fds under foyer's FsDevice.
async fn open_default(dir: &std::path::Path) -> PackIndexCache {
    PackIndexCache::open(dir).await.expect("open")
}

/// (a) Leak property: after one warm-up cycle (one-off process state such as a runtime's epoll
/// fd), N open+drop cycles return to the baseline fd count exactly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_and_drop_cycles_return_to_the_baseline_exactly() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    drop(open_default(dir.path()).await);
    // Let the warm-up closer finish before taking the baseline.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let base = fds();
    let t0 = threads();
    for _ in 0..20 {
        drop(open_default(dir.path()).await);
    }
    let end = until_back_to(base).await;
    eprintln!(
        "FDCOUNT 20 cycles: fds {base}->{end}, threads {t0}->{}",
        threads()
    );
    assert_eq!(end, base, "20 open+drop cycles leaked fds");
}

/// (b) N caches open at once cost at most N x one cache's fds (measured here, same process)
/// plus a small constant, whatever the I/O engine or CPU count. A per-16 MiB-block cost
/// (128 fds per 2 GiB cache) fails this.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn n_open_caches_cost_n_times_one() {
    let _serial = SERIAL.lock().await;
    const N: usize = 8;
    let dirs: Vec<_> = (0..=N).map(|_| tempfile::tempdir().unwrap()).collect();
    // Warm-up so one-off process state is not charged to the single cache.
    drop(open_default(dirs[0].path()).await);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let f0 = fds();
    let one = open_default(dirs[0].path()).await;
    let per = fds() - f0;
    drop(one);
    until_back_to(f0).await;
    let mut held = Vec::new();
    for d in &dirs[1..] {
        held.push(open_default(d.path()).await);
    }
    let all = fds() - f0;
    eprintln!("FDCOUNT one cache {per} fds; {N} caches {all} fds");
    assert!(
        all <= N * per + 8,
        "{N} caches hold {all} fds, one holds {per}"
    );
    assert!(
        per <= 32,
        "one cache holds {per} fds: the SSD tier must not cost one fd per block"
    );
    drop(held);
    assert!(
        until_back_to(f0).await <= f0,
        "dropping {N} caches kept fds"
    );
}

/// The drop must close (flush) the cache, not only shut its runtime down: an entry inserted
/// just before the drop is read back from the SSD tier by the next open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_flushes_the_ssd_tier() {
    let _serial = SERIAL.lock().await;
    use glidefs::block::pack::PackIndexEntry;
    let dir = tempfile::tempdir().unwrap();
    let f0 = fds();
    let pack_id: u64 = 0x5eed_1234;
    let entries = [PackIndexEntry {
        hash: glidefs::block::block_map::Blake3Hash::from_bytes([7; 16]),
        chunk_offset: 3,
        offset: 3000,
        comp_length: 65536,
    }];
    let c = PackIndexCache::open_with_sizes(dir.path(), 1 << 20, 64 << 20, false, false)
        .await
        .unwrap();
    c.insert_entries(glidefs::block::pack_ref::PackRef::Chunk(pack_id), &entries);
    drop(c);
    // The closer thread shuts the runtime down only after the close: the fds are back then.
    until_back_to(f0).await;
    let c = PackIndexCache::open_with_sizes(dir.path(), 1 << 20, 64 << 20, false, false)
        .await
        .unwrap();
    let got = c
        .get_entries(glidefs::block::pack_ref::PackRef::Chunk(pack_id))
        .await
        .expect("the dropped cache flushed its entry to the SSD tier");
    assert_eq!(got.len(), 1);
}
