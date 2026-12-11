//! A PackIndexCache costs O(1) fds whatever its SSD capacity, and gives every fd back when
//! it is dropped. Own test binary = own process, so /proc/self/fd is not perturbed by other tests.
#![cfg(target_os = "linux")]

use glidefs::block::pack_index_cache::PackIndexCache;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_costs_constant_fds_and_drop_returns_them() {
    let dir = tempfile::tempdir().unwrap();
    let (f0, t0) = (fds(), threads());
    // The production default: 2 GiB SSD tier (128 fds under foyer's FsDevice).
    let c = PackIndexCache::open(dir.path()).await.unwrap();
    let f1 = fds();
    eprintln!("FDCOUNT one open: fds {f0}->{f1} (+{}), threads {t0}->{} (+{})", f1 - f0, threads(), threads() - t0);
    assert!(f1 - f0 <= 8, "one cache holds {} fds", f1 - f0);
    drop(c);
    // The first open may start one-off process state (a runtime's epoll fd); measure leaks after it.
    let warm = until_back_to(f0).await;
    eprintln!("FDCOUNT after drop: fds {warm} (net {})", warm as i64 - f0 as i64);
    assert!(warm <= f0 + 1, "drop kept {} fds", warm - f0);

    for _ in 0..20 {
        let c = PackIndexCache::open(dir.path()).await.expect("open");
            drop(c);
    }
    let end = until_back_to(warm).await;
    eprintln!("FDCOUNT 20 cycles: fds {warm}->{end}, threads {t0}->{}", threads());
    assert!(end <= warm, "20 open+drop cycles leaked fds: {warm} -> {end}");
}

/// The drop must close (flush) the cache, not only shut its runtime down: an entry inserted
/// just before the drop is read back from the SSD tier by the next open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_flushes_the_ssd_tier() {
    use glidefs::block::pack::PackIndexEntry;
    let dir = tempfile::tempdir().unwrap();
    let f0 = fds();
    let pack_id: u64 = 0x5eed_1234;
    let entries = [PackIndexEntry { hash: glidefs::block::block_map::Blake3Hash::from_bytes([7; 16]), chunk_offset: 3, offset: 3000, comp_length: 65536 }];
    let c = PackIndexCache::open_with_sizes(dir.path(), 1 << 20, 64 << 20, false, false).await.unwrap();
    c.insert_entries(pack_id, &entries);
    drop(c);
    // The closer thread shuts the runtime down only after the close: the fds are back then.
    until_back_to(f0).await;
    let c = PackIndexCache::open_with_sizes(dir.path(), 1 << 20, 64 << 20, false, false).await.unwrap();
    let got = c.get_entries(pack_id).await.expect("the dropped cache flushed its entry to the SSD tier");
    assert_eq!(got.len(), 1);
}
