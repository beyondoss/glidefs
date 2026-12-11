//! A PackIndexCache costs O(1) fds whatever its SSD capacity, and gives every fd back when
//! it is dropped. Own test binary = own process, so /proc/self/fd is not perturbed by other tests.
#![cfg(target_os = "linux")]

use glidefs::block::pack_index_cache::PackIndexCache;

fn fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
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
    let f0 = fds();
    // The production default: 2 GiB SSD tier (128 fds under foyer's FsDevice).
    let c = PackIndexCache::open(dir.path()).await.unwrap();
    let f1 = fds();
    eprintln!("FDCOUNT one open: fds {f0}->{f1} (+{})", f1 - f0);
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
    eprintln!("FDCOUNT 20 cycles: fds {warm}->{end}");
    assert!(end <= warm, "20 open+drop cycles leaked fds: {warm} -> {end}");
}
