//! Before/after bench for `router.register_device(name, "ublk")` under concurrency (#238: the add no longer holds `router.ublk_server`).
//! Public API only, so the same file runs against main and the branch. Run with `--ignored --nocapture`; needs root and /dev/ublk-control
//! (fails, never skips, when either is missing). Prints `BENCH` lines:
//!   * `conc N`: 30 rounds of N concurrent adds on fresh exports; per-add p50/p95 and per-round makespan p50/p95.
//!   * `scan`: concurrent adds (waves of 16) until `BENCH_MAX` live devices; per bucket of 32 adds, p50/p95; the stall is the first bucket whose
//!     p50 exceeds 3x the first bucket's p50, or the first refused add.
#![cfg(all(target_os = "linux", feature = "ublk"))]

use std::sync::Arc;
use std::time::{Duration, Instant};

use glidefs::block::cache::{BlockCache, SimpleBlockCache};
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::config::ExportConfig;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use tempfile::TempDir;

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[(((v.len() - 1) as f64) * p).round() as usize]
}

async fn router() -> (Arc<ExportRouter>, TempDir) {
    let cache_dir = TempDir::new().unwrap();
    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
    let r = ExportRouter::new(RouterConfig {
        object_store: s3,
        db_path: "ublk-bench".to_string(),
        cache_dir: cache_dir.path().to_path_buf(),
        block_size: 4096,
        clean_cache,
        pack_index_cache: None,
        max_s3_uploads: 8,
        max_s3_downloads: 16,
        default_flush_threshold: glidefs::block::pack::DEFAULT_FLUSH_THRESHOLD,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 8192,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .expect("router");
    (Arc::new(r), cache_dir)
}

async fn create(r: &ExportRouter, name: &str) {
    let config = ExportConfig {
        name: name.to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    r.create_export(config, false, None, None)
        .await
        .expect("create_export");
}

async fn timed_add(r: Arc<ExportRouter>, name: String) -> (f64, bool) {
    let t = Instant::now();
    let res = r.register_device(&name, "ublk").await;
    if let Err(e) = &res {
        eprintln!("BENCH add {name} refused: {e}");
    }
    (t.elapsed().as_secs_f64() * 1000.0, res.is_ok())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn ublk_add_bench() {
    assert!(
        std::path::Path::new("/dev/ublk-control").exists(),
        "/dev/ublk-control absent"
    );
    assert_eq!(unsafe { libc::geteuid() }, 0, "not root");
    for n in [1usize, 16, 64] {
        let (mut adds, mut spans) = (Vec::new(), Vec::new());
        for round in 0..30 {
            // A fresh router per round: its shutdown takes the round's devices down (a device holds its export's handler, so an export cannot be
            // detached under it), and every round starts from an empty server.
            let (r, _dir) = router().await;
            let names: Vec<String> = (0..n).map(|i| format!("c{n}-{round}-{i}")).collect();
            for nm in &names {
                create(&r, nm).await;
            }
            let t = Instant::now();
            let hs: Vec<_> = names
                .iter()
                .map(|nm| tokio::spawn(timed_add(Arc::clone(&r), nm.clone())))
                .collect();
            for h in hs {
                let (ms, ok) = h.await.unwrap();
                assert!(ok, "add failed in conc {n}");
                adds.push(ms);
            }
            spans.push(t.elapsed().as_secs_f64() * 1000.0);
            let _ = r.shutdown().await;
        }
        eprintln!(
            "BENCH conc {n} rounds 30 adds {} add_p50_ms {:.1} add_p95_ms {:.1} round_p50_ms {:.1} round_p95_ms {:.1}",
            adds.len(),
            pct(&mut adds.clone(), 0.5),
            pct(&mut adds.clone(), 0.95),
            pct(&mut spans.clone(), 0.5),
            pct(&mut spans.clone(), 0.95)
        );
    }
    // Scan: waves of 16 concurrent adds on pre-created exports, until BENCH_MAX live devices or a refusal.
    let (r, _dir) = router().await;
    let max: usize = std::env::var("BENCH_MAX")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1024);
    let deadline = Instant::now() + Duration::from_secs(1500);
    let mut lat: Vec<f64> = Vec::new();
    let mut live: Vec<String> = Vec::new();
    let mut refused_at = None;
    'scan: while live.len() < max && Instant::now() < deadline {
        let base = live.len();
        let names: Vec<String> = (0..16).map(|i| format!("s{}", base + i)).collect();
        for nm in &names {
            create(&r, nm).await;
        }
        let hs: Vec<_> = names
            .iter()
            .map(|nm| tokio::spawn(timed_add(Arc::clone(&r), nm.clone())))
            .collect();
        for (h, nm) in hs.into_iter().zip(&names) {
            let (ms, ok) = h.await.unwrap();
            if ok {
                lat.push(ms);
                live.push(nm.clone());
            } else if refused_at.is_none() {
                refused_at = Some(live.len());
            }
        }
        if refused_at.is_some() {
            break 'scan;
        }
    }
    let mut first = f64::NAN;
    let mut stall = None;
    for (i, b) in lat.chunks(32).enumerate() {
        if b.len() < 32 {
            break;
        }
        let (p50, p95) = (pct(&mut b.to_vec(), 0.5), pct(&mut b.to_vec(), 0.95));
        if i == 0 {
            first = p50;
        } else if stall.is_none() && p50 > 3.0 * first {
            stall = Some(i * 32);
        }
        eprintln!(
            "BENCH scan devices {}..{} add_p50_ms {p50:.1} add_p95_ms {p95:.1}",
            i * 32,
            i * 32 + 32
        );
    }
    eprintln!(
        "BENCH scan live {} refused_at {:?} stall_at {:?}",
        live.len(),
        refused_at,
        stall
    );
    let _ = r.shutdown().await;
}
