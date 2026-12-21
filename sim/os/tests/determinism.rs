//! The ground everything else stands on: a run is a function of its seed. Each scenario runs in its own OS process, twice per seed; the two reports
//! must be identical, and different seeds must reach different interleavings (or the scheduler explores nothing).
use simos::{Config, Proc};
use std::process::Command;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

type Scenario = fn() -> String;
const SCENARIOS: &[(&str, Scenario)] = &[("threads", threads), ("parking_lot", parking), ("tokio", tokio_runtime), ("rayon", rayon_pool), ("kill", kill_a_proc), ("glidefs", glidefs_router)];

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if let [_, flag, name, seed] = args.as_slice()
        && flag == "--child"
    {
        let f = SCENARIOS.iter().find(|(n, _)| n == name).expect("scenario").1;
        let (out, report) = simos::run(Config { seed: seed.parse().expect("seed"), preempt_one_in: 2 }, f);
        println!("{out} {report:?}");
        std::process::exit(0);
    }
    let run = |name: &str, seed: u64| {
        let o = Command::new("setarch").args(["-R"]).arg(&args[0]).args(["--child", name, &seed.to_string()]).output().expect("spawn");
        assert!(o.status.success(), "{name} seed {seed}: {}\n{}", o.status, String::from_utf8_lossy(&o.stderr));
        String::from_utf8(o.stdout).expect("utf8")
    };
    let seeds: u64 = std::env::var("SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(20);
    let mut failed = false;
    for (name, _) in SCENARIOS {
        let t = Instant::now();
        let mut seen = std::collections::HashSet::new();
        let mut same = 0;
        for seed in 0..seeds {
            let (a, b) = (run(name, seed), run(name, seed));
            if a == b { same += 1 } else { println!("  {name} seed {seed} differs:\n    {a}    {b}") }
            if seed == 0 { println!("  {name}: {}", a.trim()) }
            seen.insert(a.split(" Report").next().expect("split").to_string());
        }
        // `glidefs` has one right answer; every other scenario prints an order the schedule decides.
        let ok = same == seeds && (*name == "glidefs" || seen.len() as u64 > seeds / 2);
        failed |= !ok;
        println!("test {name} ... {} ({same}/{seeds} seeds repeat, {} distinct outcomes, {:?} per run)", if ok { "ok" } else { "FAILED" }, seen.len(), t.elapsed() / (2 * seeds as u32));
    }
    println!("test result: {}", if failed { "FAILED" } else { "ok" });
    std::process::exit(i32::from(failed));
}

/// std threads, a contended mutex, a condvar and an hour of sleep.
fn threads() -> String {
    let log = Arc::new((Mutex::new(String::new()), Condvar::new()));
    let hs: Vec<_> = ('a'..='d')
        .map(|c| {
            let log = Arc::clone(&log);
            std::thread::spawn(move || {
                for _ in 0..4 {
                    std::thread::sleep(Duration::from_secs(225));
                    log.0.lock().unwrap().push(c);
                    log.1.notify_all();
                }
            })
        })
        .collect();
    let mut g = log.0.lock().unwrap();
    while g.len() < 16 {
        g = log.1.wait_timeout(g, Duration::from_secs(60)).unwrap().0;
    }
    let s = g.clone();
    drop(g);
    hs.into_iter().for_each(|h| h.join().unwrap());
    s
}

fn parking() -> String {
    let m = Arc::new((parking_lot::RwLock::new(String::new()), parking_lot::Mutex::new(0), parking_lot::Condvar::new()));
    let hs: Vec<_> = ('a'..='d')
        .map(|c| {
            let m = Arc::clone(&m);
            std::thread::spawn(move || {
                for _ in 0..4 {
                    let mut g = m.0.write();
                    std::thread::sleep(Duration::from_millis(1)); // asleep with the lock held: the others contend
                    g.push(c);
                    drop(g);
                    *m.1.lock() += 1;
                    m.2.notify_all();
                }
            })
        })
        .collect();
    let mut n = m.1.lock();
    while *n < 16 {
        m.2.wait_for(&mut n, Duration::from_millis(3));
    }
    drop(n);
    hs.into_iter().for_each(|h| h.join().unwrap());
    let s = m.0.read().clone();
    s
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn tokio_runtime() -> String {
    runtime().block_on(async {
        let log = Arc::new(parking_lot::Mutex::new(String::new()));
        let mut set = tokio::task::JoinSet::new();
        for c in 'a'..='d' {
            let log = Arc::clone(&log);
            set.spawn(async move {
                for i in 0..4u64 {
                    tokio::time::sleep(Duration::from_secs(rand::random::<u64>() % 600)).await;
                    let l = Arc::clone(&log);
                    tokio::task::spawn_blocking(move || l.lock().push(c)).await.unwrap();
                    let slow = tokio::time::sleep(Duration::from_millis(10 + i));
                    tokio::select! { () = slow => {} () = tokio::time::sleep(Duration::from_millis(12)) => log.lock().push('!') }
                }
            });
        }
        while set.join_next().await.is_some() {}
        let s = log.lock().clone();
        s
    })
}

fn rayon_pool() -> String {
    use rayon::prelude::*;
    let order = Mutex::new(Vec::new());
    let sum: u64 = (0..64u64).into_par_iter().map(|i| { order.lock().unwrap().push(i); std::thread::yield_now(); i }).sum();
    format!("{sum} {:?}", &order.lock().unwrap()[..8])
}

/// A killed process stops where it is: its drop glue does not run, and the world goes on.
fn kill_a_proc() -> String {
    struct Loud(Arc<Mutex<u64>>);
    impl Drop for Loud {
        fn drop(&mut self) {
            *self.0.lock().unwrap() = u64::MAX;
        }
    }
    let n = Arc::new(Mutex::new(0u64));
    let m = Arc::clone(&n);
    simos::spawn_in(Proc(1), move || {
        let loud = Loud(m);
        loop {
            std::thread::sleep(Duration::from_millis(1));
            *loud.0.lock().unwrap() += 1;
        }
    });
    std::thread::sleep(Duration::from_millis(5 + simos::random() % 50));
    simos::kill(Proc(1));
    let at_death = *n.lock().unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(*n.lock().unwrap(), at_death, "a killed process kept running");
    assert_ne!(at_death, u64::MAX, "a killed process ran a destructor");
    format!("{at_death}")
}

/// The production router, unmodified: create, write, flush, snapshot, read back.
fn glidefs_router() -> String {
    use glidefs::block::{base_cache::DEFAULT_BASE_CACHE_BYTES, cache::SimpleBlockCache, router::{ExportRouter, RouterConfig}};
    use object_store::{ObjectStore, memory::InMemory};
    let dir = tempfile::tempdir().unwrap();
    runtime().block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let r = ExportRouter::new(RouterConfig {
            object_store: Arc::clone(&store),
            db_path: "test".into(),
            cache_dir: dir.path().to_path_buf(),
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(16 << 20)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: glidefs::block::pack::DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 100,
            base_cache_bytes: DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .expect("router");
        r.create_export(serde_json::from_str(r#"{"name":"vol","size_gb":0.01}"#).expect("config"), false, None, None).await.expect("create");
        let h = r.get_handler("vol").await.expect("handler");
        for i in 0..8u64 {
            h.write(i * 128 * 1024, &vec![i as u8 + 1; 128 * 1024], false).await.expect("write");
        }
        let snap = r.snapshot_export("vol", None).await.expect("snapshot").sequence;
        for i in 0..8u64 {
            assert!(h.read(i * 128 * 1024, 128 * 1024).await.expect("read").iter().all(|b| *b == i as u8 + 1), "block {i}");
        }
        format!("snap {snap}")
    })
}
