//! The ground everything else stands on. Three kinds of test, each run in OS processes of its own (one simulation per process):
//! a scenario must repeat, event for event, under every seed, and different seeds must reach different interleavings (or nothing is explored);
//! a run that must not go on must end with the verdict that says why; and each schedule must find the order bugs it is there to find.
use simos::{Config, Disk, Proc, Schedule};
use std::cell::UnsafeCell;
use std::fs::File;
use std::io::{ErrorKind, IoSlice, IoSliceMut, Write};
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};

const RANDOM: Schedule = Schedule::Random { one_in: 2 };
const PCT: Schedule = Schedule::Pct { depth: 3 };

struct Scenario {
    name: &'static str,
    run: fn() -> String,
    /// Whether the outcome it prints depends on the schedule. A scenario with one right answer only has to repeat.
    varies: bool,
}

macro_rules! scenarios {
    ($($name:ident: $varies:literal),* $(,)?) => { &[$(Scenario { name: stringify!($name), run: $name, varies: $varies }),*] };
}

/// Every one repeats; its asserts hold under every schedule.
const SCENARIOS: &[Scenario] = scenarios![
    threads: true, parking: true, tokio_runtime: true, rayon_pool: true, tokio_fs: true, notify: true, rwlock: false, timers_under_load: true,
    in_place: true, two_spawners: true, wake_order: false, kill_a_proc: true, kill_every_wait: true, kill_self: false, stall_a_proc: false,
    detached: true, failed_create: false, older_doors: true, yield_spin: true, silent_spin: false, behind_a_chain: true, many_threads: false, parked_memory: false, glidefs_router: false,
    machine_facts: false,
    tcp_echo: true, tcp_large: true, tcp_refused: false, tcp_peer_killed: true, tcp_rebind: false, tcp_abort: false, kill_closes_files: false,
    unix_echo: true, unix_names: false,
    process_table: false, process_ends: false, own_roots: false, proc_self_fd: false,
    c_condvar: true, c_timedwait: false, rocks: false,
];

/// A run that cannot go on: how it ends, and what it says.
const VERDICTS: &[(&str, fn() -> String, Ending, &[&str])] = &[
    ("deadlock", deadlock, Ending::Exit(simos::EXIT_HANG), &["asleep", "\"main\" of Proc(0)", "\"holder\" of Proc(7)", "Futex"]),
    ("join_killed", join_killed, Ending::Exit(simos::EXIT_HANG), &["joins"]),
    ("killed_while_joined", killed_while_joined, Ending::Exit(simos::EXIT_HANG), &["joins a thread of killed Proc(1)"]),
    ("stalled_for_ever", stalled_for_ever, Ending::Exit(simos::EXIT_HANG), &["\"sleeper\" of Proc(1): Ready (stalled)"]),
    ("stuck", stuck, Ending::Exit(simos::EXIT_STUCK), &["\"stuck\"", "without reaching a preemption point"]),
    ("too_long", too_long, Ending::Exit(simos::EXIT_LIMIT), &["passed the limit"]),
    ("machine_full", machine_full, Ending::Exit(simos::EXIT_FULL), &["the machine's own filesystem is full"]),
    ("refused_poll", refused_poll, Ending::Abort, &["made poll,"]),
    ("refused_exit", refused_exit, Ending::Abort, &["made exit,"]),
    ("unknown_syscall", unknown_syscall, Ending::Abort, &["syscall number 39"]),
    ("refused_realpath", refused_realpath, Ending::Abort, &["made realpath,"]),
    ("refused_readlink", refused_readlink, Ending::Abort, &["made readlink,"]),
    ("refused_address", refused_address, Ending::Abort, &["made connect of family 2 address 10.0.0.1,"]),
    ("refused_under_a_root", refused_under_a_root, Ending::Abort, &["made truncate on a node with a root,"]),
];

#[derive(Clone, Copy)]
enum Ending {
    Exit(i32),
    Abort,
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if let [_, flag, name, seed, schedule, trace] = args.as_slice()
        && flag == "--child"
    {
        child(name, seed.parse().expect("seed"), schedule, trace);
    }
    // Every child inherits it, and starts once instead of twice.
    simos::fix_layout();
    let seeds: u64 = std::env::var("SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(200);
    let mut failed = false;
    let mut report = |name: &str, result: Result<String, String>| match result {
        Ok(note) => println!("test {name} ... ok ({note})"),
        Err(why) => {
            println!("test {name} ... FAILED\n{why}");
            failed = true;
        }
    };
    for s in SCENARIOS {
        // A run of it is seconds of real time, not milliseconds.
        let seeds = if matches!(s.name, "behind_a_chain" | "rocks") { seeds.min(20) } else { seeds };
        for schedule in [RANDOM, PCT] {
            report(&format!("{} {schedule:?}", s.name), repeats(s, schedule, seeds));
        }
    }
    report("the_comparison_sees_a_leak", sees_a_leak());
    for (name, _, ending, says) in VERDICTS {
        report(name, verdict(name, *ending, says));
    }
    report("a_run_fixes_its_own_layout", fixes_its_layout());
    report("the_machines_numbers_stay_out_of_the_heap", machine_numbers());
    for depth in [2, 3] {
        report(&format!("order_bug_of_depth_{depth}"), order_bug(depth));
    }
    speed();
    println!("test result: {}", if failed { "FAILED" } else { "ok" });
    std::process::exit(i32::from(failed));
}

fn child(name: &str, seed: u64, schedule: &str, trace: &str) -> ! {
    if name == "machine_full" {
        let full = std::fs::OpenOptions::new().write(true).open("/dev/full").expect("/dev/full");
        // SAFETY: two descriptors this process owns.
        assert_eq!(unsafe { libc::dup2(std::os::fd::AsRawFd::as_raw_fd(&full), 0) }, 0);
    }
    let schedule = match schedule.split_once(':') {
        Some(("random", n)) => Schedule::Random { one_in: n.parse().expect("one_in") },
        Some(("pct", d)) => Schedule::Pct { depth: d.parse().expect("depth") },
        _ => panic!("schedule {schedule}"),
    };
    let f = SCENARIOS
        .iter()
        .map(|s| (s.name, s.run))
        .chain(VERDICTS.iter().map(|v| (v.0, v.1)))
        .chain([("leak", leak as fn() -> String), ("depth_2", depth_2), ("depth_3", depth_3), ("switches", switches), ("calls", calls), ("switches_among_dead", switches_among_dead), ("idle", idle), ("dead", dead), ("addresses", addresses), ("numbered", numbered), ("moved", moved)])
        .find(|(n, _)| *n == name)
        .expect("a scenario")
        .1;
    // A schedule that starves a thread shows as virtual time running out, so the scenarios that could be starved get little of it.
    let limit = Duration::from_secs(match name {
        "too_long" => 60,
        "yield_spin" | "silent_spin" | "behind_a_chain" | "kill_every_wait" => 10,
        _ => 24 * 3600,
    });
    let trace = (trace != "-").then(|| trace.into());
    // Nothing simulated makes a symlink.
    if name == "own_roots" {
        std::fs::create_dir("node1").expect("a root");
        std::os::unix::fs::symlink("/run/app", "node1/link").expect("an absolute symlink");
    }
    let (out, report) = simos::run(Config { seed, schedule, trace, limit }, f);
    println!("{out} {report:?}");
    // RocksDB's static destructors join its threads, which are parked for ever (see `simos::run`).
    // SAFETY: the line is flushed, and nothing else here needs to run at exit.
    unsafe { libc::_exit(0) }
}

/// One run, with a temporary directory to itself: virtual time gives every run the same "random" file names, and two that share a directory would
/// see each other. The path's length is the same for every run of one seed, since what is allocated follows from it.
fn start(name: &str, seed: u64, schedule: Schedule, trace: &str) -> Output {
    let tmp = format!("{}/{name}-{seed}-{}", env!("CARGO_TARGET_TMPDIR"), matches!(schedule, Schedule::Pct { .. }));
    if std::fs::exists(&tmp).expect("tmp") {
        std::fs::remove_dir_all(&tmp).expect("a run's old directory goes");
    }
    std::fs::create_dir_all(&tmp).expect("a run's directory");
    let schedule = match schedule {
        Schedule::Random { one_in } => format!("random:{one_in}"),
        Schedule::Pct { depth } => format!("pct:{depth}"),
    };
    let me = std::env::current_exe().expect("this program");
    let mut command = Command::new(me);
    let o = command.args(["--child", name, &seed.to_string(), &schedule, trace]).env("TMPDIR", &tmp).current_dir(&tmp).output().expect("spawn");
    std::fs::remove_dir_all(&tmp).expect("a run's directory goes");
    o
}

fn describe(o: &Output) -> String {
    format!("{}\n{}{}", o.status, String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

/// Run a seed twice, traced. The outcome if both runs succeed and agree on every event; else the first line they differ at and the ten before it.
fn twice(name: &str, seed: u64, schedule: Schedule) -> Result<String, String> {
    let path = format!("{}/{name}-{seed}-{}.trace", env!("CARGO_TARGET_TMPDIR"), matches!(schedule, Schedule::Pct { .. }));
    let go = || {
        let o = start(name, seed, schedule, &path);
        if !o.status.success() {
            return Err(format!("{name} seed {seed}: {}", describe(&o)));
        }
        let trace = std::fs::read_to_string(&path).map_err(|e| format!("{path}: {e}"))?;
        std::fs::remove_file(&path).map_err(|e| format!("{path}: {e}"))?;
        Ok((String::from_utf8_lossy(&o.stdout).into_owned(), trace))
    };
    let ((out_a, a), (out_b, b)) = (go()?, go()?);
    if a != b {
        let lines = a.lines().zip(b.lines()).take_while(|(a, b)| a == b).count();
        let before: Vec<_> = a.lines().take(lines).skip(lines.saturating_sub(10)).collect();
        return Err(format!(
            "{name} seed {seed} differs at line {}:\n{}\n- {}\n+ {}",
            lines + 1,
            before.join("\n"),
            a.lines().nth(lines).unwrap_or("(ends)"),
            b.lines().nth(lines).unwrap_or("(ends)")
        ));
    }
    if out_a != out_b {
        return Err(format!("{name} seed {seed}: same trace, different outcome:\n{out_a}{out_b}"));
    }
    Ok(out_a)
}

/// `f` of every seed in `0..seeds`, on every core.
fn each_seed<T: Send>(seeds: std::ops::Range<u64>, f: impl Fn(u64) -> T + Sync) -> Vec<T> {
    let next = std::sync::atomic::AtomicU64::new(seeds.start);
    let done = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..std::thread::available_parallelism().expect("cores").get() {
            s.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds.end {
                        break;
                    }
                    let r = f(seed);
                    done.lock().unwrap().push((seed, r));
                }
            });
        }
    });
    let mut done = done.into_inner().unwrap();
    done.sort_by_key(|(seed, _)| *seed);
    done.into_iter().map(|(_, r)| r).collect()
}

fn repeats(s: &Scenario, schedule: Schedule, seeds: u64) -> Result<String, String> {
    let t = Instant::now();
    let mut seen = std::collections::HashSet::new();
    for r in each_seed(0..seeds, |seed| twice(s.name, seed, schedule)) {
        let out = r?;
        seen.insert(out.split(" Report").next().expect("split").to_string());
    }
    // PCT runs one thread until it waits, so its outcomes vary far less than a random walk's.
    let least = if matches!(schedule, Schedule::Random { .. }) && s.varies { (seeds / 2).min(4) } else { 0 };
    let note = format!("{seeds} seeds repeat, {} distinct outcomes, {:?}", seen.len(), t.elapsed());
    if seen.len() as u64 <= least { Err(format!("{}: {note}: the seed decides too little", s.name)) } else { Ok(note) }
}

fn sees_a_leak() -> Result<String, String> {
    match twice("leak", 0, RANDOM) {
        Err(why) if why.contains("differs at line") => Ok(why.lines().next().expect("a line").to_string()),
        other => Err(format!("a run that reads the hardware's clock was not seen to differ: {other:?}")),
    }
}

fn verdict(name: &str, ending: Ending, says: &[&str]) -> Result<String, String> {
    let o = start(name, 1, Schedule::Random { one_in: 1_000_000 }, "-");
    let ended = match ending {
        Ending::Exit(code) => o.status.code() == Some(code),
        Ending::Abort => std::os::unix::process::ExitStatusExt::signal(&o.status) == Some(libc::SIGABRT),
    };
    let err = String::from_utf8_lossy(&o.stderr);
    if ended && says.iter().all(|s| err.contains(s)) { Ok(o.status.to_string()) } else { Err(describe(&o)) }
}

/// A process started with a random layout runs itself again with a fixed one: two of them see the same addresses.
fn fixes_its_layout() -> Result<String, String> {
    let go = || {
        let me = std::env::current_exe().expect("this program");
        let mut command = Command::new(me);
        command.args(["--child", "addresses", "0", "random:2", "-"]);
        // SAFETY: `personality` is async-signal-safe.
        unsafe { std::os::unix::process::CommandExt::pre_exec(&mut command, || {
            libc::personality(0);
            Ok(())
        }) };
        let o = command.output().expect("spawn");
        if o.status.success() { Ok(String::from_utf8_lossy(&o.stdout).into_owned()) } else { Err(describe(&o)) }
    };
    let (a, b) = (go()?, go()?);
    if a == b { Ok(a.split(" Report").next().expect("split").to_string()) } else { Err(format!("addresses moved:\n{a}{b}")) }
}

fn refused_realpath() -> String {
    format!("{:?}", std::fs::canonicalize(".."))
}

fn refused_readlink() -> String {
    format!("{:?}", std::fs::read_link("."))
}

/// How many files [`machine_numbers`] makes: enough that a tree of their inode numbers has many nodes.
const FILES: usize = 600;

/// `stat` every file, by name, then say where the next thing on the heap goes.
fn numbered() -> String {
    let dir = std::env::temp_dir();
    let numbers: u64 = (0..FILES).map(|i| std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(dir.join(format!("f{i:04}"))).unwrap())).sum();
    let probe: Vec<Box<[u8; 280]>> = (0..4).map(|_| Box::new([0; 280])).collect();
    std::thread::spawn(|| {}).join().unwrap();
    format!("{numbers} {:?}", probe.iter().map(|b| std::ptr::from_ref(&**b)).collect::<Vec<_>>())
}

/// A thread is created after `EXTRA` more bytes are on the heap.
fn moved() -> String {
    let extra = std::env::var("EXTRA").ok().and_then(|n| n.parse().ok()).unwrap_or(0);
    let held = vec![1u8; extra];
    std::thread::spawn(|| {}).join().unwrap();
    std::hint::black_box(&held);
    String::new()
}

/// The machine's inode numbers lie in the order the files were made. Two plays see the same names and the same numbers of the simulation's, with
/// the machine's in two orders: the heap must not tell them apart. And two plays whose heaps do differ must not have one fingerprint.
fn machine_numbers() -> Result<String, String> {
    let dir = format!("{}/numbered", env!("CARGO_TARGET_TMPDIR"));
    let play = |name: &str, step: usize, extra: &str| {
        drop(std::fs::remove_dir_all(&dir));
        std::fs::create_dir_all(&dir).expect("a directory");
        for i in 0..FILES {
            std::fs::write(format!("{dir}/f{:04}", i * step % FILES), b"").expect("a file");
        }
        let me = std::env::current_exe().expect("this program");
        let mut command = Command::new(me);
        let o = command.args(["--child", name, "1", "random:2", "-"]).env("TMPDIR", &dir).env("EXTRA", extra).output().expect("spawn");
        std::fs::remove_dir_all(&dir).expect("the directory goes");
        if o.status.success() { Ok(String::from_utf8_lossy(&o.stdout).into_owned()) } else { Err(describe(&o)) }
    };
    // 1 and 367 are both coprime to `FILES`: each makes every file once.
    let (a, b) = (play("numbered", 1, "0000")?, play("numbered", 367, "0000")?);
    if a != b {
        return Err(format!("the machine's inode numbers moved the heap:\n{a}{b}"));
    }
    let (a, b) = (play("moved", 1, "0000")?, play("moved", 1, "4000")?);
    if a == b {
        return Err(format!("two heaps, one fingerprint:\n{a}"));
    }
    Ok("the heap follows from the seed, and the fingerprint follows the heap".into())
}

/// Where the heap, a stack and the program are.
fn addresses() -> String {
    let here = 0u8;
    format!("{:p} {:p} {:p}", Box::new(0u8), &raw const here, addresses as *const ())
}

/// How many seeds each schedule needs to find a bug that takes `depth` ordering constraints.
fn order_bug(depth: u32) -> Result<String, String> {
    const MOST: u64 = 40_000;
    let name = format!("depth_{depth}");
    let first = |schedule: Schedule| {
        (0..MOST).step_by(400).find_map(|from| {
            let found = each_seed(from..from + 400, |seed| {
                let o = start(&name, seed, schedule, "-");
                assert!(o.status.success(), "{}", describe(&o));
                String::from_utf8_lossy(&o.stdout).starts_with("BUG")
            });
            found.iter().position(|b| *b).map(|i| from + i as u64 + 1)
        })
    };
    let pct = Schedule::Pct { depth };
    let (random, ranked) = (first(Schedule::Random { one_in: 2 }), first(pct));
    let say = |n: Option<u64>| n.map_or(format!("not in {MOST}"), |n| n.to_string());
    let note = format!("seeds until found: Random{{one_in: 2}} {}, {pct:?} {}", say(random), say(ranked));
    if ranked.is_some() { Ok(note) } else { Err(note) }
}

fn speed() {
    let run = |name: &str| {
        let t = Instant::now();
        let o = start(name, 1, Schedule::Random { one_in: usize::MAX }, "-");
        assert!(o.status.success(), "{}", describe(&o));
        t.elapsed()
    };
    let per = |name: &str, base: &str| run(name).saturating_sub(run(base)).as_nanos() / u128::from(ROUNDS);
    let (switch, among_dead, call) = (per("switches", "idle"), per("switches_among_dead", "dead"), per("calls", "idle"));
    println!("speed: {switch} ns per round trip (two switches), {among_dead} ns after 2000 threads died, {call} ns per hooked call that does not switch");
}

// --- scenarios ---

/// A preemption point that changes nothing else.
fn step() {
    static NULL: std::sync::OnceLock<std::fs::File> = std::sync::OnceLock::new();
    NULL.get_or_init(|| std::fs::File::options().write(true).open("/dev/null").expect("/dev/null")).write_all(b".").expect("write");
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

type Log = Arc<parking_lot::Mutex<String>>;

/// Run one task per letter on a runtime and return what they logged.
fn tasks<F: Future<Output = ()> + Send + 'static>(letters: std::ops::RangeInclusive<char>, f: impl Fn(char, Log) -> F) -> String {
    runtime().block_on(async {
        let log = Log::default();
        let mut set = tokio::task::JoinSet::new();
        for c in letters {
            set.spawn(f(c, Arc::clone(&log)));
        }
        while let Some(r) = set.join_next().await {
            r.expect("a task");
        }
        let s = log.lock().clone();
        s
    })
}

fn tokio_runtime() -> String {
    tasks('a'..='d', |c, log| async move {
        for i in 0..4u64 {
            tokio::time::sleep(Duration::from_secs(rand::random::<u64>() % 600)).await;
            let l = Arc::clone(&log);
            tokio::task::spawn_blocking(move || l.lock().push(c)).await.unwrap();
            let slow = tokio::time::sleep(Duration::from_millis(10 + i));
            tokio::select! { () = slow => {} () = tokio::time::sleep(Duration::from_millis(12)) => log.lock().push('!') }
        }
    })
}

fn tokio_fs() -> String {
    let dir = std::env::temp_dir().display().to_string();
    let out = tasks('a'..='d', |c, log| {
        let path = format!("{dir}/{c}");
        async move {
            for i in 0..3 {
                tokio::fs::write(&path, format!("{c}{i}")).await.unwrap();
                let back = tokio::fs::read_to_string(&path).await.unwrap();
                log.lock().push_str(&back);
            }
        }
    });
    out
}

fn notify() -> String {
    let bell = Arc::new(tokio::sync::Notify::new());
    tasks('a'..='f', move |c, log| {
        let bell = Arc::clone(&bell);
        async move {
            for _ in 0..4 {
                // `a` rings, the others wait for a ring or give up
                if c == 'a' {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    bell.notify_one();
                } else if tokio::time::timeout(Duration::from_millis(2), bell.notified()).await.is_ok() {
                    log.lock().push(c);
                }
            }
        }
    })
}

fn rwlock() -> String {
    let lock = Arc::new(tokio::sync::RwLock::new(0));
    tasks('a'..='f', move |c, log| {
        let lock = Arc::clone(&lock);
        async move {
            for _ in 0..3 {
                if c < 'c' {
                    let mut n = lock.write().await;
                    tokio::task::yield_now().await;
                    *n += 1;
                } else {
                    let n = lock.read().await;
                    log.lock().push_str(&format!("{c}{}", *n));
                    tokio::task::yield_now().await;
                }
            }
        }
    })
}

/// Many timers due close together while the workers are busy.
fn timers_under_load() -> String {
    tasks('a'..='p', |c, log| async move {
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_micros(rand::random::<u64>() % 2000)).await;
            for _ in 0..3 {
                step();
                tokio::task::yield_now().await;
            }
            log.lock().push(c);
        }
    })
}

fn in_place() -> String {
    tasks('a'..='d', |c, log| async move {
        for _ in 0..3 {
            tokio::task::block_in_place(|| {
                std::thread::sleep(Duration::from_millis(1));
                log.lock().push(c);
            });
            tokio::task::yield_now().await;
        }
    })
}

fn rayon_pool() -> String {
    use rayon::prelude::*;
    let order = Mutex::new(Vec::new());
    let sum: u64 = (0..64u64).into_par_iter().map(|i| { order.lock().unwrap().push(i); std::thread::yield_now(); i }).sum();
    format!("{sum} {:?}", &order.lock().unwrap()[..8])
}

/// Two threads placing threads in two processes at once: each child lands in the one its creator named.
fn two_spawners() -> String {
    for p in [1, 2] {
        simos::set_wall_skew(Proc(p), Duration::from_secs(u64::from(p) * 10_000 + 100), true);
    }
    let log = Arc::new(Mutex::new(String::new()));
    let hs: Vec<_> = [1u32, 2]
        .into_iter()
        .map(|p| {
            let log = Arc::clone(&log);
            std::thread::spawn(move || {
                for _ in 0..6 {
                    let log = Arc::clone(&log);
                    let child = simos::spawn_in(Proc(p), move || {
                        // the wall clock names the process the thread is in
                        let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
                        let real = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_767_225_600);
                        let skewed = wall - real.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
                        assert_eq!(skewed / 10_000, u64::from(p), "a thread landed in the other spawner's process");
                        log.lock().unwrap().push(char::from(b'0' + p as u8));
                    });
                    step();
                    child.join().unwrap();
                }
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().unwrap());
    let s = log.lock().unwrap().clone();
    s
}

fn futex(word: &AtomicU32, op: libc::c_int, val: u32) -> i64 {
    // SAFETY: a live word and no timeout.
    unsafe { libc::syscall(libc::SYS_futex, word.as_ptr(), op | libc::FUTEX_PRIVATE_FLAG, val, 0usize, 0usize, 0u32) }
}

/// Waiters wake in the order they began to wait, whatever order their threads were made in.
fn wake_order() -> String {
    let word = Arc::new(AtomicU32::new(0));
    let order = Arc::new(Mutex::new(String::new()));
    let hs: Vec<_> = ('a'..='e')
        .zip([40, 10, 50, 20, 30])
        .map(|(c, delay)| {
            let (word, order) = (Arc::clone(&word), Arc::clone(&order));
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(delay));
                assert_eq!(futex(&word, libc::FUTEX_WAIT, 0), 0);
                order.lock().unwrap().push(c);
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs(1));
    for _ in 0..5 {
        assert_eq!(futex(&word, libc::FUTEX_WAKE, 1), 1);
        std::thread::sleep(Duration::from_millis(1));
    }
    hs.into_iter().for_each(|h| h.join().unwrap());
    let s = order.lock().unwrap().clone();
    assert_eq!(s, "bdeac", "not the order they began to wait");
    s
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

/// A process with a thread in every state a thread can be in, killed at a random moment: not one of them runs again.
fn kill_every_wait() -> String {
    let beats = Arc::new(AtomicUsize::new(0));
    let b = Arc::clone(&beats);
    let spawned = simos::spawn_in(Proc(1), move || {
        let beat = move |b: &Arc<AtomicUsize>| {
            b.fetch_add(1, Ordering::Relaxed);
        };
        let held = Arc::new(Mutex::new(()));
        let mut hs = Vec::new();
        // holds a mutex, asleep with a deadline
        let (h, c) = (Arc::clone(&held), Arc::clone(&b));
        hs.push(std::thread::spawn(move || {
            let _g = h.lock().unwrap();
            loop {
                std::thread::sleep(Duration::from_millis(1));
                beat(&c);
            }
        }));
        // waits on that mutex: a futex
        let h = Arc::clone(&held);
        hs.push(std::thread::spawn(move || drop(h.lock())));
        // always ready
        let c = Arc::clone(&b);
        hs.push(std::thread::spawn(move || {
            loop {
                std::thread::yield_now();
                beat(&c);
            }
        }));
        // a runtime idle in epoll
        hs.push(std::thread::spawn(|| runtime().block_on(std::future::pending::<()>())));
        // creates threads that may die before they first run
        let c = Arc::clone(&b);
        hs.push(std::thread::spawn(move || {
            loop {
                let c = Arc::clone(&c);
                std::thread::spawn(move || beat(&c)).join().unwrap();
                // A real thread each time: without a pause this one scenario takes longer than all the others together.
                std::thread::sleep(Duration::from_micros(20));
            }
        }));
        // joins a sibling
        for h in hs {
            h.join().unwrap();
        }
    });
    drop(spawned);
    std::thread::sleep(Duration::from_micros(simos::random() % 3000));
    simos::kill(Proc(1));
    let at_death = beats.load(Ordering::Relaxed);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(beats.load(Ordering::Relaxed), at_death, "a killed process kept running");
    // the same process id starts again
    simos::spawn_in(Proc(1), || std::thread::sleep(Duration::from_millis(1))).join().unwrap();
    format!("{at_death}")
}

fn kill_self() -> String {
    let after = Arc::new(AtomicBool::new(false));
    let a = Arc::clone(&after);
    drop(simos::spawn_in(Proc(1), move || {
        simos::kill(Proc(1));
        a.store(true, Ordering::Relaxed);
    }));
    std::thread::sleep(Duration::from_secs(1));
    assert!(!after.load(Ordering::Relaxed), "the caller outlived its own process");
    "gone".into()
}

/// A stalled process does nothing while the world's time goes on; resumed, it finds its deadlines passed and lost no wake-up.
fn stall_a_proc() -> String {
    let beats = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = std::sync::mpsc::channel::<u32>();
    let slept = Arc::new(Mutex::new(Duration::ZERO));
    let (b, s) = (Arc::clone(&beats), Arc::clone(&slept));
    let node = simos::spawn_in(Proc(1), move || {
        let waiter = std::thread::spawn(move || rx.iter().sum::<u32>());
        let t = Instant::now();
        std::thread::sleep(Duration::from_secs(10));
        *s.lock().unwrap() = t.elapsed();
        b.fetch_add(1, Ordering::Relaxed);
        assert_eq!(waiter.join().unwrap(), 6);
    });
    std::thread::sleep(Duration::from_secs(1));
    simos::stall(Proc(1));
    let before = simos::now();
    // sent to a stalled receiver: the wake-up must reach it when it goes on
    (1..=3).for_each(|i| tx.send(i).unwrap());
    drop(tx);
    std::thread::sleep(Duration::from_secs(100));
    assert_eq!(beats.load(Ordering::Relaxed), 0, "a stalled process ran");
    assert!(simos::now() - before >= Duration::from_secs(100));
    simos::resume(Proc(1));
    node.join().unwrap();
    let slept = *slept.lock().unwrap();
    assert!(slept >= Duration::from_millis(100_900) && slept < Duration::from_secs(102), "its deadline passed while it was stopped: slept {slept:?}");
    "resumed".into()
}

fn detached() -> String {
    let order = Arc::new(Mutex::new(String::new()));
    for c in 'a'..='f' {
        let order = Arc::clone(&order);
        // dropping the handle detaches the thread
        drop(std::thread::spawn(move || {
            step();
            order.lock().unwrap().push(c);
        }));
        step();
    }
    while order.lock().unwrap().len() < 6 {
        std::thread::sleep(Duration::from_millis(1));
    }
    let s = order.lock().unwrap().clone();
    s
}

fn failed_create() -> String {
    let huge = std::thread::Builder::new().stack_size(1 << 46).spawn(|| {});
    assert!(huge.is_err(), "a stack of 64 TiB was mapped");
    std::thread::spawn(step).join().unwrap();
    "refused and went on".into()
}

/// `time`, `gettimeofday` and `getentropy` answer from the simulation, as the clock and `getrandom` do.
fn older_doors() -> String {
    // SAFETY: live buffers and null pointers where libc allows them.
    let (seconds, micros, entropy) = unsafe {
        let mut tv: libc::timeval = std::mem::zeroed();
        assert_eq!(libc::gettimeofday(&raw mut tv, std::ptr::null_mut()), 0);
        let mut bytes = [0u8; 8];
        assert_eq!(libc::getentropy(bytes.as_mut_ptr().cast(), bytes.len()), 0);
        (libc::time(std::ptr::null_mut()), tv, u64::from_le_bytes(bytes))
    };
    assert_eq!((seconds, micros.tv_sec), (1_767_225_600, 1_767_225_600), "the run begins at 2026-01-01");
    format!("{seconds} {} {entropy}", micros.tv_usec)
}

/// What the machine would answer differently from run to run is the simulation's answer instead.
fn machine_facts() -> String {
    // SAFETY: no pointers.
    let (pid, cpus, free_pages) = unsafe { (libc::getpid(), libc::sysconf(libc::_SC_NPROCESSORS_ONLN), libc::sysconf(libc::_SC_AVPHYS_PAGES)) };
    assert_eq!((std::process::id(), pid, cpus, free_pages), (100_000, 100_000, 4, 1 << 22));
    for path in ["/proc/cpuinfo", "/sys/fs/cgroup/cpu.max", "/dev/urandom", "/dev/shm"] {
        // Opened and not read: a device can be read without end.
        let error = std::fs::File::open(path).expect_err(path);
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{path}");
        assert_eq!(std::fs::metadata(path).expect_err(path).kind(), std::io::ErrorKind::NotFound, "{path}");
    }
    assert_eq!(std::env::current_dir().unwrap(), std::path::Path::new("."), "where the run is");
    assert!(std::fs::read_dir("/proc/self/task").is_err(), "a listing of the machine's");
    let dir = std::env::temp_dir();
    let (a, b) = (dir.join("facts-a"), dir.join("facts-b"));
    std::fs::write(&a, b"a").unwrap();
    std::fs::write(&b, b"b").unwrap();
    let said = |m: std::fs::Metadata| (std::os::unix::fs::MetadataExt::ino(&m), m.modified().unwrap());
    let begun = std::time::UNIX_EPOCH + Duration::from_secs(1_767_225_600);
    let by_path = said(std::fs::metadata(&a).unwrap());
    assert_eq!(by_path, said(std::fs::File::open(&a).unwrap().metadata().unwrap()), "one file, one number");
    assert_eq!((by_path, said(std::fs::symlink_metadata(&b).unwrap())), ((1, begun), (2, begun)));
    let mut listed: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.file_name().to_string_lossy().starts_with("facts-"))
        .map(|e| (e.file_name(), std::os::unix::fs::DirEntryExt::ino(&e)))
        .collect();
    listed.sort();
    assert_eq!(listed.iter().map(|e| e.1).collect::<Vec<_>>(), [1, 2], "a listing numbers them as `stat` does");
    let c = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes()).unwrap();
    // SAFETY: a C string and a struct for the call to fill.
    let space = unsafe {
        let mut s: libc::statvfs = std::mem::zeroed();
        assert_eq!(libc::statvfs(c.as_ptr(), &raw mut s), 0);
        (s.f_blocks, s.f_bfree, s.f_bavail, s.f_fsid)
    };
    assert_eq!(space, (1 << 25, 1 << 25, 1 << 25, 0), "no disk was mounted here, and the machine's space is still not told");
    std::fs::remove_file(&a).unwrap();
    std::fs::remove_file(&b).unwrap();
    let memory = std::fs::read_to_string("/proc/meminfo").unwrap();
    assert!(memory.starts_with("MemTotal:       16777216 kB\n") && memory.contains("\nMemAvailable:   16777216 kB\n"), "{memory}");
    // The files of the machine's `/proc` a simulated machine has say what the simulation knows. Read last: a file read is a file numbered.
    assert_eq!(std::fs::read_to_string("/proc/self/status").unwrap(), "Pid:\t0\nPPid:\t1\n");
    assert_eq!(std::fs::read_to_string("/proc/locks").unwrap(), "", "nothing is locked");
    assert!(std::fs::read("/dev/null").expect("the same everywhere").is_empty());
    // A file made after one was deleted is another file, though the filesystem may give it the same number.
    let gone = dir.join("facts-gone");
    let numbers: Vec<u64> = (0..8)
        .map(|_| {
            std::fs::write(&gone, b"").unwrap();
            let n = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&gone).unwrap());
            std::fs::remove_file(&gone).unwrap();
            n
        })
        .collect();
    assert!(numbers.windows(2).all(|w| w[0] < w[1]), "{numbers:?}");
    "constant".into()
}

/// A thread that spins on `sched_yield` for another's work gets out of its way, whatever their priorities.
fn yield_spin() -> String {
    let flag = Arc::new(AtomicBool::new(false));
    let turns = Arc::new(AtomicUsize::new(0));
    let (f, t) = (Arc::clone(&flag), Arc::clone(&turns));
    let spinner = std::thread::spawn(move || {
        while !f.load(Ordering::Relaxed) {
            t.fetch_add(1, Ordering::Relaxed);
            std::thread::yield_now();
        }
    });
    let f = Arc::clone(&flag);
    let setter = std::thread::spawn(move || {
        (0..20).for_each(|_| step());
        f.store(true, Ordering::Relaxed);
    });
    setter.join().unwrap();
    spinner.join().unwrap();
    let turns = turns.load(Ordering::Relaxed);
    assert!(turns < 5_000, "the spinner kept the processor for {turns} yields");
    format!("{turns}")
}

/// A thread that polls through hooked calls that are not yields.
fn silent_spin() -> String {
    let flag = Arc::new(AtomicBool::new(false));
    let f = Arc::clone(&flag);
    let spinner = std::thread::spawn(move || {
        while !f.load(Ordering::Relaxed) {
            step();
        }
    });
    let f = Arc::clone(&flag);
    let setter = std::thread::spawn(move || {
        step();
        f.store(true, Ordering::Relaxed);
    });
    setter.join().unwrap();
    spinner.join().unwrap();
    "done".into()
}

/// A chain of threads, each made and waited for by one that never stops, does not keep a sleeper from running once it wakes.
fn behind_a_chain() -> String {
    let flag = Arc::new(AtomicBool::new(false));
    let f = Arc::clone(&flag);
    let chain = std::thread::spawn(move || {
        let mut made = 0u32;
        while !f.load(Ordering::Relaxed) {
            std::thread::spawn(step).join().unwrap();
            made += 1;
        }
        made
    });
    std::thread::sleep(Duration::from_millis(1));
    flag.store(true, Ordering::Relaxed);
    format!("{}", chain.join().unwrap())
}

fn many_threads() -> String {
    for p in 1..=300 {
        drop(simos::spawn_in(Proc(p), || {
            for _ in 0..4 {
                drop(std::thread::spawn(|| std::thread::park()));
            }
            std::thread::park();
        }));
        std::thread::sleep(Duration::from_millis(1));
        simos::kill(Proc(p));
    }
    for _ in 0..200 {
        std::thread::spawn(step).join().unwrap();
    }
    "1700 threads".into()
}

/// The most memory this process has held. The machine's own figure, which a simulated thread cannot read from `/proc`.
fn resident_kib() -> u64 {
    // SAFETY: zero is a valid `rusage`, which the call fills.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &raw mut usage), 0);
        usage
    };
    usage.ru_maxrss as u64
}

/// A parked thread costs the pages of its stack it has touched, not the stack it was promised.
fn parked_memory() -> String {
    let before = resident_kib();
    for _ in 0..500 {
        drop(std::thread::spawn(|| std::thread::park()));
    }
    std::thread::sleep(Duration::from_millis(1));
    let grew = resident_kib() - before;
    assert!(grew < 64 * 1024, "500 parked threads took {grew} KiB");
    "cheap".into()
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

/// Sleeps by the hardware's cycle counter, which no simulation answers for: the runs of one seed differ.
fn leak() -> String {
    // SAFETY: no preconditions.
    let cycles = unsafe { core::arch::x86_64::_rdtsc() };
    std::thread::sleep(Duration::from_nanos(cycles % 1_000_000_000));
    std::thread::spawn(step).join().unwrap();
    String::new()
}

// --- C's locks ---

/// A pthread object as C declares it: static, and used in place.
struct C<T>(UnsafeCell<T>);
// SAFETY: pthread objects are made to be shared.
unsafe impl<T> Sync for C<T> {}
unsafe impl<T> Send for C<T> {}

impl<T> C<T> {
    fn new(t: T) -> Arc<Self> {
        Arc::new(Self(UnsafeCell::new(t)))
    }
    fn get(&self) -> *mut T {
        self.0.get()
    }
}

/// Call a pthread function that must answer 0.
macro_rules! ok {
    ($f:ident($($a:expr),*)) => {
        // SAFETY: live pthread objects, held in the `Arc`s the call names.
        assert_eq!(unsafe { libc::$f($($a),*) }, 0, stringify!($f))
    };
}

struct Queue {
    m: Arc<C<libc::pthread_mutex_t>>,
    /// Signalled when there is something to take, and when there is room.
    full: Arc<C<libc::pthread_cond_t>>,
    empty: Arc<C<libc::pthread_cond_t>>,
    items: Mutex<std::collections::VecDeque<u32>>,
}

/// Producers and consumers, contending for one mutex, over a queue of two.
fn c_condvar() -> String {
    let q = Arc::new(Queue {
        m: C::new(libc::PTHREAD_MUTEX_INITIALIZER),
        full: C::new(libc::PTHREAD_COND_INITIALIZER),
        empty: C::new(libc::PTHREAD_COND_INITIALIZER),
        items: Mutex::default(),
    });
    let got = Arc::new(Mutex::new(Vec::new()));
    let producers: Vec<_> = [100u32, 200]
        .into_iter()
        .map(|base| {
            let q = Arc::clone(&q);
            std::thread::spawn(move || {
                for i in 0..6 {
                    ok!(pthread_mutex_lock(q.m.get()));
                    while q.items.lock().unwrap().len() == 2 {
                        ok!(pthread_cond_wait(q.empty.get(), q.m.get()));
                    }
                    q.items.lock().unwrap().push_back(base + i);
                    ok!(pthread_cond_signal(q.full.get()));
                    ok!(pthread_mutex_unlock(q.m.get()));
                }
            })
        })
        .collect();
    let consumers: Vec<_> = ('a'..='c')
        .map(|c| {
            let (q, got) = (Arc::clone(&q), Arc::clone(&got));
            std::thread::spawn(move || {
                for _ in 0..4 {
                    ok!(pthread_mutex_lock(q.m.get()));
                    while q.items.lock().unwrap().is_empty() {
                        ok!(pthread_cond_wait(q.full.get(), q.m.get()));
                    }
                    let item = q.items.lock().unwrap().pop_front().unwrap();
                    got.lock().unwrap().push((c, item));
                    ok!(pthread_cond_signal(q.empty.get()));
                    ok!(pthread_mutex_unlock(q.m.get()));
                }
            })
        })
        .collect();
    producers.into_iter().chain(consumers).for_each(|h| h.join().unwrap());
    let got = got.lock().unwrap();
    let mut items: Vec<_> = got.iter().map(|g| g.1).collect();
    items.sort_unstable();
    assert_eq!(items, (100..106).chain(200..206).collect::<Vec<_>>(), "each item once");
    format!("{got:?}")
}

fn timespec_after(clock: libc::clockid_t, secs: i64) -> libc::timespec {
    // SAFETY: zero is a valid `timespec`, which the call fills.
    let mut t: libc::timespec = unsafe { std::mem::zeroed() };
    ok!(clock_gettime(clock, &raw mut t));
    t.tv_sec += secs;
    t
}

/// An hour's wait on a condition variable takes an hour of the run's time and ends holding the mutex.
fn c_timedwait() -> String {
    let m = C::new(libc::PTHREAD_MUTEX_INITIALIZER);
    let cond = C::new(libc::PTHREAD_COND_INITIALIZER);
    ok!(pthread_mutex_lock(m.get()));
    let t = timespec_after(libc::CLOCK_REALTIME, 3600);
    let before = simos::now();
    // SAFETY: live objects and a live time.
    assert_eq!(unsafe { libc::pthread_cond_timedwait(cond.get(), m.get(), &raw const t) }, libc::ETIMEDOUT);
    let took = simos::now() - before;
    assert!(took >= Duration::from_secs(3599) && took < Duration::from_secs(3601), "took {took:?}");
    // SAFETY: a live mutex.
    assert_eq!(unsafe { libc::pthread_mutex_trylock(m.get()) }, libc::EBUSY, "held again");
    ok!(pthread_mutex_unlock(m.get()));
    "timed out".into()
}

/// RocksDB, with the threads of its own, on a disk: written past many memtables by two threads at once, compacted, closed, opened and read back.
fn rocks() -> String {
    const KEYS: u32 = 2000;
    let value = |i: u32| format!("{i:08}").repeat(32);
    let dir = tempfile::tempdir().unwrap();
    let _disk = Disk::mount(dir.path());
    let mut options = rocksdb::Options::default();
    options.create_if_missing(true);
    options.set_write_buffer_size(64 << 10);
    options.set_target_file_size_base(64 << 10);
    options.set_level_zero_file_num_compaction_trigger(2);
    options.increase_parallelism(4);
    let db = Arc::new(rocksdb::DB::open(&options, dir.path()).expect("opens"));
    let writers: Vec<_> = [0, 1]
        .into_iter()
        .map(|half| {
            let db = Arc::clone(&db);
            std::thread::spawn(move || {
                for i in (half..KEYS).step_by(2) {
                    db.put(i.to_be_bytes(), value(i)).expect("puts");
                }
            })
        })
        .collect();
    writers.into_iter().for_each(|w| w.join().unwrap());
    db.flush().expect("flushes");
    db.compact_range(None::<&[u8]>, None::<&[u8]>);
    let files = db.live_files().expect("lists");
    assert!(!files.is_empty() && files.iter().all(|f| f.level > 0), "not compacted: {:?}", files.iter().map(|f| f.level).collect::<Vec<_>>());
    drop(db);
    let db = rocksdb::DB::open(&options, dir.path()).expect("opens again");
    for i in 0..KEYS {
        assert_eq!(db.get(i.to_be_bytes()).expect("reads").expect("there"), value(i).as_bytes(), "key {i}");
    }
    format!("{} files", files.len())
}

// --- verdicts ---

fn named(name: &str, proc: Proc, f: impl FnOnce() + Send + 'static) -> std::thread::JoinHandle<()> {
    let name = name.to_string();
    let out = Arc::new(Mutex::new(None));
    let o = Arc::clone(&out);
    simos::spawn_in(proc, move || *o.lock().unwrap() = Some(std::thread::Builder::new().name(name).spawn(f).unwrap()))
        .join()
        .unwrap();
    out.lock().unwrap().take().unwrap()
}

fn deadlock() -> String {
    let m = Arc::new(Mutex::new(()));
    let _held = m.lock().unwrap();
    let n = Arc::clone(&m);
    named("holder", Proc(7), move || drop(n.lock())).join().unwrap();
    String::new()
}

fn join_killed() -> String {
    let h = named("sleeper", Proc(1), || std::thread::sleep(Duration::from_secs(9)));
    simos::kill(Proc(1));
    h.join().unwrap();
    String::new()
}

fn killed_while_joined() -> String {
    let h = named("sleeper", Proc(1), || std::thread::sleep(Duration::from_secs(9)));
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(1));
        simos::kill(Proc(1));
    });
    h.join().unwrap();
    String::new()
}

fn stalled_for_ever() -> String {
    let h = named("sleeper", Proc(1), || std::thread::sleep(Duration::from_secs(1)));
    simos::stall(Proc(1));
    h.join().unwrap();
    String::new()
}

fn stuck() -> String {
    let never = Arc::new(AtomicBool::new(false));
    std::thread::Builder::new()
        .name("stuck".into())
        .spawn(move || {
            while !never.load(Ordering::Relaxed) {
                std::hint::spin_loop();
            }
        })
        .unwrap()
        .join()
        .unwrap();
    String::new()
}

/// Its standard input is `/dev/full`, on which the kernel answers every write as a full disk does.
fn machine_full() -> String {
    // SAFETY: a live buffer of one byte.
    let n = unsafe { libc::write(0, b"x".as_ptr().cast(), 1) };
    format!("the run went on: {n}")
}

fn too_long() -> String {
    loop {
        std::thread::sleep(Duration::from_secs(7));
    }
}

const VMM: [&str; 3] = ["/opt/fc/firecracker-v1", "--api-sock", "a.sock"];
const VMM_UID: u32 = 4242;

fn pids() -> Vec<u32> {
    std::fs::read_dir("/proc").unwrap().map(|e| e.unwrap().file_name().to_str().unwrap().parse().unwrap()).collect()
}

fn pidfd_open(pid: u32) -> std::io::Result<OwnedFd> {
    // SAFETY: no pointers.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0 as libc::c_uint) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: a new descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}

fn sigkill(pidfd: &OwnedFd) -> Result<(), i32> {
    // SAFETY: no memory is accessed.
    let r = unsafe { libc::syscall(libc::SYS_pidfd_send_signal, pidfd.as_raw_fd(), libc::SIGKILL, std::ptr::null::<libc::siginfo_t>(), 0 as libc::c_uint) };
    if r == 0 { Ok(()) } else { Err(std::io::Error::last_os_error().raw_os_error().unwrap()) }
}

fn exited(pidfd: &OwnedFd) -> bool {
    let mut p = libc::pollfd { fd: pidfd.as_raw_fd(), events: libc::POLLIN, revents: 0 };
    // SAFETY: one valid pollfd.
    unsafe { libc::poll(&mut p, 1, 0) > 0 && p.revents & libc::POLLIN != 0 }
}

/// Run `f` in a new process and wait for it.
fn in_proc(proc: u32, f: impl FnOnce() + Send + 'static) {
    simos::spawn_in(Proc(proc), f).join().unwrap();
}

/// A process is found through `/proc` from its own machine only, by another that dies and a later one, and killed through a pidfd.
fn process_table() -> String {
    simos::spawn_in(Proc(1001), || {
        std::thread::Builder::new().name("vcpu".into()).spawn(|| std::thread::sleep(Duration::from_secs(3600))).unwrap();
        std::thread::sleep(Duration::from_secs(3600));
    });
    std::thread::sleep(Duration::from_secs(1));
    let pid = simos::exec(Proc(1001), &VMM, VMM_UID);
    assert_eq!(pid, 101_001);
    let opened = Arc::new(AtomicBool::new(false));
    let o = Arc::clone(&opened);
    simos::spawn_in(Proc(1002), move || {
        assert_eq!(pids(), [pid]);
        let _held = pidfd_open(pid).unwrap();
        o.store(true, Ordering::Relaxed);
        std::thread::sleep(Duration::from_secs(3600));
    });
    while !opened.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(1));
    }
    simos::kill(Proc(1002));
    in_proc(2001, move || {
        assert_eq!(pids(), [0u32; 0], "another machine");
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
        assert_eq!(pidfd_open(pid).unwrap_err().raw_os_error(), Some(libc::ESRCH));
    });
    in_proc(1003, move || {
        assert_eq!(pids(), [pid]);
        let dir = format!("/proc/{pid}");
        assert_eq!(std::fs::metadata(&dir).unwrap().uid(), VMM_UID);
        assert_eq!(std::fs::read_to_string(format!("{dir}/comm")).unwrap(), "firecracker-v1\n");
        assert_eq!(std::fs::read(format!("{dir}/cmdline")).unwrap(), b"/opt/fc/firecracker-v1\0--api-sock\0a.sock\0");
        let stat = std::fs::read_to_string(format!("{dir}/stat")).unwrap();
        assert!(stat.starts_with(&format!("{pid} (firecracker-v1) S 1 ")) && stat.split_whitespace().count() == 52, "{stat}");
        let threads: Vec<String> = std::fs::read_dir(format!("{dir}/task"))
            .unwrap()
            .map(|t| std::fs::read_to_string(t.unwrap().path().join("stat")).unwrap())
            .collect();
        assert!(threads.len() == 2 && threads[1].contains(" (vcpu) S "), "{threads:?}");
        let pidfd = pidfd_open(pid).unwrap();
        let again = pidfd.try_clone().unwrap();
        assert!(!exited(&pidfd));
        assert_eq!(sigkill(&pidfd), Ok(()));
        assert!(exited(&again), "seen through a clone held across the death");
        assert_eq!(sigkill(&again), Err(libc::ESRCH));
        assert_eq!(std::fs::read_to_string(format!("{dir}/stat")).unwrap_err().kind(), std::io::ErrorKind::NotFound);
        assert_eq!((pids(), std::path::Path::new(&dir).exists()), (Vec::new(), false));
        assert_eq!(pidfd_open(pid).unwrap_err().raw_os_error(), Some(libc::ESRCH));
    });
    format!("{pid}")
}

/// A process whose last thread returns has ended too, and a task waiting on its pidfd hears of it.
fn process_ends() -> String {
    simos::spawn_in(Proc(1001), || std::thread::sleep(Duration::from_millis(50)));
    let pid = simos::exec(Proc(1001), &VMM, VMM_UID);
    in_proc(1002, move || {
        let pidfd = pidfd_open(pid).unwrap();
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let pidfd = tokio::io::unix::AsyncFd::with_interest(pidfd, tokio::io::Interest::READABLE).unwrap();
            drop(pidfd.readable().await.unwrap());
            assert!(exited(pidfd.get_ref()) && pids().is_empty());
        });
    });
    format!("{pid}")
}

fn refused_poll() -> String {
    // SAFETY: no descriptors.
    unsafe { libc::poll(std::ptr::null_mut(), 0, 1) };
    String::new()
}

fn refused_exit() -> String {
    std::process::exit(0)
}

fn unknown_syscall() -> String {
    // SAFETY: no arguments.
    unsafe { libc::syscall(libc::SYS_getpid) };
    String::new()
}

fn refused_address() -> String {
    let _ = std::net::TcpStream::connect(SocketAddr::from(([10, 0, 0, 1], PORT)));
    String::new()
}

// --- loopback TCP ---

const PORT: u16 = 7000;

fn local() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], PORT))
}

/// A process with a runtime of its own, and what it makes.
struct Node<R> {
    thread: std::thread::JoinHandle<()>,
    made: std::sync::mpsc::Receiver<R>,
}

impl<R> Node<R> {
    fn join(self) -> R {
        self.thread.join().unwrap();
        self.made.recv().unwrap()
    }
}

/// Run `f` on a new runtime in `proc`.
fn node<R: Send + 'static, F: Future<Output = R>>(proc: u32, f: impl FnOnce() -> F + Send + 'static) -> Node<R> {
    let (make, made) = std::sync::mpsc::channel();
    let thread = simos::spawn_in(Proc(proc), move || make.send(runtime().block_on(f())).unwrap());
    Node { thread, made }
}

/// Connect, waiting for the listener to be there.
async fn dial() -> TcpStream {
    loop {
        match TcpStream::connect(local()).await {
            Ok(s) => return s,
            Err(e) => assert_eq!(e.kind(), ErrorKind::ConnectionRefused),
        }
        tokio::time::sleep(Duration::from_micros(50)).await;
    }
}

/// Send back what each connection sends, until it ends.
async fn echo(listener: TcpListener) {
    loop {
        let (mut s, _) = listener.accept().await.unwrap();
        tokio::spawn(async move {
            let (mut read, mut write) = s.split();
            tokio::io::copy(&mut read, &mut write).await.unwrap();
        });
    }
}

fn echo_server(proc: u32) {
    node(proc, || async { echo(TcpListener::bind(local()).await.unwrap()).await });
}

/// Say `said` and hear it back.
async fn exchange(s: &mut TcpStream, said: &[u8]) {
    s.write_all(said).await.unwrap();
    let mut heard = vec![0; said.len()];
    s.read_exact(&mut heard).await.unwrap();
    assert_eq!(heard, said);
}

fn tcp_echo() -> String {
    echo_server(1);
    let client = node(2, || async {
        let mut s = dial().await;
        s.set_nodelay(true).unwrap();
        assert_eq!(s.peer_addr().unwrap(), local());
        assert_eq!(s.local_addr().unwrap().ip(), local().ip());
        for i in 0..8 {
            exchange(&mut s, format!("message {i}").as_bytes()).await;
        }
        simos::now()
    });
    let took = client.join();
    simos::kill(Proc(1));
    format!("{took:?}")
}

fn pattern(i: usize) -> u8 {
    (i % 251) as u8
}

const LARGE: usize = 512 * 1024;

/// Far more than a connection holds, sent in pieces and by vectors to a slower reader with a small buffer.
fn tcp_large() -> String {
    let server = node(1, || async {
        let listener = TcpListener::bind(local()).await.unwrap();
        let (mut s, _) = listener.accept().await.unwrap();
        // Long enough for the writer to fill the connection.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (mut buf, mut got, mut reads, mut short) = ([0; 3000], 0, 0, 0);
        loop {
            let n = s.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            assert!(buf[..n].iter().enumerate().all(|(i, b)| *b == pattern(got + i)), "wrong bytes after {got}");
            // The first 60,000 bytes have all arrived: a read that leaves room among them was cut short.
            short += usize::from(got + buf.len() <= 60_000 && n < buf.len());
            got += n;
            reads += 1;
        }
        assert_eq!(got, LARGE);
        assert!(short > 0, "no read returned less than had arrived");
        format!("{reads} {short}")
    });
    let client = node(2, || async {
        let s = dial().await;
        let data: Vec<u8> = (0..LARGE).map(pattern).collect();
        let (mut sent, mut full) = (0, 0);
        while sent < LARGE {
            let end = LARGE.min(sent + 8192);
            let (a, b) = data[sent..end].split_at((end - sent) / 3);
            match s.try_write_vectored(&[IoSlice::new(a), IoSlice::new(b)]) {
                Ok(n) => sent += n,
                Err(e) => {
                    assert_eq!(e.kind(), ErrorKind::WouldBlock);
                    full += 1;
                    s.writable().await.unwrap();
                }
            }
        }
        assert!(full > 0, "the connection never filled");
        full
    });
    let full = client.join();
    let reads = server.join();
    format!("{reads} {full}")
}

fn tcp_refused() -> String {
    node(2, || async { assert_eq!(TcpStream::connect(local()).await.unwrap_err().kind(), ErrorKind::ConnectionRefused) }).join();
    "refused".into()
}

fn tcp_abort() -> String {
    node(1, || async {
        let listener = TcpListener::bind(local()).await.unwrap();
        let (mut s, _) = listener.accept().await.unwrap();
        // Or the reset may find the other end still connecting.
        s.read_exact(&mut [0; 1]).await.unwrap();
        #[allow(deprecated)]
        s.set_linger(Some(Duration::ZERO)).unwrap();
        drop(s);
        std::future::pending::<()>().await;
    });
    let client = node(2, || async {
        let mut s = dial().await;
        s.write_all(&[1]).await.unwrap();
        s.read(&mut [0; 1]).await.map_err(|e| e.kind())
    });
    let got: Result<usize, ErrorKind> = client.join();
    assert_eq!(got, Err(ErrorKind::ConnectionReset), "a close that does not linger resets");
    format!("{got:?}")
}

/// A killed process's files are closed: a lock it held is free.
fn kill_closes_files() -> String {
    let path = std::env::temp_dir().join(format!("simos-killed-{}", std::process::id()));
    let held = File::create(&path).unwrap();
    let theirs = path.clone();
    simos::spawn_in(Proc(1), move || {
        let file = File::create(theirs).unwrap();
        file.try_lock().unwrap();
        std::thread::sleep(Duration::from_secs(3600));
    });
    std::thread::sleep(Duration::from_secs(1));
    assert!(held.try_lock().is_err(), "the lock is the other process's");
    simos::kill(Proc(1));
    held.try_lock().expect("a dead process holds no lock");
    std::fs::remove_file(path).unwrap();
    "freed".into()
}

/// The server dies at a random moment of a transfer, having read what it was sent or not: the client learns it, by end of file or reset.
fn tcp_peer_killed() -> String {
    let reads = simos::random() % 2 == 0;
    node(1, move || async move {
        let listener = TcpListener::bind(local()).await.unwrap();
        let (s, _) = listener.accept().await.unwrap();
        let (mut read, mut write) = s.into_split();
        tokio::spawn(async move {
            let mut buf = [0; 1024];
            while reads && read.read(&mut buf).await.unwrap() > 0 {}
            std::future::pending::<()>().await;
        });
        loop {
            write.write_all(&[1; 1024]).await.unwrap();
            tokio::time::sleep(Duration::from_micros(100)).await;
        }
    });
    let (connected, connection) = std::sync::mpsc::channel();
    let client = node(2, || async move {
        let (mut read, mut write) = dial().await.into_split();
        connected.send(()).unwrap();
        let writer = tokio::spawn(async move {
            loop {
                if let Err(e) = write.write_all(&[2; 512]).await {
                    return (write, e.kind());
                }
                tokio::time::sleep(Duration::from_micros(300)).await;
            }
        });
        let (mut got, mut buf) = (0, [0; 700]);
        let end = loop {
            match read.read(&mut buf).await {
                Ok(0) => break None,
                Ok(n) => got += n,
                Err(e) => break Some(e.kind()),
            }
        };
        let (_write, wrote) = writer.await.unwrap();
        assert!(matches!(end, None | Some(ErrorKind::ConnectionReset)), "{end:?}");
        assert!(matches!(wrote, ErrorKind::ConnectionReset | ErrorKind::BrokenPipe), "{wrote:?}");
        format!("{got} {end:?} {wrote:?}")
    });
    connection.recv().unwrap();
    std::thread::sleep(Duration::from_micros(simos::random() % 10_000));
    simos::kill(Proc(1));
    format!("{reads} {}", client.join())
}

/// A server restarts on its port, its connections still open when it dies.
fn tcp_rebind() -> String {
    echo_server(1);
    node(2, || async {
        let mut old = dial().await;
        exchange(&mut old, b"one").await;
        simos::kill(Proc(1));
        echo_server(3);
        exchange(&mut dial().await, b"two").await;
    })
    .join();
    "rebound".into()
}

// --- Unix sockets ---

const SOCK: &str = "api.sock";

/// Run an echo server on [`SOCK`] in `proc`; returns once it listens.
fn unix_server(proc: u32) {
    let (up, listening) = std::sync::mpsc::channel();
    node(proc, || async move {
        let listener = UnixListener::bind(SOCK).unwrap();
        up.send(()).unwrap();
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (mut read, mut write) = s.split();
                tokio::io::copy(&mut read, &mut write).await.unwrap();
            });
        }
    });
    listening.recv().unwrap();
}

async fn hear(s: &mut UnixStream, said: &[u8]) {
    s.write_all(said).await.unwrap();
    let mut heard = vec![0; said.len()];
    s.read_exact(&mut heard).await.unwrap();
    assert_eq!(heard, said);
}

/// Echo over a path, through each call a stream is used by, and dialled as instd dials a VM's socket.
fn unix_echo() -> String {
    unix_server(1);
    let took = node(2, || async {
        let mut s = UnixStream::connect(SOCK).await.unwrap();
        assert_eq!(s.peer_addr().unwrap().as_pathname(), Some(std::path::Path::new(SOCK)));
        assert!(s.local_addr().unwrap().is_unnamed());
        assert_eq!(s.peer_cred().unwrap().pid(), Some(100_001));
        for i in 0..8 {
            hear(&mut s, format!("message {i}").as_bytes()).await;
        }
        // `writev`, `readv` and `read(2)`, each of which may move a part.
        let said = b"by vectors";
        assert!(s.write_vectored(&[IoSlice::new(&said[..3]), IoSlice::new(&said[3..])]).await.unwrap() > 0);
        s.readable().await.unwrap();
        let (mut a, mut b) = ([0; 2], [0; 16]);
        let n = loop {
            match s.try_read_vectored(&mut [IoSliceMut::new(&mut a), IoSliceMut::new(&mut b)]) {
                Ok(n) => break n,
                Err(e) => assert_eq!(e.kind(), ErrorKind::WouldBlock),
            }
            s.readable().await.unwrap();
        };
        assert_eq!([&a[..], &b[..]].concat()[..n], said[..n]);
        // The node's own descriptor, dialled through `/proc/self/fd` by a blocking connect.
        let node = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_PATH).open(SOCK).unwrap();
        let std = std::os::unix::net::UnixStream::connect(format!("/proc/self/fd/{}", node.as_raw_fd())).unwrap();
        std.set_nonblocking(true).unwrap();
        let mut s = UnixStream::from_std(std).unwrap();
        hear(&mut s, b"by descriptor").await;
        s.write_all(b"x").await.unwrap();
        s.readable().await.unwrap();
        let mut one = [0u8; 1];
        // SAFETY: a live byte of this thread's.
        while unsafe { libc::read(s.as_raw_fd(), one.as_mut_ptr().cast(), 1) } != 1 {
            tokio::time::sleep(Duration::from_micros(50)).await;
        }
        assert_eq!(&one, b"x");
        simos::now()
    })
    .join();
    format!("{took:?}")
}

/// What a path answers as it is bound, its listener killed, unlinked and bound again.
fn unix_names() -> String {
    let refused = |want: ErrorKind| async move { assert_eq!(UnixStream::connect(SOCK).await.unwrap_err().kind(), want) };
    node(2, move || async move {
        refused(ErrorKind::NotFound).await;
        std::fs::write(SOCK, b"").unwrap();
        refused(ErrorKind::ConnectionRefused).await;
        std::fs::remove_file(SOCK).unwrap();
    })
    .join();
    unix_server(1);
    // Another machine's kernel has no listener there.
    node(1001, move || refused(ErrorKind::ConnectionRefused)).join();
    node(2, move || async move {
        let mut s = UnixStream::connect(SOCK).await.unwrap();
        hear(&mut s, b"one").await;
        simos::kill(Proc(1));
        assert_eq!(s.read(&mut [0; 8]).await.unwrap(), 0);
        assert_eq!(s.write_all(b"two").await.unwrap_err().kind(), ErrorKind::BrokenPipe);
        assert!(std::fs::metadata(SOCK).unwrap().file_type().is_socket());
        refused(ErrorKind::ConnectionRefused).await;
        assert_eq!(UnixListener::bind(SOCK).unwrap_err().kind(), ErrorKind::AddrInUse);
    })
    .join();
    node(3, move || async move {
        std::fs::remove_file(SOCK).unwrap();
        let listener = UnixListener::bind(SOCK).unwrap();
        // Bound aside and renamed over, as instd publishes its sockets.
        std::fs::rename(SOCK, "moved.sock").unwrap();
        refused(ErrorKind::NotFound).await;
        let mut client = UnixStream::connect("moved.sock").await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        std::fs::remove_file("moved.sock").unwrap();
        client.write_all(b"still up").await.unwrap();
        let mut heard = [0; 8];
        server.read_exact(&mut heard).await.unwrap();
        assert_eq!(&heard, b"still up");
    })
    .join();
    "names".into()
}

// --- a root per node ---

/// Two nodes make, write and bind the same absolute paths, and each sees its own. No path of theirs leads out of their root.
fn own_roots() -> String {
    std::fs::create_dir("shared").unwrap();
    simos::share("/mnt/shared", Path::new("shared"));
    let nodes = [1u32, 2].map(|n| {
        let dir = format!("node{n}");
        std::fs::create_dir_all(&dir).unwrap();
        simos::set_root(n, Path::new(&dir));
        node(n * 1000, move || async move {
            let who = format!("node {n}");
            std::fs::create_dir_all("/run/app").unwrap();
            let listener = UnixListener::bind("/run/app/sock").unwrap();
            std::fs::write("/run/app/who.new", &who).unwrap();
            std::fs::rename("/run/app/who.new", "/run/app/who").unwrap();
            // Meanwhile the other node does the same.
            tokio::time::sleep(Duration::from_secs(1)).await;
            for path in ["/run/app/who", "run/app/who", "/../../run/app/../app/who"] {
                assert_eq!(std::fs::read_to_string(path).unwrap(), who, "{path}");
            }
            let mut client = UnixStream::connect("/run/app/sock").await.unwrap();
            assert_eq!(client.peer_addr().unwrap().as_pathname(), Some(Path::new("/run/app/sock")));
            let (mut server, _) = listener.accept().await.unwrap();
            server.write_all(who.as_bytes()).await.unwrap();
            let mut heard = vec![0; who.len()];
            client.read_exact(&mut heard).await.unwrap();
            assert_eq!(heard, who.as_bytes());
            assert_eq!(std::env::current_dir().unwrap(), Path::new("/"));
            assert_eq!(std::fs::canonicalize("run/./app/who").unwrap(), Path::new("/run/app/who"));
            assert!(Path::new("/proc/meminfo").exists(), "the simulation's, not the root's");
            if n == 1 {
                assert_eq!(std::fs::read_link("/link").unwrap(), Path::new("/run/app"));
                assert_eq!(std::fs::read_to_string("/link/who").unwrap(), who);
                assert_eq!(std::fs::canonicalize("/link/who").unwrap(), Path::new("/run/app/who"));
            }
            std::fs::create_dir_all("/mnt/shared/from").unwrap();
            std::fs::write(format!("/mnt/shared/from/{n}"), &who).unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            let other = 3 - n;
            assert_eq!(std::fs::read_to_string(format!("/mnt/shared/from/{other}")).unwrap(), format!("node {other}"));
            assert_eq!(std::fs::canonicalize("/mnt/shared/from").unwrap(), Path::new("/mnt/shared/from"));
            assert_eq!(std::fs::read_dir("/mnt/shared/from").unwrap().map(|e| e.unwrap().metadata().unwrap().len()).count(), 2);
            std::fs::create_dir("/run/gone").unwrap();
            std::fs::write("/run/gone/f", b"").unwrap();
            std::fs::remove_dir_all("/run/gone").unwrap();
            assert!(!Path::new("/run/gone").exists());
        })
    });
    nodes.map(Node::join);
    for n in [1, 2] {
        assert_eq!(std::fs::read_to_string(format!("node{n}/run/app/who")).unwrap(), format!("node {n}"));
    }
    "apart".into()
}

/// A directory and a socket named through the process's own descriptors, as a path and as the start of one.
fn proc_self_fd() -> String {
    std::fs::create_dir("root").unwrap();
    simos::set_root(1, Path::new("root"));
    node(1000, || async {
        simos::exec(Proc(1000), &["server"], VMM_UID);
        std::fs::create_dir_all("/run/jail").unwrap();
        let opened = |path: &str| std::fs::OpenOptions::new().read(true).custom_flags(libc::O_PATH).open(path).unwrap();
        let dir = opened("/run/jail");
        let by_fd = format!("/proc/self/fd/{}", dir.as_raw_fd());
        assert!(std::fs::metadata(&by_fd).unwrap().is_dir());
        assert_eq!(std::fs::read_link(&by_fd).unwrap(), Path::new("/run/jail"));
        std::fs::write(format!("{by_fd}/f"), b"through").unwrap();
        assert_eq!(std::fs::read("/run/jail/f").unwrap(), b"through");
        let file = opened("/run/jail/f");
        assert_eq!(std::fs::read(format!("/proc/self/fd/{}", file.as_raw_fd())).unwrap(), b"through");
        let listener = UnixListener::bind(format!("{by_fd}/api.sock")).unwrap();
        let socket = opened("/run/jail/api.sock");
        for path in [format!("{by_fd}/api.sock"), format!("/proc/self/fd/{}", socket.as_raw_fd())] {
            let mut client = UnixStream::connect(&path).await.unwrap();
            assert_eq!(client.peer_cred().unwrap().uid(), VMM_UID);
            let (mut server, _) = listener.accept().await.unwrap();
            server.write_all(b"x").await.unwrap();
            let mut heard = [0];
            client.read_exact(&mut heard).await.unwrap();
        }
    })
    .join();
    "dialled".into()
}

fn refused_under_a_root() -> String {
    simos::set_root(1, Path::new("."));
    in_proc(1000, || {
        // SAFETY: a C string.
        unsafe { libc::truncate(c"/x".as_ptr(), 0) };
    });
    String::new()
}

// --- order bugs ---

/// Two threads; the bug needs the second to run from its first step to its last inside one window of the first: two ordering constraints. The
/// second is long, so a random walk, which leaves a thread at every other step, all but never gets there.
fn depth_2() -> String {
    order_bug_between(|started, done| {
        (0..100).for_each(|_| step_after(&started));
        done.store(true, Ordering::Relaxed);
    })
}

/// The second thread must start inside the first's window and be left inside a window of its own: three ordering constraints.
fn depth_3() -> String {
    order_bug_between(|started, inside| {
        (0..8).for_each(|_| step_after(&started));
        inside.store(true, Ordering::Relaxed);
        step();
        inside.store(false, Ordering::Relaxed);
        (0..10).for_each(|_| step());
    })
}

fn step_after(started: &AtomicBool) {
    started.store(true, Ordering::Relaxed);
    step();
}

/// The first thread checks that the second has not started, takes one step, and finds what the second only sets far into its run.
fn order_bug_between(second: fn(Arc<AtomicBool>, Arc<AtomicBool>)) -> String {
    let started = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(AtomicBool::new(false));
    let bug = Arc::new(AtomicBool::new(false));
    let (s, i, b) = (Arc::clone(&started), Arc::clone(&seen), Arc::clone(&bug));
    let checker = std::thread::spawn(move || {
        (0..3).for_each(|_| step());
        let before = s.load(Ordering::Relaxed);
        step();
        if !before && i.load(Ordering::Relaxed) {
            b.store(true, Ordering::Relaxed);
        }
        (0..10).for_each(|_| step());
    });
    let worker = std::thread::spawn(move || second(started, seen));
    checker.join().unwrap();
    worker.join().unwrap();
    if bug.load(Ordering::Relaxed) { "BUG".into() } else { "fine".into() }
}

// --- speed ---

const ROUNDS: u32 = 100_000;

fn switches() -> String {
    let (to, from_main) = std::sync::mpsc::channel::<()>();
    let (back, at_main) = std::sync::mpsc::channel::<()>();
    let echo = std::thread::spawn(move || from_main.iter().for_each(|()| back.send(()).unwrap()));
    for _ in 0..ROUNDS {
        to.send(()).unwrap();
        at_main.recv().unwrap();
    }
    drop(to);
    echo.join().unwrap();
    String::new()
}

fn idle() -> String {
    String::new()
}

fn switches_among_dead() -> String {
    dead();
    switches()
}

/// 2000 threads that have been killed.
fn dead() -> String {
    for p in 1..=20 {
        drop(simos::spawn_in(Proc(p), || {
            (0..99).for_each(|_| drop(std::thread::spawn(|| std::thread::park())));
            std::thread::park();
        }));
        std::thread::sleep(Duration::from_millis(1));
        simos::kill(Proc(p));
    }
    String::new()
}

fn calls() -> String {
    (0..ROUNDS).for_each(|_| step());
    String::new()
}
