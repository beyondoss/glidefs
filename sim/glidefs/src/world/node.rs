//! A machine that runs the GlideFS daemon: processes that can die at any instant, a disk that outlives them and a link to the cloud.
//!
//! The daemon starts as `glidefs/src/cli/server.rs` starts it (`prepare_router`, `build_router_only`, the loops of `serve_with_router_inner`),
//! and requests go through the production handler. It restarts under its guests in the three ways it does in production:
//!
//! * A crash: every process of the machine dies at once (`KillMode=mixed` takes the successor with the daemon).
//! * A handoff (`systemctl reload`): the daemon starts a second process and runs the production predecessor and successor between them, over a
//!   socket pair instead of the socket they bind.
//! * A stop (`SIGTERM`): the steps of the signal loop's exit, while the guests' devices go on writing.
//!
//! What a machine has and the simulator does not:
//!
//! * A kernel to make `/dev/nbdN`. A PUT takes the default transport, `nbd`; netlink refuses (the simulator runs unprivileged), and production
//!   carries on without the device (`block/api.rs:880`). It then writes no `nbd_devices.json`, which is how a restart knows its volumes
//!   (`block/router.rs:2234`), so [`Devices`] keeps the map, in a file of its own ([`DEVICE_MAP`]): the NBD and ublk servers, whose every
//!   registration fails here, rewrite theirs from their own empty lists on each removal. A boot puts it where a boot looks.
//! * The probe for conditional requests (`server.rs:130`): it judges the store, and the fake is not on trial.
//! * The foyer and pack-index caches (their own threads and io_uring): the clean cache is in memory, pack indexes are read from the store.
//! * The scrubber (off by default, `config.rs:526`) and the SSD capacity monitor, which acts on the build machine's real free space.
//! * ublk devices, which this build has no driver for. Removing one waits for the requests it holds ([`InFlight`]). What the kernel does with one in a
//!   handoff is done here ([`Node::io`]): a request the guest
//!   has sent and no daemon has answered is given to the successor, once, as `UBLK_F_USER_RECOVERY_REISSUE` (`block/ublk/device.rs`) and a
//!   reconfigured NBD device (`block/nbd/mod.rs`) give it. A request sent between the two daemons waits. A daemon that crashes or stops takes its
//!   guests' requests with it here, though a kernel would hold those for the next one too.
//!
//! The world never touches a node's runtime: a killed thread may hold any of its locks. A call is a job on a channel the daemon reads, and its
//! answer a slot the caller watches.
use super::cloud::Link;
use super::guest::Transport;
use super::tail;
use crate::history::{Answer, Boot, DiskLeft, History, PAGE, What};
use crate::plan::{GuestPath, Io, NodeId, Setup, StepId, Vol};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt};
use glidefs::block::api::handle_request_for_test;
use glidefs::block::handler::BlockHandler;
use glidefs::block::pack_index_cache::PackIndexCache;
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::block::write_cache::{WriteCacheConfig, set_successor_passive};
use glidefs::handoff::predecessor::{HandoffOutcome, Successor, run_predecessor_on};
use glidefs::handoff::successor::run_successor_on;
use glidefs::handoff::{HandoffCoordinator, HandoffTimeouts};
use glidefs::block::{base_cache::DEFAULT_BASE_CACHE_BYTES, cache::SimpleBlockCache};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request};
use simos::{Disk, resume, stall};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::Write;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak, mpsc};
use std::time::{Duration, Instant};

/// What an HTTP call came to.
#[derive(Debug)]
pub enum Reply {
    Answered(u16, String),
    /// The node died, or was down: the request may or may not have happened.
    Died,
    TimedOut,
}

/// What guest I/O came to.
#[derive(Debug)]
pub enum IoReply {
    Answered(Answer),
    Died,
    TimedOut,
}

pub fn name(vol: Vol) -> String {
    format!("vol-{vol}")
}

/// `[servers.nbd]`, unconfigured.
fn nbd_config() -> glidefs::config::NbdConfig {
    serde_json::from_str("{}").expect("every field has a default")
}

/// `RestartSec` of `deploy/systemd/glidefs.service`: how long after a daemon fails the next one starts.
const RESTART_AFTER: Duration = Duration::from_secs(10);

/// The processes that are successors not yet serving. In production each is a process of its own, and its
/// `block::write_cache::set_successor_passive` a static of its own; here all share one, set for whoever runs.
static PASSIVE: Mutex<Vec<u32>> = Mutex::new(Vec::new());

/// Told by the scheduler whose thread runs next ([`simos::on_run`]).
pub fn runs(proc: simos::Proc) {
    set_successor_passive(PASSIVE.lock().expect("no thread dies holding the list").contains(&proc.0));
}

fn passive(proc: simos::Proc, is: bool) {
    let mut list = PASSIVE.lock().expect("no thread dies holding the list");
    list.retain(|p| *p != proc.0);
    if is {
        list.push(proc.0);
    }
}

pub struct Node {
    pub id: NodeId,
    dir: PathBuf,
    setup: Setup,
    link: Link,
    history: Arc<History>,
    machine: Mutex<Machine>,
    disk: Disk,
    flips: Mutex<tail::Flips>,
    /// Which of the names this node has gone by it goes by now: instd keeps it beside its own state, not in the cache.
    holder: AtomicU32,
}

#[derive(Default)]
struct Machine {
    boots: u32,
    /// How often the machine itself has restarted, and with it its guests and its instd.
    restarts: u32,
    /// How many faults are holding the machine off, stopped or full. Each ends by itself, and the last to end heals.
    off: u32,
    stopped: u32,
    full: u32,
    unreadable: u32,
    /// How far this machine's wall clock is off, in milliseconds. A new process reads the same clock.
    skew_ms: i32,
    /// The processes that have not been killed, oldest first. Nothing of a killed one is ever dropped: its destructors never run.
    procs: Vec<Arc<Process>>,
}

struct Process {
    boot: Boot,
    proc: simos::Proc,
    jobs: mpsc::Sender<Order>,
    bell: Arc<Bell>,
    up: AtomicBool,
    /// The daemon that started it to take over from it.
    parent: Option<simos::Proc>,
    /// Stopping: it takes no more requests.
    stopping: AtomicBool,
    /// A successor serves in its place: its devices go on, with what they have not had answered.
    handed: AtomicBool,
    /// The guest requests sent to it and not answered. Locked around no hooked call.
    guests: Mutex<BTreeSet<StepId>>,
    /// Its ends of sockets, kept so that they close when it dies, as the kernel closes them.
    socks: Mutex<Vec<OwnedFd>>,
}

impl Process {
    fn closes(&self) {
        for s in self.socks.lock().expect("no thread dies holding a process's sockets").iter() {
            // SAFETY: a descriptor this owns.
            unsafe { libc::shutdown(s.as_raw_fd(), libc::SHUT_RDWR) };
        }
    }

    fn holds(&self, sock: &OwnedFd) {
        let dup = sock.try_clone().expect("a descriptor");
        self.socks.lock().expect("no thread dies holding a process's sockets").push(dup);
    }
}

/// What a daemon's main thread is told.
enum Order {
    Run(Job),
    /// A signal the loop takes; `done` is set when what it began is over.
    Signal(Signal, Arc<AtomicBool>),
    /// The signal loop ends and `main` returns: the runtime is dropped, the process exits, and after `restart` another starts.
    Exit { restart: Option<Duration> },
}

#[derive(Clone, Copy)]
enum Signal {
    /// `systemctl reload`.
    Hup,
    /// `systemctl restart`, the first half.
    Term,
}

/// A request on its way into a daemon.
type Job = Box<dyn FnOnce(Arc<Daemon>) -> BoxFuture<'static, ()> + Send>;

/// What rings when a process answers or dies. Its lock is held around no hooked call, so a killed thread never holds it.
#[derive(Default)]
struct Bell {
    dead: Mutex<bool>,
    rang: Condvar,
}

enum Lost {
    Died,
    TimedOut,
}

impl Bell {
    fn ring(&self) {
        drop(self.dead.lock().expect("no thread dies holding the bell"));
        self.rang.notify_all();
    }

    fn die(&self) {
        *self.dead.lock().expect("no thread dies holding the bell") = true;
        self.rang.notify_all();
    }

    /// Wait for `ready` to have something. An answer given before the death is an answer.
    fn wait<T>(&self, within: Duration, mut ready: impl FnMut() -> Option<T>) -> Result<T, Lost> {
        let until = Instant::now() + within;
        let mut dead = self.dead.lock().expect("no thread dies holding the bell");
        loop {
            if let Some(v) = ready() {
                return Ok(v);
            }
            if *dead {
                return Err(Lost::Died);
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Lost::TimedOut);
            }
            dead = self.rang.wait_timeout(dead, left).expect("no thread dies holding the bell").0;
        }
    }
}

/// One started daemon, as its own threads see it.
struct Daemon {
    router: Arc<ExportRouter>,
    devices: Arc<Devices>,
    transport: Transport,
    /// One handoff at a time (`server.rs`, `handoff_in_progress`), and no other signal while it is awaited.
    handoff: tokio::sync::Mutex<()>,
    /// Once stopping, what the guests' devices hold: the router forgets its exports as it drains them, and ublk goes on calling them.
    held: Mutex<Option<BTreeMap<String, Arc<BlockHandler>>>>,
    in_flight: Arc<InFlight>,
}

/// The requests the kernel has given a zero-copy device and has no answer to. Removing a ublk device (`UBLK_CMD_STOP_DEV`, `del_gendisk`) waits for
/// them, and the device takes no other. An NBD device is only disconnected: nothing waits.
#[derive(Default)]
struct InFlight {
    of: Mutex<Devs>,
    answered: tokio::sync::Notify,
}

#[derive(Default)]
struct Devs {
    busy: BTreeMap<String, u32>,
    /// The handler each removed device had: what is sent to it now has no device to go to.
    gone: BTreeMap<String, Weak<BlockHandler>>,
}

struct Sent(Arc<InFlight>, String);

impl InFlight {
    fn devs(&self) -> std::sync::MutexGuard<'_, Devs> {
        self.of.lock().expect("no thread dies holding the requests")
    }

    /// `None`: the device this handler had is gone.
    fn send(self: &Arc<Self>, name: &str, h: &Arc<BlockHandler>) -> Option<Sent> {
        let mut devs = self.devs();
        if devs.gone.get(name).is_some_and(|g| g.as_ptr() == Arc::as_ptr(h)) {
            return None;
        }
        *devs.busy.entry(name.to_string()).or_default() += 1;
        Some(Sent(Arc::clone(self), name.to_string()))
    }

    /// A `PUT` answered OK has given the volume a device, also one whose removal failed half way (`block/api.rs`, the attach of an export with no
    /// device).
    fn registered(&self, name: &str) {
        self.devs().gone.remove(name);
    }

    async fn remove(&self, name: &str, h: Option<Arc<BlockHandler>>) {
        if let Some(h) = h {
            self.devs().gone.insert(name.to_string(), Arc::downgrade(&h));
        }
        loop {
            let mut answered = std::pin::pin!(self.answered.notified());
            answered.as_mut().enable();
            if !self.devs().busy.contains_key(name) {
                return;
            }
            answered.await;
        }
    }
}

impl Drop for Sent {
    fn drop(&mut self) {
        let mut devs = self.0.devs();
        if let std::collections::btree_map::Entry::Occupied(mut n) = devs.busy.entry(std::mem::take(&mut self.1)) {
            *n.get_mut() -= 1;
            if *n.get() == 0 {
                n.remove();
            }
        }
        drop(devs);
        self.0.answered.notify_waiters();
    }
}

impl Daemon {
    async fn handler(&self, name: &str) -> Option<Arc<BlockHandler>> {
        let held = self.held.lock().expect("no thread dies holding the devices").as_ref().map(|h| h.get(name).cloned());
        match held {
            Some(h) => h,
            None => self.router.get_handler(name).await,
        }
    }
}

/// The device map, under a name no production code writes.
const DEVICE_MAP: &str = "sim_devices.json";

/// The guests' devices, as far as the daemon's disk remembers them.
struct Devices {
    map: PathBuf,
    /// The exports this process has a device for, and its index.
    held: tokio::sync::Mutex<BTreeMap<String, i32>>,
}

impl Devices {
    /// The map as the last process left it: a name stays in it until it has a device again or is detached or purged (`ARCHITECTURE.md`, "An export
    /// the node was serving is served again with no request"). An unreadable one names nothing.
    fn open(map: PathBuf) -> Devices {
        // The map is sealed: its JSON, then a checksum (`block/local_record.rs`).
        let unsealed = |b: Vec<u8>| {
            let json = b.get(..b.len().checked_sub(4)?)?;
            (glidefs::block::local_record::seal(json) == b).then(|| serde_json::from_slice(json).ok())?
        };
        let held = std::fs::read(&map).ok().and_then(unsealed).unwrap_or_default();
        Devices { map, held: tokio::sync::Mutex::new(held) }
    }

    /// A `PUT` that answered has registered its device before it did (`block/api.rs`, `register_device`), though a stop that began meanwhile
    /// may have taken the export from the router's map already.
    async fn keep(&self, name: &str) {
        let mut held = self.held.lock().await;
        if !held.contains_key(name) {
            let free = (0..).find(|i| !held.values().any(|h| h == i)).expect("an index");
            held.insert(name.to_string(), free);
            drop(self.write(&held).await);
        }
    }

    /// The device is about to go. The map forgets it first, and before any file of the export is removed (`router.rs`, `remove_kernel_device`): its
    /// directory sync, made after a removal instead, would put on disk what production may lose.
    /// Written on every removal, whatever it held, and a failure is the removal's (`block/nbd/mod.rs`, `remove_device`).
    async fn forget(&self, name: &str) -> std::io::Result<()> {
        let mut held = self.held.lock().await;
        held.remove(name);
        self.write(&held).await
    }

    /// Register what is served and has no device, one at a time, and forget what is served no more, writing the map after each change as the
    /// device server does (`block/nbd/mod.rs:420`). A stop removes no device (`router.rs`, `shutdown`), so once it has begun the map stands:
    /// `stopping` is asked after the listing, which a stop may have emptied.
    async fn sync(&self, router: &ExportRouter, stopping: impl Fn() -> bool) {
        let mut held = self.held.lock().await;
        let mut served: Vec<String> = router
            .list_exports()
            .await
            .into_iter()
            .inspect(|e| assert!(e.device.is_none(), "a real kernel device: run the simulator unprivileged"))
            .filter(|e| e.transport == "nbd")
            .map(|e| e.name)
            .collect();
        if stopping() {
            return;
        }
        served.sort();
        let gone: Vec<String> = held.keys().filter(|n| !served.contains(n) && !router.owes_export(n)).cloned().collect();
        for name in gone {
            held.remove(&name);
            drop(self.write(&held).await);
        }
        for name in served {
            if !held.contains_key(&name) {
                let free = (0..).find(|i| !held.values().any(|h| h == i)).expect("an index");
                held.insert(name, free);
                drop(self.write(&held).await);
            }
        }
    }

    /// Temporary file, fsync, rename, directory fsync, as `block::device_map::write_file`. Of an added device a failure is the daemon's log line: the
    /// next change writes the whole map again.
    async fn write(&self, held: &BTreeMap<String, i32>) -> std::io::Result<()> {
        let (map, json) = (self.map.clone(), glidefs::block::local_record::seal(&serde_json::to_vec(held).expect("a map is json")));
        let wrote = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let tmp = map.with_extension("tmp");
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&json)?;
            f.sync_all()?;
            std::fs::rename(&tmp, &map)?;
            std::fs::File::open(map.parent().expect("in the cache directory"))?.sync_all()
        });
        wrote.await.map_err(std::io::Error::other)?
    }
}

/// The volume whose file `file` of the cache directory is, by GlideFS's own naming: `{name}.{kind}`.
fn owner_of(file: &str) -> Option<Vol> {
    file.split_once('.').and_then(|(stem, _)| stem.strip_prefix("vol-")?.parse().ok())
}

impl Node {
    pub fn new(id: NodeId, dir: PathBuf, setup: Setup, link: Link, history: Arc<History>) -> Arc<Node> {
        std::fs::create_dir_all(&dir).expect("a cache directory");
        let disk = Disk::mount(&dir);
        let told = Arc::clone(&history);
        disk.on_sync_failed(move |path| {
            let file = path.to_string_lossy().into_owned();
            told.push(What::SyncFailed { node: id, vol: owner_of(&file), file });
        });
        Arc::new(Node { id, dir, setup, link, history, machine: Mutex::default(), disk, flips: Mutex::default(), holder: AtomicU32::new(1) })
    }

    fn machine(&self) -> std::sync::MutexGuard<'_, Machine> {
        self.machine.lock().expect("no thread dies holding a machine")
    }

    /// The process that takes requests: the newest one that is up.
    fn serving(&self) -> Option<Arc<Process>> {
        self.machine().procs.iter().rev().find(|p| p.up.load(Ordering::Relaxed)).cloned()
    }

    /// The boot that takes requests now; `None` while down. A call made next, with no hooked call between, reaches this boot.
    pub fn boot(&self) -> Option<Boot> {
        self.serving().map(|p| p.boot)
    }

    /// Start a daemon unless the machine is off or one is running or starting.
    pub fn start(self: &Arc<Self>) {
        let (jobs, inbox) = mpsc::channel();
        let process = {
            let mut m = self.machine();
            if m.off > 0 || !m.procs.is_empty() {
                return;
            }
            self.new_process(&mut m, jobs, None)
        };
        let (node, me) = (Arc::clone(self), Arc::clone(&process));
        self.run(&process, move || node.daemon(&me, inbox, None));
    }

    fn new_process(&self, m: &mut Machine, jobs: mpsc::Sender<Order>, parent: Option<simos::Proc>) -> Arc<Process> {
        m.boots += 1;
        let boot = Boot { node: self.id, boot: m.boots };
        let p = Arc::new(Process {
            boot,
            proc: simos::Proc(u32::from(self.id) * 1000 + m.boots),
            jobs,
            bell: Arc::default(),
            up: AtomicBool::new(false),
            parent,
            stopping: AtomicBool::new(false),
            handed: AtomicBool::new(false),
            guests: Mutex::default(),
            socks: Mutex::default(),
        });
        m.procs.push(Arc::clone(&p));
        p
    }

    fn run(&self, p: &Process, main: impl FnOnce() + Send + 'static) {
        simos::spawn_in(p.proc, main);
        let m = self.machine();
        set_skew(p.proc, m.skew_ms);
        if m.stopped > 0 {
            stall(p.proc);
        }
    }

    /// `spawn_successor` (`handoff/predecessor.rs`): a second daemon, told to take over from `parent` on `sock`.
    fn succeed(self: &Arc<Self>, parent: &Process, sock: OwnedFd) -> Arc<Process> {
        let (jobs, inbox) = mpsc::channel();
        let process = self.new_process(&mut self.machine(), jobs, Some(parent.proc));
        simos::adopt(process.proc, parent.proc);
        process.holds(&sock);
        let (node, me) = (Arc::clone(self), Arc::clone(&process));
        self.run(&process, move || node.daemon(&me, inbox, Some(sock)));
        process
    }

    /// The process `p` is gone, by its own exit or by `SIGKILL`; then after `restart` the next one starts. Not for a thread of `p`.
    fn end(self: &Arc<Self>, p: &Arc<Process>, restart: Option<Duration>) {
        {
            let mut m = self.machine();
            let Some(i) = m.procs.iter().position(|q| Arc::ptr_eq(q, p)) else { return };
            m.procs.remove(i);
        }
        simos::kill(p.proc);
        // Before `Down`, so that the rules know these requests did not die with it.
        if p.handed.load(Ordering::Relaxed)
            && let Some(on) = self.successor(p).map(|s| s.boot)
        {
            let guests = p.guests.lock().expect("no thread dies holding a process's requests").clone();
            guests.into_iter().for_each(|step| self.history.push(What::Reissued { step, on }));
        }
        self.gone(p, DiskLeft::Whole);
        if let Some(after) = restart {
            std::thread::sleep(after);
            self.start();
        }
    }

    /// What follows a death: the kernel closes what the process held, and the history is told of one that served or was the only one.
    fn gone(&self, p: &Arc<Process>, disk: DiskLeft) {
        passive(p.proc, false);
        p.closes();
        if p.up.load(Ordering::Relaxed) || p.parent.is_none() {
            self.history.push(What::Down { boot: p.boot, disk });
        }
        p.bell.die();
        // Its channel and bell stay: a dropped sender would wake threads that are dead.
        std::mem::forget(Arc::clone(p));
    }

    /// The daemon started to take over from `p`, while it lives.
    fn successor(&self, p: &Process) -> Option<Arc<Process>> {
        self.machine().procs.iter().find(|s| s.parent == Some(p.proc)).cloned()
    }

    /// Whether the only daemon there is is a successor that does not serve yet.
    pub fn succeeding(&self) -> bool {
        let m = self.machine();
        !m.procs.is_empty() && m.procs.iter().all(|p| p.parent.is_some() && !p.up.load(Ordering::Relaxed))
    }

    /// The successor of a handoff dies on its own. Whether there was one that did not yet serve.
    pub fn kill_successor(self: &Arc<Self>) -> bool {
        let found = self.machine().procs.iter().find(|p| p.parent.is_some() && !p.up.load(Ordering::Relaxed)).cloned();
        found.inspect(|p| self.end(p, None)).is_some()
    }

    /// Wait until the node serves.
    pub fn wait_up(&self, within: Duration) -> bool {
        let Some(p) = self.machine().procs.last().cloned() else { return false };
        p.bell.wait(within, || p.up.load(Ordering::Relaxed).then_some(())).is_ok()
    }

    /// Wait until a daemon here takes guest I/O. Across a handoff the old one serves until it exits, while its successor starts.
    pub fn takes_io(&self, within: Duration) -> bool {
        self.serving().is_some() || self.back(within)
    }

    /// Wait until the machine is on and its daemon serves.
    pub fn back(&self, within: Duration) -> bool {
        let end = simos::now() + within;
        while !self.wait_up(end.saturating_sub(simos::now())) {
            if simos::now() >= end {
                return false;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        true
    }

    /// The machine goes off: every process dies as by `SIGKILL`, and the disk is left as `disk` says. Until [`Self::power_on`] nothing starts.
    pub fn power_off(&self, disk: DiskLeft) {
        let (procs, last) = {
            let mut m = self.machine();
            m.off += 1;
            m.restarts += u32::from(disk != DiskLeft::Whole);
            (std::mem::take(&mut m.procs), Boot { node: self.id, boot: m.boots })
        };
        for p in &procs {
            simos::kill(p.proc);
        }
        // Each request it had in flight may or may not have left, and one that has may still land.
        if !procs.is_empty() {
            self.link.proc_died();
        }
        if disk != DiskLeft::Whole {
            simos::reboot(u32::from(self.id));
        }
        match disk {
            DiskLeft::Whole => {}
            DiskLeft::SyncedAtLeast => self.disk.power_loss(),
            DiskLeft::Nothing => self.disk.wipe(),
        }
        // A machine that was already off can still lose what its disk had not synced, or the disk itself.
        if procs.is_empty() && disk != DiskLeft::Whole {
            self.history.push(What::Down { boot: last, disk });
        }
        for p in procs {
            self.gone(&p, disk);
        }
        if disk == DiskLeft::SyncedAtLeast {
            self.flips().cut();
            self.lost_tails();
        }
    }

    fn flips(&self) -> std::sync::MutexGuard<'_, tail::Flips> {
        self.flips.lock().expect("no thread dies holding the flips")
    }

    /// Tell the history of each volume whose WAL the next open will read with a flipped record it takes for unfinished ([`tail`]).
    fn lost_tails(&self) {
        let lost: std::collections::BTreeSet<Vol> =
            self.flips().wals().filter(|(_, path, at, byte)| self.disk.peek(path).is_some_and(|wal| tail::unfinished(&wal, *at, *byte))).map(|f| f.0).collect();
        for vol in lost {
            self.history.push(What::LostTail { node: self.id, vol });
        }
    }

    /// The disk instd keeps its name on is gone too.
    pub fn new_holder(&self) {
        self.holder.fetch_add(1, Ordering::Relaxed);
    }

    pub fn holder(&self) -> u32 {
        self.holder.load(Ordering::Relaxed)
    }

    /// How often the machine has restarted. A daemon that restarts alone leaves it, and the guests run on.
    pub fn restarts(&self) -> u32 {
        self.machine().restarts
    }

    /// One reason to be off has passed; with none left, the daemon starts.
    pub fn power_on(self: &Arc<Self>) {
        self.machine().off -= 1;
        self.start();
    }

    /// Every thread of the machine stops where it is.
    pub fn pause(&self) {
        let mut m = self.machine();
        m.stopped += 1;
        m.procs.iter().for_each(|p| stall(p.proc));
    }

    pub fn unpause(&self) {
        let mut m = self.machine();
        m.stopped -= 1;
        if m.stopped == 0 {
            m.procs.iter().for_each(|p| resume(p.proc));
        }
    }

    pub fn fill_disk(&self) {
        self.machine().full += 1;
        self.disk.set_full(true);
    }

    pub fn free_disk(&self) {
        let full = {
            let mut m = self.machine();
            m.full -= 1;
            m.full
        };
        self.disk.set_full(full > 0);
    }

    pub fn syncs(&self) -> u32 {
        self.disk.syncs()
    }

    pub fn fail_syncs(&self, n: u32) {
        self.disk.fail_syncs(n);
    }

    pub fn fail_reads(&self, n: u32) {
        self.machine().unreadable += 1;
        self.disk.fail_reads(n);
    }

    pub fn end_failing_reads(&self) {
        let left = {
            let mut m = self.machine();
            m.unreadable -= 1;
            m.unreadable
        };
        if left == 0 {
            self.disk.fail_reads(0);
        }
    }

    pub fn flip_bits(&self, n: u32) {
        for (path, at) in self.disk.flip_bits(n) {
            let what = self.rotted(&path, at);
            if let What::Rotted { vol: Some(vol), ref file, .. } = what
                && file.ends_with(".wal")
                && let Some(&byte) = self.disk.peek(&path).as_ref().and_then(|wal| wal.get(at as usize))
            {
                self.flips().flipped(vol, path, at as usize, byte);
            }
            self.history.push(what);
        }
        // The machine lost power and no daemon has opened anything since: the flip is read by the same open.
        if self.flips().unopened() {
            self.lost_tails();
        }
    }

    /// What a flip of byte `at` of `path` hit, by GlideFS's own naming: a volume's files are `{name}.{kind}`, and its data is in the two that
    /// [`WriteCacheConfig`] says, at the volume's own offsets (`write_cache/read.rs`).
    fn rotted(&self, path: &Path, at: u64) -> What {
        let file = path.strip_prefix(&self.dir).expect("a file of this disk").to_string_lossy().into_owned();
        let vol = owner_of(&file);
        let data = vol.is_some_and(|v| {
            let config = WriteCacheConfig { cache_dir: self.dir.clone(), device_name: name(v), device_size: 0, block_size: 0 };
            path == config.data_path() || path == config.flushing_path()
        });
        let page = data.then(|| u32::try_from(at / PAGE as u64).expect("a page of a volume"));
        What::Rotted { node: self.id, file, vol, page }
    }

    pub fn skew_clock(&self, ms: i32) {
        let mut m = self.machine();
        m.skew_ms = ms;
        m.procs.iter().for_each(|p| set_skew(p.proc, ms));
    }

    /// The daemon's life, on its own threads: started by systemd, or as the successor on `sock` (`server.rs`, `run_server_as_successor`).
    fn daemon(self: &Arc<Self>, me: &Arc<Process>, inbox: mpsc::Receiver<Order>, sock: Option<OwnedFd>) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("a runtime");
        // The zero-copy device runs its async work on a runtime of its own (`device.rs`, `zc_dispatch_runtime`), here one per process, so that
        // it dies with the daemon.
        let dispatch = (self.setup.path == GuestPath::ZeroCopy)
            .then(|| tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("a runtime"));
        let dispatched = || dispatch.as_ref().map(|d| d.handle().clone());
        let started = rt.block_on(async {
            if let Some(sock) = sock {
                return self.take_over(me, sock, dispatched()).await;
            }
            loop {
                match self.open(dispatched()).await {
                    Ok(d) => break Some(d),
                    // The process exits and systemd starts another (`deploy/systemd/glidefs.service`, `RestartSec=10`).
                    Err(_) => tokio::time::sleep(RESTART_AFTER).await,
                }
            }
        });
        let Some(daemon) = started else { self.exit(me, None) };
        me.up.store(true, Ordering::Relaxed);
        self.flips().opened();
        self.history.push(What::Up(me.boot));
        me.bell.ring();
        for order in &inbox {
            match order {
                Order::Run(job) => drop(rt.spawn(job(Arc::clone(&daemon)))),
                // Production runs these on the main task, which the requests do not wait for: here, on a thread of the process's own.
                Order::Signal(signal, done) => {
                    let (node, me, d, rt) = (Arc::clone(self), Arc::clone(me), Arc::clone(&daemon), rt.handle().clone());
                    std::thread::spawn(move || {
                        match signal {
                            Signal::Hup => rt.block_on(node.hand_off(&me, &d)),
                            Signal::Term => rt.block_on(shut_down(&me, &d)),
                        }
                        done.store(true, Ordering::Relaxed);
                        me.bell.ring();
                    });
                }
                Order::Exit { restart } => {
                    drop(daemon);
                    rt.shutdown_timeout(Duration::from_secs(10));
                    self.exit(me, restart);
                }
            }
        }
        // The world keeps the sender of every process it has not killed, so the inbox does not end.
    }

    /// This process is over: the world ends it, since a thread cannot go on past its own death.
    fn exit(self: &Arc<Self>, me: &Arc<Process>, restart: Option<Duration>) -> ! {
        let (node, me) = (Arc::clone(self), Arc::clone(me));
        simos::spawn_in(simos::Proc::WORLD, move || node.end(&me, restart));
        loop {
            std::thread::park();
        }
    }

    /// `server.rs`, `prepare_router`: the store, the metadata store and a router with no export open.
    async fn router(&self) -> Result<Arc<ExportRouter>, Box<dyn std::error::Error>> {
        // The store and its conditional DELETE; the metadata store, connected, paired and probed.
        let (objects, cond_delete, heads) = (self.link.objects(), self.link.cond_delete(), self.link.metastore().await);
        // The router, with the production defaults.
        let nbd = nbd_config();
        let pack_index_cache = match self.setup.forgets_indexes {
            true => Some(Arc::new(PackIndexCache::open(&self.dir).await?.keeping_nothing())),
            false => None,
        };
        let config = RouterConfig {
            object_store: objects,
            db_path: super::DB.into(),
            cache_dir: self.dir.clone(),
            block_size: nbd.block_size(),
            clean_cache: Arc::new(SimpleBlockCache::new(16 << 20)),
            pack_index_cache,
            max_s3_uploads: nbd.max_s3_uploads(),
            max_s3_downloads: nbd.max_s3_downloads(),
            default_flush_threshold: self.setup.flush_blocks.map_or_else(|| nbd.flush_threshold(), usize::from),
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: nbd.nbd_dead_conn_timeout(),
            max_exports: nbd.max_exports(),
            base_cache_bytes: DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        };
        Ok(Arc::new(ExportRouter::new(config).await?.with_cond_delete(Some(cond_delete)).with_metastore(heads)))
    }

    /// Start up, in the order `server.rs` does.
    async fn open(&self, dispatch: Option<tokio::runtime::Handle>) -> Result<Arc<Daemon>, Box<dyn std::error::Error>> {
        let router = self.router().await?;
        // Verbatim, so that a damaged map is damaged where the boot reads it.
        match std::fs::read(self.dir.join(DEVICE_MAP)) {
            Ok(map) => std::fs::write(self.dir.join("ublk_devices.json"), map)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        recover(&router).await?;
        Ok(self.serve(router, dispatch).await)
    }

    /// The successor's start: `run_successor`, the flush gates reopened on its go-ahead, then the same serving as a cold start. `None`: it
    /// gave up, and the process exits (`server.rs` returns the error out of `main`).
    async fn take_over(&self, me: &Process, sock: OwnedFd, dispatch: Option<tokio::runtime::Handle>) -> Option<Arc<Daemon>> {
        let parent = me.parent.expect("a successor has one");
        passive(me.proc, true);
        set_successor_passive(true);
        let router = self.router().await.ok()?;
        let coord = Arc::new(HandoffCoordinator::new(Arc::clone(&router)));
        let taken = run_successor_on(socket(sock), Arc::clone(&coord), HandoffTimeouts::default()).await.ok()?;
        coord.reopen_caches_after_commit(&taken.go_ahead).await;
        passive(me.proc, false);
        set_successor_passive(false);
        let daemon = self.serve(router, dispatch).await;
        // The history has one daemon of a node at a time: this one serves once the predecessor, which exits after `COMMIT`, is gone.
        while self.machine().procs.iter().any(|p| p.proc == parent) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Some(daemon)
    }

    /// `serve_with_router_inner`: the background loops and the devices.
    async fn serve(&self, router: Arc<ExportRouter>, dispatch: Option<tokio::runtime::Handle>) -> Arc<Daemon> {
        // Cleanups the store would not take.
        let owed = Arc::clone(&router);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                owed.settle_owed().await;
            }
        });
        // For as long as the daemon runs, however it started: a grow's reopen withholds an export long after boot.
        tokio::spawn(Arc::clone(&router).supervise_withheld());
        // A device for every export that serves.
        let devices = Arc::new(Devices::open(self.dir.join(DEVICE_MAP)));
        devices.sync(&router, || false).await;
        let transport = dispatch.map_or(Transport::Handler, Transport::ZeroCopy);
        let in_flight = Arc::new(InFlight::default());
        let requests = matches!(transport, Transport::ZeroCopy(_)).then(|| Arc::clone(&in_flight));
        let (of, map) = (Arc::downgrade(&router), Arc::clone(&devices));
        router.on_device_removal(Arc::new(move |name: &str| {
            let (router, map, requests, name) = (of.upgrade(), Arc::clone(&map), requests.clone(), name.to_string());
            Box::pin(async move {
                map.forget(&name).await?;
                if let Some(requests) = requests {
                    let handler = match router {
                        Some(r) => r.get_handler(&name).await,
                        None => None,
                    };
                    requests.remove(&name, handler).await;
                }
                Ok(())
            })
        }));
        Arc::new(Daemon { router, devices, transport, handoff: Default::default(), held: Mutex::default(), in_flight })
    }

    /// Deliver a signal to the serving daemon and wait until what it began is over, or the process is.
    fn signal(&self, signal: Signal) {
        let Some(p) = self.serving() else { return };
        let done = Arc::new(AtomicBool::new(false));
        if p.jobs.send(Order::Signal(signal, Arc::clone(&done))).is_ok() {
            drop(p.bell.wait(Duration::from_secs(600), || done.load(Ordering::Relaxed).then_some(())));
        }
    }

    /// `systemctl reload`: the serving daemon hands over to a new one.
    pub fn handoff(&self) {
        self.signal(Signal::Hup);
    }

    /// `systemctl restart`: the daemon stops and another starts.
    pub fn stop(&self) {
        self.signal(Signal::Term);
    }

    /// `server.rs`, `run_predecessor_handoff_with_opts`, and what the signal loop makes of the outcome.
    async fn hand_off(self: &Arc<Self>, me: &Arc<Process>, d: &Daemon) {
        let Ok(_one) = d.handoff.try_lock() else { return };
        if me.stopping.load(Ordering::Relaxed) {
            return;
        }
        let (ours, theirs) = socket_pair();
        me.holds(&ours);
        let mut child = Child { process: self.succeed(me, theirs), node: Arc::clone(self) };
        let coord = Arc::new(HandoffCoordinator::new(Arc::clone(&d.router)));
        let restart = match run_predecessor_on(coord, &socket(ours), &mut child, HandoffTimeouts::default()).await {
            Ok(HandoffOutcome::Succeeded { .. }) => None,
            // It serves nothing and exits non-zero.
            Ok(HandoffOutcome::NotServed { .. }) => Some(RESTART_AFTER),
            _ => return,
        };
        me.handed.store(restart.is_none(), Ordering::Relaxed);
        // The signal loop has ended: a `SIGTERM` that waited for this handoff finds no one to take it.
        me.stopping.store(true, Ordering::Relaxed);
        drop(me.jobs.send(Order::Exit { restart }));
    }

    /// Send `f` to the serving process and wait for what it returns. `None` from `f`: it gave no answer.
    fn call<T, F>(&self, within: Duration, f: impl FnOnce(Arc<Daemon>) -> F + Send + 'static) -> Result<T, Lost>
    where
        T: Send + 'static,
        F: Future<Output = Option<T>> + Send + 'static,
    {
        let p = self.serving().ok_or(Lost::Died)?;
        self.call_on(&p, within, f)
    }

    fn call_on<T, F>(&self, p: &Process, within: Duration, f: impl FnOnce(Arc<Daemon>) -> F + Send + 'static) -> Result<T, Lost>
    where
        T: Send + 'static,
        F: Future<Output = Option<T>> + Send + 'static,
    {
        let slot = Arc::new(Mutex::new(None));
        let (theirs, bell) = (Arc::clone(&slot), Arc::clone(&p.bell));
        let job: Job = Box::new(move |d| {
            Box::pin(async move {
                if let Some(v) = f(d).await {
                    *theirs.lock().expect("no thread dies holding an answer") = Some(v);
                    bell.ring();
                }
            })
        });
        p.jobs.send(Order::Run(job)).map_err(|_| Lost::Died)?;
        p.bell.wait(within, || slot.lock().expect("no thread dies holding an answer").take())
    }

    /// The production request handler.
    pub fn http(&self, method: Method, uri: String, body: Vec<u8>, within: Duration) -> Reply {
        // A stopping daemon's listeners are closed.
        if self.serving().is_some_and(|p| p.stopping.load(Ordering::Relaxed)) {
            return Reply::Died;
        }
        let answer = self.call(within, move |d| async move {
            let changes = method != Method::GET && method != Method::HEAD;
            let put = (method == Method::PUT).then(|| uri.strip_prefix("/api/exports/").and_then(|p| p.split('?').next()).map(str::to_owned)).flatten();
            let request = Request::builder().method(method).uri(uri).body(Full::new(Bytes::from(body))).expect("a request");
            // A caller that gives up closes its connection, and hyper drops the handler's future (`block/api.rs:1312`).
            let response = tokio::time::timeout(within, handle_request_for_test(Arc::clone(&d.router), request)).await.ok()?;
            let response = response.unwrap_or_else(|never| match never {});
            let status = response.status().as_u16();
            let body = response.into_body().collect().await.ok()?.to_bytes();
            if let Some(name) = put.filter(|n| status < 300 && !n.contains('/')) {
                d.devices.keep(&name).await;
                d.in_flight.registered(&name);
            }
            if changes {
                d.devices.sync(&d.router, || d.held.lock().expect("no thread dies holding the devices").is_some()).await;
            }
            Some((status, String::from_utf8_lossy(&body).into_owned()))
        });
        match answer {
            Ok((status, body)) => Reply::Answered(status, body),
            Err(Lost::Died) => Reply::Died,
            Err(Lost::TimedOut) => Reply::TimedOut,
        }
    }

    /// Guest I/O, by the path the story chose. `None`: the volume is not attached here. A request a handoff's predecessor did not answer goes
    /// to the successor.
    pub fn io(&self, vol: Vol, step: StepId, io: Io, within: Duration) -> Option<IoReply> {
        let Some(mut p) = self.serving() else { return Some(IoReply::Died) };
        loop {
            let requests = |p: &Process, sent: bool| {
                let mut guests = p.guests.lock().expect("no thread dies holding a process's requests");
                if sent { guests.insert(step) } else { guests.remove(&step) }
            };
            requests(&p, true);
            let answer = self.call_on(&p, within, move |d| async move {
                Some(match d.handler(&name(vol)).await {
                    Some(h) => match d.in_flight.send(&name(vol), &h) {
                        Some(_sent) => Some(d.transport.io(h, step, io).await),
                        // Sent to a device that is going: the kernel fails it (`del_gendisk`), and the daemon never sees it.
                        None => {
                            tracing::warn!(target: "glidefs::device", "the device of the volume is gone: the kernel answers EIO");
                            Some(Answer::IoError(format!("errno {}", libc::EIO)))
                        }
                    },
                    None => None,
                })
            });
            requests(&p, false);
            return match answer {
                Ok(a) => a.map(IoReply::Answered),
                Err(Lost::TimedOut) => Some(IoReply::TimedOut),
                Err(Lost::Died) if p.handed.load(Ordering::Relaxed) => {
                    // The device holds it until the successor serves; one that dies first takes it along.
                    let Some(next) = self.successor(&p) else { return Some(IoReply::Died) };
                    if next.bell.wait(within, || next.up.load(Ordering::Relaxed).then_some(())).is_err() {
                        return Some(IoReply::Died);
                    }
                    p = next;
                    continue;
                }
                Err(Lost::Died) => Some(IoReply::Died),
            };
        }
    }

    /// Why the volume is withheld here, if it is.
    /// The files of `vol` in the node's cache directory.
    pub fn files_of(&self, vol: Vol) -> Vec<String> {
        let mine = format!("{}.", name(vol));
        let there = std::fs::read_dir(&self.dir).into_iter().flatten().flatten().map(|f| f.file_name().to_string_lossy().into_owned());
        let mut files: Vec<_> = there.filter(|f| f.starts_with(&mine)).collect();
        files.sort();
        files
    }

    pub fn withholds(&self, vol: Vol, within: Duration) -> Option<String> {
        self.call(within, move |d| async move { Some(d.router.withheld_answer(&name(vol)).map(|(_, why)| why)) }).ok().flatten()
    }

    /// The size of the volume attached here, in pages: what a guest's device would report.
    pub fn volume_pages(&self, vol: Vol, within: Duration) -> Option<u32> {
        let size = self.call(within, move |d| async move { Some(d.handler(&name(vol)).await.map(|h| h.device_size())) });
        size.ok().flatten().map(|bytes| (bytes / PAGE as u64) as u32)
    }
}

/// `SIGTERM` as the signal loop takes it, step by step: the listeners close, the exports drain and close within `shutdown_timeout`, and the
/// process exits whether or not they could; then the next one starts. The guests' devices go on meanwhile (`router.rs`, `shutdown`).
async fn shut_down(me: &Process, d: &Daemon) {
    // The signal loop awaits a handoff before it takes the next signal.
    let _after = d.handoff.lock().await;
    if me.stopping.swap(true, Ordering::Relaxed) {
        return;
    }
    let mut held = BTreeMap::new();
    for name in d.router.list_export_names().await {
        if let Some(h) = d.router.get_handler(&name).await {
            held.insert(name, h);
        }
    }
    *d.held.lock().expect("no thread dies holding the devices") = Some(held);
    drop(tokio::time::timeout(nbd_config().shutdown_timeout(), d.router.shutdown()).await);
    glidefs::block::pack::drain_drop_aborts(Duration::from_secs(10)).await;
    drop(me.jobs.send(Order::Exit { restart: Some(Duration::ZERO) }));
}

/// The predecessor's child, as `handoff::predecessor` puts it down.
struct Child {
    node: Arc<Node>,
    process: Arc<Process>,
}

#[async_trait::async_trait]
impl Successor for Child {
    async fn reap(&mut self) -> bool {
        self.node.end(&self.process, None);
        true
    }
}

/// The handoff socket, already connected: `SOCK_SEQPACKET`, as both sides make it.
fn socket_pair() -> (OwnedFd, OwnedFd) {
    let mut fds = [0; 2];
    // SAFETY: room for two descriptors.
    let r = unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_SEQPACKET | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC, 0, fds.as_mut_ptr()) };
    assert_eq!(r, 0, "a socket pair");
    // SAFETY: two new descriptors, owned from here.
    unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) }
}

/// Inside the runtime that will use it.
fn socket(fd: OwnedFd) -> tokio::net::UnixDatagram {
    tokio::net::UnixDatagram::from_std(fd.into()).expect("a socket")
}

/// `build_router_only` from line 214: recover this node's exports, prefetch. An error is a daemon that cannot tell which
/// exports it serves: it does not come up serving none of them, and systemd starts it again.
async fn recover(router: &Arc<ExportRouter>) -> Result<(), Box<dyn std::error::Error>> {
    // server.rs:222-247. No static exports: the control plane creates every volume.
    let local = router.discover_local_exports().await?;
    for (name, message) in local.load_failed {
        router.withhold_unreadable(&name, message);
    }
    stream::iter(local.configs)
        .map(|config| {
            let router = Arc::clone(router);
            async move { router.boot_recover(config).await }
        })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    router.prefetch_chunk_metas().await;
    Ok(())
}

fn set_skew(proc: simos::Proc, ms: i32) {
    simos::set_wall_skew(proc, Duration::from_millis(u64::from(ms.unsigned_abs())), ms > 0);
}
