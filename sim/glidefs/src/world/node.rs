//! A machine that runs the GlideFS daemon: processes that can die at any instant, a disk that outlives them and a link to the cloud.
//!
//! The daemon starts as `glidefs/src/cli/server.rs` starts it (`prepare_router` line 58, `build_router_only` line 209, the loops of
//! `serve_with_router_inner` line 405), and requests go through the production handler. What a machine has and the simulator does not:
//!
//! * A kernel to make `/dev/nbdN`. A PUT takes the default transport, `nbd`; netlink refuses (the simulator runs unprivileged), and production
//!   carries on without the device (`block/api.rs:880`). It then writes no `nbd_devices.json`, which is how a restart knows its volumes
//!   (`block/router.rs:2234`), so [`Devices`] writes it where the daemon would.
//! * The probe for conditional requests (`server.rs:130`): it judges the store, and the fake is not on trial.
//! * The foyer and pack-index caches (their own threads and io_uring): the clean cache is in memory, pack indexes are read from the store.
//! * The scrubber (off by default, `config.rs:526`) and the SSD capacity monitor, which acts on the build machine's real free space.
//!
//! The world never touches a node's runtime: a killed thread may hold any of its locks. A call is a job on a channel the daemon reads, and its
//! answer a slot the caller watches.
use super::cloud::Link;
use crate::history::{Answer, Boot, DiskLeft, History, PAGE, What, fill, read_stamp};
use crate::plan::{Io, NodeId, StepId, Vol};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt};
use glidefs::block::api::handle_request_for_test;
use glidefs::block::handler::BlockHandler;
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::block::write_cache::WriteCacheConfig;
use glidefs::block::{base_cache::DEFAULT_BASE_CACHE_BYTES, cache::SimpleBlockCache};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request};
use simos::{Disk, resume, stall};
use std::collections::BTreeMap;
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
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

pub struct Node {
    pub id: NodeId,
    dir: PathBuf,
    link: Link,
    history: Arc<History>,
    machine: Mutex<Machine>,
    disk: Disk,
}

#[derive(Default)]
struct Machine {
    boots: u32,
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
    jobs: mpsc::Sender<Job>,
    bell: Arc<Bell>,
    up: AtomicBool,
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
    devices: Devices,
}

/// The kernel's NBD devices, as far as the daemon's disk remembers them.
struct Devices {
    map: PathBuf,
    /// The exports this process has a device for, and its index.
    held: tokio::sync::Mutex<BTreeMap<String, i32>>,
}

impl Devices {
    /// Register what is served and has no device, one at a time, and forget what is served no more, writing the map after each change as the
    /// device server does (`block/nbd/mod.rs:420`).
    async fn sync(&self, router: &ExportRouter) {
        let mut held = self.held.lock().await;
        let mut served: Vec<String> = router
            .list_exports()
            .await
            .into_iter()
            .inspect(|e| assert!(e.device.is_none(), "a real kernel device: run the simulator unprivileged"))
            .filter(|e| e.transport == "nbd")
            .map(|e| e.name)
            .collect();
        served.sort();
        let gone: Vec<String> = held.keys().filter(|n| !served.contains(n)).cloned().collect();
        for name in gone {
            held.remove(&name);
            self.write(&held).await;
        }
        for name in served {
            if !held.contains_key(&name) {
                let free = (0..).find(|i| !held.values().any(|h| h == i)).expect("an index");
                held.insert(name, free);
                self.write(&held).await;
            }
        }
    }

    /// Temporary file, fsync, rename, directory fsync, as `block::device_map::write_file`. A failure is the daemon's log line: the next change
    /// writes the whole map again.
    async fn write(&self, held: &BTreeMap<String, i32>) {
        let (map, json) = (self.map.clone(), serde_json::to_vec(held).expect("a map is json"));
        let wrote = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let tmp = map.with_extension("tmp");
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&json)?;
            f.sync_all()?;
            std::fs::rename(&tmp, &map)?;
            std::fs::File::open(map.parent().expect("in the cache directory"))?.sync_all()
        });
        drop(wrote.await);
    }
}

impl Node {
    pub fn new(id: NodeId, dir: PathBuf, link: Link, history: Arc<History>) -> Arc<Node> {
        std::fs::create_dir_all(&dir).expect("a cache directory");
        let disk = Disk::mount(&dir);
        Arc::new(Node { id, dir, link, history, machine: Mutex::default(), disk })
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
        let (jobs, inbox) = mpsc::channel::<Job>();
        let process = {
            let mut m = self.machine();
            if m.off > 0 || !m.procs.is_empty() {
                return;
            }
            m.boots += 1;
            let boot = Boot { node: self.id, boot: m.boots };
            let proc = simos::Proc(u32::from(self.id) * 1000 + m.boots);
            let p = Arc::new(Process { boot, proc, jobs, bell: Arc::default(), up: AtomicBool::new(false) });
            m.procs.push(Arc::clone(&p));
            p
        };
        let (node, me) = (Arc::clone(self), Arc::clone(&process));
        simos::spawn_in(process.proc, move || node.daemon(&me, inbox));
        let m = self.machine();
        set_skew(process.proc, m.skew_ms);
        if m.stopped > 0 {
            stall(process.proc);
        }
    }

    /// Wait until the node serves.
    pub fn wait_up(&self, within: Duration) -> bool {
        let Some(p) = self.machine().procs.last().cloned() else { return false };
        p.bell.wait(within, || p.up.load(Ordering::Relaxed).then_some(())).is_ok()
    }

    /// The machine goes off: every process dies as by `SIGKILL`, and the disk is left as `disk` says. Until [`Self::power_on`] nothing starts.
    pub fn power_off(&self, disk: DiskLeft) {
        let (procs, last) = {
            let mut m = self.machine();
            m.off += 1;
            (std::mem::take(&mut m.procs), Boot { node: self.id, boot: m.boots })
        };
        for p in &procs {
            simos::kill(p.proc);
        }
        // Each request it had in flight may or may not have left, and one that has may still land.
        if !procs.is_empty() {
            self.link.proc_died();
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
            self.history.push(What::Down { boot: p.boot, disk });
            p.bell.die();
            // Its channel and bell stay: a dropped sender would wake threads that are dead.
            std::mem::forget(p);
        }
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
            self.history.push(self.rotted(&path, at));
        }
    }

    /// What a flip of byte `at` of `path` hit, by GlideFS's own naming: a volume's files are `{name}.{kind}`, and its data is in the two that
    /// [`WriteCacheConfig`] says, at the volume's own offsets (`write_cache/read.rs`).
    fn rotted(&self, path: &Path, at: u64) -> What {
        let file = path.strip_prefix(&self.dir).expect("a file of this disk").to_string_lossy().into_owned();
        let vol: Option<Vol> = file.split_once('.').and_then(|(stem, _)| stem.strip_prefix("vol-")?.parse().ok());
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

    /// The daemon's life, on its own threads.
    fn daemon(&self, me: &Process, inbox: mpsc::Receiver<Job>) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("a runtime");
        let daemon = rt.block_on(async {
            loop {
                match self.open().await {
                    Ok(d) => break d,
                    // The process exits and systemd starts another (`deploy/systemd/glidefs.service`, `RestartSec=10`).
                    Err(_) => tokio::time::sleep(Duration::from_secs(10)).await,
                }
            }
        });
        me.up.store(true, Ordering::Relaxed);
        self.history.push(What::Up(me.boot));
        me.bell.ring();
        for job in inbox {
            rt.spawn(job(Arc::clone(&daemon)));
        }
        // The world keeps the sender of every process it has not killed, so the inbox does not end.
    }

    /// Start up, in the order `server.rs` does.
    async fn open(&self) -> Result<Arc<Daemon>, Box<dyn std::error::Error>> {
        // server.rs:65-80: the store and its conditional DELETE. :112-127: the metadata store, connected, paired and probed.
        let (objects, cond_delete, heads) = (self.link.objects(), self.link.cond_delete(), self.link.metastore().await);
        // server.rs:181: the router, with the production defaults.
        let nbd: glidefs::config::NbdConfig = serde_json::from_str("{}")?;
        let config = RouterConfig {
            object_store: objects,
            db_path: super::DB.into(),
            cache_dir: self.dir.clone(),
            block_size: nbd.block_size(),
            clean_cache: Arc::new(SimpleBlockCache::new(16 << 20)),
            pack_index_cache: None,
            max_s3_uploads: nbd.max_s3_uploads(),
            max_s3_downloads: nbd.max_s3_downloads(),
            default_flush_threshold: nbd.flush_threshold(),
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: nbd.nbd_dead_conn_timeout(),
            max_exports: nbd.max_exports(),
            base_cache_bytes: DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        };
        let router = Arc::new(ExportRouter::new(config).await?.with_cond_delete(Some(cond_delete)).with_metastore(heads));
        recover(&router).await;
        // server.rs:418: cleanups the store would not take.
        let owed = Arc::clone(&router);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                owed.settle_owed().await;
            }
        });
        // server.rs:440-505: a device for every export that serves.
        let devices = Devices { map: self.dir.join("nbd_devices.json"), held: Default::default() };
        devices.sync(&router).await;
        Ok(Arc::new(Daemon { router, devices }))
    }

    /// Send `f` to the serving process and wait for what it returns. `None` from `f`: it gave no answer.
    fn call<T, F>(&self, within: Duration, f: impl FnOnce(Arc<Daemon>) -> F + Send + 'static) -> Result<T, Lost>
    where
        T: Send + 'static,
        F: Future<Output = Option<T>> + Send + 'static,
    {
        let p = self.serving().ok_or(Lost::Died)?;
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
        p.jobs.send(job).map_err(|_| Lost::Died)?;
        p.bell.wait(within, || slot.lock().expect("no thread dies holding an answer").take())
    }

    /// The production request handler.
    pub fn http(&self, method: Method, uri: String, body: Vec<u8>, within: Duration) -> Reply {
        let answer = self.call(within, move |d| async move {
            let changes = method != Method::GET && method != Method::HEAD;
            let request = Request::builder().method(method).uri(uri).body(Full::new(Bytes::from(body))).expect("a request");
            // A caller that gives up closes its connection, and hyper drops the handler's future (`block/api.rs:1312`).
            let response = tokio::time::timeout(within, handle_request_for_test(Arc::clone(&d.router), request)).await.ok()?;
            let response = response.unwrap_or_else(|never| match never {});
            let status = response.status().as_u16();
            let body = response.into_body().collect().await.ok()?.to_bytes();
            if changes {
                d.devices.sync(&d.router).await;
            }
            Some((status, String::from_utf8_lossy(&body).into_owned()))
        });
        match answer {
            Ok((status, body)) => Reply::Answered(status, body),
            Err(Lost::Died) => Reply::Died,
            Err(Lost::TimedOut) => Reply::TimedOut,
        }
    }

    /// Guest I/O, straight to the handler as ublk and NBD send it. `None`: the volume is not attached here.
    pub fn io(&self, vol: Vol, step: StepId, io: Io, within: Duration) -> Option<IoReply> {
        let answer = self.call(within, move |d| async move {
            Some(match d.router.get_handler(&name(vol)).await {
                Some(h) => Some(guest(h, step, io).await),
                None => None,
            })
        });
        match answer {
            Ok(a) => a.map(IoReply::Answered),
            Err(Lost::Died) => Some(IoReply::Died),
            Err(Lost::TimedOut) => Some(IoReply::TimedOut),
        }
    }

    /// The size of the volume attached here, in pages: what a guest's device would report.
    pub fn volume_pages(&self, vol: Vol, within: Duration) -> Option<u32> {
        let size = self.call(within, move |d| async move { Some(d.router.get_handler(&name(vol)).await.map(|h| h.device_size())) });
        size.ok().flatten().map(|bytes| (bytes / PAGE as u64) as u32)
    }
}

/// `build_router_only` from line 214: recover this node's exports, retry the withheld ones, prefetch.
async fn recover(router: &Arc<ExportRouter>) {
    // server.rs:226-257. No static exports: the control plane creates every volume.
    if let Ok(local) = router.discover_local_exports().await {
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
    }
    // server.rs:289. The loop holds the export set steady while it retries (`export_set_changing`, private): only a handoff fences that set.
    if router.withheld_count() > 0 {
        let router = Arc::clone(router);
        tokio::spawn(async move {
            while router.withheld_count() > 0 {
                tokio::time::sleep(Duration::from_secs(30)).await;
                router.retry_withheld().await;
            }
        });
    }
    router.prefetch_chunk_metas().await;
}

fn set_skew(proc: simos::Proc, ms: i32) {
    simos::set_wall_skew(proc, Duration::from_millis(u64::from(ms.unsigned_abs())), ms > 0);
}

async fn guest(h: Arc<BlockHandler>, step: StepId, io: Io) -> Answer {
    let at = |page: u32| u64::from(page) * PAGE as u64;
    let r = match io {
        Io::Write { page, pages, fua, fill: with } => {
            let data: Vec<u8> = (page..page + pages).flat_map(|p| fill(step, p, with)).collect();
            h.write(at(page), &data, fua).await
        }
        Io::Zero { page, pages, trim: true } => h.trim(at(page), pages * PAGE as u32, false).await,
        Io::Zero { page, pages, trim: false } => h.write_zeroes(at(page), pages * PAGE as u32, false).await,
        Io::Flush => tokio::task::spawn_blocking(move || h.flush()).await.expect("a flush does not panic"),
        Io::Read { page, pages } => match h.read(at(page), pages * PAGE as u32).await {
            Ok(b) => return Answer::Pages(b.chunks(PAGE).zip(page..).map(|(b, p)| read_stamp(b, p)).collect()),
            Err(e) => Err(e),
        },
    };
    r.map_or_else(|e| Answer::IoError(format!("{e:?}")), |()| Answer::Ok)
}
