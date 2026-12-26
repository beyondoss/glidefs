//! The collector as `glidefs gc` runs it: one process per run, with a state file, killable at any hooked call like a node. Two may run at once, as
//! two hosts' crons would: production lets any number run, for any grace, zero included (`ARCHITECTURE.md`, Theorem G). After each run the stored
//! data is checked and the findings written down.
//!
//! What a story must have done before a run removes anything:
//! * a `p/` pack goes once no root names it and its writer cannot: the volume committed twice since, was attached again or was purged. The run's two
//!   passes are the margin, and the grace is not read (`cli/gc/pass.rs`);
//! * a snapshot's objects go once it is deleted or purged, and no other run's pass record stands from when it was first seen so;
//! * a `chunks/` pack (only a bless writes one), a layer, a blob or an index entry goes once a run `grace` after the one that first saw it dead: at
//!   once when the grace is zero;
//! * a `Creating` head goes 20 minutes after the first run of the same state file that saw it (`gc_liveness::CREATING_REAP_MS`), whatever the grace.
use super::World;
use super::cloud::{Cloud, Link};
use crate::history::{Answer, What};
use crate::plan::{StepId, Vol};
use glidefs::fsck::{Depth, Finding};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::time::Duration;

/// The run of step `n` is `Proc(PROC + n)`.
pub const PROC: u32 = 900_000;
/// Far above a settle's runs and any plan's step ids.
const SETTLE_PROC: u32 = PROC + 90_000;
/// How many runs may be in flight at once: the gc lane's depth.
pub const COLLECTORS: usize = 2;
const IDS: [&str; COLLECTORS] = ["sim-0", "sim-1"];
/// The grace of a settle's runs. Production's default is a day; ten minutes is far past every request a node makes, and virtual time between runs
/// costs the nodes' timers.
const SETTLE_GRACE: Duration = Duration::from_secs(600);
/// A run that has not ended by now is reported as unanswered.
const DEADLINE: Duration = Duration::from_secs(3600);
/// A settle still deleting after this many runs leaves its findings to be judged.
const MAX_RUNS: u32 = 12;

/// How a run ended: what it removed or why it failed, or `None` if it was killed.
pub(super) type End = Option<Result<usize, Answer>>;

/// The collector's machine: its network and the runs on it now. What a collector remembers between runs is in the bucket.
pub struct Collector {
    link: Link,
    /// Locked only around code that makes no hooked call.
    running: Mutex<[Option<Run>; COLLECTORS]>,
    /// What else runs on this machine ([`super::bless`]). Locked as `running` is, and never while it is held.
    pub(super) operator: Mutex<super::bless::Operator>,
}

pub(super) struct Run {
    pub proc: simos::Proc,
    pub end: mpsc::Sender<End>,
}

impl Collector {
    pub fn new(link: Link) -> Collector {
        Collector { link, running: Mutex::default(), operator: Mutex::default() }
    }

    fn running(&self) -> MutexGuard<'_, [Option<Run>; COLLECTORS]> {
        self.running.lock().expect("no thread dies holding the collector's runs")
    }

    pub(super) fn link(&self) -> Link {
        self.link.clone()
    }

    /// Whether a collector run is in progress.
    pub(super) fn collecting(&self) -> bool {
        self.running().iter().any(Option::is_some)
    }

    fn procs(&self) -> Vec<simos::Proc> {
        let operator = self.operator.lock().expect("no thread dies holding the operator's runs").procs();
        self.running().iter().flatten().map(|r| r.proc).chain(operator).collect()
    }

    /// Kill every run in progress, as a crash of their machine does: what each had in flight may still land.
    /// `false`: none was running.
    pub fn kill(&self) -> bool {
        let mut killed: Vec<Run> = self.running().iter_mut().filter_map(Option::take).collect();
        killed.extend(self.operator.lock().expect("no thread dies holding the operator's runs").take());
        for run in &killed {
            simos::kill(run.proc);
        }
        if !killed.is_empty() {
            self.link.proc_died();
        }
        killed.iter().for_each(|r| drop(r.end.send(None)));
        !killed.is_empty()
    }

    /// Stop every run in progress where it is; [`Collector::resume`] lets them go on. The next run does not wait for them.
    pub fn stall(&self) -> Vec<simos::Proc> {
        let procs = self.procs();
        procs.iter().for_each(|&p| simos::stall(p));
        procs
    }

    pub fn resume(procs: &[simos::Proc]) {
        procs.iter().for_each(|&p| simos::resume(p));
    }

    /// One run in its own process, as the collector of the first free slot, or of `slot`. `drained`: the pools named with `--pool-drained`.
    fn run(&self, proc: u32, slot: Option<usize>, grace: Duration, drained: Vec<String>) -> End {
        // The operator has stopped cron while he abandons a bless.
        super::bless::wait_for_abandon(self);
        let (end, ended) = mpsc::channel();
        let slot = {
            let mut running = self.running();
            let slot = slot.unwrap_or_else(|| running.iter().position(Option::is_none).expect("the gc lane is no deeper than the collectors"));
            running[slot] = Some(Run { proc: simos::Proc(proc), end: end.clone() });
            slot
        };
        let link = self.link.clone();
        simos::spawn_in(simos::Proc(proc), move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
            let run = rt.block_on(async move {
                let (objects, heads, s3_delete) = (link.objects(), link.metastore().await, link.s3_delete());
                glidefs::cli::gc::gc_one_shot_for_test(&objects, super::DB, grace, &heads, &drained, &s3_delete, IDS[slot]).await
            });
            drop(end.send(Some(run.map_err(|e| Answer::Refused { status: 500, code: format!("{e:#}") }))));
        });
        let ended = ended.recv_timeout(DEADLINE).unwrap_or(Some(Err(Answer::TimedOut)));
        let mut running = self.running();
        // A killed run's slot was freed by the kill, and may be another's by now.
        if running[slot].as_ref().is_some_and(|r| r.proc == simos::Proc(proc)) {
            running[slot] = None;
        }
        ended
    }
}

/// The simulator's own look at the true stores: no latency, no faults.
pub(super) fn truth<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime").block_on(f)
}

/// What `glidefs fsck --contents` says of the store now. A node may still move it between two reads, which `check` allows for: it reads a root again
/// before it calls anything of it missing.
fn fsck(cloud: &Arc<Cloud>) -> Vec<Finding> {
    let (objects, heads) = cloud.truth();
    truth(glidefs::fsck::check(&objects, &heads, super::DB, Depth::Contents)).expect("the true store answers").findings
}

/// A plan's collector step. `None`: the run was killed, and answers nobody.
pub fn pass(world: &World, step: StepId, grace: Duration) -> Option<Answer> {
    world.history.push(What::GcBegan { step, grace_ms: grace.as_millis() as u32 });
    let answer = world.collector.run(PROC + step, None, grace, Vec::new()).map(|run| match run {
        Ok(deleted) => {
            world.history.push(What::GcPass { step, deleted: deleted as u64 });
            Answer::Ok
        }
        Err(a) => a,
    });
    world.history.push(What::Stored { settled: false, findings: fsck(&world.cloud), gc_error: None });
    answer
}

/// Settle: run the collectors in turn, their grace apart, until two runs in a row remove nothing; then what is stored is what stays. Both run, so
/// that each removes what its own killed run left, and for long enough that a `Creating` head one of them saw ages out. The operator says that every
/// pool with no volume left is drained (the collector believes it only while the pool has no head).
pub fn until_quiet(world: &World, round: u32) {
    let (mut quiet, mut gc_error) = (0, None);
    for n in 0..MAX_RUNS {
        std::thread::sleep(SETTLE_GRACE + Duration::from_secs(60));
        let slot = n as usize % COLLECTORS;
        match world.collector.run(SETTLE_PROC + round * MAX_RUNS + n, Some(slot), SETTLE_GRACE, pools(&world.cloud)).expect("no fault outlasts the plan") {
            Ok(0) => quiet += 1,
            Ok(_) => quiet = 0,
            Err(a) => {
                gc_error = Some(format!("{a:?}"));
                break;
            }
        }
        // The third run is 22 minutes after the first, past `CREATING_REAP_MS`.
        if quiet >= 2 && n >= 2 {
            break;
        }
    }
    world.history.push(What::Stored { settled: true, findings: fsck(&world.cloud), gc_error });
    world.history.push(standing(&world.cloud));
}

/// The names the store holds, whoever still counts on them: `fsck` takes each for wanted.
fn standing(cloud: &Arc<Cloud>) -> What {
    let vol = |name: &str| name.strip_prefix("vol-").and_then(|v| v.parse::<Vol>().ok());
    let (objects, heads) = cloud.truth();
    let heads = truth(heads.list("")).expect("the true store answers");
    let heads = heads.iter().filter(|k| k.contains("/h/")).filter_map(|k| vol(k.rsplit('/').next()?)).collect();
    let index = object_store::path::Path::from(format!("{}/ix", super::DB));
    let entries: Vec<_> = truth(futures::TryStreamExt::try_collect(objects.list(Some(&index)))).expect("the true store answers");
    let indexed = entries.iter().filter_map(|e| {
        // `ix/{vol}/{inc}/{seq}` (`block/registry.rs`).
        let mut parts = e.location.as_ref().trim_end_matches(".json").rsplit('/');
        let (seq, volume) = (parts.next()?.parse().ok()?, parts.nth(1)?);
        Some((vol(volume)?, seq))
    });
    What::Standing { heads, indexed: indexed.collect() }
}

pub(super) fn pools(cloud: &Arc<Cloud>) -> Vec<String> {
    let exports = object_store::path::Path::from(format!("{}/exports", super::DB));
    let objects = cloud.truth().0;
    let listed = truth(objects.list_with_delimiter(Some(&exports))).expect("the true store answers");
    listed.common_prefixes.iter().filter_map(|p| p.filename().map(str::to_string)).collect()
}
