//! The collector as `glidefs gc` runs it: one process per run, with its own state file, killable at any hooked call like a node. After each run the
//! stored data is checked and the findings written down.
use super::World;
use super::cloud::{Cloud, Link};
use crate::history::{Answer, What};
use crate::plan::StepId;
use glidefs::fsck::{Depth, Finding};
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::time::Duration;

/// The run of step `n` is `Proc(PROC + n)`.
pub const PROC: u32 = 900_000;
/// Far above a settle's runs and any plan's step ids.
const SETTLE_PROC: u32 = PROC + 90_000;
/// Production's default is a day. Ten minutes is far past every request a node makes, and virtual time between runs costs the nodes' timers.
const GRACE: Duration = Duration::from_secs(600);
/// A run that has not ended by now is reported as unanswered: it was killed.
const DEADLINE: Duration = Duration::from_secs(3600);
/// A settle still deleting after this many runs leaves its findings to be judged.
const MAX_RUNS: u32 = 12;

/// The collector's machine: its network and the directory its `--state-file` is in.
pub struct Collector {
    link: Link,
    state_file: PathBuf,
}

impl Collector {
    pub fn new(link: Link) -> Collector {
        let dir = std::env::temp_dir().join("gc");
        std::fs::create_dir_all(&dir).expect("a state directory");
        Collector { link, state_file: dir.join("gc-state.json") }
    }
}

/// One run, in its own process. `drained`: the pools named with `--pool-drained`.
fn run(world: &World, proc: u32, drained: Vec<String>) -> Result<usize, Answer> {
    let link = world.collector.link.clone();
    let state_file = world.collector.state_file.clone();
    let (tx, rx) = mpsc::channel();
    simos::spawn_in(simos::Proc(proc), move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
        drop(tx.send(rt.block_on(async move {
            let (objects, heads, cond_delete) = (link.objects(), link.metastore().await, link.cond_delete());
            glidefs::cli::gc::gc_one_shot_for_test(&state_file, &objects, super::DB, GRACE, &heads, &drained, &cond_delete, "sim").await
        })));
    });
    match rx.recv_timeout(DEADLINE) {
        Ok(r) => r.map_err(|e| Answer::Refused { status: 500, code: format!("{e:#}") }),
        Err(_) => Err(Answer::TimedOut),
    }
}

/// The simulator's own look at the true stores: no latency, no faults.
fn truth<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime").block_on(f)
}

/// What `glidefs fsck --contents` says of the store now. A node may still move it between two reads, which `check` allows for: it reads a root again
/// before it calls anything of it missing.
fn fsck(cloud: &Arc<Cloud>) -> Vec<Finding> {
    let (objects, heads) = cloud.truth();
    truth(glidefs::fsck::check(&objects, &heads, super::DB, Depth::Contents)).expect("the true store answers").findings
}

/// A plan's collector step.
pub fn pass(world: &World, step: StepId) -> Answer {
    world.history.push(What::GcBegan { step, grace_ms: GRACE.as_millis() as u32 });
    let answer = match run(world, PROC + step, Vec::new()) {
        Ok(deleted) => {
            world.history.push(What::GcPass { step, deleted: deleted as u64 });
            Answer::Ok
        }
        Err(a) => a,
    };
    world.history.push(What::Stored { settled: false, findings: fsck(&world.cloud), gc_error: None });
    answer
}

/// Settle: run the collector, its grace apart, until two runs in a row remove nothing; then what is stored is what stays. The operator says that
/// every pool with no volume left is drained (the collector believes it only while the pool has no head).
pub fn until_quiet(world: &World, round: u32) {
    let (mut quiet, mut gc_error) = (0, None);
    for n in 0..MAX_RUNS {
        std::thread::sleep(GRACE + Duration::from_secs(60));
        match run(world, SETTLE_PROC + round * MAX_RUNS + n, pools(&world.cloud)) {
            Ok(0) => quiet += 1,
            Ok(_) => quiet = 0,
            Err(a) => {
                gc_error = Some(format!("{a:?}"));
                break;
            }
        }
        if quiet == 2 {
            break;
        }
    }
    world.history.push(What::Stored { settled: true, findings: fsck(&world.cloud), gc_error });
}

fn pools(cloud: &Arc<Cloud>) -> Vec<String> {
    let exports = object_store::path::Path::from(format!("{}/exports", super::DB));
    let objects = cloud.truth().0;
    let listed = truth(objects.list_with_delimiter(Some(&exports))).expect("the true store answers");
    listed.common_prefixes.iter().filter_map(|p| p.filename().map(str::to_string)).collect()
}
