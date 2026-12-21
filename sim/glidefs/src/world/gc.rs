//! The collector as `glidefs gc` runs it: one process per run, with its own state file, killable at any hooked call like a node. After each run the
//! stored data is checked and the findings written down.
use super::World;
use super::cloud::Cloud;
use crate::history::{Answer, What};
use crate::plan::StepId;
use glidefs::fsck::{Depth, Finding};
use glidefs::metastore::{CondDelete, MetaStore, StoreCondDelete};
use object_store::ObjectStore;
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

/// The collector's machine: the directory its `--state-file` is in.
pub struct Collector {
    state_file: PathBuf,
}

impl Collector {
    pub fn new() -> Collector {
        let dir = std::env::temp_dir().join(format!("glidefs-sim-{}-gc", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a state directory");
        Collector { state_file: dir.join("gc-state.json") }
    }
}

/// One run, in its own process. `drained`: the pools named with `--pool-drained`.
fn run(world: &World, proc: u32, drained: Vec<String>) -> Result<usize, Answer> {
    let objects: Arc<dyn ObjectStore> = world.cloud.objects.clone();
    let heads: Arc<dyn MetaStore> = world.cloud.heads.clone();
    let cond_delete: Arc<dyn CondDelete> = Arc::new(StoreCondDelete(Arc::clone(&objects)));
    let state_file = world.collector.state_file.clone();
    let (tx, rx) = mpsc::channel();
    simos::spawn_in(simos::Proc(proc), move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
        let pass = glidefs::cli::gc::gc_one_shot_for_test(&state_file, &objects, super::DB, GRACE, &heads, &drained, &cond_delete, "sim");
        drop(tx.send(rt.block_on(pass)));
    });
    match rx.recv_timeout(DEADLINE) {
        Ok(r) => r.map_err(|e| Answer::Refused { status: 500, code: format!("{e:#}") }),
        Err(_) => Err(Answer::TimedOut),
    }
}

/// What `glidefs fsck --contents` says of the store at this moment. The stores answer at once and nothing here is a hooked call, so no thread runs
/// between two reads: the store is frozen.
fn fsck(cloud: &Cloud) -> Vec<Finding> {
    let objects: Arc<dyn ObjectStore> = cloud.objects.clone();
    let heads: Arc<dyn MetaStore> = cloud.heads.clone();
    futures::executor::block_on(glidefs::fsck::check(&objects, &heads, super::DB, Depth::Contents)).expect("the true store answers").findings
}

/// A plan's collector step.
pub fn pass(world: &World, step: StepId) -> Answer {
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
pub fn until_quiet(world: &World) {
    let (mut quiet, mut gc_error) = (0, None);
    for n in 0..MAX_RUNS {
        std::thread::sleep(GRACE + Duration::from_secs(60));
        match run(world, SETTLE_PROC + n, pools(&world.cloud)) {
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

fn pools(cloud: &Cloud) -> Vec<String> {
    let exports = object_store::path::Path::from(format!("{}/exports", super::DB));
    let listed = futures::executor::block_on(cloud.objects.list_with_delimiter(Some(&exports))).expect("the true store answers");
    listed.common_prefixes.iter().filter_map(|p| p.filename().map(str::to_string)).collect()
}
