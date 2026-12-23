//! The operator's other runs, on the collector's machine and its link: `glidefs bless --image` and `glidefs gc --abandon-bless`. Each is a process of
//! its own, the production code behind the CLI, so a fault of that machine (`Kill`, `Stall`) or of its link hits it as it hits a collector run. Two
//! blesses may run at once, of one name too.
//!
//! An abandon is run as `glidefs gc --help` allows it: "Asserts that no bless of that base and no collector is running". So it is skipped while one
//! does, and nothing of either starts until it has ended.
//!
//! Left out: the image comes from a file no fault touches; `bless --oci` and the daemon's `POST /api/bless`, which need a registry; base deletion,
//! which GlideFS does not have (`ARCHITECTURE.md`, "Bases are never deleted, by design").
use super::gc::{Collector, End, Run};
use super::{DB, World};
use crate::history::{Answer, IMAGE, PAGE, What, image_pages, stamp};
use crate::plan::StepId;
use simos::Proc;
use std::collections::BTreeSet;
use std::future::Future;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

/// The run of step `n` is `Proc(PROC + n)`.
const PROC: u32 = 1_000_000;
/// The pool the operator blesses into.
const POOL: &str = "images";
/// The unit a bless stores, in bytes (`oci::ext4_store::BLOCK_SIZE`).
const BLOCK: u64 = 128 * 1024;
/// A run that has not ended by now is stopped by the operator and reported as unanswered.
const DEADLINE: Duration = Duration::from_secs(3600);
/// How long after a bless died its lease still stands: the lease, the reap margin and a minute (`gc_liveness::LEASE_TTL_MS`, `REAP_MARGIN_MS`).
const LEASE_GONE: Duration = Duration::from_secs(900 + 300 + 60);

#[derive(Default)]
pub(super) struct Operator {
    /// The runs in progress, each with the base it names.
    runs: Vec<(u8, Run)>,
    abandoning: bool,
    /// The bases a bless of which did not answer Ok, and was not abandoned since.
    unfinished: BTreeSet<u8>,
}

impl Operator {
    pub fn procs(&self) -> Vec<Proc> {
        self.runs.iter().map(|(_, r)| r.proc).collect()
    }

    pub fn take(&mut self) -> Vec<Run> {
        std::mem::take(&mut self.runs).into_iter().map(|(_, r)| r).collect()
    }
}

/// Locked only around code that makes no hooked call.
fn operator(c: &Collector) -> std::sync::MutexGuard<'_, Operator> {
    c.operator.lock().expect("no thread dies holding the operator's runs")
}

pub(super) fn wait_for_abandon(c: &Collector) {
    loop {
        let abandoning = operator(c).abandoning;
        if !abandoning {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn name(base: u8) -> String {
    format!("base-{base}")
}

/// One command in its own process. `None`: it was killed, and answers nobody.
fn command<F>(world: &World, proc: Proc, base: u8, kill_after: Option<Duration>, run: impl FnOnce(super::cloud::Link) -> F + Send + 'static) -> End
where
    F: Future<Output = Result<(), String>> + 'static,
{
    let c = &world.collector;
    let (end, ended) = mpsc::channel();
    operator(c).runs.push((base, Run { proc, end: end.clone() }));
    let link = c.link();
    simos::spawn_in(proc, move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
        let said = rt.block_on(run(link));
        drop(end.send(Some(said.map(|()| 0).map_err(|code| Answer::Refused { status: 500, code }))));
    });
    let stop = |answer| {
        simos::kill(proc);
        c.link().proc_died();
        answer
    };
    let ended = match ended.recv_timeout(kill_after.unwrap_or(DEADLINE)) {
        Ok(end) => end,
        Err(RecvTimeoutError::Timeout) if kill_after.is_some() => stop(None),
        Err(_) => stop(Some(Err(Answer::TimedOut))),
    };
    operator(c).runs.retain(|(_, r)| r.proc != proc);
    ended
}

/// The raw image as a file of the operator's machine: zeros but [`image_pages`].
fn image_file(step: StepId, image: u8) -> PathBuf {
    let path = std::env::temp_dir().join(format!("image-{step}.raw"));
    let file = std::fs::File::create(&path).expect("an image file");
    let last = image_pages(image).map(|p| u64::from(p) * PAGE as u64 / BLOCK).max().expect("an image holds pages");
    file.set_len((last + 2) * BLOCK).expect("a sparse file");
    for page in image_pages(image) {
        file.write_all_at(&stamp(IMAGE, page), u64::from(page) * PAGE as u64).expect("a page of the image");
    }
    path
}

pub fn bless(world: &World, step: StepId, base: u8, image: u8, kill_ms: Option<u32>) {
    wait_for_abandon(&world.collector);
    let path = image_file(step, image);
    world.history.push(What::Bless { step, base, image });
    let kill_after = kill_ms.map(|ms| Duration::from_millis(ms.into()));
    let end = command(world, Proc(PROC + step), base, kill_after, move |link| async move {
        let (objects, cond_delete) = (link.objects(), link.cond_delete());
        let ran = glidefs::cli::bless::run_bless_for_test(&objects, &cond_delete, DB, path, name(base), POOL.into()).await;
        ran.map_err(|e| format!("{e:#}"))
    });
    let ok = matches!(end, Some(Ok(_)));
    if !ok {
        operator(&world.collector).unfinished.insert(base);
    }
    let Some(end) = end else { return };
    let answer = end.map_or_else(|a| a, |_| Answer::Ok);
    world.history.push(What::Answer { step, call: 0, answer });
    if ok {
        world.control.blessed(base);
    }
}

pub fn abandon(world: &World, step: StepId, base: u8) {
    let c = &world.collector;
    // Looked at and claimed with no hooked call between.
    let idle = !c.collecting();
    let claimed = {
        let mut o = operator(c);
        let free = idle && !o.abandoning && o.runs.iter().all(|(b, _)| *b != base);
        o.abandoning |= free;
        free
    };
    if !claimed {
        return world.history.push(What::Skipped { step, why: "a collector or another bless of the base runs".into() });
    }
    world.history.push(What::Abandon { step, base });
    let end = command(world, Proc(PROC + step), base, None, move |link| async move {
        let (objects, cond_delete) = (link.objects(), link.cond_delete());
        let ran = glidefs::cli::gc::abandon_bless_for_test(&objects, DB, &name(base), &cond_delete).await;
        ran.map(drop).map_err(|e| format!("{e:#}"))
    });
    {
        let mut o = operator(c);
        o.abandoning = false;
        if matches!(end, Some(Ok(_))) {
            o.unfinished.remove(&base);
        }
    }
    if let Some(end) = end {
        world.history.push(What::Answer { step, call: 0, answer: end.map_or_else(|a| a, |_| Answer::Ok) });
    }
}

/// Settle: what a crashed or failed bless left pins its packs until the operator abandons it (`ARCHITECTURE.md`, "Garbage Collection": "or by
/// `glidefs gc --abandon-bless {base}`"), which he may once its lease has passed. Returns the first step id still free.
pub fn clean_up(world: &World, mut step: StepId) -> StepId {
    let unfinished = operator(&world.collector).unfinished.clone();
    if unfinished.is_empty() {
        return step;
    }
    std::thread::sleep(LEASE_GONE);
    for base in unfinished {
        abandon(world, step, base);
        step += 1;
    }
    step
}
