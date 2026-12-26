//! Stories, each in a process of its own. This side never simulates: it hands a child a plan, reads what it says, and judges how it ended.
use crate::check::Violation;
use crate::history::{Event, What};
use crate::plan::{Act, Plan};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Names the file a story writes its trace to.
pub const TRACE: &str = "GLIDEFS_SIM_TRACE";
pub const COMMIT: &str = env!("SIM_COMMIT");
/// Room in the temporary filesystem for one story: a full disk there would look like a GlideFS failure.
const STORY_BYTES: u64 = 64 << 20;
const STDERR_LINES: usize = 30;
/// A run this long is judged by what it tried, too.
const A_LONG_RUN: u64 = 1_000;
/// Of a hundred steps of one kind, how many must find something to act on.
const MUST_ACT: u64 = 50;

/// One line from a child.
#[derive(Serialize, Deserialize)]
pub enum Msg {
    Event(Event),
    Panic(String),
    Log(crate::logs::Line),
    Done(Done),
}

/// A story that ran to its end.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Done {
    pub violation: Option<Violation>,
    pub fingerprint: u64,
    pub events: u64,
    pub threads: usize,
    pub virtual_time: Duration,
    pub panics: u64,
    pub reach: BTreeMap<String, u32>,
    /// What the plan asked for and the world did not do.
    pub unbuilt: BTreeSet<String>,
    pub steps: BTreeMap<String, Steps>,
}

/// The steps of one kind: how many the plan had, and why those that found nothing to act on did not.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Steps {
    pub planned: u64,
    pub skipped: BTreeMap<String, u64>,
}

pub fn steps(plan: &Plan, history: &[Event]) -> BTreeMap<String, Steps> {
    let why: BTreeMap<_, _> = history.iter().filter_map(|e| if let What::Skipped { step, why } = &e.what { Some((*step, why)) } else { None }).collect();
    let mut kinds: BTreeMap<String, Steps> = BTreeMap::new();
    for s in &plan.steps {
        let kind = match s.act {
            Act::Guest(..) => "guest I/O",
            Act::Control(..) => "calls",
            Act::Chaos(..) => "faults",
            Act::Stale(..) => "a replaced holder's doing",
            Act::Gc { .. } => "collector runs",
            Act::Bless { .. } | Act::AbandonBless { .. } => "blesses",
        };
        let k = kinds.entry(kind.into()).or_default();
        k.planned += 1;
        if let Some(why) = why.get(&s.id) {
            // After the colon is what is particular to the one step.
            let why = why.split(": ").next().expect("a split has a first part").to_owned();
            *k.skipped.entry(why).or_default() += 1;
        }
    }
    kinds
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Outcome {
    pub violation: Option<Violation>,
    pub done: Option<Done>,
    pub history: Vec<Event>,
    /// What GlideFS logged.
    pub logs: Vec<crate::logs::Line>,
    /// The child's last lines, if it broke something.
    pub stderr: Vec<String>,
    /// A line for every decision and door, if the play was traced.
    pub trace: String,
}

/// How many times the user has asked to stop: once lets stories in flight finish, twice kills them.
static INTERRUPTS: AtomicU32 = AtomicU32::new(0);

extern "C" fn interrupted(_: libc::c_int) {
    INTERRUPTS.fetch_add(1, Ordering::Relaxed);
}

pub fn catch_interrupts() {
    for signal in [libc::SIGINT, libc::SIGTERM] {
        // SAFETY: the handler only adds to an atomic.
        unsafe { libc::signal(signal, interrupted as *const () as libc::sighandler_t) };
    }
}

pub fn stopping() -> bool {
    INTERRUPTS.load(Ordering::Relaxed) > 0
}

pub struct Runner {
    /// Every story's files are under here, and it goes when the runner does.
    root: PathBuf,
    /// Real time one story may take.
    timeout: Duration,
    /// Directory numbers not in use, and the next new one. A story's path has the same length whichever it gets.
    slots: Mutex<(Vec<u32>, u32)>,
}

impl Drop for Runner {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.root) {
            eprintln!("could not remove {}: {e}", self.root.display());
        }
    }
}

fn free_bytes(dir: &Path) -> std::io::Result<u64> {
    let path = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes())?;
    // SAFETY: a C string and a zeroed struct for the kernel to fill.
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(path.as_ptr(), &raw mut s) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(s.f_bavail * s.f_frsize)
}

impl Runner {
    pub fn new(jobs: usize, timeout: Duration) -> Result<Runner, String> {
        let shm = Path::new("/dev/shm");
        let base = if shm.is_dir() { shm.to_owned() } else { std::env::temp_dir() };
        let (need, free) = (jobs as u64 * STORY_BYTES, free_bytes(&base).map_err(|e| format!("{}: {e}", base.display()))?);
        if free < need {
            return Err(format!("{} has {} MiB free; {jobs} stories at once need {} MiB (lower --jobs)", base.display(), free >> 20, need >> 20));
        }
        let root = base.join(format!("glidefs-sim-{:010}", std::process::id()));
        std::fs::create_dir(&root).map_err(|e| format!("{}: {e}", root.display()))?;
        Ok(Runner { root, timeout, slots: Mutex::default() })
    }

    /// Run `plan` once. `None`: the user killed it.
    pub fn story(&self, plan: &Plan) -> Option<Outcome> {
        self.play(plan, false)
    }

    /// Play `plan` `times` times, `jobs` at once, and compare each with the first. Prints how many distinct results there were, and where the first
    /// play that differed parted from it. Whether all were one.
    pub fn repeat(&self, plan: &Plan, times: usize, jobs: usize, traced: bool) -> bool {
        let Some(first) = self.play(plan, traced) else { return false };
        let print = |o: &Outcome| o.done.as_ref().map_or(0, |d| d.fingerprint);
        let next = AtomicU64::new(1);
        let found = Mutex::new((BTreeMap::from([(print(&first), 1usize)]), None::<String>));
        std::thread::scope(|scope| {
            for _ in 0..jobs.max(1) {
                scope.spawn(|| {
                    while !stopping() && next.fetch_add(1, Ordering::Relaxed) < times as u64 {
                        let Some(o) = self.play(plan, traced) else { break };
                        let difference = parted(&first.trace, &o.trace).or_else(|| differ(&first, &o));
                        let mut found = found.lock().expect("no panic");
                        *found.0.entry(print(&o)).or_default() += 1;
                        if found.1.is_none() {
                            found.1 = difference;
                        }
                    }
                });
            }
        });
        let (fingerprints, difference) = found.into_inner().expect("no panic");
        let said: Vec<String> = fingerprints.iter().map(|(f, n)| format!("{f:016x} x{n}")).collect();
        println!("{} plays of seed {}: {} fingerprint(s): {}", fingerprints.values().sum::<usize>(), plan.seed, said.len(), said.join(", "));
        match &difference {
            Some(d) => println!("they part {d}"),
            None => println!("no two plays differ"),
        }
        difference.is_none() && fingerprints.len() == 1
    }

    fn play(&self, plan: &Plan, traced: bool) -> Option<Outcome> {
        let slot = {
            let mut slots = self.slots.lock().expect("no panic");
            slots.0.pop().unwrap_or_else(|| {
                slots.1 += 1;
                slots.1
            })
        };
        let dir = self.root.join(format!("{slot:04}"));
        std::fs::create_dir(&dir).expect("a story's directory");
        let mut outcome = self.child(plan, &dir, traced);
        if traced && let Some(o) = &mut outcome {
            o.trace = String::from_utf8_lossy(&std::fs::read(dir.join("trace")).unwrap_or_default()).into_owned();
        }
        std::fs::remove_dir_all(&dir).expect("a story's directory goes");
        self.slots.lock().expect("no panic").0.push(slot);
        outcome
    }

    fn child(&self, plan: &Plan, dir: &Path, traced: bool) -> Option<Outcome> {
        let mut command = one_story(dir);
        if traced {
            command.env(TRACE, "trace");
        }
        command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        // Its own group, so that Ctrl-C reaches this process only and a story is never mistaken for a crash.
        command.process_group(0);
        // SAFETY: prctl is async-signal-safe. A child must not outlive a runner that was killed.
        unsafe {
            command.pre_exec(|| {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
                // Or the story starts twice: `simos::fix_layout`.
                libc::personality(libc::ADDR_NO_RANDOMIZE as libc::c_ulong);
                Ok(())
            })
        };
        let mut child = command.spawn().expect("this program runs");
        let mut stdin = child.stdin.take().expect("piped");
        // A child that dies before it has read its plan is judged by how it died.
        drop(stdin.write_all(&serde_json::to_vec(plan).expect("a plan is JSON")));
        drop(stdin);
        let (stdout, stderr) = (child.stdout.take().expect("piped"), child.stderr.take().expect("piped"));
        let (ended, end) = mpsc::channel();
        let (mut outcome, mut panics, mut killed) = (Outcome::default(), Vec::new(), None);
        std::thread::scope(|scope| {
            let out = ended.clone();
            let (outcome, panics) = (&mut outcome, &mut panics);
            scope.spawn(move || {
                for line in BufReader::new(stdout).split(b'\n').map_while(Result::ok) {
                    // A half line is what a death in the middle of a write leaves.
                    match serde_json::from_slice(&line) {
                        Ok(Msg::Event(e)) => outcome.history.push(e),
                        Ok(Msg::Panic(p)) => panics.push(p),
                        Ok(Msg::Log(l)) => outcome.logs.push(l),
                        Ok(Msg::Done(d)) => outcome.done = Some(d),
                        Err(_) => {}
                    }
                }
                drop(out.send(None));
            });
            scope.spawn(move || {
                let mut tail = VecDeque::new();
                for line in BufReader::new(stderr).split(b'\n').map_while(Result::ok) {
                    if tail.len() == STDERR_LINES {
                        tail.pop_front();
                    }
                    tail.push_back(String::from_utf8_lossy(&line).into_owned());
                }
                drop(ended.send(Some(tail)));
            });
            let deadline = Instant::now() + self.timeout;
            let mut open = 2;
            let mut lines = VecDeque::new();
            while open > 0 {
                match end.recv_timeout(Duration::from_millis(50)) {
                    Ok(tail) => {
                        open -= 1;
                        lines.extend(tail.into_iter().flatten());
                    }
                    Err(_) if killed.is_none() && (Instant::now() >= deadline || INTERRUPTS.load(Ordering::Relaxed) > 1) => {
                        killed = Some(Instant::now() < deadline);
                        child.kill().expect("our child");
                    }
                    Err(_) => {}
                }
            }
            lines
        })
        .into_iter()
        .for_each(|l| outcome.stderr.push(l));
        let status = child.wait().expect("our child");
        if killed == Some(true) {
            return None;
        }
        outcome.violation = verdict(status, killed.is_some(), &panics, outcome.done.as_ref(), self.timeout);
        if outcome.violation.is_none() {
            outcome.stderr.clear();
        }
        Some(outcome)
    }

    /// Run `plan`, and again if it failed or `twice`: a story that does not repeat cannot be believed, and that is its violation.
    pub fn judged(&self, plan: &Plan, twice: bool) -> Option<Outcome> {
        let mut first = self.story(plan)?;
        if first.violation.is_some() || twice {
            let second = self.story(plan)?;
            if let Some(difference) = differ(&first, &second) {
                first.violation = Some(run_violation("not_repeatable", format!("two runs of one plan differ: {difference}")));
            }
        }
        Some(first)
    }
}

/// What a story may read from its caller's environment: the self-test's switch, and how much a panic says.
const INHERITED: [&str; 2] = ["GLIDEFS_SIM_SELFTEST", "RUST_BACKTRACE"];

/// The command for one story whose files are in `dir`. It is told nothing that differs between two plays: it works in `dir` and calls it `.`, or its
/// paths (which are hashed, printed and measured) would hold this runner's number and the slot; and its environment is its own, or whatever the
/// caller happens to export would move every address on its stacks.
fn one_story(dir: &Path) -> Command {
    let mut command = Command::new(std::env::current_exe().expect("this program"));
    command.arg("one").current_dir(dir).env_clear().env("TMPDIR", ".");
    // glibc allows eight arenas to a core: with one, the heap is laid out the same whatever the cores, and one thread at a time does not contend.
    command.env("GLIBC_TUNABLES", "glibc.malloc.arena_max=1");
    command.envs(INHERITED.iter().filter_map(|name| Some((name, std::env::var_os(name)?))));
    command
}

fn run_violation(kind: &str, text: String) -> Violation {
    Violation { rule: "run".into(), kind: kind.into(), text }
}

/// Two panics are one bug if they come from one line: `panicked at src/a/pack.rs:12:5: ...` is `panic-pack.rs-12`.
fn panic_kind(text: &str) -> String {
    let place = text.strip_prefix("panicked at ").and_then(|t| t.split_whitespace().next()).unwrap_or_default();
    let mut parts = place.rsplit('/').next().unwrap_or_default().split(':');
    match (parts.next(), parts.next()) {
        (Some(file), Some(line)) => format!("panic-{file}-{line}"),
        _ => "panic".into(),
    }
}

/// What a child's end says. A panic is the cause of whatever followed it; then how the process died; then what the rules said.
fn verdict(status: ExitStatus, timed_out: bool, panics: &[String], done: Option<&Done>, timeout: Duration) -> Option<Violation> {
    if let Some(p) = panics.first() {
        return Some(run_violation(&panic_kind(p), p.clone()));
    }
    if timed_out {
        return Some(run_violation("spin", format!("no end after {} s of real time", timeout.as_secs())));
    }
    let (kind, text) = match (status.code(), status.signal()) {
        (Some(0), _) => match done {
            Some(d) if d.panics > 0 => ("panic", format!("{} panics were counted", d.panics)),
            Some(d) => return d.violation.clone(),
            None => ("crash", "the story ended without a result".into()),
        },
        (Some(3), _) => ("deadlock", "every thread is asleep for ever".into()),
        (Some(4), _) => ("spin", "a thread runs without end".into()),
        (Some(5), _) => ("endless", "virtual time passed its limit".into()),
        (Some(101), _) => ("panic", "the process panicked".into()),
        (Some(code), _) => ("crash", format!("the process exited with status {code}")),
        (None, signal) => ("crash", format!("the process was killed by signal {}", signal.unwrap_or_default())),
    };
    Some(run_violation(kind, text))
}

/// Where two traces part: the lines before, the two that differ, and for each thread of those the last line it wrote before them.
fn parted(a: &str, b: &str) -> Option<String> {
    let (mut x, mut y) = (a.lines(), b.lines());
    let mut before = VecDeque::new();
    let mut last: BTreeMap<&str, &str> = BTreeMap::new();
    for n in 1.. {
        let (l, r) = (x.next(), y.next());
        if l != r {
            let mut out = format!("at trace line {n}; before it, the same in both:\n");
            before.iter().for_each(|l| out += &format!("    {l}\n"));
            out += &format!("  one play:     {}\n  the other:    {}\n  then, one:\n", l.unwrap_or("(ends)"), r.unwrap_or("(ends)"));
            x.take(5).for_each(|l| out += &format!("    {l}\n"));
            out += "  then, the other:\n";
            y.take(5).for_each(|l| out += &format!("    {l}\n"));
            for t in [l, r].into_iter().flatten().filter_map(|l| l.split(' ').nth(1)).collect::<BTreeSet<_>>() {
                out += &format!("  last line of {t} before: {}\n", last.get(t).unwrap_or(&"(none)"));
            }
            return Some(out);
        }
        let line = l?;
        if before.len() == 12 {
            before.pop_front();
        }
        before.push_back(line);
        if let Some(thread) = line.split(' ').nth(1) {
            last.insert(thread, line);
        }
    }
    None
}

/// The first way two runs of one plan are not the same, if any. A dead process's last words may hold addresses and ids, so they are not compared.
fn differ(a: &Outcome, b: &Outcome) -> Option<String> {
    let key = |o: &Outcome| o.violation.as_ref().map(|v| format!("{}/{}", v.rule, v.kind)).unwrap_or_else(|| "no violation".into());
    if let Some(i) = (0..a.history.len().max(b.history.len())).find(|i| a.history.get(*i) != b.history.get(*i)) {
        return Some(format!("first at event {} ({} and {})", i + 1, key(a), key(b)));
    }
    let what = |o: &Outcome| (key(o), o.done.clone());
    (what(a) != what(b)).then(|| format!("{} with {:?}, then {} with {:?}", key(a), a.done, key(b), b.done))
}

/// The history as JSON, one event to a line.
pub fn events_json(outcome: &Outcome) -> String {
    outcome.history.iter().map(|e| serde_json::to_string(e).expect("an event is JSON") + "\n").collect()
}

/// A plan as a person edits it: a step to a line.
pub fn plan_json(plan: &Plan) -> String {
    let steps: Vec<String> = plan.steps.iter().map(|s| format!("\n    {}", serde_json::to_string(s).expect("a step is JSON"))).collect();
    let setup = serde_json::to_string(&plan.setup).expect("a setup is JSON");
    let steps = steps.join(",");
    format!("{{\n  \"seed\": {},\n  \"nodes\": {},\n  \"setup\": {setup},\n  \"steps\": [{steps}\n  ]\n}}", plan.seed, plan.nodes)
}

/// A saved failure.
#[derive(Deserialize)]
pub struct Failure {
    pub violation: Violation,
    pub plan: Plan,
}

pub fn save_failure(path: &Path, plan: &Plan, violation: &Violation) -> std::io::Result<()> {
    let violation = serde_json::to_string(violation)?;
    let plan_text = plan_json(plan).replace('\n', "\n  ");
    std::fs::write(path, format!("{{\n  \"seed\": {},\n  \"commit\": \"{COMMIT}\",\n  \"violation\": {violation},\n  \"plan\": {plan_text}\n}}\n", plan.seed))
}

/// A seed, a plan file or a failure file; for the last, what it says was broken.
pub fn load(target: &str) -> Result<(Plan, Option<Violation>), String> {
    if let Ok(seed) = target.parse() {
        return Ok((crate::r#gen::plan(seed), None));
    }
    let text = std::fs::read_to_string(target).map_err(|e| format!("{target}: {e}"))?;
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|e| format!("{target}: {e}"))?;
    let parsed = if value.get("plan").is_some() {
        serde_json::from_value::<Failure>(value).map(|f| (f.plan, Some(f.violation)))
    } else {
        serde_json::from_value(value).map(|p| (p, None))
    };
    parsed.map_err(|e| format!("{target}: {e}"))
}

pub struct Run {
    pub seeds: std::ops::Range<u64>,
    pub jobs: usize,
    pub twice_one_in: u64,
    pub for_time: Option<Duration>,
    pub failures: PathBuf,
    /// Where what GlideFS said is written, a log statement to a line.
    pub said: PathBuf,
}

/// The stories that broke one promise one way.
struct Group {
    count: u64,
    steps: usize,
    seed: u64,
    file: PathBuf,
}

/// How often one log statement of GlideFS spoke, and the first story it did in, with its words there.
#[derive(Default)]
struct Said {
    stories: u64,
    lines: u64,
    seed: u64,
    text: String,
}

#[derive(Default)]
struct Tally {
    said: BTreeMap<String, Said>,
    stories: u64,
    simulated: Duration,
    groups: BTreeMap<(String, String), Group>,
    reach: BTreeMap<String, u32>,
    /// How many stories each situation happened in.
    reached_by: BTreeMap<String, u64>,
    unbuilt: BTreeSet<String>,
    steps: BTreeMap<String, Steps>,
}

impl Tally {
    fn add(&mut self, dir: &Path, plan: &Plan, outcome: Outcome) {
        self.stories += 1;
        if let Some(done) = &outcome.done {
            self.simulated += done.virtual_time;
            for (what, n) in &done.reach {
                *self.reach.entry(what.clone()).or_default() += n;
                *self.reached_by.entry(what.clone()).or_default() += u64::from(*n > 0);
            }
            self.unbuilt.extend(done.unbuilt.iter().cloned());
            for (kind, of) in &done.steps {
                let all = self.steps.entry(kind.clone()).or_default();
                all.planned += of.planned;
                for (why, n) in &of.skipped {
                    *all.skipped.entry(why.clone()).or_default() += n;
                }
            }
        }
        let mut here: BTreeMap<&str, (u64, &str)> = BTreeMap::new();
        for l in &outcome.logs {
            here.entry(&l.from).or_insert((0, &l.text)).0 += 1;
        }
        for (from, (lines, text)) in here {
            let all = self.said.entry(from.into()).or_default();
            if all.stories == 0 || plan.seed < all.seed {
                (all.seed, all.text) = (plan.seed, text.replace('\t', " "));
            }
            all.stories += 1;
            all.lines += lines;
        }
        let Some(v) = &outcome.violation else { return };
        std::fs::create_dir_all(dir).expect("a directory for failures");
        let file = dir.join(format!("{}-{}-{}.json", v.rule, v.kind, plan.seed));
        save_failure(&file, plan, v).expect("a failure is saved");
        // The whole story beside its plan: as a person reads it, with GlideFS's own log, and its events.
        std::fs::write(file.with_extension("txt"), crate::tell(plan, &outcome, true)).expect("a failure is saved");
        std::fs::write(file.with_extension("events.jsonl"), events_json(&outcome)).expect("a failure is saved");
        let key = (v.rule.clone(), v.kind.clone());
        if !self.groups.contains_key(&key) {
            println!("FAIL {}/{} seed {} ({} steps) {}\n  {}", v.rule, v.kind, plan.seed, plan.steps.len(), file.display(), v.text);
            for line in &outcome.stderr {
                println!("  | {line}");
            }
        }
        let group = self.groups.entry(key).or_insert(Group { count: 0, steps: usize::MAX, seed: 0, file: PathBuf::new() });
        group.count += 1;
        // Ties go to the lower seed, whichever finished first.
        if (plan.steps.len(), plan.seed) < (group.steps, group.seed) {
            (group.steps, group.seed, group.file) = (plan.steps.len(), plan.seed, file);
        }
    }

    /// `file:line`, stories, lines, the first story's seed and its words. `sim/lab.py gaps` holds it against the source.
    fn said(&self) -> String {
        self.said.iter().map(|(from, s)| format!("{from}\t{}\t{}\t{}\t{}\n", s.stories, s.lines, s.seed, s.text)).collect()
    }

    /// What a long run did not try, however green it is.
    fn too_little(&self) -> Vec<String> {
        if self.stories < A_LONG_RUN {
            return Vec::new();
        }
        let never = self.reach.iter().filter(|(what, n)| **n == 0 && !self.unbuilt.contains(crate::r#gen::needs(what)));
        let idle = self.steps.iter().filter(|(_, s)| (s.planned - s.skipped.values().sum::<u64>()) * 100 < s.planned * MUST_ACT);
        never.map(|(what, _)| format!("never reached: {what}")).chain(idle.map(|(kind, _)| format!("most {kind} found nothing to act on"))).collect()
    }

    fn print(&self, took: Duration) {
        let failed: u64 = self.groups.values().map(|g| g.count).sum();
        let rate = self.stories as f64 / took.as_secs_f64();
        println!("{} stories in {:.1} s ({rate:.1}/s), {:.1} s simulated, {failed} failed", self.stories, took.as_secs_f64(), self.simulated.as_secs_f64());
        for ((rule, kind), g) in &self.groups {
            println!("  {rule}/{kind}: {} stories, shortest {} steps (seed {}) {}", g.count, g.steps, g.seed, g.file.display());
        }
        // The holes come before the counts.
        for lack in self.too_little() {
            println!("TESTED TOO LITTLE: {lack}");
        }
        for (kind, s) in &self.steps {
            let skipped: u64 = s.skipped.values().sum();
            println!("{kind}: {} of {} planned were done", s.planned - skipped, s.planned);
            let mut why: Vec<_> = s.skipped.iter().collect();
            why.sort_by_key(|(_, n)| std::cmp::Reverse(**n));
            for (why, n) in why.into_iter().take(6) {
                println!("  {n} skipped: {why}");
            }
        }
        let (waiting, never): (Vec<_>, Vec<_>) = self.reach.iter().filter(|(_, n)| **n == 0).partition(|(what, _)| self.unbuilt.contains(crate::r#gen::needs(what)));
        println!("never reached: {}", if never.is_empty() { "nothing".into() } else { never.iter().map(|(w, _)| w.as_str()).collect::<Vec<_>>().join(", ") });
        for (what, _) in waiting {
            println!("not simulated yet ({}): {what}", crate::r#gen::needs(what));
        }
        for (what, n) in self.reach.iter().filter(|(_, n)| **n > 0) {
            println!("  reached {what}: {n}");
            println!("  stories with {what}: {}", self.reached_by.get(what).copied().unwrap_or(0));
        }
    }
}

/// Run a range of seeds. Whether none failed, and a long run tried enough.
pub fn run(runner: &Runner, run: &Run) -> bool {
    let began = Instant::now();
    let next = AtomicU64::new(run.seeds.start);
    let mut tally = Tally::default();
    let (results, result) = mpsc::channel();
    std::thread::scope(|scope| {
        for _ in 0..run.jobs.max(1) {
            let (results, next) = (results.clone(), &next);
            scope.spawn(move || {
                while !stopping() && run.for_time.is_none_or(|t| began.elapsed() < t) {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= run.seeds.end {
                        break;
                    }
                    let plan = crate::r#gen::plan(seed);
                    let twice = run.twice_one_in > 0 && seed % run.twice_one_in == 0;
                    if let Some(outcome) = runner.judged(&plan, twice) {
                        results.send((plan, outcome)).expect("the tally waits");
                    }
                }
            });
        }
        drop(results);
        for (plan, outcome) in result {
            tally.add(&run.failures, &plan, outcome);
        }
    });
    std::fs::write(&run.said, tally.said()).expect("what was said is saved");
    tally.print(began.elapsed());
    tally.groups.is_empty() && tally.too_little().is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_story_is_told_nothing_that_differs_between_two_plays() {
        let (a, b) = (one_story(Path::new("/x/0001")), one_story(Path::new("/y/0002")));
        let said = |c: &Command| c.get_envs().map(|(k, v)| (k.to_owned(), v.map(ToOwned::to_owned))).collect::<Vec<_>>();
        assert_eq!(said(&a), said(&b));
        assert_eq!(a.get_current_dir(), Some(Path::new("/x/0001")));
        assert!(said(&a).contains(&("TMPDIR".into(), Some(".".into()))));
        // Cleared: nothing else of the caller's reaches the child.
        assert!(format!("{a:?}").contains("env -i"), "{a:?}");
    }

    #[test]
    fn every_way_a_process_ends_is_named() {
        let exit = |code: i32| verdict(ExitStatus::from_raw(code << 8), false, &[], None, Duration::ZERO).map(|v| v.kind);
        let named = [(3, "deadlock"), (4, "spin"), (5, "endless"), (101, "panic"), (1, "crash"), (0, "crash")];
        for (code, kind) in named {
            assert_eq!(exit(code).as_deref(), Some(kind), "status {code}");
        }
        let signal = verdict(ExitStatus::from_raw(libc::SIGSEGV), false, &[], None, Duration::ZERO).expect("a violation");
        assert_eq!(signal.kind, "crash");
        let panicked = verdict(ExitStatus::from_raw(3 << 8), false, &["boom".into()], None, Duration::ZERO).expect("a violation");
        assert_eq!((panicked.kind.as_str(), panicked.text.as_str()), ("panic", "boom"));
        assert_eq!(panic_kind("panicked at glidefs/src/block/pack.rs:12:5: index out of bounds"), "panic-pack.rs-12");
    }
}
