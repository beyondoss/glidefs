//! See `../ARCHITECTURE.md`, "Layer 5".
mod check;
mod r#gen;
mod history;
mod logs;
mod plan;
mod runner;
mod shrink;
mod world;

use check::Violation;
use clap::{Args, Parser, Subcommand};
use history::{Answer, Boot, DiskLeft, Event, Page, What};
use plan::{Act, Control, Fault, Fill, Io, LinkFault, NodeId, Plan, Source, Stale, StepId, Store, Vol};
use runner::{Msg, Outcome, Runner};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    what: Sub,
}

#[derive(Subcommand)]
enum Sub {
    /// Run seeds, each story in its own process; save and group what fails.
    Run {
        /// A..B; 0..100, or without end under --for.
        #[arg(long, value_parser = seeds)]
        seeds: Option<std::ops::Range<u64>>,
        /// Start no story after this long: 30s, 10m, 2h.
        #[arg(long = "for", value_parser = duration)]
        for_time: Option<Duration>,
        /// One seed in this many also runs twice and must repeat; 0 for none. A failing story always does.
        #[arg(long, default_value_t = 20)]
        twice_one_in: u64,
        #[command(flatten)]
        how: How,
    },
    /// Run one story many times and say where two plays of it part.
    Repeat {
        /// A plan file, a failure file or a seed.
        target: String,
        #[arg(long, default_value_t = 200)]
        times: usize,
        /// Compare results only: a trace moves addresses, and may hide what it looks for.
        #[arg(long)]
        no_trace: bool,
        #[command(flatten)]
        how: How,
    },
    /// Run one story once and tell it.
    Replay {
        /// A plan file, a failure file or a seed.
        target: String,
        /// The history as JSON, one event to a line.
        #[arg(long)]
        events: bool,
        /// With what GlideFS logs, where it happened.
        #[arg(long)]
        logs: bool,
        #[command(flatten)]
        how: How,
    },
    /// Find the smallest plan that breaks the same promise the same way.
    Shrink {
        file: String,
        /// Where the result goes; the file's name with `.min` by default.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Seeds tried for each candidate besides the failing one.
        #[arg(long, default_value_t = 20)]
        other_seeds: usize,
        #[arg(long, default_value = "10m", value_parser = duration)]
        budget: Duration,
        #[command(flatten)]
        how: How,
    },
    /// One story in this process: its plan on stdin, what happens on stdout.
    #[command(hide = true)]
    One,
}

#[derive(Args)]
struct How {
    /// Stories at once; one for each core by default.
    #[arg(long)]
    jobs: Option<usize>,
    /// Real time one story may take.
    #[arg(long, default_value = "120s", value_parser = duration)]
    timeout: Duration,
}

impl How {
    fn jobs(&self) -> usize {
        self.jobs.unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from)).max(1)
    }

    fn runner(&self) -> Result<Runner, String> {
        Runner::new(self.jobs(), self.timeout)
    }
}

fn seeds(s: &str) -> Result<std::ops::Range<u64>, String> {
    let range = s.split_once("..").and_then(|(a, b)| Some(a.parse().ok()?..b.parse().ok()?));
    range.ok_or_else(|| "expected A..B".into())
}

fn duration(s: &str) -> Result<Duration, String> {
    let (number, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let scale = match unit {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3600,
        _ => return Err("expected a number of s, m or h".into()),
    };
    number.parse::<u64>().map(|n| Duration::from_secs(n * scale)).map_err(|e| e.to_string())
}

/// 0: nothing broke. 1: something did. 2: the command could not be carried out.
fn main() -> ExitCode {
    let what = Cli::parse().what;
    if matches!(what, Sub::One) {
        one();
    }
    command(what).unwrap_or_else(|e| {
        eprintln!("{e}");
        ExitCode::from(2)
    })
}

fn command(what: Sub) -> Result<ExitCode, String> {
    match what {
        Sub::One => unreachable!("handled by main"),
        Sub::Repeat { target, times, no_trace, how } => {
            runner::catch_interrupts();
            let (plan, _) = runner::load(&target)?;
            let one = how.runner()?.repeat(&plan, times, how.jobs(), !no_trace);
            Ok(ExitCode::from(u8::from(!one)))
        }
        Sub::Run { seeds, for_time, twice_one_in, how } => {
            runner::catch_interrupts();
            let seeds = seeds.unwrap_or(0..if for_time.is_some() { u64::MAX } else { 100 });
            let run = runner::Run { seeds, jobs: how.jobs(), twice_one_in, for_time, failures: "failures".into(), said: "said.tsv".into() };
            Ok(ExitCode::from(u8::from(!runner::run(&how.runner()?, &run))))
        }
        Sub::Replay { target, events, logs, how } => {
            let (plan, _) = runner::load(&target)?;
            let outcome = how.runner()?.story(&plan).ok_or("interrupted")?;
            let out = if events {
                runner::events_json(&outcome)
            } else {
                tell(&plan, &outcome, logs)
            };
            // A reader that stops early (`| head`) is not an error.
            drop(std::io::stdout().write_all(out.as_bytes()));
            Ok(ExitCode::from(u8::from(outcome.violation.is_some())))
        }
        Sub::Shrink { file, out, other_seeds, budget, how } => {
            runner::catch_interrupts();
            let (plan, saved) = runner::load(&file)?;
            let runner = how.runner()?;
            // A story that does not repeat is only seen by running it twice.
            let twice = saved.as_ref().is_some_and(|v| v.key() == ("run", "not_repeatable"));
            let test = |p: &Plan| runner.judged(p, twice).and_then(|o| o.violation);
            if let Some(saved) = &saved {
                let now = test(&plan);
                if now.as_ref().map(Violation::key) != Some(saved.key()) {
                    let now = now.map_or_else(|| "nothing".into(), |v| format!("{}/{}", v.rule, v.kind));
                    return Err(format!("{file} says {}/{}, and this build finds {now}", saved.rule, saved.kind));
                }
            }
            let began = Instant::now();
            let stop = || runner::stopping() || began.elapsed() >= budget;
            let options = shrink::Options { jobs: how.jobs(), other_seeds, stop: &stop };
            let small = shrink::shrink(&plan, &options, test).map_err(|r| match r {
                shrink::Refused::DoesNotFail => format!("{file} breaks nothing"),
                shrink::Refused::NotRepeatable => "the smallest plan found does not fail a second time".into(),
            })?;
            let out = out.unwrap_or_else(|| PathBuf::from(&file).with_extension("min.json"));
            runner::save_failure(&out, &small.plan, &small.violation).map_err(|e| format!("{}: {e}", out.display()))?;
            let stopped = if small.stopped { " (stopped early: it may shrink further)" } else { "" };
            println!("{} steps to {} in {} stories{stopped}", plan.steps.len(), small.plan.steps.len(), small.tried);
            println!("{}/{}: {}", small.violation.rule, small.violation.kind, small.violation.text);
            println!("glidefs-sim replay {}", out.display());
            Ok(ExitCode::SUCCESS)
        }
    }
}

// --- the child ---

/// One line to the parent. Writes to stdout are not scheduling points, so telling a story does not change it.
fn send(msg: &Msg) {
    let mut line = serde_json::to_vec(msg).expect("a message is JSON");
    line.push(b'\n');
    // SAFETY: descriptor 1 stays open: the file is never dropped. No lock, which a killed thread would die holding.
    let mut out = std::mem::ManuallyDrop::new(unsafe { <std::fs::File as std::os::fd::FromRawFd>::from_raw_fd(1) });
    out.write_all(&line).expect("the parent reads");
}

/// Ways to break a story on purpose, so the tests can show each is noticed (`GLIDEFS_SIM_SELFTEST`).
#[derive(PartialEq)]
enum Selftest {
    Off,
    Panic,
    Abort,
    Hang,
    /// A rule that is wrong: no write may be answered.
    Rule,
    Unrepeatable,
}

fn selftest() -> Selftest {
    match std::env::var("GLIDEFS_SIM_SELFTEST").as_deref() {
        Err(_) => Selftest::Off,
        Ok("panic") => Selftest::Panic,
        Ok("abort") => Selftest::Abort,
        Ok("hang") => Selftest::Hang,
        Ok("rule") => Selftest::Rule,
        Ok("unrepeatable") => Selftest::Unrepeatable,
        Ok(other) => panic!("GLIDEFS_SIM_SELFTEST={other}"),
    }
}

fn wrong_rule(history: &[Event]) -> Option<Violation> {
    let mut writes = BTreeSet::new();
    // The settle writes too: only what the story itself did counts, or there is nothing left to shrink to.
    history.iter().take_while(|e| !matches!(e.what, What::Settled)).find_map(|e| match &e.what {
        What::Io { step, io: Io::Write { .. }, .. } => {
            writes.insert(*step);
            None
        }
        What::Answer { step, answer: Answer::Ok, .. } if writes.contains(step) => {
            Some(Violation { rule: "selftest".into(), kind: "wrote".into(), text: format!("step {step}: a write was answered") })
        }
        _ => None,
    })
}

fn one() -> ! {
    // Before the plan is read: standard input cannot be read twice.
    simos::fix_layout();
    let plan: Plan = serde_json::from_reader(std::io::stdin().lock()).expect("a plan on stdin");
    let selftest = selftest();
    history::tap(|e| send(&Msg::Event(e.clone())));
    tracing::subscriber::set_global_default(logs::Logs(send)).expect("nothing else listens");
    let report = std::panic::take_hook();
    // Every panic is a finding, on whatever thread and whether or not the story goes on; it is said at once, for the process may not.
    std::panic::set_hook(Box::new(move |panic| {
        glidefs::task::record_panic();
        send(&Msg::Panic(panic.to_string().replace('\n', " ")));
        report(panic);
    }));
    let schedule = simos::Schedule::Random { one_in: 2 };
    let config = simos::Config { seed: plan.seed, schedule, trace: std::env::var_os(runner::TRACE).map(PathBuf::from), limit: Duration::from_secs(24 * 3600) };
    let (history, report) = simos::run(config, || {
        if selftest == Selftest::Panic {
            drop(std::thread::spawn(|| panic!("selftest")).join());
        }
        world::execute(&plan)
    });
    match selftest {
        Selftest::Abort => std::process::abort(),
        Selftest::Hang => loop {
            std::hint::spin_loop();
        },
        _ => {}
    }
    let violation = if selftest == Selftest::Rule { wrong_rule(&history) } else { check::judge(&history).err() };
    let own = if selftest == Selftest::Unrepeatable { u64::from(std::process::id()) } else { 0 };
    send(&Msg::Done(runner::Done {
        violation,
        fingerprint: report.fingerprint ^ own,
        events: report.events,
        threads: report.threads,
        virtual_time: report.virtual_time,
        panics: glidefs::task::panic_count(),
        reach: r#gen::reach(&history).into_iter().map(|(k, n)| (k.to_owned(), n)).collect(),
        unbuilt: r#gen::unbuilt(&plan, &history).into_iter().map(str::to_owned).collect(),
        steps: runner::steps(&plan, &history),
    }));
    std::process::exit(0)
}

// --- a story told ---

fn volume(v: Vol) -> String {
    format!("vol-{v}")
}

fn pages(page: u32, pages: u32) -> String {
    format!("{pages} page{} at {page}", if pages == 1 { "" } else { "s" })
}

fn io_text(step: StepId, io: Io) -> String {
    match io {
        Io::Write { page, pages: n, fua, fill } => {
            let what = match fill {
                Fill::Own => format!("w{step}"),
                Fill::Noise => format!("w{step} noise"),
                Fill::Like(other) => format!("w{other} again"),
            };
            format!("write {} [{what}]{}", pages(page, n), if fua { " fua" } else { "" })
        }
        Io::Zero { page, pages: n, trim, fua, cut } => {
            let cut = if cut == [0, 0] { String::new() } else { format!(" less {} bytes at the start and {} at the end", cut[0], cut[1]) };
            format!("{} {}{cut}{}", if trim { "trim" } else { "write zeroes" }, pages(page, n), if fua { " fua" } else { "" })
        }
        Io::Read { page, pages: n } => format!("read {}", pages(page, n)),
        Io::Flush => "flush".into(),
    }
}

fn control_text(op: Control) -> String {
    match op {
        Control::Create { on } => format!("create on node{on}"),
        Control::Fork { on, from } => {
            let from = match from {
                Source::Volume(v) => volume(v),
                Source::Snapshot(v, nth) => format!("snapshot {nth} of {}", volume(v)),
                Source::Base(b) => format!("base {b}"),
            };
            format!("fork on node{on} from {from}")
        }
        Control::Attach { on } => format!("attach on node{on}"),
        Control::Detach => "detach".into(),
        Control::Drain => "drain".into(),
        Control::Takeover { to, accept_loss } => format!("takeover to node{to}{}", if accept_loss { ", accepting a lost cache" } else { "" }),
        Control::RollbackLate => "send the rollback a refusal named earlier".into(),
        Control::Snapshot => "snapshot".into(),
        Control::DeleteSnapshot { nth } => format!("delete snapshot {nth}"),
        Control::Promote { nth, base } => format!("promote snapshot {nth} to base {base}"),
        Control::Resize { grow_pages } => format!("grow by {grow_pages} pages"),
        Control::Purge => "purge".into(),
        Control::GiveUp => "the caller gives up".into(),
        Control::Hold { nth } => format!("the network keeps a request ({nth} go first)"),
        Control::Deliver { back, with_next } => {
            let when = if with_next { " with the next one" } else { "" };
            format!("the network delivers a request again ({back} back){when}")
        }
    }
}

/// A node, or the collector, which has the number after the last node.
fn party(node: NodeId, nodes: NodeId) -> String {
    if node == nodes { "the collector".into() } else { format!("node{node}") }
}

fn fault_text(fault: Fault, nodes: NodeId) -> String {
    match fault {
        Fault::Kill { node, down_ms } => format!("kill {}, down {down_ms} ms", party(node, nodes)),
        Fault::PowerLoss { node, down_ms } => format!("power loss on node{node}, down {down_ms} ms"),
        Fault::LoseDisk { node, down_ms, keeps_holder } => {
            let name = if keeps_holder { ", under the name it had" } else { "" };
            format!("node{node} is replaced with an empty disk{name}, down {down_ms} ms")
        }
        Fault::Stall { node, for_ms } => format!("stall node{node} for {for_ms} ms"),
        Fault::Handoff { node } => format!("hand off to a new daemon on node{node}"),
        Fault::Stop { node } => format!("SIGTERM to node{node}"),
        Fault::KillSuccessor { node } => format!("kill the successor of the handoff on node{node}"),
        Fault::DiskFull { node, for_ms } => format!("disk of node{node} full for {for_ms} ms"),
        Fault::FailSyncs { node, n } => format!("next {n} syncs on node{node} fail"),
        Fault::FailReads { node, n } => format!("next {n} disk reads on node{node} fail"),
        Fault::FlipBits { node, n } => format!("{n} bits flip on the disk of node{node}"),
        Fault::ClockSkew { node, ms } => format!("clock of node{node} skewed by {ms} ms"),
        Fault::Link { node, store, what, for_ms } => {
            let store = match store {
                Store::Both => "",
                Store::Objects => " to the objects",
                Store::Heads => " to the heads",
            };
            let what = match what {
                LinkFault::Down => "down".into(),
                LinkFault::Errors { one_in } => format!("fails 1 request in {one_in}"),
                LinkFault::LostReplies { one_in } => format!("loses 1 reply in {one_in}"),
                LinkFault::Slow { ms } => format!("slow by {ms} ms"),
                LinkFault::Narrow { kib_s } => format!("down to {kib_s} KiB/s in all"),
                LinkFault::Damaged { one_in } => format!("damages 1 reply in {one_in}"),
            };
            format!("link of {}{store} {what} for {for_ms} ms", party(node, nodes))
        }
    }
}

/// What a read saw, as runs: `12-13 w17, 14 zero`.
fn read_text(first: u32, got: &[Page]) -> String {
    let name = |p: &Page| match p {
        Page::Zero => "zero".into(),
        Page::Written(step) => format!("w{step}"),
        Page::Flipped(of) => format!("{}+flip", of.map_or("0".into(), |step| format!("w{step}"))),
        Page::Torn => "TORN".into(),
        Page::Garbage => "GARBAGE".into(),
    };
    let mut at = first;
    let runs: Vec<String> = got
        .chunk_by(|a, b| a == b)
        .map(|run| {
            let (from, to) = (at, at + run.len() as u32 - 1);
            at = to + 1;
            if from == to { format!("{from} {}", name(&run[0])) } else { format!("{from}-{to} {}", name(&run[0])) }
        })
        .collect();
    runs.join(", ")
}

/// The steps a violation's text names, as `step 4` or `w4`.
fn named(text: &str) -> BTreeSet<StepId> {
    let words: Vec<&str> = text.split(|c: char| !c.is_ascii_alphanumeric()).filter(|w| !w.is_empty()).collect();
    let after = words.windows(2).filter(|w| matches!(w[0], "step" | "steps" | "Written")).filter_map(|w| w[1].parse().ok());
    after.chain(words.iter().filter_map(|w| w.strip_prefix('w')?.parse().ok())).collect()
}

/// The event at which the rules first object, if it is one of the history's.
fn broke_at(history: &[Event], violation: &Violation) -> Option<usize> {
    let mut rules = check::rules();
    history.iter().position(|e| rules.iter_mut().any(|r| r.see(e).is_err_and(|v| v.key() == violation.key())))
}

/// Who and what an event is about.
struct Line {
    at: String,
    vol: String,
    step: Option<StepId>,
    text: String,
}

fn line(at: impl Into<String>, vol: Option<Vol>, step: Option<StepId>, text: String) -> Line {
    Line { at: at.into(), vol: vol.map(volume).unwrap_or_default(), step, text }
}

pub fn tell(plan: &Plan, outcome: &Outcome, logs: bool) -> String {
    let boot = |b: Boot| format!("node{}#{}", b.node, b.boot);
    let act = |id: StepId| plan.steps.iter().find(|s| s.id == id).map(|s| &s.act);
    let violation = outcome.violation.as_ref();
    let marked = violation.map(|v| named(&v.text)).unwrap_or_default();
    let broke = violation.and_then(|v| broke_at(&outcome.history, v));
    // The calls not yet answered: who was asked, about which volume, for what, and the first page if it is a read.
    let mut asked: BTreeMap<(StepId, u32), (String, Vol, String, u32)> = BTreeMap::new();
    let mut out = format!("seed {}, {} node(s), {} steps, build {}\n\n", plan.seed, plan.nodes, plan.steps.len(), runner::COMMIT);
    let row = |mark: &str, time: String, l: Line| {
        let step = l.step.map(|s| format!("s{s}")).unwrap_or_default();
        format!("{mark:3} {time:>11}  {:8} {:7} {step:5} {}\n", l.at, l.vol, l.text).trim_end().to_owned() + "\n"
    };
    out += &format!("{:3} {:>11}  {:8} {:7} step\n", "", "seconds", "where", "volume");
    let mut logs = outcome.logs.iter().filter(|_| logs).peekable();
    let mut say = |out: &mut String, until: Duration| {
        while let Some(l) = logs.next_if(|l| l.at <= until) {
            *out += &row("  |", format!("{:.6}", l.at.as_secs_f64()), line(l.boot().map(boot).unwrap_or_default(), None, None, l.text.clone()));
        }
    };
    for (i, e) in outcome.history.iter().enumerate() {
        say(&mut out, e.at);
        let l = match &e.what {
            What::Io { step, vol, on, io } => {
                let first = match io {
                    Io::Read { page, .. } => *page,
                    _ => 0,
                };
                asked.insert((*step, 0), (boot(*on), *vol, io_text(*step, *io), first));
                line(boot(*on), Some(*vol), Some(*step), io_text(*step, *io))
            }
            What::Control { step, call, vol, on, op, token, .. } => {
                let text = control_text(*op);
                asked.insert((*step, *call), (boot(*on), *vol, text.clone(), 0));
                let call = if *call > 0 { format!(", call {}", call + 1) } else { String::new() };
                line(boot(*on), Some(*vol), Some(*step), format!("{text} (token {}.{}{call})", token.generation, token.lease))
            }
            What::Answer { step, call, answer } => {
                let (on, vol, what, first) = asked.remove(&(*step, *call)).map_or_else(Default::default, |(a, v, w, f)| (a, Some(v), w, f));
                let answer = match answer {
                    Answer::Ok => "ok".into(),
                    Answer::Pages(got) => read_text(first, got),
                    Answer::Snapshot(seq) => format!("snapshot at sequence {seq}"),
                    Answer::Dropped(blocks) => format!("ok, dropped {blocks} unpublished blocks"),
                    Answer::Refused { status, code } => format!("refused {status} {code}"),
                    Answer::IoError(e) => format!("I/O error: {e}"),
                    Answer::TimedOut => "no answer by the deadline".into(),
                    Answer::Listed(seqs) => format!("ok, listing sequences {seqs:?}"),
                };
                line(on, vol, Some(*step), format!("  -> {answer}   ({what})"))
            }
            What::Skipped { step, why } => {
                let (vol, what) = match act(*step) {
                    Some(Act::Guest(v, io)) => (Some(*v), io_text(*step, *io)),
                    Some(Act::Stale(v, Stale::Io(io))) => (Some(*v), format!("stale {}", io_text(*step, *io))),
                    Some(Act::Stale(v, op)) => (Some(*v), format!("stale {op:?}").to_lowercase()),
                    Some(Act::Control(v, op)) => (Some(*v), control_text(*op)),
                    Some(Act::Gc { .. }) => (None, "gc".into()),
                    Some(Act::Bless { base, .. }) => (None, format!("bless base-{base}")),
                    Some(Act::AbandonBless { base }) => (None, format!("abandon the bless of base-{base}")),
                    Some(Act::Chaos(f)) => (None, fault_text(*f, plan.nodes)),
                    None => (None, String::new()),
                };
                line("", vol, Some(*step), format!("skipped: {what}   ({why})"))
            }
            What::Fault { step, fault } => line("", None, Some(*step), format!("FAULT {}", fault_text(*fault, plan.nodes))),
            What::Rotted { node, file, page, .. } => {
                let at = page.map_or(String::new(), |p| format!(", page {p}"));
                line("", None, None, format!("flipped a bit of {file}{at} on node{node}"))
            }
            What::LostTail { node, vol } => line("", None, None, format!("node{node} may read back a flipped last record of volume {vol}'s WAL as unfinished")),
            What::NotSimulated { step } => line("", None, Some(*step), "NOT SIMULATED".into()),
            What::Said { step, text, .. } => line("", None, Some(*step), format!("said: {text}")),
            What::Stale { step } => line("", None, Some(*step), "from the replaced holder".into()),
            What::Held { step, call } => line("", None, Some(*step), format!("call {call}: the network keeps it")),
            What::Late { step, call } => line("", None, Some(*step), format!("call {call}: the network delivers it late or again")),
            What::Owner { step, call, cut } => line("", None, Some(*step), format!("call {call}: the owner tag of step {cut}'s cut")),
            What::GaveUp { step, vol, .. } => line("", Some(*vol), Some(*step), "the caller gives up on what is unfinished".into()),
            What::Reissued { step, on } => line("", None, Some(*step), format!("the device gives it to {on:?}")),
            What::Up(b) => line(boot(*b), None, None, "up".into()),
            What::Down { boot: b, disk } => {
                let disk = match disk {
                    DiskLeft::Whole => "keeps every write",
                    DiskLeft::SyncedAtLeast => "may have lost what was not synced",
                    DiskLeft::Nothing => "is empty",
                };
                line(boot(*b), None, None, format!("down; its disk {disk}"))
            }
            What::Built(setup) => line("", None, None, format!("built with {setup:?}")),
            What::Bless { step, base, image } => line("op", None, Some(*step), format!("bless image {image} as base-{base}")),
            What::Abandon { step, base } => line("op", None, Some(*step), format!("abandon the bless of base-{base}")),
            What::GcBegan { step, grace_ms } => line("gc", None, Some(*step), format!("collector run, grace {grace_ms} ms")),
            What::Multipart { uploads } => line("", None, None, format!("{uploads} uploads in parts")),
            What::GcPass { step, deleted } => line("gc", None, Some(*step), format!("collector pass deleted {deleted}")),
            What::Stored { findings, gc_error, .. } => line("gc", None, None, format!("fsck: {} findings {findings:?}, collector error {gc_error:?}", findings.len())),
            What::Standing { heads, indexed } => line("store", None, None, format!("holds heads of {heads:?} and index entries of {indexed:?}")),
            What::SyncFailed { node, file, .. } => line("", None, None, format!("a sync of {} on node{node} failed", if file.is_empty() { "its cache directory" } else { file })),
            What::Files { on, vol, files } => line(boot(*on), None, None, format!("has of vol-{vol}: {}", files.join(", "))),
            What::Withheld { on, vol, why } => line(boot(*on), None, None, format!("withholds vol-{vol}: {why}")),
            What::Settled => line("", None, None, "---- settled: faults healed, nodes up, writers quiet ----".into()),
            What::TrimAsked { step, request } => line("", None, Some(*step), format!("the discard asked the store: {request}")),
            What::Compacting { node, chunk } => line(format!("node{node}"), None, None, format!("compacting chunk {chunk}")),
            What::Compacted { node, chunk, done, emptied } => {
                let how = match (done, emptied) {
                    (false, _) => "gave up",
                    (true, true) => "left nothing",
                    (true, false) => "done",
                };
                line(format!("node{node}"), None, None, format!("compaction of chunk {chunk}: {how}"))
            }
            What::Uploading { node, done } => line(format!("node{node}"), None, None, if *done { "flush done".into() } else { "flush began".into() }),
            What::Audit { vol, on, stored, chunks, compacted } => {
                let packs: Vec<String> = chunks.iter().map(|(c, packs)| format!("chunk {c}: {packs:?}")).collect();
                line(boot(*on), Some(*vol), None, format!("audit: stored_bytes {stored:?}, compacted {compacted}, {}", packs.join("; ")))
            }
            What::AuditEnd { vol } => line("", Some(*vol), None, "audit read back".into()),
        };
        let mark = if broke == Some(i) { ">>" } else if l.step.is_some_and(|s| marked.contains(&s)) { "*" } else { "" };
        out += &row(mark, format!("{:.6}", e.at.as_secs_f64()), l);
    }
    say(&mut out, Duration::MAX);
    for ((step, _), (on, vol, what, _)) in asked {
        out += &row("", "never".into(), line(on, Some(vol), Some(step), format!("  -> no answer   ({what})")));
    }
    out.push('\n');
    match violation {
        None => out += "No promise was broken.\n",
        Some(v) => {
            out += &format!("VIOLATION {}/{}: {}\n", v.rule, v.kind, v.text);
            if broke.is_some() {
                out += ">> the event that broke it\n";
            }
            if !marked.is_empty() {
                out += "*  events of the steps it names\n";
            }
            for l in &outcome.stderr {
                out += &format!("  | {l}\n");
            }
        }
    }
    if let Some(done) = &outcome.done {
        out += &format!("{:.6} s simulated, {} threads, fingerprint {:016x}\n", done.virtual_time.as_secs_f64(), done.threads, done.fingerprint);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::Setup;
    use history::Token;

    #[test]
    fn a_story_is_told_one_event_to_a_line_with_the_broken_promise_marked() {
        let on = Boot { node: 0, boot: 1 };
        let history: Vec<Event> = [
            What::Control { step: 1, call: 0, vol: 0, on, op: Control::Create { on: 0 }, request: history::Request::Create, token: Token::default() },
            What::Answer { step: 1, call: 0, answer: Answer::Ok },
            What::Io { step: 2, vol: 0, on, io: Io::Write { page: 12, pages: 3, fua: false, fill: Fill::Own } },
            What::Answer { step: 2, call: 0, answer: Answer::Ok },
            What::Io { step: 3, vol: 0, on, io: Io::Read { page: 12, pages: 3 } },
            What::Answer { step: 3, call: 0, answer: Answer::Pages(vec![Page::Written(2), Page::Written(2), Page::Zero]) },
            What::Io { step: 4, vol: 0, on, io: Io::Flush },
        ]
        .into_iter()
        .map(|what| Event { at: Duration::from_millis(1), what })
        .collect();
        let violation = check::judge(&history).expect_err("page 14 was written");
        let outcome = Outcome { violation: Some(violation), history, ..Outcome::default() };
        let told = tell(&Plan { seed: 9, nodes: 1, setup: Setup::default(), steps: Vec::new() }, &outcome, false);
        let has = |mark: &str, text: &str| told.lines().any(|l| l.starts_with(mark) && l.ends_with(text));
        assert!(has("* ", "node0#1  vol-0   s3    read 3 pages at 12"), "{told}");
        assert!(has("  ", "node0#1  vol-0   s2    write 3 pages at 12 [w2]") || has("* ", "s2    write 3 pages at 12 [w2]"), "{told}");
        assert!(has(">>", "-> 12-13 w2, 14 zero   (read 3 pages at 12)"), "{told}");
        assert!(has("  ", "-> no answer   (flush)"), "{told}");
        assert!(told.contains("VIOLATION data/stale_read: "), "{told}");
    }
}
