//! The commands, run as a user runs them. Each way a story can fail is produced on purpose (`GLIDEFS_SIM_SELFTEST`) and must be reported.
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

fn scratch(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir).expect("a scratch directory");
    dir
}

fn command(dir: &Path, selftest: Option<&str>, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_glidefs-sim"));
    c.args(args).current_dir(dir).env_remove("GLIDEFS_SIM_SELFTEST");
    if let Some(s) = selftest {
        c.env("GLIDEFS_SIM_SELFTEST", s);
    }
    c
}

fn text(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

/// Run, and require the exit status. Nothing may be left in the temporary filesystem.
fn run(dir: &Path, selftest: Option<&str>, args: &[&str], status: i32) -> String {
    let child = command(dir, selftest, args).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().expect("the simulator starts");
    let root = format!("glidefs-sim-{:010}", child.id());
    let out = child.wait_with_output().expect("the simulator ends");
    assert_eq!(out.status.code(), Some(status), "{args:?}: {}", text(&out));
    assert!(!Path::new("/dev/shm").join(root).exists(), "temporary files left behind");
    text(&out)
}

#[test]
fn every_regression_story_holds() {
    let stories = Path::new(env!("CARGO_MANIFEST_DIR")).join("stories");
    let files: Vec<_> = std::fs::read_dir(stories).expect("the stories").map(|f| f.expect("a story").path()).collect();
    assert!(!files.is_empty());
    for file in files {
        let told = run(&scratch("stories"), None, &["replay", file.to_str().expect("a name")], 0);
        assert!(told.contains("No promise was broken."), "{}: {told}", file.display());
    }
}

#[test]
fn a_wrong_rule_is_saved_replayed_and_shrunk() {
    let dir = scratch("wrong-rule");
    let out = run(&dir, Some("rule"), &["run", "--seeds", "0..3"], 1);
    // Seed 1's daemon is stopping for as long as its guest writes, so it has no write answered.
    assert!(out.contains("2 failed"), "{out}");
    assert!(out.contains("selftest/wrote: 2 stories"), "{out}");
    assert_eq!(out.matches("FAIL ").count(), 1, "one bug is told once: {out}");
    let file = "failures/selftest-wrote-0.json";
    let told = run(&dir, Some("rule"), &["replay", file], 1);
    assert!(told.contains("VIOLATION selftest/wrote"), "{told}");
    run(&dir, Some("rule"), &["shrink", file], 0);
    let small = std::fs::read_to_string(dir.join("failures/selftest-wrote-0.min.json")).expect("the shrunk plan");
    let small: serde_json::Value = serde_json::from_str(&small).expect("JSON");
    let steps = small["plan"]["steps"].as_array().expect("steps");
    assert_eq!(steps.len(), 2, "create and one write: {small}");
    // The write keeps a gap: without one its lane beats the create's and there is nothing to write to.
    // It is as long as creating the volume takes across the network.
    assert_eq!(steps[0]["gap_ms"], 0, "{small}");
    assert!(steps[1]["gap_ms"].as_u64() > Some(0), "{small}");
    assert_eq!(steps[1]["act"]["Guest"][1]["Write"]["pages"], 1, "{small}");
    run(&dir, Some("rule"), &["replay", "failures/selftest-wrote-0.min.json"], 1);
    let gone = run(&dir, None, &["shrink", file], 2);
    assert!(gone.contains("this build finds nothing"), "{gone}");
}

#[test]
fn a_child_that_dies_or_hangs_is_reported_as_such() {
    for (selftest, key) in [("panic", "run/panic-main.rs-"), ("abort", "run/crash"), ("hang", "run/spin"), ("unrepeatable", "run/not_repeatable")] {
        let dir = scratch(selftest);
        let timeout = if selftest == "hang" { "5s" } else { "120s" };
        let args = ["run", "--seeds", "0..2", "--twice-one-in", "1", "--timeout", timeout];
        let out = run(&dir, Some(selftest), &args, 1);
        assert!(out.lines().any(|l| l.trim_start().starts_with(key) && l.contains(": 2 stories")), "{selftest}: {out}");
        // The history up to the death is kept.
        let told = run(&dir, Some(selftest), &["replay", "0", "--timeout", timeout], i32::from(selftest != "unrepeatable"));
        assert!(told.contains("create on node0"), "{selftest}: {told}");
    }
}

#[test]
fn events_are_json_lines() {
    let out = run(&scratch("events"), None, &["replay", "0", "--events"], 0);
    assert!(out.lines().count() > 30, "{out}");
    assert!(out.lines().all(|l| serde_json::from_str::<serde_json::Value>(l).is_ok()), "{out}");
}

#[test]
fn an_interrupt_still_ends_with_a_summary() {
    let dir = scratch("interrupt");
    let args = ["run", "--for", "1h", "--jobs", "2"];
    let mut child = command(&dir, Some("rule"), &args).stdout(Stdio::piped()).spawn().expect("the simulator starts");
    let mut out = BufReader::new(child.stdout.take().expect("piped"));
    let mut first = String::new();
    out.read_line(&mut first).expect("a first failure");
    assert!(first.starts_with("FAIL selftest/wrote"), "{first}");
    // SAFETY: our own child.
    unsafe { libc::kill(child.id().cast_signed(), libc::SIGINT) };
    let mut rest = String::new();
    out.read_to_string(&mut rest).expect("the rest");
    assert_eq!(child.wait().expect("it ends").code(), Some(1), "{rest}");
    let summary = rest.lines().find(|l| l.contains(" stories in ")).expect("a summary");
    let count = |l: &str, n: usize| l.split_whitespace().nth(n).map(str::to_owned);
    // Not every story fails: one whose guest has no write answered keeps the wrong rule.
    let number = |n: Option<String>| n.and_then(|n| n.parse::<u64>().ok()).expect("a number");
    let (stories, failed) = (number(count(summary, 0)), number(summary.rsplit(", ").next().and_then(|f| count(f, 0))));
    assert!(failed > 0 && failed <= stories, "{rest}");
    assert!(!Path::new("/dev/shm").join(format!("glidefs-sim-{:010}", child.id())).exists(), "temporary files left behind");
}
