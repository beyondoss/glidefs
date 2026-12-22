//! Nothing escapes the simulation unnoticed: the simulator's binary imports, replaces and contains only what `symbols.txt` answers for.
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};

#[derive(Default)]
struct Binary {
    imports: BTreeSet<String>,
    defined: BTreeSet<String>,
    /// `syscall in f`, `rdtsc call in f`, ...
    instructions: BTreeSet<String>,
    rustix: BTreeSet<String>,
}

fn table() -> BTreeMap<String, String> {
    let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/symbols.txt")).expect("symbols.txt");
    let mut table = BTreeMap::new();
    for line in text.lines().filter(|l| !l.is_empty() && !l.starts_with('#')) {
        let (name, verdict) = line.split_once(" : ").unwrap_or_else(|| panic!("symbols.txt: {line}"));
        let known = verdict == "hooked" || verdict == "refused" || verdict.strip_prefix("harmless ").is_some_and(|why| !why.is_empty());
        assert!(known, "symbols.txt: {name} is neither hooked, refused nor harmless with a reason");
        assert!(table.insert(name.to_string(), verdict.to_string()).is_none(), "symbols.txt: {name} twice");
    }
    table
}

/// What the table does not answer for, one complaint each.
fn judge(table: &BTreeMap<String, String>, binary: &Binary) -> Vec<String> {
    let mut wrong = Vec::new();
    let harmless = |name: &str| table.get(name).is_some_and(|v| v.starts_with("harmless"));
    for name in &binary.imports {
        match table.get(name) {
            None => wrong.push(format!("{name}: imported and not listed")),
            Some(_) if !harmless(name) => wrong.push(format!("{name}: should be ours, but libc's is bound")),
            Some(_) => {}
        }
    }
    for (name, _) in table.iter().filter(|(_, v)| *v == "hooked" || *v == "refused") {
        if !binary.defined.contains(name) {
            wrong.push(format!("{name}: listed as ours and not defined"));
        }
    }
    let modules = binary.rustix.iter().map(|m| format!("rustix {m}"));
    for name in binary.instructions.iter().cloned().chain(modules) {
        if !harmless(&name) {
            wrong.push(format!("{name}: in the binary and not listed"));
        }
    }
    wrong
}

fn output(program: &str, args: &[&str], binary: &PathBuf) -> impl Iterator<Item = String> {
    let mut child = Command::new(program).args(args).arg(binary).stdout(Stdio::piped()).spawn().unwrap_or_else(|e| panic!("{program}: {e}"));
    let mut lines = BufReader::new(child.stdout.take().expect("piped")).lines();
    std::iter::from_fn(move || match lines.next() {
        Some(line) => Some(line.expect("text")),
        None => {
            assert!(child.wait().expect("waits").success(), "{program} failed");
            None
        }
    })
}

/// Build the simulator's binary as this test was built, and take it apart.
fn simulator() -> Binary {
    let deps = std::env::current_exe().expect("this test").parent().expect("deps").to_path_buf();
    let profile = deps.parent().expect("a profile directory");
    let mut build = Command::new(env!("CARGO"));
    build.args(["build", "-p", "glidefs-sim"]).current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."));
    if profile.ends_with("release") {
        build.arg("--release");
    }
    assert!(build.status().expect("cargo").success(), "glidefs-sim does not build");
    let path = profile.join("glidefs-sim");

    let mut binary = Binary::default();
    for line in output("nm", &["-D", "--undefined-only"], &path) {
        let name = line.split_whitespace().last().expect("a symbol");
        binary.imports.insert(name.split('@').next().expect("a name").to_string());
    }
    for line in output("nm", &["--defined-only", "-C"], &path) {
        let Some(name) = line.splitn(3, ' ').nth(2) else { continue };
        binary.defined.insert(name.to_string());
        for (at, _) in name.match_indices("rustix::") {
            if let Some((module, _)) = name[at + "rustix::".len()..].split_once("::") {
                if module.chars().all(|c| c.is_ascii_lowercase() || c == '_') {
                    binary.rustix.insert(module.to_string());
                }
            }
        }
    }
    let mut function = String::new();
    for line in output("objdump", &["-d", "--no-show-raw-insn", "-C"], &path) {
        if let Some(head) = line.strip_suffix(">:") {
            function = head.split_once('<').expect("a function").1.to_string();
            continue;
        }
        let Some((_, instruction)) = line.split_once('\t') else { continue };
        let op = instruction.split_whitespace().next().unwrap_or("");
        let what = match op {
            "syscall" | "sysenter" => "syscall",
            "rdtsc" | "rdtscp" => "rdtsc",
            "rdrand" => "rdrand",
            "rdseed" => "rdseed",
            "call" if instruction.ends_with("::_rdtsc>") => "rdtsc call",
            _ => continue,
        };
        binary.instructions.insert(format!("{what} in {function}"));
    }
    binary
}

#[test]
fn everything_in_the_binary_is_answered_for() {
    let wrong = judge(&table(), &simulator());
    assert!(wrong.is_empty(), "symbols.txt does not answer for the simulator's binary:\n  {}", wrong.join("\n  "));
}

#[test]
fn an_unanswered_symbol_is_refused() {
    let table = BTreeMap::from([("read".into(), "harmless a file".into()), ("poll".into(), "refused".into()), ("write".into(), "hooked".into())]);
    let set = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<BTreeSet<_>>();
    let clean = Binary { imports: set(&["read"]), defined: set(&["poll", "write"]), ..Binary::default() };
    assert_eq!(judge(&table, &clean), Vec::<String>::new());
    let bad = Binary {
        imports: set(&["read", "usleep", "write"]),
        defined: set(&["write"]),
        instructions: set(&["syscall in clever::sleep"]),
        rustix: set(&["thread"]),
    };
    assert_eq!(
        judge(&table, &bad),
        [
            "usleep: imported and not listed",
            "write: should be ours, but libc's is bound",
            "poll: listed as ours and not defined",
            "syscall in clever::sleep: in the binary and not listed",
            "rustix thread: in the binary and not listed",
        ]
    );
}
