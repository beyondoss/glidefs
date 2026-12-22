//! A campaign's stories are a function of its seed, not of how many run at once.
use std::process::Command;

fn explore(jobs: usize, selftest: Option<&str>, stories: u64) -> (String, String) {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("explore-{jobs}-{}", selftest.unwrap_or("off")));
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir).expect("a directory");
    let mut command = Command::new(env!("CARGO_BIN_EXE_glidefs-sim"));
    // Only the story that never ends needs to be cut off soon: a healthy one cut off by a busy machine would differ between two campaigns.
    let timeout = if selftest == Some("hang") { "5s" } else { "120s" };
    command.args(["explore", "--seed", "1", "--log", "log", "--timeout", timeout]).args(["--stories", &stories.to_string(), "--jobs", &jobs.to_string()]);
    if let Some(selftest) = selftest {
        command.env("GLIDEFS_SIM_SELFTEST", selftest);
    }
    let out = command.current_dir(&dir).output().expect("the simulator runs");
    let said = String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
    assert!(matches!(out.status.code(), Some(0 | 1)), "{said}");
    (std::fs::read_to_string(dir.join("log")).expect("a log"), said)
}

#[test]
fn one_job_and_four_tell_the_same_stories_and_the_world_refuses_none() {
    let (one, said) = explore(1, None, 128);
    let (four, _) = explore(4, None, 128);
    assert_eq!(one, four);
    assert_eq!(one.lines().count(), 128);
    assert!(one.lines().filter(|l| l.contains(" from ")).count() > 15, "plans are varied: {one}");
    assert!(!said.contains("not simulated"), "{said}");
    for refused in ["run/panic", "run/crash", "run/deadlock", "run/spin", "run/endless"] {
        assert!(!said.contains(refused), "{said}");
    }
}

/// Stories that die or never end teach nothing and do not stop the campaign or reorder it.
#[test]
fn stories_that_panic_or_time_out_do_not_disturb_the_order() {
    for selftest in ["abort", "hang"] {
        let stories = if selftest == "hang" { 6 } else { 72 };
        let ((one, _), (four, _)) = (explore(1, Some(selftest), stories), explore(4, Some(selftest), stories));
        assert_eq!(one.lines().count() as u64, stories);
        assert!(one.lines().all(|l| l.contains(", new 0, seen 0, ")), "{one}");
        // What a cut off story had done by then is the clock's doing: the plans and verdicts are not.
        let plans = |log: &str| log.lines().map(|l| l.split(", signal").next().expect("a line").to_owned()).collect::<Vec<_>>();
        assert_eq!(plans(&one), plans(&four));
    }
}
