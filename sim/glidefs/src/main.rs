//! See `../ARCHITECTURE.md`. (The skeleton: runs seeds one after another, prints what failed.)
mod check;
mod r#gen;
mod history;
mod plan;
mod world;

use clap::{Parser, Subcommand};
use std::process::Command;
use std::time::Duration;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    what: Sub,
}

#[derive(Subcommand)]
enum Sub {
    /// Run seeds, each in its own process, twice: a story must repeat before it can be believed.
    Run {
        #[arg(long, default_value = "0..100")]
        seeds: String,
    },
    /// One seed, in this process.
    #[command(hide = true)]
    One { seed: u64 },
}

fn main() {
    match Cli::parse().what {
        Sub::One { seed } => one(seed),
        Sub::Run { seeds } => {
            let (from, to) = seeds.split_once("..").expect("--seeds A..B");
            let bad = (from.parse().expect("a number")..to.parse::<u64>().expect("a number")).filter(|s| !run(*s)).count();
            println!("{bad} of {seeds} failed");
            std::process::exit(i32::from(bad > 0));
        }
    }
}

fn run(seed: u64) -> bool {
    let me = std::env::current_exe().expect("this program");
    let go = || Command::new(&me).args(["one", &seed.to_string()]).output().expect("this program runs");
    let (a, b) = (go(), go());
    let ok = a.status.success() && a.stdout == b.stdout;
    if !ok {
        println!("seed {seed}: {}{}", String::from_utf8_lossy(&a.stdout), String::from_utf8_lossy(&a.stderr));
        println!("  repeats: {}", a.stdout == b.stdout);
    }
    ok
}

fn one(seed: u64) {
    let plan = r#gen::plan(seed);
    let config = simos::Config { seed, schedule: simos::Schedule::Random { one_in: 2 }, trace: None, limit: Duration::from_secs(24 * 3600) };
    let (history, report) = simos::run(config, || world::execute(&plan));
    let verdict = check::judge(&history);
    println!("{:?} {} events, {report:?}", verdict, history.len());
    std::process::exit(i32::from(verdict.is_err()));
}
