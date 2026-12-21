//! A deterministic Linux for one process.
//!
//! Code under simulation is the production code, unmodified: it calls libc, and in a binary that links this crate libc's thread, futex, clock and
//! entropy functions are ours ([`hooks`]). One thread runs at a time and a seed decides which ([`sched`]), so a run is a function of its seed.
//!
//! What a seed explores: every order of threads at the points where they can be descheduled here (a hooked call). What it cannot: two threads
//! interleaving between hooked calls (a race on bare atomics; loom's job).
//!
//! One simulation per OS process: [`run`] leaves killed and unfinished threads parked for ever, as a dead process leaves nothing running.
//!
//! A call this cannot simulate ends the run by name. A run that cannot go on exits with [`EXIT_HANG`], [`EXIT_STUCK`] or [`EXIT_LIMIT`].
use std::os::unix::process::CommandExt;

mod hooks;
mod raw;
mod rng;
mod sched;

pub use rng::Rng;
pub use sched::{Config, EXIT_HANG, EXIT_LIMIT, EXIT_STUCK, Proc, Report, Schedule};

/// Run `f` as the simulation's first thread, in [`Proc::WORLD`]. Call once per OS process, from its main thread.
///
/// Unless the process already runs with a fixed address layout, this executes the program again, with the same arguments and one: whatever it did
/// before calling `run` happens twice.
pub fn run<R>(config: Config, f: impl FnOnce() -> R) -> (R, Report) {
    fix_layout();
    hooks::assert_linked();
    sched::watch();
    sched::start(config);
    let r = f();
    (r, sched::stop())
}

/// Addresses decide which futexes share a bucket in a lock's wait table, so a run repeats only if they do.
fn fix_layout() {
    const QUERY: libc::c_ulong = 0xffff_ffff;
    let fixed = libc::ADDR_NO_RANDOMIZE;
    // SAFETY: no pointers.
    let persona = unsafe { libc::personality(QUERY) };
    if persona & fixed != 0 {
        return;
    }
    // SAFETY: no pointers.
    assert_ne!(unsafe { libc::personality((persona | fixed) as libc::c_ulong) }, -1, "the kernel refused a fixed address layout");
    let mut args = std::env::args_os();
    let mut again = std::process::Command::new("/proc/self/exe");
    if let Some(name) = args.next() {
        again.arg0(name);
    }
    panic!("this program could not run itself again: {}", again.args(args).exec());
}

/// Run `f` on a new thread of `proc`. Threads it creates belong to `proc` too.
pub fn spawn_in(proc: Proc, f: impl FnOnce() + Send + 'static) -> std::thread::JoinHandle<()> {
    sched::with_proc(proc, || std::thread::spawn(f))
}

/// `SIGKILL`: no thread of `proc` runs again, and no destructor of it either. Killing the caller's own proc does not return.
pub fn kill(proc: Proc) {
    sched::kill(proc);
}

/// `SIGSTOP`: no thread of `proc` runs until [`resume`]. Its deadlines pass meanwhile and its clocks go on.
pub fn stall(proc: Proc) {
    sched::stall(proc);
}

/// `SIGCONT`.
pub fn resume(proc: Proc) {
    sched::resume(proc);
}

/// Call `f` as part of every [`kill`]: what a dead process held outside its memory (a file lock) is released here. No simulated thread runs while
/// `f` does, and its libc calls go to the real kernel.
pub fn on_kill(f: fn(Proc)) {
    sched::on_kill(f);
}

/// Shift what `proc` reads as the wall clock. Its monotonic clock does not move.
pub fn set_wall_skew(proc: Proc, skew: std::time::Duration, ahead: bool) {
    sched::set_skew(proc, skew, ahead);
}

/// A number from the run's seed.
pub fn random() -> u64 {
    sched::random()
}

/// Virtual time since the run began.
pub fn now() -> std::time::Duration {
    sched::now()
}
