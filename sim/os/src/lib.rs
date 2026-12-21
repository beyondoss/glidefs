//! A deterministic Linux for one process.
//!
//! Code under simulation is the production code, unmodified: it calls libc, and in a binary that links this crate libc's thread, futex, clock,
//! entropy and file functions are ours ([`hooks`], [`hooks_fs`]). One thread runs at a time and a seed decides which ([`sched`]), so a run is a function of its seed.
//!
//! What a seed explores: every order of threads at the points where they can be descheduled here (a hooked call). What it cannot: two threads
//! interleaving between hooked calls (a race on bare atomics; loom's job).
//!
//! One simulation per OS process: [`run`] leaves killed and unfinished threads parked for ever, as a dead process leaves nothing running.
mod disk;
mod hooks;
mod hooks_fs;
mod raw;
mod rng;
mod sched;

pub use disk::Disk;
pub use rng::Rng;
pub use sched::{Config, Proc, Report};

/// Run `f` as the simulation's first thread, in [`Proc::WORLD`]. Call once per OS process, from its main thread.
pub fn run<R>(config: Config, f: impl FnOnce() -> R) -> (R, Report) {
    hooks::assert_linked();
    hooks_fs::assert_linked();
    sched::start(config);
    let r = f();
    (r, sched::stop())
}

/// Run `f` on a new thread of `proc`. Threads it creates belong to `proc` too.
pub fn spawn_in(proc: Proc, f: impl FnOnce() + Send + 'static) -> std::thread::JoinHandle<()> {
    sched::with_proc(proc, || std::thread::spawn(f))
}

/// `SIGKILL`: no thread of `proc` runs again, and no destructor of it either. Killing the caller's own proc does not return.
pub fn kill(proc: Proc) {
    disk::release(proc);
    sched::kill(proc);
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
