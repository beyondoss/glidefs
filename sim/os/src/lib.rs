//! A deterministic Linux for one process.
//!
//! Code under simulation is the production code, unmodified: it calls libc, and in a binary that links this crate libc's thread, futex, clock,
//! entropy, file and stream socket (loopback TCP, Unix) functions are ours ([`hooks`], [`hooks_fs`], [`hooks_net`], [`hooks_sync`]). One thread runs at a time and a seed decides which ([`sched`]), so a run is a function of its seed.
//!
//! What a seed explores: every order of threads at the points where they can be descheduled here (a hooked call). What it cannot: two threads
//! interleaving between hooked calls (a race on bare atomics; loom's job).
//!
//! One simulation per OS process: [`run`] leaves killed and unfinished threads parked for ever, as a dead process leaves nothing running.
//!
//! A call this cannot simulate ends the run by name. A run that cannot go on exits with [`EXIT_HANG`], [`EXIT_STUCK`],
//! [`EXIT_LIMIT`] or [`EXIT_FULL`].
use std::os::unix::process::CommandExt;

mod disk;
mod hooks;
mod hooks_fs;
mod hooks_net;
mod hooks_sync;
mod hooks_timer;
mod node;
mod paths;
mod pids;
mod proc;
mod raw;
mod rng;
mod sched;

pub use disk::Disk;
pub use hooks_fs::unreadable;
pub use pids::exec;
pub use proc::{adopt, machine_file, machine_link};
pub use rng::Rng;
pub use sched::{Config, EXIT_FULL, EXIT_HANG, EXIT_LIMIT, EXIT_STUCK, Proc, Report, Schedule, on_run, set_descheduled};

/// Run `f` as the simulation's first thread, in [`Proc::WORLD`]. Call once per OS process, from its main thread.
///
/// Calls [`fix_layout`] first.
///
/// Unfinished threads stay parked, so a program that linked C++ ends with `_exit`: its static destructors may join them.
pub fn run<R>(config: Config, f: impl FnOnce() -> R) -> (R, Report) {
    fix_layout();
    hooks::assert_linked();
    hooks_fs::assert_linked();
    hooks_net::assert_linked();
    hooks_sync::assert_linked();
    paths::assert_linked();
    sched::watch();
    sched::start(config);
    let r = f();
    (r, sched::stop())
}

/// Addresses decide which futexes share a bucket in a lock's wait table, so a run repeats only if they do. Unless the process already has a fixed
/// address layout, this executes the program again with one, and the same arguments: whatever it did before happens twice. A program that consumes
/// something it cannot read again (standard input) calls this first.
pub fn fix_layout() {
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
    disk::release(proc);
    proc::died(proc);
    hooks_net::release(proc);
    hooks_fs::release(proc);
    sched::enter(|c| pids::ended(c, proc));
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

/// Shift what `proc` reads as the wall clock. Its monotonic clock does not move.
pub fn set_wall_skew(proc: Proc, skew: std::time::Duration, ahead: bool) {
    sched::set_skew(proc, skew, ahead);
}

/// The machine `node` (the processes `node * 1000 ..`) lost power: from now its processes read another boot id.
pub fn reboot(node: u32) {
    hooks_fs::reboot(node);
}

/// What `/proc/<pid>/maps` of `proc` says from now; it is empty until then. `proc` was given a program ([`exec`]).
pub fn set_maps(proc: Proc, maps: String) {
    pids::set_maps(proc, maps);
}

/// Give machine `node` a root directory, as `chroot(2)` gives a process: the paths its threads name lead under `dir` from now, and `/` is their
/// working directory. Once, before the node's first process runs; a node without one shares the run's files. It outlives [`reboot`].
pub fn set_root(node: u32, dir: &std::path::Path) {
    paths::set_root(node, dir);
}

/// Every node with a root sees the directory `dir` at `at`, an absolute path with no trailing slash, as each sees one network mount's files.
/// Once, before the run.
pub fn share(at: &'static str, dir: &std::path::Path) {
    paths::share(at, dir);
}

/// A number from the run's seed.
pub fn random() -> u64 {
    sched::random()
}

/// Virtual time since the run began.
pub fn now() -> std::time::Duration {
    sched::now()
}
