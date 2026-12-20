//! No child process holds a lock this process just released.
//!
//! A WAL lock is a `flock`, and a `flock` lives as long as ANY descriptor of its open file description does. Every descriptor this process opens is
//! `O_CLOEXEC`, but `fork` copies the whole table first and the copy closes only at the child's `exec`. A thread that releases a lock (closes its
//! descriptor) while another thread is between a spawn's `fork` and its `exec` finds the lock still held, by the child, for that window: the next
//! `try_lock` of the same file loses with `WouldBlock`. A cold open, a successor's takeover or a purge of an export whose lock was just released then
//! fails for no reason anyone can see, and a test that asserts "free after release" flakes with whichever test forked at that moment.
//!
//! The fix orders the two. Every spawn in the library takes [`spawn_gated`](StdGated::spawn_gated) (or `status_gated`, `output_gated`): it holds the
//! gate's read side across the `spawn` call, which returns only after the child has exec'd (`std` waits on a close-on-exec pipe, `posix_spawn` on the
//! `vfork`), so a child never outlives it holding a copy. [`LockFd`] closes its descriptor under the write side: a close waits for every spawn in flight, and a
//! spawn that starts after it copies a table without that descriptor. A child that has exec'd holds nothing (`O_CLOEXEC`).
//!
//! The read side is held for the `spawn` call only, never for the child's life (`status_gated` waits for the child after the guard is gone).

// This module is the one place a process is spawned or forked: `clippy.toml` bans `Command::{spawn,status,output}` and `libc::fork` everywhere else.
#![allow(clippy::disallowed_methods)]

use parking_lot::RwLock;
use std::fs::File;
use std::io;
use std::ops::Deref;
use std::process::{ExitStatus, Output, Stdio};

static GATE: RwLock<()> = RwLock::new(());

/// A file whose advisory lock this process holds. Its close waits out every spawn in flight (the module doc), so the lock is free the moment `drop` returns.
#[derive(Debug)]
pub struct LockFd(Option<File>);

impl LockFd {
    pub fn new(file: File) -> Self {
        Self(Some(file))
    }
}

impl Deref for LockFd {
    type Target = File;
    fn deref(&self) -> &File {
        self.0.as_ref().expect("a LockFd holds its file until it drops")
    }
}

impl Drop for LockFd {
    fn drop(&mut self) {
        let file = self.0.take();
        // `mut_wal_release_ungated`: the close does not wait for a spawn in flight.
        #[cfg(not(feature = "mut_wal_release_ungated"))]
        let _gate = GATE.write();
        drop(file);
    }
}

/// `std::process::Command` spawns that cannot leave a child holding a descriptor the caller is about to close.
pub trait StdGated {
    fn spawn_gated(&mut self) -> io::Result<std::process::Child>;
    /// Spawn, then wait: `Command::status`.
    fn status_gated(&mut self) -> io::Result<ExitStatus>;
    /// Spawn with stdin null and stdout and stderr captured, then wait: `Command::output`.
    #[allow(dead_code)] // used by the ublk transport's udev setup only
    fn output_gated(&mut self) -> io::Result<Output>;
}

impl StdGated for std::process::Command {
    fn spawn_gated(&mut self) -> io::Result<std::process::Child> {
        let _gate = GATE.read();
        self.spawn()
    }

    fn status_gated(&mut self) -> io::Result<ExitStatus> {
        self.spawn_gated()?.wait()
    }

    fn output_gated(&mut self) -> io::Result<Output> {
        self.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        self.spawn_gated()?.wait_with_output()
    }
}

/// `libc::fork` under the gate's read side, for the one process that forks without exec'ing first: the sandbox's PID 1 (`oci/sandbox/namespaces.rs`
/// `sandbox_init_inner`). That process is a fresh exec of this binary, dispatched before any runtime or thread exists and before any `LockFd` is opened,
/// so no lock can be released across the fork; the read side is held anyway, so the same rule (no fork in flight while a lock closes) holds by
/// construction and a lint (`clippy.toml`) refuses every other fork.
///
/// # Safety
/// As `fork(2)`: the caller is single-threaded (no other thread holds a lock the child inherits) and the child only execs or `_exit`s.
#[allow(unsafe_code)] // fork(2)
pub unsafe fn fork_gated() -> libc::pid_t {
    let _gate = GATE.read();
    // SAFETY: the caller's contract (single-threaded, the child execs or `_exit`s).
    unsafe { libc::fork() }
}

/// `tokio::process::Command::spawn` under the gate (it spawns synchronously, so the guard covers the fork and exec).
pub trait TokioGated {
    fn spawn_gated(&mut self) -> io::Result<tokio::process::Child>;
}

impl TokioGated for tokio::process::Command {
    fn spawn_gated(&mut self) -> io::Result<tokio::process::Child> {
        let _gate = GATE.read();
        self.spawn()
    }
}

#[cfg(test)]
#[allow(unsafe_code)] // `pre_exec` is unsafe
mod tests {
    use super::*;
    use std::os::unix::process::CommandExt;
    use std::time::Duration;

    /// A child that is still between `fork` and `exec` (here: held in `pre_exec`) holds a copy of every descriptor the process has.
    fn slow_exec() -> std::process::Command {
        let mut c = std::process::Command::new("true");
        // SAFETY: the closure only sleeps, which is async-signal-safe enough for a post-fork child that execs right after.
        unsafe {
            c.pre_exec(|| {
                std::thread::sleep(Duration::from_millis(400));
                Ok(())
            });
        }
        c
    }

    /// Alone, a held-then-released lock is free at once.
    #[test]
    fn a_released_lock_is_free() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("l");
        let first = LockFd::new(File::create(&path).unwrap());
        first.try_lock().unwrap();
        drop(first);
        let second = File::open(&path).unwrap();
        second.try_lock().expect("a released lock is free");
    }

    /// The race itself: another thread's spawn is between fork and exec when the lock is released. The release waits for that child to exec, so the
    /// lock is free when it returns. Red under `mut_wal_release_ungated`: the child's copy of the descriptor keeps the lock held for 400 ms.
    #[test]
    fn a_lock_released_during_a_spawn_is_free_when_the_release_returns() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("l");
        let held = LockFd::new(File::create(&path).unwrap());
        held.try_lock().unwrap();
        let spawner = std::thread::spawn(|| {
            let mut child = slow_exec().spawn_gated().unwrap();
            child.wait().unwrap();
        });
        // The spawner's child is in `pre_exec` (400 ms) with a copy of `held`'s descriptor.
        std::thread::sleep(Duration::from_millis(100));
        drop(held);
        let again = File::open(&path).unwrap();
        again.try_lock().expect("the release waited for the child that held a copy of the lock");
        spawner.join().unwrap();
    }

    /// A lock file is `O_CLOEXEC`: a child that has exec'd holds no copy.
    #[test]
    fn a_lock_descriptor_closes_on_exec() {
        use std::os::fd::AsRawFd;
        let dir = tempfile::TempDir::new().unwrap();
        let f = LockFd::new(File::create(dir.path().join("l")).unwrap());
        // SAFETY: F_GETFD on a descriptor this test owns.
        let flags = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_GETFD) };
        assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
    }
}
