//! What `/proc` says of the simulated processes. A WAL lock is believed to be the parent's only when `/proc/self/status` names a parent and
//! `/proc/locks` shows that parent holding the file (`block/wal.rs`, `parent_holds`), so both are answered from what is known here: who started
//! whom, and the locks of [`crate::disk`]. No other file under `/proc` is there.
use crate::disk::state;
use crate::sched::Proc;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::{Mutex, MutexGuard};

/// Each process another one started, and that one. Locked only around code that makes no hooked call.
static PARENTS: Mutex<BTreeMap<Proc, Proc>> = Mutex::new(BTreeMap::new());

fn parents() -> MutexGuard<'static, BTreeMap<Proc, Proc>> {
    PARENTS.lock().expect("the parents are whole")
}

/// `parent` started `child`: its number is what `child` reads as its parent's.
pub fn adopt(child: Proc, parent: Proc) {
    parents().insert(child, parent);
}

/// The children of a dead process are `init`'s.
pub(crate) fn died(proc: Proc) {
    parents().retain(|_, parent| *parent != proc);
}

/// What the world said the machine's files hold, and where its links point.
static FILES: Mutex<BTreeMap<Vec<u8>, String>> = Mutex::new(BTreeMap::new());
static LINKS: Mutex<BTreeMap<Vec<u8>, String>> = Mutex::new(BTreeMap::new());

/// The simulated machine has a file of `/proc` or `/sys` at `path`, holding `content`.
pub fn machine_file(path: &str, content: String) {
    FILES.lock().expect("whole").insert(path.into(), content);
}

/// The simulated machine has a link at `path`, pointing at `to`.
pub fn machine_link(path: &str, to: String) {
    LINKS.lock().expect("whole").insert(path.into(), to);
}

pub(crate) fn link(path: &[u8]) -> Option<String> {
    LINKS.lock().expect("whole").get(path).cloned()
}

/// Whether [`read`] answers for `path`: the two files of the machine's that a simulated machine has.
pub(crate) fn answers(path: &[u8]) -> bool {
    matches!(path, b"/proc/self/status" | b"/proc/locks") || told(path)
}

/// Whether the world said what is at `path`: that goes before any other answer.
pub(crate) fn told(path: &[u8]) -> bool {
    FILES.lock().expect("whole").contains_key(path)
}

/// The content of the file at `path` as `me` reads it, if it is one of those answered here.
pub(crate) fn read(path: &[u8], me: Proc) -> Option<String> {
    match path {
        b"/proc/self/status" => {
            let parent = parents().get(&me).map_or(1, |p| p.0);
            Some(format!("Pid:\t{}\nPPid:\t{parent}\n", me.0))
        }
        b"/proc/locks" => {
            let mut out = String::new();
            for (n, (record, proc, exclusive, (dev, ino))) in state().locks().enumerate() {
                let api = if record { "POSIX" } else { "FLOCK" };
                let kind = if exclusive { "WRITE" } else { "READ " };
                let (major, minor) = (libc::major(dev), libc::minor(dev));
                let _ = writeln!(out, "{}: {api}  ADVISORY  {kind} {} {major:02x}:{minor:02x}:{ino} 0 EOF", n + 1, proc.0);
            }
            Some(out)
        }
        _ => FILES.lock().expect("whole").get(path).cloned(),
    }
}
