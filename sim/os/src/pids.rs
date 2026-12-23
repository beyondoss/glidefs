//! The process table: what simulated code learns of the processes on its machine, from `/proc` and by pidfd. A [`Proc`] is in it once
//! [`exec`] gave it a program; its number is its pid and its machine is `proc / 1000`.
//!
//! A pidfd is a duplicate of the read end of the process's own pipe, which gets a byte when the process ends. So `poll` and epoll are the
//! kernel's, a duplicate or a clone needs no hook, and the pipe's inode says which process a descriptor names: never a later one.
use crate::hooks::unsimulated;
use crate::hooks_fs::{in_memory, of_the_machine};
use crate::paths::{How, seen_or};
use crate::raw::{self, errno_result, set_errno};
use crate::sched::{Ctx, Event, PID_BASE, Proc, Wait, enter, simulated};
use libc::{c_char, c_int, c_long};
use std::ffi::CStr;
use std::sync::{Mutex, MutexGuard};

struct Process {
    proc: Proc,
    cmdline: String,
    comm: String,
    maps: String,
    uid: u32,
    ended: bool,
    /// The pipe's two ends, and the device and inode that name it. The write end closes when the process ends.
    read: c_int,
    write: c_int,
    pipe: (u64, u64),
}

/// Locked only around code that makes no hooked call.
static TABLE: Mutex<Vec<Process>> = Mutex::new(Vec::new());

fn table() -> MutexGuard<'static, Vec<Process>> {
    TABLE.lock().expect("the process table is whole")
}

fn sys(n: i64, a: [i64; 6]) -> i64 {
    // SAFETY: every caller passes its own live buffers, or no pointer.
    unsafe { raw::syscall(n, a) }
}

fn pid_of(proc: Proc) -> u32 {
    PID_BASE as u32 + proc.0
}

fn pipe_of(fd: c_int) -> Option<(u64, u64)> {
    // SAFETY: zero is a valid `stat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let r = sys(libc::SYS_fstat, [i64::from(fd), &raw mut st as i64, 0, 0, 0, 0]);
    (r == 0 && st.st_mode & libc::S_IFMT == libc::S_IFIFO).then_some((st.st_dev, st.st_ino))
}

/// The running process `proc` is the program `argv`, run as `uid`: its machine's `/proc` lists it until it ends, under the pid returned, which is
/// what its `getpid` says. A `Proc` is given one program in a run, so a pid never names a second process.
pub fn exec(proc: Proc, argv: &[impl AsRef<str>], uid: u32) -> u32 {
    enter(|c| {
        assert!(proc != Proc::WORLD && !c.threads_of(proc).is_empty(), "{proc:?} is not a running process");
        let program = argv.first().expect("a program").as_ref();
        let name = program.rsplit('/').next().unwrap_or(program);
        let mut ends = [0 as c_int; 2];
        let made = sys(libc::SYS_pipe2, [ends.as_mut_ptr() as i64, i64::from(libc::O_CLOEXEC | libc::O_NONBLOCK), 0, 0, 0, 0]);
        assert_eq!(made, 0, "a pipe for a process");
        let process = Process {
            proc,
            cmdline: argv.iter().flat_map(|a| [a.as_ref(), "\0"]).collect(),
            // As the kernel keeps it: 15 bytes.
            maps: String::new(),
            comm: name.chars().scan(0, |len, c| {
                *len += c.len_utf8();
                (*len <= 15).then_some(c)
            })
            .collect(),
            uid,
            ended: false,
            read: ends[0],
            write: ends[1],
            pipe: pipe_of(ends[0]).expect("the pipe just made"),
        };
        let mut t = table();
        assert!(t.iter().all(|p| p.proc != proc), "{proc:?} already had a program: a new process is a new Proc");
        t.push(process);
        pid_of(proc)
    })
    .expect("inside a simulation")
}

/// `proc` was killed, or its last thread returned: it leaves `/proc`, and its pidfds become readable.
pub(crate) fn ended(c: &mut Ctx, proc: Proc) {
    {
        let mut t = table();
        let Some(p) = t.iter_mut().find(|p| p.proc == proc && !p.ended) else { return };
        p.ended = true;
        raw::write(p.write, &[1]);
        sys(libc::SYS_close, [i64::from(p.write), 0, 0, 0, 0, 0]);
    }
    c.wake(Wait::Epoll, usize::MAX);
}

// --- /proc ---

pub(crate) fn set_maps(proc: Proc, maps: String) {
    table().iter_mut().find(|p| p.proc == proc).expect("a process with a program").maps = maps;
}

/// The user `proc` runs as, if [`exec`] gave it one.
pub(crate) fn uid_of(proc: Proc) -> Option<u32> {
    table().iter().find(|p| p.proc == proc).map(|p| p.uid)
}

enum Found {
    /// Names, and whether each is a directory; and who owns it.
    Dir(Vec<(String, u8)>, u32),
    File(String),
    /// A file of this many zero bytes, none of them stored.
    Zeros(i64),
    Gone,
}

/// A `stat` file of 52 fields, of which the simulation knows the first four.
fn stat_line(id: u32, comm: &str, state: char) -> String {
    let mut line = format!("{id} ({comm}) {state} 1");
    line.push_str(&" 0".repeat(48));
    line.push('\n');
    line
}

const MEMINFO: &str = "MemTotal:       16777216 kB\nMemFree:        16777216 kB\nMemAvailable:   16777216 kB\n\
                       Buffers:               0 kB\nCached:                0 kB\nSwapTotal:             0 kB\nSwapFree:              0 kB\n";

/// What is at `path` on the machine of the thread that asks; `None` for a path this does not answer.
fn at(c: &Ctx, path: &[u8]) -> Option<Found> {
    let rest = path.strip_prefix(b"/proc")?;
    let node = c.proc().0 / 1000;
    let parts: Vec<&str> = std::str::from_utf8(rest).ok()?.split('/').collect();
    let number = |s: &str| s.bytes().all(|b| b.is_ascii_digit()).then(|| s.parse::<u32>().ok()).flatten();
    let found = match parts.as_slice() {
        [""] => {
            let mut pids: Vec<u32> = table().iter().filter(|p| !p.ended && p.proc.0 / 1000 == node).map(|p| pid_of(p.proc)).collect();
            pids.sort_unstable();
            Found::Dir(pids.iter().map(|p| (p.to_string(), libc::DT_DIR)).collect(), 0)
        }
        ["", "meminfo"] => Found::File(MEMINFO.into()),
        ["", pid, tail @ ..] => {
            let pid = number(pid)?;
            let t = table();
            let Some(p) = t.iter().find(|p| !p.ended && p.proc.0 / 1000 == node && pid_of(p.proc) == pid) else {
                return Some(Found::Gone);
            };
            let threads = c.threads_of(p.proc);
            let thread = |tid: &str| threads.iter().find(|t| number(tid) == Some(t.tid));
            match tail {
                [] => {
                    let files = [("cmdline", libc::DT_REG), ("comm", libc::DT_REG), ("stat", libc::DT_REG), ("task", libc::DT_DIR)];
                    Found::Dir(files.map(|(name, kind)| (name.into(), kind)).into(), p.uid)
                }
                ["cmdline"] => Found::File(p.cmdline.clone()),
                ["comm"] => Found::File(format!("{}\n", p.comm)),
                ["maps"] => Found::File(p.maps.clone()),
                // One `u64` a page of the address space: none is present, so none is private.
                ["pagemap"] => Found::Zeros(1 << 39),
                ["stat"] => threads.first().map_or(Found::Gone, |t| Found::File(stat_line(pid, &p.comm, t.state))),
                ["task"] => Found::Dir(threads.iter().map(|t| (t.tid.to_string(), libc::DT_DIR)).collect(), p.uid),
                ["task", tid] if thread(tid).is_some() => Found::Dir(vec![("stat".into(), libc::DT_REG)], p.uid),
                ["task", tid, "stat"] => thread(tid).map_or(Found::Gone, |t| Found::File(stat_line(t.tid, &t.name, t.state))),
                _ => Found::Gone,
            }
        }
        _ => return None,
    };
    Some(found)
}

/// `open` of one of these files, `None` for any other path.
///
/// # Safety
/// `path` is a C string.
pub(crate) unsafe fn open(path: *const c_char, flags: c_int) -> Option<c_int> {
    // SAFETY: the caller's.
    let path = unsafe { CStr::from_ptr(path) }.to_bytes();
    let r = enter(|c| {
        at(c, path)?;
        c.preempt(Event::Open, flags as u64);
        Some(match at(c, path)? {
            Found::File(said) => in_memory(&said),
            Found::Zeros(len) => {
                let fd = in_memory("");
                sys(libc::SYS_ftruncate, [fd, len, 0, 0, 0, 0]);
                fd
            }
            Found::Gone => i64::from(-libc::ENOENT),
            Found::Dir(..) => unsimulated(format_args!("an open of a directory of /proc")),
        })
    })
    .flatten()?;
    Some(errno_result(r) as c_int)
}

/// The path `stat` is to ask the kernel about in place of `path`: a real directory or file of the same kind for what [`at`] has, `path` itself
/// if it is not the machine's, and `None` if a simulated machine does not have it. With it, who owns a directory of `/proc`.
///
/// # Safety
/// `path` is null or a C string.
pub(crate) unsafe fn seen_as(path: *const c_char) -> Option<(*const c_char, Option<u32>)> {
    if path.is_null() {
        return Some((path, None));
    }
    // SAFETY: the caller's.
    let bytes = unsafe { CStr::from_ptr(path) }.to_bytes();
    match enter(|c| at(c, bytes)).flatten() {
        Some(Found::Dir(_, uid)) => Some((c"/".as_ptr(), Some(uid))),
        Some(Found::File(_) | Found::Zeros(_)) => Some((c"/proc/version".as_ptr(), None)),
        Some(Found::Gone) => None,
        // SAFETY: the caller's.
        None => (!unsafe { of_the_machine(path) }).then_some((path, None)),
    }
}

/// An open directory of `/proc`: the stream is a real one (of `/`, so that `dirfd` and `closedir` work), read from here.
struct Listing {
    left: std::vec::IntoIter<(String, u8)>,
    entry: libc::dirent64,
}

/// By stream. Locked only around code that makes no hooked call. Boxed, so an entry handed out stays where it is.
#[allow(clippy::vec_box)]
static STREAMS: Mutex<Vec<(usize, Box<Listing>)>> = Mutex::new(Vec::new());

fn streams() -> MutexGuard<'static, Vec<(usize, Box<Listing>)>> {
    STREAMS.lock().expect("the streams are whole")
}

#[unsafe(no_mangle)]
unsafe extern "C" fn opendir(path: *const c_char) -> *mut libc::DIR {
    type Opendir = unsafe extern "C" fn(*const c_char) -> *mut libc::DIR;
    static REAL: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    let real = *REAL.get_or_init(|| crate::hooks::next(c"opendir") as usize);
    // SAFETY: libc exports the name with this signature.
    let real = unsafe { std::mem::transmute::<usize, Opendir>(real) };
    let seen = seen_or!(libc::AT_FDCWD, path, How::read(true), std::ptr::null_mut());
    let path = seen.ptr();
    // SAFETY: the caller's C string, as libc's contract.
    let bytes = unsafe { CStr::from_ptr(path) }.to_bytes();
    let found = enter(|c| {
        at(c, bytes)?;
        c.preempt(Event::Open, 0);
        at(c, bytes)
    })
    .flatten();
    match found {
        Some(Found::Dir(entries, _)) => {
            // SAFETY: a C string.
            let dir = unsafe { real(c"/".as_ptr()) };
            assert!(!dir.is_null(), "the root directory opens");
            // SAFETY: zero is a valid `dirent64`.
            let entry = unsafe { std::mem::zeroed() };
            streams().push((dir as usize, Box::new(Listing { left: entries.into_iter(), entry })));
            dir
        }
        Some(Found::File(_) | Found::Zeros(_)) => {
            set_errno(libc::ENOTDIR);
            std::ptr::null_mut()
        }
        // SAFETY: the caller's C string.
        None if !unsafe { of_the_machine(path) } => unsafe { real(path) },
        Some(Found::Gone) | None => {
            set_errno(libc::ENOENT);
            std::ptr::null_mut()
        }
    }
}

/// `readdir` of a stream [`opendir`] filled; `None` for any other.
///
/// Only a simulated thread has such a stream, and only one of them runs at a time: the lock is never contended. A thread outside must not take
/// it: waiting for it would set `errno`, which `readdir`'s caller reads.
pub(crate) fn next_entry(dir: *mut libc::DIR) -> Option<*mut libc::dirent64> {
    if !simulated() {
        return None;
    }
    let mut streams = streams();
    let (_, listing) = streams.iter_mut().find(|(d, _)| *d == dir as usize)?;
    let Some((name, kind)) = listing.left.next() else { return Some(std::ptr::null_mut()) };
    let entry = &mut listing.entry;
    (entry.d_ino, entry.d_type) = (1, kind);
    entry.d_name.fill(0);
    for (to, from) in entry.d_name.iter_mut().zip(name.bytes()) {
        *to = from as c_char;
    }
    Some(std::ptr::from_mut(entry))
}

pub(crate) fn closed(dir: *mut libc::DIR) {
    if !simulated() {
        return;
    }
    streams().retain(|(d, _)| *d != dir as usize);
}

// --- pidfds ---

/// The process `fd` is a pidfd of, and whether it has ended.
fn named_by(fd: c_int) -> Option<(Proc, bool)> {
    let pipe = pipe_of(fd)?;
    table().iter().find(|p| p.pipe == pipe).map(|p| (p.proc, p.ended))
}

/// `pidfd_open` and `pidfd_send_signal`, which have no libc function; `None` for any other call.
pub(crate) fn by_number(n: c_long, a: [c_long; 4]) -> Option<c_long> {
    if !simulated() {
        return None;
    }
    match n {
        libc::SYS_pidfd_open => {
            let [pid, flags, ..] = a;
            if flags != 0 {
                unsimulated(format_args!("pidfd_open with flags"));
            }
            let r = enter(|c| {
                c.preempt(Event::Process, pid as u64);
                let node = c.proc().0 / 1000;
                let read = table().iter().find(|p| !p.ended && p.proc.0 / 1000 == node && c_long::from(pid_of(p.proc)) == pid).map(|p| p.read);
                read.map_or(i64::from(-libc::ESRCH), |fd| sys(libc::SYS_fcntl, [i64::from(fd), i64::from(libc::F_DUPFD_CLOEXEC), 0, 0, 0, 0]))
            });
            Some(errno_result(r.expect("simulated")))
        }
        libc::SYS_pidfd_send_signal => {
            let [fd, signal, info, flags] = a;
            if signal != c_long::from(libc::SIGKILL) || info != 0 || flags != 0 {
                unsimulated(format_args!("pidfd_send_signal of anything but a plain SIGKILL"));
            }
            let target = enter(|c| {
                c.preempt(Event::Process, fd as u64);
                named_by(fd as c_int)
            })
            .expect("simulated");
            Some(errno_result(match target {
                None => i64::from(-libc::EBADF),
                Some((_, true)) => i64::from(-libc::ESRCH),
                Some((proc, false)) => {
                    crate::kill(proc);
                    0
                }
            }))
        }
        _ => None,
    }
}

/// To ask whether a process has ended (one pidfd, no wait), or for what is ready now. Any other `poll` would be a wait the scheduler cannot see.
#[unsafe(no_mangle)]
unsafe extern "C" fn poll(fds: *mut libc::pollfd, n: libc::nfds_t, timeout: c_int) -> c_int {
    if simulated() {
        // SAFETY: the caller's array of `n` entries, as libc's contract.
        let asked = (n == 1 && timeout == 0).then(|| unsafe { (*fds).fd });
        let pidfd = asked.and_then(|fd| enter(|c| {
            c.preempt(Event::Process, fd as u64);
            named_by(fd)
        }))
        .flatten();
        // A spawned program's pipes, all written and closed before its spawn returned, are ready however long the caller would wait.
        if pidfd.is_none() {
            let ready = sys(libc::SYS_poll, [fds as i64, n as i64, 0, 0, 0, 0]);
            if ready <= 0 {
                unsimulated(format_args!("poll"));
            }
            return errno_result(ready) as c_int;
        }
    }
    errno_result(sys(libc::SYS_poll, [fds as i64, n as i64, i64::from(timeout), 0, 0, 0])) as c_int
}

pub(crate) fn assert_linked() {
    assert_eq!(poll as *const () as usize, libc::poll as *const () as usize, "poll still reaches libc");
    assert_eq!(opendir as *const () as usize, libc::opendir as *const () as usize, "opendir still reaches libc");
}
