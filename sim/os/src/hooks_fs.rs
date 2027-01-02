//! libc's file calls: each is passed to the kernel and, on a mounted [`Disk`](crate::Disk), recorded.
//!
//! A change and a sync are preemption points before they take effect, so a kill can land between any two. A call here returns the kernel's answer
//! (negative errno included), or `None` when no disk is concerned and the caller makes the call itself. A call on a tracked file that is not modelled
//! aborts by name.
//!
//! These are the file symbols the binary imports (`nm -D`). `rustix` is built with `use-libc` so that `tempfile`'s renames and `fs4`'s locks are
//! among them and not raw syscalls.
#![allow(clippy::missing_safety_doc)]
use crate::disk::{At, Change, DirChange, Numbered, state};
use crate::hooks_net;
use crate::paths::{self, How, seen_or};
use crate::pids;
use crate::raw::{self, errno_result, set_errno};
use crate::sched::{Proc, Ctx, Event, Wait, door, enter, simulated};
use libc::{c_char, c_int, c_uint, c_void, iovec, mode_t, off_t, size_t, ssize_t};
use std::ffi::{CStr, CString, OsStr};
use std::os::unix::ffi::OsStrExt;
use std::sync::Mutex;

fn sys(n: i64, a: [i64; 6]) -> i64 {
    // SAFETY: every caller passes on the arguments of the libc call it stands for, or its own live buffers.
    unsafe { raw::syscall(n, a) }
}

fn refuse(what: &str) -> ! {
    raw::complain(&format!("simos: {what} on a file of a simulated disk is not modelled\n"));
    std::process::abort()
}

pub(crate) fn real_stat(dirfd: c_int, path: &CStr, flags: c_int) -> Option<libc::stat> {
    // SAFETY: zero is a valid `stat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let r = sys(libc::SYS_newfstatat, [i64::from(dirfd), path.as_ptr() as i64, &raw mut st as i64, i64::from(flags), 0, 0]);
    (r == 0).then_some(st)
}

fn real_fstat(fd: c_int) -> libc::stat {
    real_stat(fd, c"", libc::AT_EMPTY_PATH).expect("an open file has a status")
}

fn lseek(fd: c_int, off: u64, whence: c_int) -> i64 {
    sys(libc::SYS_lseek, [i64::from(fd), off as i64, i64::from(whence), 0, 0, 0])
}

fn status_flags(fd: c_int) -> c_int {
    sys(libc::SYS_fcntl, [i64::from(fd), i64::from(libc::F_GETFL), 0, 0, 0, 0]) as c_int
}

/// The last component of a path and the directory of a disk that holds it, if one does.
pub(crate) fn parent<'a>(dirfd: c_int, path: &'a CStr) -> Option<(At, &'a OsStr)> {
    let mut bytes = path.to_bytes();
    while let [rest @ .., b'/'] = bytes {
        bytes = rest;
    }
    let cut = bytes.iter().rposition(|b| *b == b'/').map_or(0, |i| i + 1);
    let (dir, name) = bytes.split_at(cut);
    if matches!(name, b"" | b"." | b"..") || state().dirs.len() == 0 {
        return None;
    }
    let dir = CString::new(if dir.is_empty() { b".".as_slice() } else { dir }).expect("a path holds no nul");
    let st = real_stat(dirfd, &dir, 0)?;
    let at = state().dirs.get((st.st_dev, st.st_ino))?;
    Some((at, OsStr::from_bytes(name)))
}

/// The tracked file or directory behind `fd`.
fn tracked(fd: c_int) -> Option<At> {
    state().fds.get(&fd).map(|o| o.at)
}

/// Run `f` if this thread is simulated and `fd` is on a disk.
fn on_fd(fd: c_int, f: impl FnOnce(&mut Ctx, At) -> i64) -> Option<i64> {
    enter(|c| Some(f(c, tracked(fd)?))).flatten()
}

/// A call on a file of no simulated disk: the kernel's own file system answers it, and it takes time as any other, in which others run.
fn elsewhere(event: Event, detail: i64) {
    enter(|c| c.preempt(event, detail as u64));
}

/// A descriptor that reads `said`, or the kernel's error.
pub(crate) fn in_memory(said: &[u8]) -> i64 {
    let fd = sys(libc::SYS_memfd_create, [c"proc".as_ptr() as i64, i64::from(libc::MFD_CLOEXEC), 0, 0, 0, 0]);
    if fd >= 0 {
        let wrote = sys(libc::SYS_pwrite64, [fd, said.as_ptr() as i64, said.len() as i64, 0, 0, 0]);
        assert_eq!(wrote, said.len() as i64, "memory takes a few lines");
    }
    fd
}

const FS_IOC_GETVERSION: libc::c_ulong = 0x8008_7601;

// --- the machine's own files ---

const URANDOM: &CStr = c"/dev/urandom";

/// Whether `path` is under `/proc`, `/sys` or `/dev`.
pub(crate) fn machines(path: &[u8]) -> bool {
    let under = |root: &[u8]| path.strip_prefix(root).is_some_and(|rest| matches!(rest.first(), None | Some(b'/')));
    [b"/proc".as_slice(), b"/sys", b"/dev"].iter().any(|root| under(root))
}

/// Whether this is the code under simulation asking about `/proc`, `/sys` or a device. What they hold is the machine's: its load, its memory, its
/// locks, its drivers, its randomness. A simulated machine has none of them, so they are not there. `/dev/zero` and `/dev/null` are the same
/// everywhere, `/dev/urandom` holds the seed's bytes, and `/proc/self/fd/<n>` is the process's own descriptor.
///
/// # Safety
/// `path` is a C string.
pub(crate) unsafe fn of_the_machine(path: *const c_char) -> bool {
    // SAFETY: the caller's.
    let path = unsafe { CStr::from_ptr(path) }.to_bytes();
    simulated() && !matches!(path, b"/dev/zero" | b"/dev/null") && machines(path) && paths::self_fd(path).is_none()
}

// --- where a thread is ---

/// The run's directory is `.`, and that is all a simulated thread learns of it: its real path holds the runner's number. A program that makes a
/// path absolute (`tempfile` does) gets one that is still relative to the directory. A node with a root works in `/`.
#[unsafe(no_mangle)]
unsafe extern "C" fn getcwd(buf: *mut c_char, len: size_t) -> *mut c_char {
    if simulated() {
        if buf.is_null() || len < 2 {
            refuse_call("getcwd into no room for `.`");
        }
        let cwd = if paths::rooted() { c"/" } else { c"." };
        // SAFETY: the caller's buffer of `len` bytes, at least 2.
        unsafe { std::ptr::copy_nonoverlapping(cwd.as_ptr(), buf, 2) };
        return buf;
    }
    if sys(libc::SYS_getcwd, [buf as i64, len as i64, 0, 0, 0, 0]) >= 0 && !buf.is_null() {
        return buf;
    }
    static REAL: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    let real = *REAL.get_or_init(|| next(c"getcwd") as usize);
    // SAFETY: libc's function of this name, with the caller's arguments.
    unsafe { std::mem::transmute::<usize, unsafe extern "C" fn(*mut c_char, size_t) -> *mut c_char>(real)(buf, len) }
}

fn refuse_call(what: &str) -> ! {
    raw::complain(&format!("simos: a simulated thread made {what}, which is not simulated\n"));
    std::process::abort()
}

/// libc's function `$name`, unless the path is the machine's.
macro_rules! not_there {
    ($(fn $name:ident($path:ident $(, $arg:ident: $ty:ty)*) -> $ret:ty;)*) => {
        $(
            #[unsafe(no_mangle)]
            unsafe extern "C" fn $name($path: *const c_char $(, $arg: $ty)*) -> $ret {
                type Real = unsafe extern "C" fn(*const c_char $(, $ty)*) -> $ret;
                let seen = seen_or!(libc::AT_FDCWD, $path, How::read(true), std::ptr::null_mut());
                let $path = seen.ptr();
                // SAFETY: the caller's C string, as libc's contract.
                if unsafe { of_the_machine($path) } {
                    set_errno(libc::ENOENT);
                    return std::ptr::null_mut();
                }
                static REAL: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
                let real = *REAL.get_or_init(|| next(&CString::new(stringify!($name)).expect("a name")) as usize);
                // SAFETY: libc's function of this name, with the caller's arguments.
                unsafe { std::mem::transmute::<usize, Real>(real)($path $(, $arg)*) }
            }
        )*
    };
}

not_there! {
    fn fopen(path, mode: *const c_char) -> *mut libc::FILE;
    fn fopen64(path, mode: *const c_char) -> *mut libc::FILE;
}

// --- what a file says of itself ---
//
// A file's times are the machine's clock and its inode number the machine's counter. A simulated thread reads the run's first moment for every
// time, and numbers inodes in the order it first sees them, so that two names of one file still agree.

/// The real inode numbers seen, what each is called, and the last number given. Never locked across a hooked call.
static INODES: std::sync::Mutex<(Numbered<u64>, u64)> = std::sync::Mutex::new((Numbered::new(), FIRST_INODE));

/// More files than a run sees. A filesystem that hands a freed number out again (ext4; tmpfs does not) holds fewer entries than one that does not,
/// so the table takes its room at once and never grows.
const ROOM: usize = 1 << 16;

/// Each filesystem counts its own, and two of them meet at a number only by the machine's chance: the pair is the file.
/// Above the inodes a filesystem keeps for itself, which a program may refuse.
const FIRST_INODE: u64 = 1000;

fn number(dev: u64, ino: u64) -> u64 {
    let mut seen = INODES.lock().expect("no panic");
    let known = seen.0.get((dev, ino));
    known.unwrap_or_else(|| name_file(&mut seen, (dev, ino)))
}

fn name_file(seen: &mut (Numbered<u64>, u64), file: (u64, u64)) -> u64 {
    seen.0.reserve(ROOM);
    seen.1 += 1;
    seen.0.insert(file, seen.1);
    seen.1
}

/// A file the run just made is a new file, whatever number the filesystem gave it: a deleted one may have had it.
pub(crate) fn made(dirfd: c_int, path: &CStr, flags: c_int) {
    if let Some(st) = real_stat(dirfd, path, flags) {
        name_file(&mut INODES.lock().expect("no panic"), (st.st_dev, st.st_ino));
    }
}

/// 2026-01-01, when every run begins.
const FILE_TIME: i64 = 1_767_225_600;

fn stat_into(dirfd: c_int, path: *const c_char, out: *mut libc::stat, flags: c_int) -> c_int {
    let seen = seen_or!(dirfd, path, How::read(flags & libc::AT_SYMLINK_NOFOLLOW == 0), -1);
    // SAFETY: the caller's C string, as libc's contract.
    let Some((path, owner)) = (unsafe { pids::seen_as(seen.ptr()) }) else {
        set_errno(libc::ENOENT);
        return -1;
    };
    let r = sys(libc::SYS_newfstatat, [i64::from(dirfd), path as i64, out as i64, i64::from(flags), 0, 0]);
    if r == 0 {
        enter(|_| {
            // SAFETY: filled by the successful call.
            let st = unsafe { &mut *out };
            st.st_ino = number(st.st_dev, st.st_ino);
            st.st_uid = owner.unwrap_or(st.st_uid);
            (st.st_atime, st.st_mtime, st.st_ctime) = (FILE_TIME, FILE_TIME, FILE_TIME);
            (st.st_atime_nsec, st.st_mtime_nsec, st.st_ctime_nsec) = (0, 0, 0);
        });
    }
    door(|say| {
        // SAFETY: the caller's C string, and a struct the successful call filled.
        let (path, st) = unsafe { ((!path.is_null()).then(|| CStr::from_ptr(path)), (r == 0).then(|| &*out)) };
        say(format_args!("stat {dirfd} {path:?} = {r} {:?}", st.map(|s| (s.st_ino, s.st_mode, s.st_nlink, s.st_size, s.st_blocks, s.st_blksize))));
    });
    errno_result(r) as c_int
}

/// `stat` and `stat64` are one struct on x86_64.
macro_rules! stats {
    ($($name:ident($($arg:ident: $ty:ty),*) = ($dirfd:expr, $path:expr, $out:ident, $flags:expr);)*) => {
        $(
            #[unsafe(no_mangle)]
            unsafe extern "C" fn $name($($arg: $ty),*) -> c_int {
                stat_into($dirfd, $path, $out, $flags)
            }
        )*
    };
}

stats! {
    stat(path: *const c_char, out: *mut libc::stat) = (libc::AT_FDCWD, path, out, 0);
    stat64(path: *const c_char, out: *mut libc::stat) = (libc::AT_FDCWD, path, out, 0);
    lstat(path: *const c_char, out: *mut libc::stat) = (libc::AT_FDCWD, path, out, libc::AT_SYMLINK_NOFOLLOW);
    lstat64(path: *const c_char, out: *mut libc::stat) = (libc::AT_FDCWD, path, out, libc::AT_SYMLINK_NOFOLLOW);
    fstatat(fd: c_int, path: *const c_char, out: *mut libc::stat, flags: c_int) = (fd, path, out, flags);
    fstat(fd: c_int, out: *mut libc::stat) = (fd, c"".as_ptr(), out, libc::AT_EMPTY_PATH);
    fstat64(fd: c_int, out: *mut libc::stat) = (fd, c"".as_ptr(), out, libc::AT_EMPTY_PATH);
    fstatat64(fd: c_int, path: *const c_char, out: *mut libc::stat, flags: c_int) = (fd, path, out, flags);
}

#[unsafe(no_mangle)]
unsafe extern "C" fn statx(dirfd: c_int, path: *const c_char, flags: c_int, mask: c_uint, out: *mut libc::statx) -> c_int {
    let seen = seen_or!(dirfd, path, How::read(flags & libc::AT_SYMLINK_NOFOLLOW == 0), -1);
    // SAFETY: the caller's C string, or null as `std` probes for the call.
    let Some((path, owner)) = (unsafe { pids::seen_as(seen.ptr()) }) else {
        set_errno(libc::ENOENT);
        return -1;
    };
    let r = sys(libc::SYS_statx, [i64::from(dirfd), path as i64, i64::from(flags), i64::from(mask), out as i64, 0]);
    if r == 0 {
        enter(|_| {
            // SAFETY: filled by the successful call.
            let st = unsafe { &mut *out };
            st.stx_ino = number(libc::makedev(st.stx_dev_major, st.stx_dev_minor), st.stx_ino);
            st.stx_uid = owner.unwrap_or(st.stx_uid);
            for t in [&mut st.stx_atime, &mut st.stx_btime, &mut st.stx_ctime, &mut st.stx_mtime] {
                (t.tv_sec, t.tv_nsec) = (FILE_TIME, 0);
            }
        });
    }
    door(|say| {
        // SAFETY: the caller's C string, and a struct the successful call filled.
        let (path, st) = unsafe { ((!path.is_null()).then(|| CStr::from_ptr(path)), (r == 0).then(|| &*out)) };
        say(format_args!("statx {dirfd} {path:?} = {r} {:?}", st.map(|s| (s.stx_ino, s.stx_mode, s.stx_nlink, s.stx_size, s.stx_blocks, s.stx_blksize))));
    });
    errno_result(r) as c_int
}

/// A directory entry carries its inode number too.
macro_rules! entries {
    ($($name:ident)*) => {
        $(
            #[unsafe(no_mangle)]
            unsafe extern "C" fn $name(dir: *mut libc::DIR) -> *mut libc::dirent64 {
                type Real = unsafe extern "C" fn(*mut libc::DIR) -> *mut libc::dirent64;
                if let Some(entry) = pids::next_entry(dir) {
                    return entry;
                }
                static REAL: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
                let real = *REAL.get_or_init(|| next(&CString::new(stringify!($name)).expect("a name")) as usize);
                // SAFETY: libc's function of this name, with the caller's stream; `dirent` and `dirent64` are one struct on x86_64.
                let entry = unsafe { std::mem::transmute::<usize, Real>(real)(dir) };
                if !entry.is_null() {
                    // SAFETY: the stream's own buffer, ours until the next call on it.
                    enter(|_| unsafe { (*entry).d_ino = number(real_fstat(libc::dirfd(dir)).st_dev, (*entry).d_ino) });
                    // SAFETY: as above; `d_name` is a C string.
                    door(|say| unsafe { say(format_args!("readdir {:?} {}", CStr::from_ptr((&raw const (*entry).d_name).cast()), (*entry).d_ino)) });
                }
                entry
            }
        )*
    };
}

entries!(readdir readdir64);

/// Power losses per machine.
static BOOTS: std::sync::Mutex<std::collections::BTreeMap<u32, u32>> = std::sync::Mutex::new(std::collections::BTreeMap::new());

pub(crate) fn reboot(node: u32) {
    *BOOTS.lock().expect("no thread dies holding the boot counts").entry(node).or_default() += 1;
}

/// The kernel's boot id is the machine's, not this host's: it survives a killed process and changes with a power loss.
fn boot_id(node: u32) -> i64 {
    let boots = BOOTS.lock().expect("no thread dies holding the boot counts").get(&node).copied().unwrap_or(0);
    let id = format!("{node:08}-0000-0000-0000-{boots:012}\n");
    let fd = sys(libc::SYS_memfd_create, [c"boot_id".as_ptr() as i64, 0, 0, 0, 0, 0]);
    let n = sys(libc::SYS_pwrite64, [fd, id.as_ptr() as i64, id.len() as i64, 0, 0, 0]);
    assert!(fd >= 0 && n == id.len() as i64, "a memfd holds the boot id");
    fd
}

fn open_at(dirfd: c_int, path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    let exclusive = flags & (libc::O_CREAT | libc::O_EXCL) == libc::O_CREAT | libc::O_EXCL;
    let seen = seen_or!(dirfd, path, How::read(flags & libc::O_NOFOLLOW == 0 && !exclusive), -1);
    let path = seen.ptr();
    // SAFETY: the caller's C string, as libc's contract.
    if !crate::proc::told(unsafe { CStr::from_ptr(path) }.to_bytes())
        // SAFETY: the caller's C string, as libc's contract.
        && let Some(fd) = unsafe { pids::open(path, flags) }
    {
        return fd;
    }
    // SAFETY: the caller's C string, as libc's contract.
    if unsafe { of_the_machine(path) && !crate::proc::answers(CStr::from_ptr(path).to_bytes()) && ![c"/proc/sys/kernel/random/boot_id", URANDOM].contains(&CStr::from_ptr(path)) } {
        set_errno(libc::ENOENT);
        return -1;
    }
    let open = || sys(libc::SYS_openat, [i64::from(dirfd), path as i64, i64::from(flags), i64::from(mode), 0, 0]);
    // SAFETY: the caller's C string, as libc's contract.
    let name = unsafe { CStr::from_ptr(path) };
    let r = enter(|c| {
        if name == c"/proc/sys/kernel/random/boot_id" {
            return boot_id(c.proc().0 / 1000);
        }
        if name == URANDOM {
            // As many as one open is read for; a reader of more meets the end of the file.
            let mut bytes = [0; 4096];
            c.fill(&mut bytes);
            return in_memory(&bytes);
        }
        if let Some(said) = crate::proc::read(name.to_bytes(), c.proc()) {
            c.preempt(Event::Open, flags as u64);
            return in_memory(said.as_bytes());
        }
        if flags & (libc::O_CREAT | libc::O_TRUNC) != 0 || parent(dirfd, name).is_none() {
            c.preempt(Event::Open, flags as u64);
        }
        // An `O_TMPFILE` file has no name to survive with, and naming it later is refused: nothing to record.
        let entry = parent(dirfd, name).filter(|_| flags & libc::O_TMPFILE != libc::O_TMPFILE);
        if entry.is_some() && flags & libc::O_DSYNC != 0 {
            refuse("open with O_SYNC or O_DSYNC");
        }
        let tmpfile = flags & libc::O_TMPFILE == libc::O_TMPFILE;
        let creates = tmpfile || flags & libc::O_CREAT != 0 && real_stat(dirfd, name, 0).is_none();
        let fd = open();
        if fd >= 0 && creates {
            made(fd as c_int, c"", libc::AT_EMPTY_PATH);
        }
        if fd < 0 || state().dirs.len() == 0 {
            return fd;
        }
        let st = real_fstat(fd as c_int);
        let mut s = state();
        s.fds.remove(&(fd as c_int));
        if st.st_mode & libc::S_IFMT == libc::S_IFDIR {
            if let Some(at) = s.dirs.get((st.st_dev, st.st_ino)) {
                s.open(fd as c_int, at);
            }
        } else if let Some((dir, name)) = entry {
            let at = match s.lookup(dir, name) {
                Some(at) => {
                    if flags & libc::O_TRUNC != 0 {
                        s.file_change(at, Change::Resize(0));
                    }
                    at
                }
                None => {
                    let node = s.new_file(dir.disk);
                    s.dir_change(dir.disk, DirChange::Set { dir: dir.node, name: name.to_owned(), node });
                    At { disk: dir.disk, node }
                }
            };
            s.open(fd as c_int, at);
        } else if let Some((of, b"")) = paths::self_fd(name.to_bytes())
            && s.fds.contains_key(&of)
        {
            refuse("a reopen through /proc/self/fd");
        }
        fd
    });
    let r = r.unwrap_or_else(open);
    if r >= 0 {
        enter(|c| opened().insert(r as c_int, c.proc()));
    }
    door(|say| say(format_args!("open {name:?} {flags:#o} = {r}")));
    errno_result(r) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn open(path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    open_at(libc::AT_FDCWD, path, flags, mode)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn open64(path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    open_at(libc::AT_FDCWD, path, flags, mode)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn openat(dirfd: c_int, path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    open_at(dirfd, path, flags, mode)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn openat64(dirfd: c_int, path: *const c_char, flags: c_int, mode: mode_t) -> c_int {
    open_at(dirfd, path, flags, mode)
}

// --- descriptors ---

/// libc's own function, for the two calls that are not one syscall.
fn next(name: &CStr) -> *mut c_void {
    // SAFETY: a C string.
    let p = unsafe { libc::dlsym(libc::RTLD_NEXT, name.as_ptr()) };
    assert!(!p.is_null(), "libc has no {name:?}");
    p
}

/// The descriptors each process opened by name, and their copies. Only the baton's holder looks.
static OPENED: std::sync::Mutex<std::collections::BTreeMap<c_int, Proc>> = std::sync::Mutex::new(std::collections::BTreeMap::new());

fn opened() -> std::sync::MutexGuard<'static, std::collections::BTreeMap<c_int, Proc>> {
    OPENED.lock().expect("the open files are whole")
}

fn forget(fd: c_int) {
    hooks_net::close(fd);
    crate::hooks_timer::close(fd);
    enter(|c| {
        opened().remove(&fd);
        state().close(fd, c.proc())
    });
}

/// `proc` died: the kernel closes its files, and their `flock`s go with them.
pub(crate) fn release(proc: Proc) {
    crate::hooks_timer::release(proc);
    enter(|_| {
        opened().retain(|&fd, owner| {
            if *owner != proc {
                return true;
            }
            state().close(fd, proc);
            // Unlocked first: a mapping of the file would keep the lock past the close.
            sys(libc::SYS_flock, [i64::from(fd), i64::from(libc::LOCK_UN), 0, 0, 0, 0]);
            sys(libc::SYS_close, [i64::from(fd), 0, 0, 0, 0, 0]);
            false
        });
        // Its memory is not unmapped, for its stopped threads are in it: only what the mappings held goes.
        mapped().retain(|m| {
            if m.proc == proc {
                sys(libc::SYS_flock, [m.open, i64::from(libc::LOCK_UN), 0, 0, 0, 0]);
                sys(libc::SYS_close, [m.open, 0, 0, 0, 0, 0]);
            }
            m.proc != proc
        });
    });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn close(fd: c_int) -> c_int {
    forget(fd);
    errno_result(sys(libc::SYS_close, [i64::from(fd), 0, 0, 0, 0, 0])) as c_int
}

/// glibc closes a directory stream's descriptor without calling `close`.
#[unsafe(no_mangle)]
unsafe extern "C" fn closedir(dir: *mut libc::DIR) -> c_int {
    type Closedir = unsafe extern "C" fn(*mut libc::DIR) -> c_int;
    static REAL: std::sync::OnceLock<Closedir> = std::sync::OnceLock::new();
    let real = REAL.get_or_init(|| {
        // SAFETY: libc exports the name with this signature.
        unsafe { std::mem::transmute::<*mut c_void, Closedir>(next(c"closedir")) }
    });
    // SAFETY: the caller's stream, as libc's contract.
    unsafe {
        forget(libc::dirfd(dir));
        pids::closed(dir);
        real(dir)
    }
}

/// Nor does `fclose`, of a stream `fdopen` made of a descriptor opened here (RocksDB reads its files and writes its log so). Unseen, the number
/// stayed this process's, and its death closed whatever another had been given under it since: tokio's waker, which then failed with `EBADF`.
#[unsafe(no_mangle)]
unsafe extern "C" fn fclose(stream: *mut libc::FILE) -> c_int {
    type Fclose = unsafe extern "C" fn(*mut libc::FILE) -> c_int;
    static REAL: std::sync::OnceLock<Fclose> = std::sync::OnceLock::new();
    let real = REAL.get_or_init(|| {
        // SAFETY: libc exports the name with this signature.
        unsafe { std::mem::transmute::<*mut c_void, Fclose>(next(c"fclose")) }
    });
    // SAFETY: the caller's stream, as libc's contract.
    unsafe {
        forget(libc::fileno(stream));
        real(stream)
    }
}

fn duplicated(old: c_int, new: i64) -> i64 {
    if new >= 0 && !hooks_net::duplicate(old, new as c_int) {
        enter(|c| {
            opened().insert(new as c_int, c.proc());
            state().duplicate(old, new as c_int, c.proc())
        });
    }
    new
}

#[unsafe(no_mangle)]
unsafe extern "C" fn dup(fd: c_int) -> c_int {
    errno_result(duplicated(fd, sys(libc::SYS_dup, [i64::from(fd), 0, 0, 0, 0, 0]))) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn dup2(old: c_int, new: c_int) -> c_int {
    let r = sys(libc::SYS_dup2, [i64::from(old), i64::from(new), 0, 0, 0, 0]);
    errno_result(if old == new { r } else { duplicated(old, r) }) as c_int
}

/// `fcntl(2)`'s record lock of a whole file, which RocksDB takes.
fn record_lock(c: &mut Ctx, at: At, fd: c_int, lock: &libc::flock) -> i64 {
    if (i32::from(lock.l_whence), lock.l_start, lock.l_len) != (libc::SEEK_SET, 0, 0) {
        refuse("an fcntl lock of part of a file");
    }
    c.preempt(Event::Lock, lock.l_type as u64);
    let exclusive = match i32::from(lock.l_type) {
        libc::F_RDLCK => Some(false),
        libc::F_WRLCK => Some(true),
        _ => None,
    };
    let st = real_fstat(fd);
    let file = (st.st_dev, number(st.st_dev, st.st_ino));
    if state().record_lock(at, file, exclusive, c.proc()) { 0 } else { i64::from(-libc::EAGAIN) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fcntl(fd: c_int, cmd: c_int, arg: i64) -> c_int {
    let locks = [libc::F_SETLKW, libc::F_GETLK, libc::F_OFD_SETLK, libc::F_OFD_SETLKW, libc::F_OFD_GETLK];
    if locks.contains(&cmd) && enter(|_| tracked(fd)).flatten().is_some() {
        refuse("this fcntl lock");
    }
    if cmd == libc::F_SETLK
        // SAFETY: `F_SETLK`'s argument is the caller's live `flock`.
        && let Some(r) = on_fd(fd, |c, at| record_lock(c, at, fd, unsafe { &*(arg as *const libc::flock) }))
    {
        return errno_result(r) as c_int;
    }
    let mut r = sys(libc::SYS_fcntl, [i64::from(fd), i64::from(cmd), arg, 0, 0, 0]);
    if matches!(cmd, libc::F_DUPFD | libc::F_DUPFD_CLOEXEC) {
        r = duplicated(fd, r);
    }
    errno_result(r) as c_int
}

/// A blocking lock of a file of no disk, as of a shared directory: the kernel keeps it, but a wait in the kernel would keep the holder from
/// ever running to release it. `None` for a lock that does not wait.
fn waiting_flock(c: &mut Ctx, fd: c_int, op: c_int) -> Option<i64> {
    if !matches!(op, libc::LOCK_SH | libc::LOCK_EX) {
        return None;
    }
    loop {
        let r = sys(libc::SYS_flock, [i64::from(fd), i64::from(op | libc::LOCK_NB), 0, 0, 0, 0]);
        if r != i64::from(-libc::EWOULDBLOCK) {
            return Some(r);
        }
        let again = c.now() + 1_000_000;
        c.block(Wait::Sleep, Some(again));
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn flock(fd: c_int, op: c_int) -> c_int {
    let r = enter(|c| {
        if tracked(fd).is_none() {
            return waiting_flock(c, fd, op);
        }
        c.preempt(Event::Lock, op as u64);
        let proc = c.proc();
        let lock = match op & !libc::LOCK_NB {
            libc::LOCK_SH => Some(false),
            libc::LOCK_EX => Some(true),
            _ => None,
        };
        // Named as the process's own `stat` names the file, for `/proc/locks`.
        let st = real_fstat(fd);
        let file = (st.st_dev, number(st.st_dev, st.st_ino));
        let mut s = state();
        let o = *s.fds.get(&fd)?;
        Some(match s.flock(o, file, lock, proc) {
            true => 0,
            false if op & libc::LOCK_NB != 0 => i64::from(-libc::EWOULDBLOCK),
            false => refuse("a blocking flock that must wait"),
        })
    })
    .flatten();
    errno_result(r.unwrap_or_else(|| sys(libc::SYS_flock, [i64::from(fd), i64::from(op), 0, 0, 0, 0]))) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ioctl(fd: c_int, request: libc::c_ulong, arg: i64) -> c_int {
    // A socket of the run's holds its bytes here, not in its eventfd.
    if request == libc::FIONREAD
        && let Some(n) = hooks_net::arrived(fd)
    {
        // SAFETY: the caller's int, as the request's contract.
        unsafe { *(arg as *mut c_int) = n as c_int };
        return 0;
    }
    // A file's generation number is the machine's: a simulated filesystem has none, as tmpfs.
    if request == FS_IOC_GETVERSION && simulated() {
        set_errno(libc::ENOTTY);
        return -1;
    }
    if !matches!(request, libc::FIOCLEX | libc::FIONCLEX | libc::FIONBIO) && enter(|_| tracked(fd)).flatten().is_some() {
        refuse("an ioctl");
    }
    errno_result(sys(libc::SYS_ioctl, [i64::from(fd), request as i64, arg, 0, 0, 0])) as c_int
}

/// A shared writable mapping changes a file with no call to see.
unsafe fn map(addr: *mut c_void, len: size_t, prot: c_int, flags: c_int, fd: c_int, off: off_t) -> *mut c_void {
    let shared = fd >= 0 && flags & libc::MAP_SHARED != 0;
    if shared && enter(|_| tracked(fd)).flatten().is_some() && status_flags(fd) & libc::O_ACCMODE != libc::O_RDONLY {
        refuse("a shared mapping of a writable descriptor");
    }
    let at = sys(libc::SYS_mmap, [addr as i64, len as i64, i64::from(prot), i64::from(flags), i64::from(fd), off]);
    if shared && at > 0 {
        enter(|c| {
            let open = sys(libc::SYS_fcntl, [i64::from(fd), i64::from(libc::F_DUPFD_CLOEXEC), 0, 0, 0, 0]);
            assert!(open >= 0, "one more descriptor");
            // SAFETY: zeroed is a `stat`, which the kernel then fills.
            let mut stat: libc::stat = unsafe { std::mem::zeroed() };
            assert!(sys(libc::SYS_fstat, [open, std::ptr::from_mut(&mut stat) as i64, 0, 0, 0, 0]) == 0, "a mapped file has a status");
            mapped().push(Mapping { proc: c.proc(), at, len: len as i64, open, file: stat.st_ino, off: off as u64 });
        });
    }
    errno_result(at) as *mut c_void
}

/// A shared mapping, and a descriptor of its own of the open file it is of: a mapping keeps that open, and an `flock` taken through it.
struct Mapping {
    proc: Proc,
    at: i64,
    len: i64,
    open: i64,
    /// The file it is of and where in it: what a futex that processes share is known by.
    file: u64,
    off: u64,
}

/// What the futex word at `addr` is known by. As the kernel does: a private one by its address, one that is shared and in a mapped file by the
/// file and the place in it, so that a wake through one mapping of it finds who waits through another.
pub(crate) fn futex_key(addr: usize, private: bool) -> usize {
    if private {
        return addr;
    }
    let at = addr as i64;
    match mapped().iter().find(|m| (m.at..m.at + m.len).contains(&at)) {
        // No address has the top bit.
        Some(m) => (1 << 63) | ((m.file << 32) ^ (m.off + (at - m.at) as u64)) as usize,
        None => addr,
    }
}

static MAPPED: std::sync::Mutex<Vec<Mapping>> = std::sync::Mutex::new(Vec::new());

fn mapped() -> std::sync::MutexGuard<'static, Vec<Mapping>> {
    MAPPED.lock().expect("the mappings are whole")
}

#[unsafe(no_mangle)]
unsafe extern "C" fn munmap(at: *mut c_void, len: size_t) -> c_int {
    let r = sys(libc::SYS_munmap, [at as i64, len as i64, 0, 0, 0, 0]);
    if r == 0 {
        let gone = at as i64..at as i64 + len as i64;
        enter(|_| {
            mapped().retain(|m| {
                let keep = !(gone.start <= m.at && m.at + m.len <= gone.end);
                if !keep {
                    sys(libc::SYS_close, [m.open, 0, 0, 0, 0, 0]);
                }
                keep
            });
        });
    }
    errno_result(r) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn mmap(addr: *mut c_void, len: size_t, prot: c_int, flags: c_int, fd: c_int, off: off_t) -> *mut c_void {
    // SAFETY: the caller's arguments, unchanged.
    unsafe { map(addr, len, prot, flags, fd, off) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn mmap64(addr: *mut c_void, len: size_t, prot: c_int, flags: c_int, fd: c_int, off: off_t) -> *mut c_void {
    // SAFETY: the caller's arguments, unchanged.
    unsafe { map(addr, len, prot, flags, fd, off) }
}

// --- data ---

/// Whether writing `from..to` needs a block the file does not have.
fn allocates(fd: c_int, from: u64, to: u64) -> bool {
    let was = lseek(fd, 0, libc::SEEK_CUR);
    let hole = lseek(fd, from, libc::SEEK_HOLE);
    lseek(fd, was as u64, libc::SEEK_SET);
    // `ENXIO`: `from` is at or past the end.
    hole < 0 || (hole as u64) < to
}

/// # Safety
/// `at` holds `len` live bytes, unless `len` is 0.
unsafe fn bytes<'a>(at: *const c_void, len: size_t) -> &'a [u8] {
    // SAFETY: the caller's.
    if len == 0 { &[] } else { unsafe { std::slice::from_raw_parts(at.cast(), len) } }
}

/// A write of `parts`, at `off` or at the descriptor's position.
fn write_parts(fd: c_int, parts: &[&[u8]], off: Option<u64>, call: impl FnOnce() -> i64) -> Option<i64> {
    on_fd(fd, |c, at| {
        let len: usize = parts.iter().map(|p| p.len()).sum();
        c.preempt(Event::Data, len as u64);
        // `pwrite(2)`, BUGS: on a descriptor opened with O_APPEND, Linux appends whatever the offset.
        let append = status_flags(fd) & libc::O_APPEND != 0;
        if state().is_full(at.disk) {
            let from = match off {
                _ if append => real_fstat(fd).st_size as u64,
                Some(off) => off,
                None => lseek(fd, 0, libc::SEEK_CUR) as u64,
            };
            if len > 0 && allocates(fd, from, from + len as u64) {
                return i64::from(-libc::ENOSPC);
            }
        }
        let n = call();
        if n > 0 {
            let start = match off {
                _ if append => real_fstat(fd).st_size as u64 - n as u64,
                Some(off) => off,
                None => lseek(fd, 0, libc::SEEK_CUR) as u64 - n as u64,
            };
            let mut data = Vec::with_capacity(n as usize);
            for p in parts {
                data.extend_from_slice(&p[..p.len().min(n as usize - data.len())]);
            }
            state().file_change(at, Change::Write { off: start, data: data.into_boxed_slice() });
        }
        n
    })
}

/// A read of a file of a disk, which the disk may fail. Not a preemption point: it changes nothing a kill could land between.
fn read_call(fd: c_int, buf: *const c_void, call: impl Fn() -> i64) -> ssize_t {
    let r = on_fd(fd, |_, at| if state().read_fails(at.disk) { i64::from(-libc::EIO) } else { call() });
    let r = r.unwrap_or_else(|| {
        elsewhere(Event::Data, i64::from(fd));
        call()
    });
    door(|say| {
        // SAFETY: the `r` bytes the call read.
        let got = (!buf.is_null() && r > 0).then(|| crate::hooks::digest(unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), r as usize) }));
        say(format_args!("read {fd} = {r} {got:x?}"));
    });
    errno_result(r) as ssize_t
}

#[unsafe(no_mangle)]
unsafe extern "C" fn read(fd: c_int, buf: *mut c_void, len: size_t) -> ssize_t {
    if hooks_net::is_socket(fd) {
        // SAFETY: the caller's buffer, as libc's contract.
        let out = if len == 0 { &mut [][..] } else { unsafe { std::slice::from_raw_parts_mut(buf.cast::<u8>(), len) } };
        if let Some(r) = hooks_net::recv_parts(fd, &mut [out], 0) {
            return errno_result(r) as ssize_t;
        }
    }
    read_call(fd, buf, || sys(libc::SYS_read, [i64::from(fd), buf as i64, len as i64, 0, 0, 0]))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pread64(fd: c_int, buf: *mut c_void, len: size_t, off: off_t) -> ssize_t {
    read_call(fd, buf, || sys(libc::SYS_pread64, [i64::from(fd), buf as i64, len as i64, off, 0, 0]))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn readv(fd: c_int, iov: *const iovec, n: c_int) -> ssize_t {
    if hooks_net::is_socket(fd) {
        // SAFETY: the caller's `n` vectors, each a buffer of its own, as libc's contract.
        let mut parts: Vec<&mut [u8]> = unsafe { std::slice::from_raw_parts(iov, n as usize) }
            .iter()
            .map(|v| if v.iov_len == 0 { &mut [][..] } else { unsafe { std::slice::from_raw_parts_mut(v.iov_base.cast::<u8>(), v.iov_len) } })
            .collect();
        if let Some(r) = hooks_net::recv_parts(fd, &mut parts, 0) {
            return errno_result(r) as ssize_t;
        }
    }
    read_call(fd, std::ptr::null(), || sys(libc::SYS_readv, [i64::from(fd), iov as i64, i64::from(n), 0, 0, 0]))
}

/// `write(2)` on a tracked file; the hook itself is in [`crate::hooks`], which wakes pollers for every other descriptor.
pub(crate) unsafe fn write(fd: c_int, buf: *const c_void, len: size_t) -> Option<i64> {
    // SAFETY: the caller's buffer, as libc's contract.
    let part = unsafe { bytes(buf, len) };
    write_parts(fd, &[part], None, || sys(libc::SYS_write, [i64::from(fd), buf as i64, len as i64, 0, 0, 0]))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pwrite64(fd: c_int, buf: *const c_void, len: size_t, off: off_t) -> ssize_t {
    let call = || sys(libc::SYS_pwrite64, [i64::from(fd), buf as i64, len as i64, off, 0, 0]);
    // SAFETY: the caller's buffer, as libc's contract.
    let part = unsafe { bytes(buf, len) };
    errno_result(write_parts(fd, &[part], Some(off as u64), call).unwrap_or_else(|| {
        elsewhere(Event::Data, off);
        call()
    })) as ssize_t
}

/// The same call by its other name, which C++ uses.
#[unsafe(no_mangle)]
unsafe extern "C" fn pread(fd: c_int, buf: *mut c_void, len: size_t, off: off_t) -> ssize_t {
    // SAFETY: the caller's arguments, unchanged; `off_t` has 64 bits here.
    unsafe { pread64(fd, buf, len, off) }
}

/// The ublk device's cold reads call it by this name (`block/ublk/device.rs`, `build_read_chunks_in_file`).
#[unsafe(no_mangle)]
unsafe extern "C" fn pwrite(fd: c_int, buf: *const c_void, len: size_t, off: off_t) -> ssize_t {
    // SAFETY: the caller's arguments, unchanged; `off_t` has 64 bits here.
    unsafe { pwrite64(fd, buf, len, off) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn writev(fd: c_int, iov: *const iovec, n: c_int) -> ssize_t {
    let call = || sys(libc::SYS_writev, [i64::from(fd), iov as i64, i64::from(n), 0, 0, 0]);
    // SAFETY: the caller's `n` vectors, each a live buffer, as libc's contract.
    let parts: Vec<&[u8]> = unsafe { std::slice::from_raw_parts(iov, n as usize).iter().map(|v| bytes(v.iov_base, v.iov_len)).collect() };
    errno_result(hooks_net::send_parts(fd, &parts, 0).or_else(|| write_parts(fd, &parts, None, call)).unwrap_or_else(|| {
        elsewhere(Event::Data, i64::from(n));
        call()
    })) as ssize_t
}

fn truncate_fd(fd: c_int, len: off_t) -> c_int {
    let call = || sys(libc::SYS_ftruncate, [i64::from(fd), len, 0, 0, 0, 0]);
    let r = on_fd(fd, |c, at| {
        c.preempt(Event::Data, len as u64);
        let r = call();
        if r == 0 {
            state().file_change(at, Change::Resize(len as u64));
        }
        r
    });
    errno_result(r.unwrap_or_else(|| {
        elsewhere(Event::Data, len);
        call()
    })) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ftruncate(fd: c_int, len: off_t) -> c_int {
    truncate_fd(fd, len)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ftruncate64(fd: c_int, len: off_t) -> c_int {
    truncate_fd(fd, len)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fallocate(fd: c_int, mode: c_int, off: off_t, len: off_t) -> c_int {
    let call = || sys(libc::SYS_fallocate, [i64::from(fd), i64::from(mode), off, len, 0, 0]);
    let r = on_fd(fd, |c, at| {
        c.preempt(Event::Data, len as u64);
        let punch = mode == libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
        let zero = mode & !libc::FALLOC_FL_KEEP_SIZE == libc::FALLOC_FL_ZERO_RANGE;
        if !(punch || zero || mode & !libc::FALLOC_FL_KEEP_SIZE == 0) {
            refuse("this fallocate mode");
        }
        let (from, to) = (off as u64, (off + len) as u64);
        if !punch && state().is_full(at.disk) && allocates(fd, from, to) {
            return i64::from(-libc::ENOSPC);
        }
        let r = call();
        if r == 0 {
            let grow = mode & libc::FALLOC_FL_KEEP_SIZE == 0;
            if punch || zero {
                state().file_change(at, Change::Zero { off: from, len: to - from, grow });
            } else if grow {
                state().file_change(at, Change::Extend(to));
            }
        }
        r
    });
    errno_result(r.unwrap_or_else(|| {
        elsewhere(Event::Data, len);
        call()
    })) as c_int
}

// --- syncs ---

fn sync(n: i64, fd: c_int) -> c_int {
    let call = || sys(n, [i64::from(fd), 0, 0, 0, 0, 0]);
    let r = on_fd(fd, |c, at| {
        c.preempt(Event::Sync, n as u64);
        let (o, (covers, takes, fails)) = {
            let mut s = state();
            (s.fds[&fd], s.sync_begins(at.disk))
        };
        let until = c.now() + takes;
        c.block(Wait::Sleep, Some(until));
        if state().sync_ends(o, covers, fails) { i64::from(-libc::EIO) } else { 0 }
    });
    errno_result(r.unwrap_or_else(|| {
        elsewhere(Event::Sync, n);
        let r = call();
        // As long as a sync of a simulated disk takes.
        enter(|c| {
            let until = c.now() + 50_000 + c.random() % 2_000_000;
            c.block(Wait::Sleep, Some(until));
        });
        r
    })) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fsync(fd: c_int) -> c_int {
    sync(libc::SYS_fsync, fd)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fdatasync(fd: c_int) -> c_int {
    sync(libc::SYS_fdatasync, fd)
}

/// The space of a simulated machine, not of the one underneath: a disk is all free or full, and so is whatever else a simulated thread asks of.
unsafe fn space(path: *const c_char, out: *mut libc::statvfs) -> c_int {
    let seen = seen_or!(libc::AT_FDCWD, path, How::read(true), -1);
    let path = seen.ptr();
    // SAFETY: the caller's C string, as libc's contract.
    let name = unsafe { CStr::from_ptr(path) };
    let full = enter(|_| {
        let st = real_stat(libc::AT_FDCWD, name, 0);
        let s = state();
        st.and_then(|st| s.dirs.get((st.st_dev, st.st_ino))).is_some_and(|at| s.is_full(at.disk))
    });
    static REAL: std::sync::OnceLock<Statvfs> = std::sync::OnceLock::new();
    let real = REAL.get_or_init(|| {
        // SAFETY: libc exports the name with this signature.
        unsafe { std::mem::transmute::<*mut c_void, Statvfs>(next(c"statvfs64")) }
    });
    // SAFETY: the caller's arguments, unchanged.
    let r = unsafe { real(path, out) };
    if r == 0
        && let Some(full) = full
    {
        // SAFETY: zero is a valid `statvfs`; the pointer the successful call filled.
        let out = unsafe {
            std::ptr::write_bytes(out, 0, 1);
            &mut *out
        };
        let free = if full { 0 } else { BLOCKS };
        out.f_namemax = 255;
        (out.f_bsize, out.f_frsize, out.f_blocks, out.f_bfree, out.f_bavail) = (4096, 4096, BLOCKS, free, free);
        (out.f_files, out.f_ffree, out.f_favail) = (BLOCKS, free, free);
    }
    r
}

/// 128 GiB of 4 KiB blocks.
const BLOCKS: u64 = 1 << 25;
type Statvfs = unsafe extern "C" fn(*const c_char, *mut libc::statvfs) -> c_int;

#[unsafe(no_mangle)]
unsafe extern "C" fn statvfs(path: *const c_char, out: *mut libc::statvfs) -> c_int {
    // SAFETY: the caller's arguments, unchanged.
    unsafe { space(path, out) }
}

/// The same struct as `statvfs` on x86_64.
#[unsafe(no_mangle)]
unsafe extern "C" fn statvfs64(path: *const c_char, out: *mut libc::statvfs) -> c_int {
    // SAFETY: the caller's arguments, unchanged.
    unsafe { space(path, out) }
}

// --- names ---

fn rename_at(from_dir: c_int, from: *const c_char, to_dir: c_int, to: *const c_char, flags: c_uint) -> c_int {
    let (seen_from, seen_to) = (seen_or!(from_dir, from, How::change(false), -1), seen_or!(to_dir, to, How::change(false), -1));
    let (from, to) = (seen_from.ptr(), seen_to.ptr());
    let call = || sys(libc::SYS_renameat2, [i64::from(from_dir), from as i64, i64::from(to_dir), to as i64, i64::from(flags), 0]);
    // SAFETY: the caller's C strings, as libc's contract.
    let (from_path, to_path) = unsafe { (CStr::from_ptr(from), CStr::from_ptr(to)) };
    let r = enter(|c| {
        if parent(from_dir, from_path).is_none() && parent(to_dir, to_path).is_none() {
            return None;
        }
        c.preempt(Event::Name, u64::from(flags));
        let (Some((a, a_name)), Some((b, b_name))) = (parent(from_dir, from_path), parent(to_dir, to_path)) else {
            refuse("a rename into or out of the disk")
        };
        if a.disk != b.disk || flags & !libc::RENAME_NOREPLACE != 0 {
            refuse("a rename between disks or an exchange");
        }
        let replaced = real_stat(to_dir, to_path, libc::AT_SYMLINK_NOFOLLOW);
        let r = call();
        if r == 0 {
            let mut s = state();
            let (moved, there) = (s.lookup(a, a_name), s.lookup(b, b_name));
            // `rename(2)`: two names of one file are both left as they are.
            if moved != there {
                if let Some(old) = replaced.filter(|st| st.st_mode & libc::S_IFMT == libc::S_IFDIR) {
                    s.dirs.remove((old.st_dev, old.st_ino));
                }
                s.dir_change(a.disk, DirChange::Move { dir: a.node, name: a_name.to_owned(), to: b.node, to_name: b_name.to_owned() });
            }
        }
        Some(r)
    })
    .flatten();
    errno_result(r.unwrap_or_else(|| {
        elsewhere(Event::Name, i64::from(flags));
        call()
    })) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn rename(from: *const c_char, to: *const c_char) -> c_int {
    rename_at(libc::AT_FDCWD, from, libc::AT_FDCWD, to, 0)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn renameat(from_dir: c_int, from: *const c_char, to_dir: c_int, to: *const c_char) -> c_int {
    rename_at(from_dir, from, to_dir, to, 0)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn renameat2(from_dir: c_int, from: *const c_char, to_dir: c_int, to: *const c_char, flags: c_uint) -> c_int {
    rename_at(from_dir, from, to_dir, to, flags)
}

fn link_at(from_dir: c_int, from: *const c_char, to_dir: c_int, to: *const c_char, flags: c_int) -> c_int {
    let follow = flags & libc::AT_SYMLINK_FOLLOW != 0;
    let (seen_from, seen_to) = (seen_or!(from_dir, from, How::read(follow), -1), seen_or!(to_dir, to, How::change(false), -1));
    let (from, to) = (seen_from.ptr(), seen_to.ptr());
    let call = || sys(libc::SYS_linkat, [i64::from(from_dir), from as i64, i64::from(to_dir), to as i64, i64::from(flags), 0]);
    // SAFETY: the caller's C strings, as libc's contract.
    let (from_path, to_path) = unsafe { (CStr::from_ptr(from), CStr::from_ptr(to)) };
    let r = enter(|c| {
        if parent(from_dir, from_path).is_none() && parent(to_dir, to_path).is_none() {
            return None;
        }
        c.preempt(Event::Name, flags as u64);
        let (Some((a, a_name)), Some((b, b_name))) = (parent(from_dir, from_path), parent(to_dir, to_path)) else {
            refuse("a link into or out of the disk")
        };
        if a.disk != b.disk || flags != 0 {
            refuse("a link between disks or through a symlink");
        }
        let r = call();
        if r == 0 {
            let mut s = state();
            let node = s.lookup(a, a_name).expect("what was linked exists").node;
            s.dir_change(b.disk, DirChange::Set { dir: b.node, name: b_name.to_owned(), node });
        }
        Some(r)
    })
    .flatten();
    errno_result(r.unwrap_or_else(|| {
        elsewhere(Event::Name, i64::from(flags));
        call()
    })) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn link(from: *const c_char, to: *const c_char) -> c_int {
    link_at(libc::AT_FDCWD, from, libc::AT_FDCWD, to, 0)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn linkat(from_dir: c_int, from: *const c_char, to_dir: c_int, to: *const c_char, flags: c_int) -> c_int {
    link_at(from_dir, from, to_dir, to, flags)
}

fn unlink_at(dirfd: c_int, path: *const c_char, flags: c_int) -> c_int {
    let seen = seen_or!(dirfd, path, How::change(false), -1);
    let path = seen.ptr();
    if flags & libc::AT_REMOVEDIR != 0 {
        crate::node::drop_control_files(&seen);
    }
    let call = || sys(libc::SYS_unlinkat, [i64::from(dirfd), path as i64, i64::from(flags), 0, 0, 0]);
    // SAFETY: the caller's C string, as libc's contract.
    let name = unsafe { CStr::from_ptr(path) };
    let r = enter(|c| {
        c.preempt(Event::Name, flags as u64);
        let entry = parent(dirfd, name);
        let dir = (flags & libc::AT_REMOVEDIR != 0).then(|| real_stat(dirfd, name, libc::AT_SYMLINK_NOFOLLOW)).flatten();
        let r = call();
        if r == 0 {
            let mut s = state();
            // A removed directory's inode may be reused: a disk's root included.
            if let Some(st) = dir {
                s.dirs.remove((st.st_dev, st.st_ino));
            }
            if let Some((at, name)) = entry {
                s.dir_change(at.disk, DirChange::Remove { dir: at.node, name: name.to_owned() });
            }
        }
        r
    });
    errno_result(r.unwrap_or_else(call)) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn unlink(path: *const c_char) -> c_int {
    unlink_at(libc::AT_FDCWD, path, 0)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn unlinkat(dirfd: c_int, path: *const c_char, flags: c_int) -> c_int {
    unlink_at(dirfd, path, flags)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn rmdir(path: *const c_char) -> c_int {
    unlink_at(libc::AT_FDCWD, path, libc::AT_REMOVEDIR)
}

fn mkdir_at(dirfd: c_int, path: *const c_char, mode: mode_t) -> c_int {
    let seen = seen_or!(dirfd, path, How::change(false), -1);
    let path = seen.ptr();
    let call = || sys(libc::SYS_mkdirat, [i64::from(dirfd), path as i64, i64::from(mode), 0, 0, 0]);
    // SAFETY: the caller's C string, as libc's contract.
    let name = unsafe { CStr::from_ptr(path) };
    let r = enter(|c| {
        if parent(dirfd, name).is_none() {
            c.preempt(Event::Name, u64::from(mode));
            let r = call();
            if r == 0 {
                made(dirfd, name, 0);
            }
            return Some(r);
        }
        c.preempt(Event::Name, u64::from(mode));
        let entry = parent(dirfd, name);
        let r = call();
        if r == 0
            && let Some((at, entry_name)) = entry
        {
            made(dirfd, name, 0);
            let st = real_stat(dirfd, name, 0).expect("the directory just made");
            let mut s = state();
            let node = s.new_dir(at.disk);
            s.dirs.insert((st.st_dev, st.st_ino), At { disk: at.disk, node });
            s.dir_change(at.disk, DirChange::Set { dir: at.node, name: entry_name.to_owned(), node });
        }
        Some(r)
    })
    .flatten();
    errno_result(r.unwrap_or_else(call)) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn mkdir(path: *const c_char, mode: mode_t) -> c_int {
    mkdir_at(libc::AT_FDCWD, path, mode)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn mkdirat(dirfd: c_int, path: *const c_char, mode: mode_t) -> c_int {
    mkdir_at(dirfd, path, mode)
}

/// A data call a simulated disk would not see: a preemption point, and the kernel's answer.
fn through(n: i64, a: [i64; 6]) -> c_int {
    if n != libc::SYS_syncfs && enter(|_| tracked(a[0] as c_int)).flatten().is_some() {
        refuse("preadv2 or pwritev2");
    }
    enter(|c| c.preempt(Event::Data, n as u64));
    errno_result(sys(n, a)) as c_int
}

/// `getdents64` outside a simulated disk, its inode numbers the run's.
fn getdents(a: [i64; 6]) -> c_int {
    if enter(|_| tracked(a[0] as c_int)).flatten().is_some() {
        refuse("getdents64");
    }
    let n = sys(libc::SYS_getdents64, a);
    enter(|c| {
        if n > 0 {
            let dev = real_fstat(a[0] as c_int).st_dev;
            let mut at = 0;
            while at < n as usize {
                // SAFETY: the records the call filled: each starts with its inode number and, 16 bytes in, its length.
                unsafe {
                    let record = (a[1] as *mut u8).add(at);
                    let ino = record.cast::<u64>().read_unaligned();
                    record.cast::<u64>().write_unaligned(number(dev, ino));
                    at += usize::from(record.add(16).cast::<u16>().read_unaligned());
                }
            }
        }
        c.preempt(Event::Name, n as u64);
    });
    errno_result(n) as c_int
}

/// `openat2` outside a simulated disk. A file it makes is a new one, as for `openat`.
fn openat2(dirfd: c_int, path: *const c_char, how: *const libc::open_how, size: usize) -> c_int {
    // SAFETY: the caller's C string and `open_how`, as the call's contract.
    let (name, flags) = unsafe { (CStr::from_ptr(path), (*how).flags as c_int) };
    let creates = enter(|c| {
        // SAFETY: as above.
        if unsafe { of_the_machine(path) } || parent(dirfd, name).is_some() {
            refuse("openat2 of the machine's or a simulated disk's");
        }
        c.preempt(Event::Open, flags as u64);
        flags & libc::O_TMPFILE == libc::O_TMPFILE || flags & libc::O_CREAT != 0 && real_stat(dirfd, name, 0).is_none()
    });
    let fd = sys(libc::SYS_openat2, [i64::from(dirfd), path as i64, how as i64, size as i64, 0, 0]);
    if fd >= 0 {
        enter(|c| {
            opened().insert(fd as c_int, c.proc());
            if creates == Some(true) {
                made(fd as c_int, c"", libc::AT_EMPTY_PATH);
            }
        });
    }
    errno_result(fd) as c_int
}

/// Each kernel handle seen (its type and bytes) and the one the program is told in its place. An ext4 handle is an inode number and its
/// generation: the program is told the run's number of that inode, as `stat` tells it, and a constant generation, for the machine's two
/// differ between plays. A reused inode is a new number. Locked only around code that makes no hooked call.
static HANDLES: Mutex<Vec<(i32, Vec<u8>, Vec<u8>)>> = Mutex::new(Vec::new());

/// A file whose inode the disk cannot read, by the run's number of it: opening it by handle says `ESTALE`, as ext4 does.
static UNREADABLE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// From now on `file`, an inode number as `stat` tells it, cannot be opened by handle; `None`: every file can.
pub fn unreadable(file: Option<u64>) {
    UNREADABLE.store(file.unwrap_or(0) as u32, std::sync::atomic::Ordering::SeqCst);
}

/// `struct file_handle` with room for the largest.
#[repr(C)]
struct Handle {
    bytes: u32,
    kind: i32,
    handle: [u8; 128],
}

fn name_to_handle(a: [i64; 6]) -> c_int {
    let r = sys(libc::SYS_name_to_handle_at, a);
    if r == 0 {
        enter(|c| {
            // SAFETY: the caller's C string.
            let path = unsafe { CStr::from_ptr(a[1] as *const c_char) };
            // `name_to_handle_at` follows a link only when told to; `fstatat` unless told not to.
            let follow = if a[4] as c_int & libc::AT_SYMLINK_FOLLOW != 0 { 0 } else { libc::AT_SYMLINK_NOFOLLOW };
            let st = real_stat(a[0] as c_int, path, a[4] as c_int & libc::AT_EMPTY_PATH | follow).expect("the file just named");
            // SAFETY: the caller's handle, which the call filled: a header and `bytes` of handle.
            unsafe {
                let h = a[2] as *mut Handle;
                let (len, kind) = ((*h).bytes as usize, (*h).kind);
                assert!((8..=128).contains(&len), "an inode and generation at least");
                let at = (&raw mut (*h).handle).cast::<u8>();
                let real = std::slice::from_raw_parts(at, len).to_vec();
                let mut told = vec![0x5a; len];
                told[..4].copy_from_slice(&(number(st.st_dev, st.st_ino) as u32).to_le_bytes());
                let mut seen = HANDLES.lock().expect("no panic");
                if !seen.iter().any(|(k, b, _)| (*k, b) == (kind, &real)) {
                    seen.push((kind, real, told.clone()));
                }
                std::ptr::copy_nonoverlapping(told.as_ptr(), at, len);
            }
            c.preempt(Event::Open, 0);
        });
    }
    errno_result(r) as c_int
}

fn open_by_handle(a: [i64; 6]) -> c_int {
    if !simulated() {
        return errno_result(sys(libc::SYS_open_by_handle_at, a)) as c_int;
    }
    // SAFETY: the caller's handle: a header and `bytes` of handle.
    let (kind, asked) = unsafe {
        let h = a[1] as *const Handle;
        let len = ((*h).bytes as usize).min(128);
        ((*h).kind, std::slice::from_raw_parts((&raw const (*h).handle).cast::<u8>(), len).to_vec())
    };
    let real = HANDLES.lock().expect("no panic").iter().find(|(k, _, told)| *k == kind && *told == asked).map(|(_, real, _)| real.clone());
    enter(|c| c.preempt(Event::Open, u64::from(real.is_some())));
    let bad = UNREADABLE.load(std::sync::atomic::Ordering::SeqCst);
    let Some(real) = real.filter(|_| bad == 0 || !asked.starts_with(&bad.to_le_bytes())) else {
        set_errno(libc::ESTALE);
        return -1;
    };
    let mut h = Handle { bytes: real.len() as u32, kind, handle: [0; 128] };
    h.handle[..real.len()].copy_from_slice(&real);
    let fd = sys(libc::SYS_open_by_handle_at, [a[0], &raw const h as i64, a[2], 0, 0, 0]);
    if fd >= 0 {
        enter(|c| opened().insert(fd as c_int, c.proc()));
    }
    errno_result(fd) as c_int
}

/// The space of a filesystem is the machine's, and changes under a run: a simulated thread is told a constant.
#[unsafe(no_mangle)]
unsafe extern "C" fn fstatfs64(fd: c_int, out: *mut libc::statfs64) -> c_int {
    let r = sys(libc::SYS_fstatfs, [i64::from(fd), out as i64, 0, 0, 0, 0]);
    if r == 0 && simulated() {
        // SAFETY: the pointer the successful call filled.
        let out = unsafe { &mut *out };
        (out.f_bsize, out.f_frsize, out.f_blocks, out.f_bfree, out.f_bavail) = (4096, 4096, BLOCKS, BLOCKS, BLOCKS);
        (out.f_files, out.f_ffree) = (BLOCKS, BLOCKS);
    }
    errno_result(r) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fstatvfs64(fd: c_int, out: *mut libc::statvfs) -> c_int {
    static REAL: std::sync::OnceLock<unsafe extern "C" fn(c_int, *mut libc::statvfs) -> c_int> = std::sync::OnceLock::new();
    let real = REAL.get_or_init(|| {
        // SAFETY: libc exports the name with this signature.
        unsafe { std::mem::transmute::<*mut c_void, unsafe extern "C" fn(c_int, *mut libc::statvfs) -> c_int>(next(c"fstatvfs64")) }
    });
    // SAFETY: the caller's arguments, unchanged.
    let r = unsafe { real(fd, out) };
    if r == 0 && simulated() {
        // SAFETY: the pointer the successful call filled.
        let out = unsafe { &mut *out };
        (out.f_bsize, out.f_frsize, out.f_blocks, out.f_bfree, out.f_bavail) = (4096, 4096, BLOCKS, BLOCKS, BLOCKS);
        (out.f_files, out.f_ffree, out.f_favail) = (BLOCKS, BLOCKS, BLOCKS);
    }
    r
}

/// What `std` and `rustix` reach through `syscall(2)`; `None` leaves the call to [`crate::hooks`].
pub(crate) fn by_number(n: i64, a: [i64; 6]) -> Option<c_int> {
    let written = match n {
        // SAFETY: the caller's arguments, unchanged.
        libc::SYS_statx => return Some(unsafe { statx(a[0] as c_int, a[1] as *const c_char, a[2] as c_int, a[3] as c_uint, a[4] as *mut libc::statx) }),
        // SAFETY: the caller's arguments, unchanged.
        libc::SYS_fcntl => return Some(unsafe { fcntl(a[0] as c_int, a[1] as c_int, a[2]) }),
        libc::SYS_renameat2 => return Some(rename_at(a[0] as c_int, a[1] as *const c_char, a[2] as c_int, a[3] as *const c_char, a[4] as c_uint)),
        libc::SYS_copy_file_range | libc::SYS_splice => a[2],
        libc::SYS_sendfile => a[0],
        libc::SYS_openat2 => return Some(openat2(a[0] as c_int, a[1] as *const c_char, a[2] as *const libc::open_how, a[3] as usize)),
        libc::SYS_name_to_handle_at => return Some(name_to_handle(a)),
        libc::SYS_open_by_handle_at => return Some(open_by_handle(a)),
        libc::SYS_preadv2 | libc::SYS_pwritev2 | libc::SYS_syncfs => return Some(through(n, a)),
        // A counter in the kernel: what wakes its pollers is the `write` to it.
        libc::SYS_eventfd2 => return Some(errno_result(sys(n, a)) as c_int),
        // What changes no byte and no name, and answers the same on every play.
        libc::SYS_capget | libc::SYS_fchmod | libc::SYS_fchmodat | libc::SYS_fchown | libc::SYS_memfd_create => return Some(errno_result(sys(n, a)) as c_int),
        libc::SYS_openat => return Some(open_at(a[0] as c_int, a[1] as *const c_char, a[2] as c_int, a[3] as mode_t)),
        libc::SYS_getdents64 => return Some(getdents(a)),
        _ => return None,
    };
    if enter(|_| tracked(written as c_int)).flatten().is_some() {
        refuse("copy_file_range, splice or sendfile");
    }
    None
}

pub(crate) fn assert_linked() {
    let ours: [(usize, usize, &str); 21] = [
        (readv as *const () as usize, libc::readv as *const () as usize, "readv"),
        (read as *const () as usize, libc::read as *const () as usize, "read"),
        (pread64 as *const () as usize, libc::pread64 as *const () as usize, "pread64"),
        (open64 as *const () as usize, libc::open64 as *const () as usize, "open64"),
        (close as *const () as usize, libc::close as *const () as usize, "close"),
        (flock as *const () as usize, libc::flock as *const () as usize, "flock"),
        (pwrite64 as *const () as usize, libc::pwrite64 as *const () as usize, "pwrite64"),
        (pwrite as *const () as usize, libc::pwrite as *const () as usize, "pwrite"),
        (ftruncate64 as *const () as usize, libc::ftruncate64 as *const () as usize, "ftruncate64"),
        (fallocate as *const () as usize, libc::fallocate as *const () as usize, "fallocate"),
        (fsync as *const () as usize, libc::fsync as *const () as usize, "fsync"),
        (fdatasync as *const () as usize, libc::fdatasync as *const () as usize, "fdatasync"),
        (rename as *const () as usize, libc::rename as *const () as usize, "rename"),
        (unlinkat as *const () as usize, libc::unlinkat as *const () as usize, "unlinkat"),
        (mkdir as *const () as usize, libc::mkdir as *const () as usize, "mkdir"),
        (statvfs64 as *const () as usize, libc::statvfs64 as *const () as usize, "statvfs64"),
        (statx as *const () as usize, libc::statx as *const () as usize, "statx"),
        (getcwd as *const () as usize, libc::getcwd as *const () as usize, "getcwd"),
        (fstat64 as *const () as usize, libc::fstat64 as *const () as usize, "fstat64"),
        (stat64 as *const () as usize, libc::stat64 as *const () as usize, "stat64"),
        (readdir64 as *const () as usize, libc::readdir64 as *const () as usize, "readdir64"),
    ];
    std::hint::black_box([fstatfs64 as *const (), fstatvfs64 as *const (), stat as *const (), pread as *const (), lstat as *const (), fstatat as *const (), lstat64 as *const (), fstat as *const (), fstatat64 as *const (), readdir as *const (), fopen as *const (), fopen64 as *const (), fclose as *const ()]);
    for (here, there, name) in ours {
        assert_eq!(here, there, "{name} still reaches libc: the disk would not see it");
    }
}
