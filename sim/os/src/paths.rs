//! Where a simulated thread's paths lead.
//!
//! A node may have a root directory, as `chroot(2)` gives a process ([`crate::set_root`]): every path its threads name resolves under it, `..` does
//! not climb out, an absolute symlink is followed inside, its working directory is that root, and a path handed back is the node's. `/sys` is under
//! it too: what a daemon reads and writes there (cgroups) is its node's files. `/proc` and `/dev` are not: they stay the simulation's. The kernel is asked about `/proc/self/fd/<root>/<resolved>`, so each hook does with a
//! rooted path what it does with any other.
//!
//! These resolve: `stat`, `lstat`, `fstatat` (and `64`), `statx`, `open`, `openat` (and `64`), `fopen`, `opendir`, `statvfs`, `access`, `chmod`,
//! `chown`, `lchown`, `fchownat`, `utimensat`, `mknod`, `mknodat`, `mkdir`, `mkdirat`, `rmdir`, `unlink`, `unlinkat`, `rename`, `renameat`,
//! `renameat2`, `link`, `linkat`, `readlink`, `realpath`, `getcwd`, and a Unix socket's `bind` and `connect`. Every other call that takes a path
//! ([`unrooted_only`], and those refused everywhere) ends the run when a thread of a rooted node makes it.
#![allow(clippy::missing_safety_doc)]
use crate::hooks::{next, unsimulated};
use crate::hooks_fs::{machines, made, of_the_machine, parent};
use crate::raw::{self, errno_result, set_errno};
use crate::sched::{enter, simulated};
use libc::{c_char, c_int, dev_t, gid_t, mode_t, size_t, ssize_t, uid_t};
use std::ffi::{CStr, CString};
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::{Mutex, MutexGuard, OnceLock};

const PATH: usize = libc::PATH_MAX as usize;

fn sys(n: i64, a: [i64; 6]) -> i64 {
    // SAFETY: every caller passes on the arguments of the libc call it stands for, or its own live buffers.
    unsafe { raw::syscall(n, a) }
}

/// A path on the stack, a nul after it: what a run allocates must not depend on where its directory is.
#[derive(Clone, Copy)]
pub(crate) struct Buf {
    at: [u8; PATH],
    len: usize,
}

impl Buf {
    const fn new() -> Self {
        Self { at: [0; PATH], len: 0 }
    }

    fn push(&mut self, bytes: &[u8]) -> Result<(), c_int> {
        let end = self.len + bytes.len();
        if end >= PATH {
            return Err(libc::ENAMETOOLONG);
        }
        self.at[self.len..end].copy_from_slice(bytes);
        self.len = end;
        Ok(())
    }

    fn cut(&mut self, len: usize) {
        self.at[len..self.len].fill(0);
        self.len = len;
    }

    fn bytes(&self) -> &[u8] {
        &self.at[..self.len]
    }

    fn ptr(&self) -> *const c_char {
        self.at.as_ptr().cast()
    }

    /// What the symlink at `path` holds.
    fn link(path: *const c_char) -> Option<Buf> {
        let mut to = Buf::new();
        let n = sys(libc::SYS_readlinkat, [i64::from(libc::AT_FDCWD), path as i64, to.at.as_mut_ptr() as i64, PATH as i64 - 1, 0, 0]);
        to.len = usize::try_from(n).ok()?;
        Some(to)
    }

    fn of_fd(fd: c_int) -> Buf {
        let mut name = Buf::new();
        let mut room = &mut name.at[..PATH - 1];
        write!(room, "/proc/self/fd/{fd}").expect("a number fits");
        name.len = PATH - 1 - room.len();
        name
    }
}

struct Root {
    /// `/proc/self/fd/<the directory>`.
    prefix: Buf,
    /// The directory, as the kernel names it.
    real: Buf,
}

/// The one directory every rooted node sees, and the path they see it at.
static SHARE: OnceLock<(&'static str, &'static Root)> = OnceLock::new();

/// By node. Locked only around code that makes no hooked call.
static ROOTS: Mutex<Vec<(u32, &'static Root)>> = Mutex::new(Vec::new());

fn roots() -> MutexGuard<'static, Vec<(u32, &'static Root)>> {
    ROOTS.lock().expect("the roots are whole")
}

pub(crate) fn set_root(node: u32, dir: &Path) {
    let ran = enter(|c| c.ran_on(node)).unwrap_or(false);
    assert!(node != 0 && !ran, "node {node} has run already: a root is set before its first process");
    let opened = open(dir);
    let mut roots = roots();
    assert!(roots.iter().all(|r| r.0 != node), "node {node} has a root");
    roots.push((node, opened));
}

pub(crate) fn share(at: &'static str, dir: &Path) {
    assert!(at.starts_with('/') && !at.ends_with('/'), "{at} is not where a directory can be");
    assert!(SHARE.set((at, open(dir))).is_ok(), "one directory is shared");
}

fn open(dir: &Path) -> &'static Root {
    let name = CString::new(dir.as_os_str().as_bytes()).expect("a path holds no nul");
    let flags = libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC;
    let fd = sys(libc::SYS_openat, [i64::from(libc::AT_FDCWD), name.as_ptr() as i64, i64::from(flags), 0, 0, 0]) as c_int;
    assert!(fd >= 0, "{} is not a directory", dir.display());
    let prefix = Buf::of_fd(fd);
    let real = Buf::link(prefix.ptr()).expect("an open directory has a path");
    Box::leak(Box::new(Root { prefix, real }))
}

/// `rest` if `path` is `dir` or under it.
fn under<'a>(path: &'a [u8], dir: &[u8]) -> Option<&'a [u8]> {
    path.strip_prefix(dir).filter(|r| matches!(r.first(), None | Some(b'/')))
}

/// Where the absolute `path` of a node with `root` lies: the directory holding it, and its path in there.
fn mounted<'a>(root: &'static Root, path: &'a [u8]) -> (&'static Root, &'a [u8]) {
    match SHARE.get().and_then(|(at, shared)| Some((*shared, under(path, at.as_bytes())?))) {
        Some(found) => found,
        None => (root, path),
    }
}

fn root_of(node: u32) -> Option<&'static Root> {
    roots().iter().find(|r| r.0 == node).map(|r| r.1)
}

/// The root of the calling thread's node, if the call is simulated and it has one.
fn root() -> Option<&'static Root> {
    root_of(enter(|c| c.proc().0 / 1000)?)
}

pub(crate) fn rooted() -> bool {
    root().is_some()
}

/// `/proc/self/fd/<n>`, and what follows it.
pub(crate) fn self_fd(path: &[u8]) -> Option<(c_int, &[u8])> {
    let rest = path.strip_prefix(b"/proc/self/fd/")?;
    let cut = rest.iter().position(|b| *b == b'/').unwrap_or(rest.len());
    let fd = std::str::from_utf8(&rest[..cut]).ok()?.parse().ok()?;
    Some((fd, &rest[cut..]))
}

impl Root {
    /// The node's path of what `fd` is open on, empty for the root itself; `None` if nothing is open there.
    fn path_of(&self, fd: c_int) -> Option<Buf> {
        let real = Buf::link(Buf::of_fd(fd).ptr())?;
        let shared = SHARE.get().and_then(|(at, shared)| Some((*at, under(real.bytes(), shared.real.bytes())?)));
        let Some((at, rest)) = shared.or_else(|| Some(("", under(real.bytes(), self.real.bytes())?))) else {
            unsimulated(format_args!("a path from descriptor {fd}, which is not under its node's root"));
        };
        let mut path = Buf::new();
        path.push(at.as_bytes()).and_then(|()| path.push(rest)).expect("shorter than the whole");
        Some(path)
    }
}

/// How a call treats the path it is given: whether it follows a final symlink, and whether it changes what is there.
#[derive(Clone, Copy)]
pub(crate) struct How {
    follow: bool,
    change: bool,
}

impl How {
    pub const fn read(follow: bool) -> Self {
        Self { follow, change: false }
    }

    pub const fn change(follow: bool) -> Self {
        Self { follow, change: true }
    }
}

/// The path to ask the kernel about. Held on the stack, whatever its size (see [`Buf`]).
#[allow(clippy::large_enum_variant)]
pub(crate) enum Seen {
    Asked(*const c_char),
    Rooted(Buf),
}

impl Seen {
    pub fn ptr(&self) -> *const c_char {
        match self {
            Seen::Asked(path) => *path,
            Seen::Rooted(path) => path.ptr(),
        }
    }
}

/// What of `seen` lies below its node's root.
pub(crate) fn below(seen: &Seen) -> Option<&[u8]> {
    match seen {
        Seen::Rooted(path) => path.bytes().strip_prefix(root()?.prefix.bytes()),
        Seen::Asked(_) => None,
    }
}

/// `seen` as the kernel names it, for a process outside the simulation.
pub(crate) fn real_of(seen: &Seen) -> Option<Real> {
    let mut path = root()?.real;
    path.push(below(seen)?).ok()?;
    Some(Real(path))
}

pub(crate) struct Real(Buf);

impl Real {
    pub fn ptr(&self) -> *const c_char {
        self.0.ptr()
    }
}

/// [`on`] for the calling thread.
///
/// # Safety
/// `path` is null or a C string.
pub(crate) unsafe fn seen(dirfd: c_int, path: *const c_char, how: How) -> Result<Seen, c_int> {
    match enter(|c| c.proc().0 / 1000) {
        // SAFETY: the caller's.
        Some(node) => unsafe { on(node, dirfd, path, how) },
        None => Ok(Seen::Asked(path)),
    }
}

/// What a thread of `node` means by `path`, relative to `dirfd`; or the error the call answers.
///
/// # Safety
/// `path` is null or a C string.
pub(crate) unsafe fn on(node: u32, dirfd: c_int, path: *const c_char, how: How) -> Result<Seen, c_int> {
    let Some(root) = root_of(node).filter(|_| !path.is_null()) else { return Ok(Seen::Asked(path)) };
    // SAFETY: the caller's.
    let mut bytes = unsafe { CStr::from_ptr(path) }.to_bytes();
    if bytes.is_empty() {
        return Ok(Seen::Asked(path));
    }
    // The node's path of the directory `bytes` starts from, if it does not name the whole.
    let from = match self_fd(bytes) {
        // The kernel follows its own link to what the descriptor is on.
        Some((_, b"")) if how.follow => return Ok(Seen::Asked(path)),
        Some((fd, rest)) if !rest.is_empty() => {
            bytes = &rest[rest.iter().position(|b| *b != b'/').unwrap_or(rest.len())..];
            Some(root.path_of(fd).ok_or(libc::ENOENT)?)
        }
        _ if bytes[0] != b'/' && dirfd != libc::AT_FDCWD => Some(root.path_of(dirfd).ok_or(libc::EBADF)?),
        _ => None,
    };
    let (mut out, floor);
    match &from {
        Some(from) => {
            let (holds, rest) = mounted(root, from.bytes());
            (out, floor) = (holds.prefix, holds.prefix.len);
            out.push(rest)?;
        }
        None => {
            let (holds, rest) = mounted(root, bytes);
            (out, floor, bytes) = (holds.prefix, holds.prefix.len, rest);
        }
    }
    resolve(&mut out, floor, bytes, how.follow)?;
    if kept(&out.bytes()[floor..]) {
        if how.change {
            return Err(libc::ENOENT);
        }
        let mut theirs = Buf::new();
        theirs.push(&out.bytes()[floor..])?;
        return Ok(Seen::Rooted(theirs));
    }
    if out.len == floor {
        out.push(b"/")?;
    }
    Ok(Seen::Rooted(out))
}

/// Whether a node with a root still sees the simulation's: [`machines`] but for `/sys`, which its root holds.
fn kept(path: &[u8]) -> bool {
    machines(path) && !(path == b"/sys" || path.starts_with(b"/sys/"))
}

/// Append `path` to `out`, whose first `floor` bytes are the root, as the kernel resolves under a `chroot`.
fn resolve(out: &mut Buf, floor: usize, path: &[u8], follow: bool) -> Result<(), c_int> {
    let mut todo = Buf::new();
    todo.push(path)?;
    if path.starts_with(b"/") {
        out.cut(floor);
    }
    let (mut at, mut links) = (0, 0);
    while at < todo.len {
        let left = &todo.bytes()[at..];
        let end = left.iter().position(|b| *b == b'/').unwrap_or(left.len());
        let slash = end < left.len();
        match &left[..end] {
            b"" | b"." => {}
            b".." if out.len == floor => {}
            b".." => {
                if !kept(&out.bytes()[floor..]) {
                    directory(out)?;
                }
                out.cut(out.bytes().iter().rposition(|b| *b == b'/').expect("under the root"));
            }
            name => {
                let above = out.len;
                out.push(b"/")?;
                out.push(name)?;
                if (slash || follow)
                    && !kept(&out.bytes()[floor..])
                    && let Some(mut to) = Buf::link(out.ptr())
                {
                    links += 1;
                    if links > 40 {
                        return Err(libc::ELOOP);
                    }
                    out.cut(if to.bytes().starts_with(b"/") { floor } else { above });
                    to.push(&todo.bytes()[at + end..])?;
                    (todo, at) = (to, 0);
                    continue;
                }
            }
        }
        at += end + 1;
    }
    // A trailing slash asks for a directory.
    if path.ends_with(b"/") || path.ends_with(b"/.") {
        out.push(b"/")?;
    }
    Ok(())
}

/// `..` leaves only a directory.
fn directory(path: &Buf) -> Result<(), c_int> {
    // SAFETY: zero is a valid `stat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    let flags = i64::from(libc::AT_SYMLINK_NOFOLLOW);
    let r = sys(libc::SYS_newfstatat, [i64::from(libc::AT_FDCWD), path.ptr() as i64, &raw mut st as i64, flags, 0, 0]);
    match r {
        0 if st.st_mode & libc::S_IFMT == libc::S_IFDIR => Ok(()),
        0 => Err(libc::ENOTDIR),
        e => Err(-e as c_int),
    }
}

/// The path a hook is to use in place of the one given, or the hook returns `$fail` with the error set.
macro_rules! seen_or {
    ($dirfd:expr, $path:expr, $how:expr, $fail:expr) => {
        // SAFETY: the caller's C string or null, as libc's contract.
        match unsafe { crate::paths::seen($dirfd, $path, $how) } {
            Ok(seen) => seen,
            Err(e) => {
                crate::raw::set_errno(e);
                return $fail;
            }
        }
    };
}
pub(crate) use seen_or;

// --- the path calls no other hook answers ---

#[unsafe(no_mangle)]
unsafe extern "C" fn access(path: *const c_char, mode: c_int) -> c_int {
    let seen = seen_or!(libc::AT_FDCWD, path, How::read(true), -1);
    errno_result(sys(libc::SYS_faccessat, [i64::from(libc::AT_FDCWD), seen.ptr() as i64, i64::from(mode), 0, 0, 0])) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn chmod(path: *const c_char, mode: mode_t) -> c_int {
    let seen = seen_or!(libc::AT_FDCWD, path, How::change(true), -1);
    errno_result(sys(libc::SYS_fchmodat, [i64::from(libc::AT_FDCWD), seen.ptr() as i64, i64::from(mode), 0, 0, 0])) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fchownat(dirfd: c_int, path: *const c_char, uid: uid_t, gid: gid_t, flags: c_int) -> c_int {
    let seen = seen_or!(dirfd, path, How::change(flags & libc::AT_SYMLINK_NOFOLLOW == 0), -1);
    let a = [i64::from(dirfd), seen.ptr() as i64, i64::from(uid), i64::from(gid), i64::from(flags), 0];
    errno_result(sys(libc::SYS_fchownat, a)) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn chown(path: *const c_char, uid: uid_t, gid: gid_t) -> c_int {
    // SAFETY: the caller's arguments.
    unsafe { fchownat(libc::AT_FDCWD, path, uid, gid, 0) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn lchown(path: *const c_char, uid: uid_t, gid: gid_t) -> c_int {
    // SAFETY: the caller's arguments.
    unsafe { fchownat(libc::AT_FDCWD, path, uid, gid, libc::AT_SYMLINK_NOFOLLOW) }
}

#[unsafe(no_mangle)]
pub(crate) unsafe extern "C" fn utimensat(dirfd: c_int, path: *const c_char, times: *const libc::timespec, flags: c_int) -> c_int {
    let seen = seen_or!(dirfd, path, How::change(flags & libc::AT_SYMLINK_NOFOLLOW == 0), -1);
    errno_result(sys(libc::SYS_utimensat, [i64::from(dirfd), seen.ptr() as i64, times as i64, i64::from(flags), 0, 0])) as c_int
}

/// A symlink the run made is a new file, whatever number the filesystem gave it.
#[unsafe(no_mangle)]
unsafe extern "C" fn symlinkat(target: *const c_char, dirfd: c_int, path: *const c_char) -> c_int {
    let seen = seen_or!(dirfd, path, How::change(false), -1);
    // SAFETY: the caller's C string, as libc's contract.
    let name = unsafe { CStr::from_ptr(seen.ptr()) };
    let r = sys(libc::SYS_symlinkat, [target as i64, i64::from(dirfd), seen.ptr() as i64, 0, 0, 0]);
    if r == 0 {
        enter(|_| made(dirfd, name, libc::AT_SYMLINK_NOFOLLOW));
    }
    errno_result(r) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn mknodat(dirfd: c_int, path: *const c_char, mode: mode_t, dev: dev_t) -> c_int {
    let seen = seen_or!(dirfd, path, How::change(false), -1);
    // SAFETY: the caller's C string, as libc's contract.
    let name = unsafe { CStr::from_ptr(seen.ptr()) };
    if enter(|_| parent(dirfd, name).is_some()) == Some(true) {
        unsimulated(format_args!("mknod on a simulated disk"));
    }
    let r = sys(libc::SYS_mknodat, [i64::from(dirfd), seen.ptr() as i64, i64::from(mode), dev as i64, 0, 0]);
    if r == 0 {
        enter(|_| made(dirfd, name, libc::AT_SYMLINK_NOFOLLOW));
    }
    errno_result(r) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn mknod(path: *const c_char, mode: mode_t, dev: dev_t) -> c_int {
    // SAFETY: the caller's arguments.
    unsafe { mknodat(libc::AT_FDCWD, path, mode, dev) }
}

/// Copy `said` out as `readlink(2)` does: cut to the room given, no nul.
unsafe fn hand_back(said: &[u8], out: *mut c_char, room: usize) -> usize {
    let n = said.len().min(room);
    // SAFETY: the caller's buffer of `room` bytes.
    unsafe { std::ptr::copy_nonoverlapping(said.as_ptr(), out.cast::<u8>(), n) };
    n
}

/// A node's own name for what `path` is, the root's being `/`.
fn named(path: &Buf) -> &[u8] {
    if path.len == 0 { b"/" } else { path.bytes() }
}

/// Without a root, a real path would tell the run's directory: refused.
#[unsafe(no_mangle)]
unsafe extern "C" fn readlink(path: *const c_char, out: *mut c_char, len: size_t) -> ssize_t {
    let at = |path: *const c_char| sys(libc::SYS_readlinkat, [i64::from(libc::AT_FDCWD), path as i64, out as i64, len as i64, 0, 0]);
    if !simulated() {
        return errno_result(at(path)) as ssize_t;
    }
    // SAFETY: the caller's C string, as libc's contract.
    if let Some(to) = crate::proc::link(unsafe { CStr::from_ptr(path) }.to_bytes()) {
        // SAFETY: the caller's buffer of `len` bytes.
        return unsafe { hand_back(to.as_bytes(), out, len) } as ssize_t;
    }
    let Some(root) = root() else {
        // A descriptor's path is the run's own, and the program's to use.
        // SAFETY: the caller's C string.
        if self_fd(unsafe { CStr::from_ptr(path) }.to_bytes()).is_some() {
            return errno_result(at(path)) as ssize_t;
        }
        unsimulated(format_args!("readlink"))
    };
    // SAFETY: the caller's C string, as libc's contract.
    if let Some((fd, b"")) = self_fd(unsafe { CStr::from_ptr(path) }.to_bytes()) {
        let Some(to) = root.path_of(fd) else {
            set_errno(libc::ENOENT);
            return -1;
        };
        // SAFETY: the caller's buffer of `len` bytes.
        return unsafe { hand_back(named(&to), out, len) } as ssize_t;
    }
    let seen = seen_or!(libc::AT_FDCWD, path, How::read(false), -1);
    // SAFETY: a C string.
    if unsafe { of_the_machine(seen.ptr()) } {
        set_errno(libc::ENOENT);
        return -1;
    }
    errno_result(at(seen.ptr())) as ssize_t
}

/// A path of `/proc` or `/sys` is not there, as for every other call (RocksDB asks of a device's). Without a root any other is refused: it would
/// tell the run's directory.
#[unsafe(no_mangle)]
unsafe extern "C" fn realpath(path: *const c_char, out: *mut c_char) -> *mut c_char {
    let null = std::ptr::null_mut();
    // SAFETY: the caller's C string, as libc's contract.
    if unsafe { of_the_machine(path) } {
        set_errno(libc::ENOENT);
        return null;
    }
    if !simulated() {
        static REAL: OnceLock<usize> = OnceLock::new();
        let real = *REAL.get_or_init(|| next(c"realpath") as usize);
        // SAFETY: libc's function of this name, with the caller's arguments.
        return unsafe { std::mem::transmute::<usize, unsafe extern "C" fn(*const c_char, *mut c_char) -> *mut c_char>(real)(path, out) };
    }
    let Some(root) = root() else {
        // As `getcwd` answers `.`: a relative path that exists stays as it was given (no link or `..` in it is followed here).
        // SAFETY: the caller's C string.
        let given = unsafe { CStr::from_ptr(path) }.to_bytes();
        if given.first() == Some(&b'/') || given.split(|c| *c == b'/').any(|part| part == b"..") {
            unsimulated(format_args!("realpath"));
        }
        let at = sys(libc::SYS_faccessat, [i64::from(libc::AT_FDCWD), path as i64, 0, 0, 0, 0]);
        if at != 0 {
            return errno_result(at) as usize as *mut c_char;
        }
        // SAFETY: as `realpath(3)`: the caller's `PATH_MAX` bytes, or ours for the caller to free.
        unsafe {
            let out = if out.is_null() { libc::malloc(PATH).cast::<c_char>() } else { out };
            let n = hand_back(given, out, PATH - 1);
            *out.add(n) = 0;
            return out;
        }
    };
    let seen = seen_or!(libc::AT_FDCWD, path, How::read(true), null);
    // SAFETY: a C string.
    if unsafe { of_the_machine(seen.ptr()) } {
        set_errno(libc::ENOENT);
        return null;
    }
    let fd = sys(libc::SYS_openat, [i64::from(libc::AT_FDCWD), seen.ptr() as i64, i64::from(libc::O_PATH | libc::O_CLOEXEC), 0, 0, 0]);
    if fd < 0 {
        return errno_result(fd) as usize as *mut c_char;
    }
    let found = root.path_of(fd as c_int).expect("just opened");
    sys(libc::SYS_close, [fd, 0, 0, 0, 0, 0]);
    // SAFETY: as `realpath(3)`: the caller's `PATH_MAX` bytes, or ours for the caller to free.
    unsafe {
        let out = if out.is_null() { libc::malloc(PATH).cast::<c_char>() } else { out };
        let n = hand_back(named(&found), out, PATH - 1);
        *out.add(n) = 0;
        out
    }
}

/// A node with a root has no file to watch: the call fails, as on a system without inotify, and its caller has to ask instead.
#[unsafe(no_mangle)]
unsafe extern "C" fn inotify_add_watch(fd: c_int, path: *const c_char, mask: u32) -> c_int {
    if rooted() {
        set_errno(libc::ENOSYS);
        return -1;
    }
    errno_result(sys(libc::SYS_inotify_add_watch, [i64::from(fd), path as i64, i64::from(mask), 0, 0, 0])) as c_int
}

/// libc's function, unless the calling thread's node has a root: what it does with a path is not resolved under it.
macro_rules! unrooted_only {
    ($($name:ident)*) => {
        $(
            /// Every argument of these calls is an integer register or unused, so passing six registers on passes the call on.
            #[unsafe(no_mangle)]
            unsafe extern "C" fn $name(a: usize, b: usize, c: usize, d: usize, e: usize, f: usize) -> usize {
                if rooted() {
                    unsimulated(format_args!(concat!(stringify!($name), " on a node with a root")));
                }
                static REAL: OnceLock<usize> = OnceLock::new();
                let real = *REAL.get_or_init(|| next(&CString::new(stringify!($name)).expect("a name")) as usize);
                // SAFETY: libc's function of this name, with the caller's arguments.
                unsafe { std::mem::transmute::<usize, unsafe extern "C" fn(usize, usize, usize, usize, usize, usize) -> usize>(real)(a, b, c, d, e, f) }
            }
        )*
        /// Referring to them puts them in every binary that simulates.
        pub(crate) fn assert_linked() {
            std::hint::black_box([
                $($name as *const ()),*,
                access as *const (), chmod as *const (), chown as *const (), lchown as *const (), fchownat as *const (),
                utimensat as *const (), mknod as *const (), mknodat as *const (), symlinkat as *const (), readlink as *const (), realpath as *const (),
                inotify_add_watch as *const (),
            ]);
        }
    };
}

unrooted_only!(faccessat eaccess euidaccess fchmodat readlinkat truncate truncate64 creat creat64 mkfifo mkfifoat utime utimes lutimes
    futimesat statfs statfs64 getxattr lgetxattr listxattr llistxattr removexattr lremovexattr scandir scandir64 ftw nftw mkstemp mkstemp64 mkostemp
    mkostemps mkstemps mkdtemp freopen freopen64 remove pathconf canonicalize_file_name __open_2 __open64_2 __openat_2
    __openat64_2 __realpath_chk __readlink_chk name_to_handle_at acct);
