//! What a machine has besides files: the few things a daemon asks of its kernel, each backed by the node's root ([`crate::set_root`]).
//!
//! * **cgroups** are its directories under `/sys/fs/cgroup`. As cgroupfs, `rmdir` takes one with its control files, not one with a child.
//! * **Programs** are its executable files. One that is spawned runs to its end, outside the simulation, before the spawn returns: its output
//!   is waiting, and no wait for it can depend on the machine this runs on.
//! * **A pinned BPF map** is a file holding its type, key size, value size and entries, four `u32`s. Updates and deletes succeed and keep
//!   nothing: there is no program here to read them.
//! * **An interface** is its `/sys/class/net/<name>/ifindex`.
//! * **A process's memory map** is what [`crate::set_maps`] last said; its pagemap says no page is private.
use crate::paths::{self, How, Seen};
use crate::raw::{self, errno_result, set_errno};
use crate::sched::{enter, simulated};
use libc::{c_char, c_int, c_long, c_uint, pid_t};
use std::ffi::CStr;
use std::sync::OnceLock;

fn sys(n: i64, a: [i64; 6]) -> i64 {
    // SAFETY: every caller passes its own live buffers, or its caller's under libc's contract.
    unsafe { raw::syscall(n, a) }
}

fn open(path: *const c_char, flags: c_int) -> c_int {
    sys(libc::SYS_openat, [i64::from(libc::AT_FDCWD), path as i64, i64::from(flags | libc::O_CLOEXEC), 0, 0, 0]) as c_int
}

fn close(fd: c_int) {
    sys(libc::SYS_close, [i64::from(fd), 0, 0, 0, 0, 0]);
}

/// Each entry of the directory `fd` is open on, but `.` and `..`: its name and type.
fn entries(fd: c_int, mut see: impl FnMut(&CStr, u8)) {
    let mut buf = [0u64; 512];
    loop {
        let n = sys(libc::SYS_getdents64, [i64::from(fd), buf.as_mut_ptr() as i64, size_of_val(&buf) as i64, 0, 0, 0]);
        if n <= 0 {
            return;
        }
        let mut at = 0;
        while at < n as usize {
            // SAFETY: the kernel wrote whole records, each aligned and `d_reclen` long, up to `n`.
            let entry = unsafe { &*buf.as_ptr().cast::<u8>().add(at).cast::<libc::dirent64>() };
            // SAFETY: a record's name is a C string.
            let name = unsafe { CStr::from_ptr(entry.d_name.as_ptr()) };
            if name != c"." && name != c".." {
                see(name, entry.d_type);
            }
            at += usize::from(entry.d_reclen);
        }
    }
}

/// Before `rmdir` of `seen`: a cgroup with no child goes with its control files.
pub(crate) fn drop_control_files(seen: &Seen) {
    if !paths::below(seen).is_some_and(|p| p.starts_with(b"/sys/fs/cgroup/")) {
        return;
    }
    let fd = open(seen.ptr(), libc::O_RDONLY | libc::O_DIRECTORY);
    if fd < 0 {
        return;
    }
    let mut child = false;
    entries(fd, |_, kind| child |= kind == libc::DT_DIR);
    if !child {
        // Removing shifts the listing: go again until it is empty.
        let mut left = true;
        while left {
            left = false;
            sys(libc::SYS_lseek, [i64::from(fd), 0, i64::from(libc::SEEK_SET), 0, 0, 0]);
            entries(fd, |name, _| left |= sys(libc::SYS_unlinkat, [i64::from(fd), name.as_ptr() as i64, 0, 0, 0, 0]) == 0);
        }
    }
    close(fd);
}

type Spawn = unsafe extern "C" fn(*mut pid_t, *const c_char, usize, usize, usize, usize) -> c_int;

fn real_spawn() -> Spawn {
    static REAL: OnceLock<usize> = OnceLock::new();
    let real = *REAL.get_or_init(|| crate::hooks::next(c"posix_spawnp") as usize);
    // SAFETY: libc exports the name with this signature.
    unsafe { std::mem::transmute::<usize, Spawn>(real) }
}

/// A simulated machine holds the programs in its root; any other answers as a file that is not there. A [`crate::exec`] process is the world's
/// to make.
#[unsafe(no_mangle)]
unsafe extern "C" fn posix_spawnp(pid: *mut pid_t, file: *const c_char, actions: usize, attr: usize, argv: usize, envp: usize) -> c_int {
    if !simulated() {
        // SAFETY: the caller's arguments.
        return unsafe { real_spawn()(pid, file, actions, attr, argv, envp) };
    }
    // SAFETY: the caller's C string, as libc's contract.
    let named = unsafe { CStr::from_ptr(file) }.to_bytes();
    // SAFETY: as above.
    let program = named.contains(&b'/').then(|| unsafe { paths::seen(libc::AT_FDCWD, file, How::read(true)) }.ok()).flatten();
    let Some(program) = program.as_ref().and_then(paths::real_of) else { return libc::ENOENT };
    if sys(libc::SYS_faccessat, [i64::from(libc::AT_FDCWD), program.ptr() as i64, i64::from(libc::X_OK), 0, 0, 0]) != 0 {
        return libc::ENOENT;
    }
    // SAFETY: the caller's arguments but the path, which lives across the call.
    let r = unsafe { real_spawn()(pid, program.ptr(), actions, attr, argv, envp) };
    if r == 0 {
        // SAFETY: zero is a valid `siginfo_t`; the spawn wrote `pid`.
        let (mut info, child) = unsafe { (std::mem::zeroed::<libc::siginfo_t>(), *pid) };
        let flags = i64::from(libc::WEXITED | libc::WNOWAIT);
        let waited = sys(libc::SYS_waitid, [i64::from(libc::P_PID), i64::from(child), &raw mut info as i64, flags, 0, 0]);
        assert_eq!(waited, 0, "a child just spawned can be waited for");
    }
    r
}

/// Only for a child that has ended: any other wait is one the scheduler cannot see.
#[unsafe(no_mangle)]
unsafe extern "C" fn waitpid(pid: pid_t, status: *mut c_int, options: c_int) -> pid_t {
    let flags = if simulated() { options | libc::WNOHANG } else { options };
    let r = sys(libc::SYS_wait4, [i64::from(pid), status as i64, i64::from(flags), 0, 0, 0]);
    if r == 0 && flags != options {
        crate::hooks::unsimulated(format_args!("waitpid for a process that has not ended"));
    }
    errno_result(r) as pid_t
}

#[unsafe(no_mangle)]
unsafe extern "C" fn if_nametoindex(name: *const c_char) -> c_uint {
    // SAFETY: the caller's C string, as libc's contract.
    let name = unsafe { CStr::from_ptr(name) };
    if !simulated() {
        static REAL: OnceLock<usize> = OnceLock::new();
        let real = *REAL.get_or_init(|| crate::hooks::next(c"if_nametoindex") as usize);
        // SAFETY: libc's function of this name.
        return unsafe { std::mem::transmute::<usize, unsafe extern "C" fn(*const c_char) -> c_uint>(real)(name.as_ptr()) };
    }
    let path = format!("/sys/class/net/{}/ifindex\0", name.to_string_lossy());
    let index = std::fs::read_to_string(&path[..path.len() - 1]).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0);
    if index == 0 {
        set_errno(libc::ENODEV);
    }
    index
}

const BPF_MAP_UPDATE_ELEM: c_long = 2;
const BPF_MAP_DELETE_ELEM: c_long = 3;
const BPF_OBJ_GET: c_long = 7;
const BPF_OBJ_GET_INFO_BY_FD: c_long = 15;

/// `bpf(2)` of a simulated thread.
///
/// # Safety
/// `attr` is the command's `union bpf_attr`, as the call's contract.
pub(crate) unsafe fn bpf(cmd: c_long, attr: *const u64) -> c_long {
    let r = match cmd {
        BPF_MAP_UPDATE_ELEM | BPF_MAP_DELETE_ELEM => 0,
        BPF_OBJ_GET => {
            // SAFETY: the union starts with the path's address.
            let path = unsafe { *attr } as *const c_char;
            // SAFETY: the caller's C string.
            match unsafe { paths::seen(libc::AT_FDCWD, path, How::read(true)) } {
                Ok(seen) => i64::from(open(seen.ptr(), libc::O_RDONLY)),
                Err(e) => i64::from(-e),
            }
        }
        BPF_OBJ_GET_INFO_BY_FD => {
            // SAFETY: the union holds the descriptor and the info's length in its first word, the info's address in its second.
            let (fd, len, info) = unsafe { (*attr as u32, (*attr >> 32) as usize, *attr.add(1) as *mut u8) };
            let mut shape = [0u32; 4];
            let read = sys(libc::SYS_pread64, [i64::from(fd), shape.as_mut_ptr() as i64, 16, 0, 0, 0]);
            // `struct bpf_map_info` begins: type, id, key_size, value_size, max_entries.
            let [kind, key, value, entries] = shape;
            let head = [kind, 1, key, value, entries];
            if read == 16 && len >= size_of_val(&head) {
                // SAFETY: `len` bytes at `info`, the caller's, zeroed by it.
                unsafe { std::ptr::copy_nonoverlapping(head.as_ptr().cast::<u8>(), info, size_of_val(&head)) };
                0
            } else {
                i64::from(-libc::EINVAL)
            }
        }
        _ => crate::hooks::unsimulated(format_args!("bpf command {cmd}")),
    };
    enter(|c| c.preempt(crate::sched::Event::Open, cmd as u64));
    errno_result(r)
}

pub(crate) fn assert_linked() {
    let ours = [
        (posix_spawnp as *const () as usize, libc::posix_spawnp as *const () as usize, "posix_spawnp"),
        (waitpid as *const () as usize, libc::waitpid as *const () as usize, "waitpid"),
        (if_nametoindex as *const () as usize, libc::if_nametoindex as *const () as usize, "if_nametoindex"),
    ];
    for (here, there, name) in ours {
        assert_eq!(here, there, "{name} still reaches libc");
    }
}
