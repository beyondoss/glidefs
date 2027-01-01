//! libc, as the code under simulation sees it.
//!
//! These symbols are defined in the binary, so the static linker binds every Rust crate's call to them instead of libc's. A thread that is not
//! simulated, and the simulator itself, go straight to the kernel. [`assert_linked`] fails the run if a call would still reach libc.
#![allow(clippy::missing_safety_doc)]
use crate::{hooks_fs, hooks_net, node, pids};
use crate::raw::{self, errno_result, set_errno};
use crate::sched::{self, Event, PID_BASE, Wait, Woke, door, door_of, enter, simulated};
use libc::{c_char, c_int, c_long, c_void, clockid_t, epoll_event, pthread_attr_t, pthread_t, size_t, ssize_t, timespec};
use std::ffi::{CStr, CString};
use std::sync::OnceLock;
use std::sync::atomic::AtomicU32;

pub(crate) fn ns(t: &timespec) -> u64 {
    (t.tv_sec as u64).saturating_mul(1_000_000_000).saturating_add(t.tv_nsec as u64)
}

fn timespec_of(ns: i64) -> timespec {
    timespec { tv_sec: ns.div_euclid(1_000_000_000), tv_nsec: ns.rem_euclid(1_000_000_000) }
}

// --- time ---

#[unsafe(no_mangle)]
unsafe extern "C" fn clock_gettime(clock: clockid_t, out: *mut timespec) -> c_int {
    let t = enter(|c| match clock {
        libc::CLOCK_REALTIME | libc::CLOCK_REALTIME_COARSE => c.wall(),
        _ => c.monotonic() as i64,
    });
    door(|say| say(format_args!("clock_gettime {clock} = {t:?}")));
    match t {
        // SAFETY: the caller's pointer, as libc's contract.
        Some(t) => unsafe { *out = timespec_of(t) },
        // SAFETY: the caller's arguments, unchanged.
        None => return errno_result(unsafe { raw::syscall(libc::SYS_clock_gettime, [i64::from(clock), out as i64, 0, 0, 0, 0]) }) as c_int,
    }
    0
}

#[unsafe(no_mangle)]
unsafe extern "C" fn clock_nanosleep(clock: clockid_t, flags: c_int, req: *const timespec, rem: *mut timespec) -> c_int {
    let slept = enter(|c| {
        if clock == libc::CLOCK_REALTIME && flags & libc::TIMER_ABSTIME != 0 {
            unsimulated(format_args!("a sleep until a wall-clock time"));
        }
        // SAFETY: the caller's pointer, as libc's contract.
        let t = ns(unsafe { &*req });
        let deadline = if flags & libc::TIMER_ABSTIME != 0 { c.from_monotonic(t) } else { c.now().saturating_add(t) };
        c.block(Wait::Sleep, Some(deadline));
    });
    if slept.is_none() {
        // SAFETY: the caller's arguments, unchanged. This function returns the error itself, not through errno.
        return -unsafe { raw::syscall(libc::SYS_clock_nanosleep, [i64::from(clock), i64::from(flags), req as i64, rem as i64, 0, 0]) } as c_int;
    }
    0
}

#[unsafe(no_mangle)]
unsafe extern "C" fn nanosleep(req: *const timespec, rem: *mut timespec) -> c_int {
    // SAFETY: the caller's arguments, unchanged.
    let e = unsafe { clock_nanosleep(libc::CLOCK_MONOTONIC, 0, req, rem) };
    if e == 0 {
        return 0;
    }
    set_errno(e);
    -1
}

/// The two older names for the wall clock: vendored C asks by them.
#[unsafe(no_mangle)]
unsafe extern "C" fn time(out: *mut libc::time_t) -> libc::time_t {
    let t = match enter(|c| c.wall().div_euclid(1_000_000_000)) {
        Some(t) => t,
        // SAFETY: no pointers.
        None => unsafe { raw::syscall(libc::SYS_time, [0; 6]) },
    };
    door(|say| say(format_args!("time = {t}")));
    if !out.is_null() {
        // SAFETY: the caller's pointer, as libc's contract.
        unsafe { *out = t };
    }
    t
}

#[unsafe(no_mangle)]
unsafe extern "C" fn gettimeofday(out: *mut libc::timeval, zone: *mut c_void) -> c_int {
    match enter(|c| c.wall()) {
        Some(t) => {
            let tv = libc::timeval { tv_sec: t.div_euclid(1_000_000_000), tv_usec: t.rem_euclid(1_000_000_000) / 1_000 };
            // SAFETY: the caller's pointer, as libc's contract.
            unsafe { *out = tv };
            0
        }
        // SAFETY: the caller's arguments, unchanged.
        None => errno_result(unsafe { raw::syscall(libc::SYS_gettimeofday, [out as i64, zone as i64, 0, 0, 0, 0]) }) as c_int,
    }
}

// --- entropy ---

#[unsafe(no_mangle)]
unsafe extern "C" fn getrandom(buf: *mut c_void, len: size_t, flags: libc::c_uint) -> ssize_t {
    // SAFETY: the caller's buffer, as libc's contract.
    let filled = enter(|c| c.fill(unsafe { std::slice::from_raw_parts_mut(buf.cast::<u8>(), len) }));
    // SAFETY: just filled.
    door(|say| say(format_args!("getrandom {len} = {:x}", digest(unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), len) }))));
    match filled {
        Some(()) => len as ssize_t,
        // SAFETY: the caller's arguments, unchanged.
        None => errno_result(unsafe { raw::syscall(libc::SYS_getrandom, [buf as i64, len as i64, i64::from(flags), 0, 0, 0]) }) as ssize_t,
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn getentropy(buf: *mut c_void, len: size_t) -> c_int {
    // SAFETY: the caller's buffer, as libc's contract.
    if unsafe { getrandom(buf, len, 0) } == len as ssize_t { 0 } else { -1 }
}

/// `std::random_device`, which libstdc++ feeds from the processor where no hook sees: RocksDB names its sessions by it.
#[unsafe(export_name = "_ZNSt13random_device9_M_getvalEv")]
unsafe extern "C" fn random_device_getval(this: *mut c_void) -> libc::c_uint {
    let mut bytes = [0; 4];
    if enter(|c| c.fill(&mut bytes)).is_some() {
        return libc::c_uint::from_le_bytes(bytes);
    }
    static REAL: OnceLock<usize> = OnceLock::new();
    let real = *REAL.get_or_init(|| next(c"_ZNSt13random_device9_M_getvalEv") as usize);
    // SAFETY: libstdc++'s function of this name, with the caller's object.
    unsafe { std::mem::transmute::<usize, unsafe extern "C" fn(*mut c_void) -> libc::c_uint>(real)(this) }
}

// --- threads ---

type Start = extern "C" fn(*mut c_void) -> *mut c_void;
type PthreadCreate = unsafe extern "C" fn(*mut pthread_t, *const pthread_attr_t, Start, *mut c_void) -> c_int;
type PthreadJoin = unsafe extern "C" fn(pthread_t, *mut *mut c_void) -> c_int;

type PthreadSetname = unsafe extern "C" fn(pthread_t, *const c_char) -> c_int;

struct Libc {
    create: PthreadCreate,
    join: PthreadJoin,
    setname: PthreadSetname,
    /// Its destructor runs after the thread's Rust thread-locals are gone (glibc runs `__cxa_thread_atexit` destructors first).
    exit_key: libc::pthread_key_t,
}

/// The function `name` as libc defines it, past ours.
pub(crate) fn next(name: &CStr) -> *mut c_void {
    // SAFETY: a C string.
    let p = unsafe { libc::dlsym(libc::RTLD_NEXT, name.as_ptr()) };
    assert!(!p.is_null(), "libc has no {name:?}");
    p
}

/// [`next`] of one version of `name`.
pub(crate) fn next_versioned(name: &CStr, version: &CStr) -> *mut c_void {
    // SAFETY: two C strings.
    let p = unsafe { libc::dlvsym(libc::RTLD_NEXT, name.as_ptr(), version.as_ptr()) };
    assert!(!p.is_null(), "libc has no {name:?} {version:?}");
    p
}

fn real() -> &'static Libc {
    static REAL: OnceLock<Libc> = OnceLock::new();
    REAL.get_or_init(|| {
        // Other keys' destructors (C++ libraries have them) lock and free, so the thread stays simulated until the last round of them.
        extern "C" fn at_exit(rounds: *mut c_void) {
            match rounds.addr() {
                1 => sched::dying(),
                // SAFETY: this process's key.
                n => drop(unsafe { libc::pthread_setspecific(real().exit_key, std::ptr::without_provenance(n - 1)) }),
            }
        }
        // SAFETY: libc exports these names with these signatures.
        unsafe {
            let mut exit_key = 0;
            assert_eq!(libc::pthread_key_create(&raw mut exit_key, Some(std::mem::transmute::<extern "C" fn(*mut c_void), unsafe extern "C" fn(*mut c_void)>(at_exit))), 0);
            Libc {
                create: std::mem::transmute::<*mut c_void, PthreadCreate>(next(c"pthread_create")),
                join: std::mem::transmute::<*mut c_void, PthreadJoin>(next(c"pthread_join")),
                setname: std::mem::transmute::<*mut c_void, PthreadSetname>(next(c"pthread_setname_np")),
                exit_key,
            }
        }
    })
}

/// `PTHREAD_DESTRUCTOR_ITERATIONS`.
const DESTRUCTOR_ROUNDS: usize = 4;

struct Birth {
    me: usize,
    baton: &'static AtomicU32,
    start: Start,
    arg: *mut c_void,
}

extern "C" fn born(b: *mut c_void) -> *mut c_void {
    // SAFETY: the box `pthread_create` below leaked for this thread.
    let b = unsafe { Box::from_raw(b.cast::<Birth>()) };
    let (start, arg) = (b.start, b.arg);
    sched::newborn(b.me, b.baton);
    // SAFETY: a key this process created; any non-null value arms its destructor.
    unsafe { libc::pthread_setspecific(real().exit_key, std::ptr::without_provenance(DESTRUCTOR_ROUNDS)) };
    start(arg)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_create(out: *mut pthread_t, attr: *const pthread_attr_t, start: Start, arg: *mut c_void) -> c_int {
    let real = real();
    enter(|c| {
        let me = c.conceive();
        let b = Box::into_raw(Box::new(Birth { me, baton: sched::baton_of(me), start, arg }));
        // SAFETY: the caller's arguments with our trampoline, which consumes the box.
        let e = unsafe { (real.create)(out, attr, born, b.cast()) };
        if e != 0 {
            // SAFETY: the thread that would have taken the box does not exist.
            drop(unsafe { Box::from_raw(b) });
            c.miscarry();
            return e;
        }
        // SAFETY: written by a successful create.
        c.born(me, unsafe { *out });
        // Where the closure lies on the heap, and the new stack.
        c.saw(arg as u64);
        // SAFETY: written by a successful create.
        c.saw(unsafe { *out });
        // Where the closure to run lies on the heap: two runs whose allocations differ part here.
        door_of(c, format_args!("pthread_create {me} arg {arg:p}"));
        c.preempt(Event::Spawn, me as u64);
        0
    })
    // SAFETY: the caller's arguments, unchanged.
    .unwrap_or_else(|| unsafe { (real.create)(out, attr, start, arg) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_join(t: pthread_t, out: *mut *mut c_void) -> c_int {
    let real = real();
    enter(|c| {
        if let Some(i) = c.thread_of(t) {
            c.join(i);
        }
    });
    // SAFETY: the caller's arguments, unchanged. A simulated thread that has exited is past its last hook, so this returns at once.
    unsafe { (real.join)(t, out) }
}

/// The name a verdict and a trace print for a thread.
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_setname_np(t: pthread_t, name: *const c_char) -> c_int {
    let real = real();
    enter(|c| {
        if let Some(i) = c.thread_of(t) {
            // SAFETY: the caller's C string, as libc's contract.
            c.set_name(i, unsafe { CStr::from_ptr(name) }.to_bytes());
        }
    });
    // SAFETY: the caller's arguments, unchanged.
    unsafe { (real.setname)(t, name) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn prctl(option: c_int, a: c_long, b: c_long, c: c_long, d: c_long) -> c_int {
    if option == libc::PR_SET_NAME {
        // SAFETY: `PR_SET_NAME`'s argument is a C string.
        enter(|ctx| ctx.set_name(ctx.me, unsafe { CStr::from_ptr(a as *const c_char) }.to_bytes()));
    }
    // SAFETY: the caller's arguments, unchanged.
    errno_result(unsafe { raw::syscall(libc::SYS_prctl, [i64::from(option), a, b, c, d, 0]) }) as c_int
}

#[unsafe(no_mangle)]
extern "C" fn sched_yield() -> c_int {
    if enter(|c| c.yield_now()).is_none() {
        raw::yield_cpu();
    }
    0
}

/// A thread's number in the simulation: the kernel's differs from run to run.
#[unsafe(no_mangle)]
extern "C" fn gettid() -> libc::pid_t {
    enter(|c| 1000 + c.me as libc::pid_t).unwrap_or_else(|| raw::tid() as libc::pid_t)
}

#[unsafe(no_mangle)]
extern "C" fn sched_getcpu() -> c_int {
    if simulated() {
        return 0;
    }
    let mut cpu: libc::c_uint = 0;
    // SAFETY: a local to fill and nothing else asked.
    unsafe { raw::syscall(libc::SYS_getcpu, [&raw mut cpu as i64, 0, 0, 0, 0, 0]) };
    cpu as c_int
}

/// How libstdc++ counts processors.
#[unsafe(no_mangle)]
unsafe extern "C" fn get_nprocs() -> c_int {
    // SAFETY: no pointers.
    unsafe { sysconf(libc::_SC_NPROCESSORS_ONLN) as c_int }
}

/// A fixed machine: what a program sizes its pools by.
#[unsafe(no_mangle)]
unsafe extern "C" fn sched_getaffinity(pid: libc::pid_t, size: size_t, set: *mut libc::cpu_set_t) -> c_int {
    let fixed = enter(|_| {
        // SAFETY: the caller's set of `size` bytes, as libc's contract.
        unsafe {
            std::ptr::write_bytes(set.cast::<u8>(), 0, size);
            *set.cast::<u8>() = 0b1111;
        }
    });
    if fixed.is_some() {
        return 0;
    }
    // SAFETY: the caller's arguments, unchanged.
    let r = errno_result(unsafe { raw::syscall(libc::SYS_sched_getaffinity, [i64::from(pid), size as i64, set as i64, 0, 0, 0]) });
    if r < 0 { -1 } else { 0 }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn usleep(us: libc::useconds_t) -> c_int {
    let t = timespec_of(i64::from(us) * 1_000);
    // SAFETY: a live time and nothing to fill.
    unsafe { nanosleep(&t, std::ptr::null_mut()) }
}

// --- facts of the machine ---
//
// What a run may learn from the machine is simulated, constant or refused. These two are libc's answers that differ between two plays of a seed, or
// between machines.

#[unsafe(no_mangle)]
extern "C" fn getpid() -> libc::pid_t {
    // SAFETY: no arguments.
    enter(|c| PID_BASE + c.proc().0 as libc::pid_t).unwrap_or_else(|| unsafe { raw::syscall(libc::SYS_getpid, [0; 6]) } as libc::pid_t)
}

/// The machine `sched_getaffinity` describes, with 16 GiB of memory, all of it free.
#[unsafe(no_mangle)]
unsafe extern "C" fn sysconf(name: c_int) -> c_long {
    if simulated() {
        match name {
            libc::_SC_NPROCESSORS_CONF | libc::_SC_NPROCESSORS_ONLN => return 4,
            libc::_SC_PHYS_PAGES | libc::_SC_AVPHYS_PAGES => return 1 << 22,
            _ => {}
        }
    }
    static REAL: OnceLock<usize> = OnceLock::new();
    let real = *REAL.get_or_init(|| next(c"sysconf") as usize);
    // SAFETY: libc's function of this name, with the caller's argument.
    unsafe { std::mem::transmute::<usize, unsafe extern "C" fn(c_int) -> c_long>(real)(name) }
}

// --- sleeping and waking ---

/// `syscall(2)` is variadic; every argument here is an integer register, so a fixed list reads the same call (an argument not passed is never used).
/// A simulated thread may make only the calls named here: any other number is a door the simulation does not watch.
#[unsafe(no_mangle)]
unsafe extern "C" fn syscall(n: c_long, a: c_long, b: c_long, c: c_long, d: c_long, e: c_long, f: c_long) -> c_long {
    if n == libc::SYS_gettid {
        return c_long::from(gettid());
    }
    // A kernel built without io_uring (`CONFIG_IO_URING=n`). Every GlideFS router with the `ublk` transport holds a ublk server, which probes for
    // the rings and starts its workers; refused, they serve nothing, and the simulator drives the zero-copy device's steps itself.
    if n == libc::SYS_io_uring_setup && simulated() {
        return errno_result(-i64::from(libc::ENOSYS));
    }
    if n == libc::SYS_bpf && simulated() {
        // SAFETY: the caller's command and its attributes.
        return unsafe { node::bpf(a, b as *const u64) };
    }
    if n == libc::SYS_utimensat {
        // The `filetime` crate's way, a descriptor and no path among them. A file's times read as one constant, so what it sets is never seen.
        // SAFETY: the caller's arguments, unchanged.
        return c_long::from(unsafe { crate::paths::utimensat(a as c_int, b as *const c_char, c as *const timespec, d as c_int) });
    }
    // The file calls std and rustix make this way, all [`hooks_fs::by_number`]'s.
    let files = [
        libc::SYS_fcntl, libc::SYS_statx, libc::SYS_renameat2, libc::SYS_copy_file_range, libc::SYS_sendfile, libc::SYS_splice,
        libc::SYS_openat2, libc::SYS_name_to_handle_at, libc::SYS_open_by_handle_at, libc::SYS_preadv2, libc::SYS_pwritev2, libc::SYS_syncfs, libc::SYS_eventfd2, libc::SYS_capget, libc::SYS_fchmod, libc::SYS_fchmodat,
        libc::SYS_fchown, libc::SYS_memfd_create, libc::SYS_openat, libc::SYS_getdents64,
    ];
    if let Some(r) = pids::by_number(n, [a, b, c, d]) {
        return r;
    }
    if simulated() && ![libc::SYS_futex, libc::SYS_futex_waitv, libc::SYS_getrandom].contains(&n) && !files.contains(&n) {
        unsimulated(format_args!("syscall number {n}"));
    }
    if n == libc::SYS_futex {
        // SAFETY: the futex contract the caller follows.
        if let Some(r) = enter(|ctx| unsafe { futex(ctx, a, b as c_int, c as u32, d as *const timespec, f as u32) }) {
            return errno_result(r);
        }
    }
    if n == libc::SYS_futex_waitv
        && let Some(r) = enter(|ctx| {
            if d != 0 {
                unsimulated(format_args!("a futex_waitv with a deadline"));
            }
            // SAFETY: the call's contract: `b` entries at `a`, each naming a live, aligned word.
            let words = unsafe { std::slice::from_raw_parts(a as *const sched::Waitv, b as usize) };
            // SAFETY: as above.
            let changed = || words.iter().position(|w| unsafe { std::ptr::read_volatile(w.uaddr as *const u32) } != w.val as u32);
            if changed().is_some() {
                return i64::from(-libc::EAGAIN);
            }
            ctx.block(Wait::AnyFutex(a as usize, b as usize), None);
            // The first that was changed stands for the one that was woken.
            changed().unwrap_or(0) as i64
        })
    {
        return errno_result(r);
    }
    if n == libc::SYS_getrandom {
        // SAFETY: the caller's arguments, unchanged.
        return unsafe { getrandom(a as *mut c_void, b as size_t, c as libc::c_uint) } as c_long;
    }
    if let Some(r) = hooks_fs::by_number(n, [a, b, c, d, e, f]) {
        return c_long::from(r);
    }
    // SAFETY: the caller's arguments, unchanged.
    errno_result(unsafe { raw::syscall(n, [a, b, c, d, e, f]) })
}

/// The kernel's answer, negative errno included.
unsafe fn futex(ctx: &mut sched::Ctx, addr: c_long, op: c_int, val: u32, timeout: *const timespec, bits: u32) -> i64 {
    let key = Wait::Futex(crate::hooks_fs::futex_key(addr as usize, op & libc::FUTEX_PRIVATE_FLAG != 0));
    let bitset = matches!(op & libc::FUTEX_CMD_MASK, libc::FUTEX_WAIT_BITSET | libc::FUTEX_WAKE_BITSET);
    if bitset && bits != u32::MAX {
        unsimulated(format_args!("a futex with a bitset"));
    }
    if op & libc::FUTEX_CLOCK_REALTIME != 0 && !timeout.is_null() {
        unsimulated(format_args!("a futex with a wall-clock deadline"));
    }
    match op & !(libc::FUTEX_PRIVATE_FLAG | libc::FUTEX_CLOCK_REALTIME) {
        cmd @ (libc::FUTEX_WAIT | libc::FUTEX_WAIT_BITSET) => {
            // SAFETY: a live, aligned word, as the futex contract. Nobody else runs, so the check and the sleep are one step, as in the kernel.
            if unsafe { std::ptr::read_volatile(addr as *const u32) } != val {
                return i64::from(-libc::EAGAIN);
            }
            // SAFETY: null or the caller's timespec.
            let deadline = unsafe { timeout.as_ref() }.map(|t| match cmd {
                libc::FUTEX_WAIT => ctx.now().saturating_add(ns(t)),
                _ => ctx.from_monotonic(ns(t)),
            });
            match ctx.block(key, deadline) {
                Woke::Signaled => 0,
                Woke::TimedOut => i64::from(-libc::ETIMEDOUT),
            }
        }
        libc::FUTEX_WAKE | libc::FUTEX_WAKE_BITSET => {
            let woken = ctx.wake(key, val as usize);
            door_of(ctx, format_args!("futex wake {addr:#x} {val}"));
            ctx.preempt(Event::FutexWake, woken as u64);
            woken as i64
        }
        other => unsimulated(format_args!("futex op {other}")),
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn epoll_wait(ep: c_int, events: *mut epoll_event, max: c_int, timeout_ms: c_int) -> c_int {
    // SAFETY: the caller's arguments, with a given timeout.
    let poll = |ms: c_int| unsafe { raw::syscall(libc::SYS_epoll_wait, [i64::from(ep), events as i64, i64::from(max), i64::from(ms), 0, 0]) };
    let r = enter(|c| {
        let deadline = (timeout_ms >= 0).then(|| c.now().saturating_add(timeout_ms as u64 * 1_000_000));
        loop {
            let arrives = hooks_net::deliver(c);
            let r = poll(0);
            if r != 0 || timeout_ms == 0 || deadline.is_some_and(|d| d <= c.now()) {
                return r;
            }
            c.block(Wait::Epoll, [deadline, arrives].into_iter().flatten().min());
        }
    });
    door(|say| say(format_args!("epoll_wait {ep} {timeout_ms} = {r:?}")));
    errno_result(r.unwrap_or_else(|| poll(timeout_ms))) as c_int
}

/// As `epoll_wait`, for a `poll` or `ppoll` of a few descriptors, until `within` from now. None: not a simulated thread's.
///
/// # Safety
/// `fds` holds `n` entries, as libc's contract.
unsafe fn poll_within(fds: *mut libc::pollfd, n: libc::nfds_t, within: Option<u64>) -> Option<i64> {
    let look = || {
        // SAFETY: the caller's entries.
        let r = unsafe { raw::syscall(libc::SYS_poll, [fds as i64, n as i64, 0, 0, 0, 0]) };
        if r < 0 || n == 0 {
            return r;
        }
        // SAFETY: the caller's entries.
        let entries = unsafe { std::slice::from_raw_parts_mut(fds, n as usize) };
        for e in entries.iter_mut() {
            if let Some(now) = hooks_net::polled(e.fd, e.events) {
                e.revents = now;
            }
        }
        entries.iter().filter(|e| e.revents != 0).count() as i64
    };
    enter(|c| {
        let deadline = within.map(|t| c.now().saturating_add(t));
        loop {
            let arrives = hooks_net::deliver(c);
            let r = look();
            if r != 0 || deadline.is_some_and(|d| d <= c.now()) {
                c.preempt(Event::Net, r as u64);
                return r;
            }
            c.block(Wait::Epoll, [deadline, arrives].into_iter().flatten().min());
        }
    })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn ppoll(fds: *mut libc::pollfd, n: libc::nfds_t, timeout: *const timespec, sigs: *const libc::sigset_t) -> c_int {
    // SAFETY: null or the caller's timespec, and its entries.
    let r = unsafe { poll_within(fds, n, timeout.as_ref().map(ns)) };
    // SAFETY: the caller's arguments, unchanged. The last is the size of the kernel's signal set.
    errno_result(r.unwrap_or_else(|| unsafe { raw::syscall(libc::SYS_ppoll, [fds as i64, n as i64, timeout as i64, sigs as i64, 8, 0]) })) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn poll(fds: *mut libc::pollfd, n: libc::nfds_t, timeout: c_int) -> c_int {
    // SAFETY: the caller's entries.
    let r = unsafe { poll_within(fds, n, (timeout >= 0).then(|| timeout as u64 * 1_000_000)) };
    // SAFETY: the caller's arguments, unchanged.
    errno_result(r.unwrap_or_else(|| unsafe { raw::syscall(libc::SYS_poll, [fds as i64, n as i64, i64::from(timeout), 0, 0, 0]) })) as c_int
}

/// Any write may be what a poller waits for (tokio wakes its driver through an eventfd), so every poller looks again.
#[unsafe(no_mangle)]
unsafe extern "C" fn write(fd: c_int, buf: *const c_void, len: size_t) -> ssize_t {
    door(|say| {
        // SAFETY: the caller's buffer, as libc's contract.
        let b = if len == 0 { &[][..] } else { unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), len) } };
        match std::str::from_utf8(&b[..b.len().min(400)]) {
            // What the code prints holds values: the text itself says where two runs part.
            Ok(text) if fd <= 2 => say(format_args!("write {fd} {}", text.trim_end())),
            _ => say(format_args!("write {fd} {len} {:x}", digest(b))),
        }
    });
    if hooks_net::is_socket(fd) {
        // SAFETY: the caller's buffer, as libc's contract.
        let bytes = if len == 0 { &[][..] } else { unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), len) } };
        if let Some(r) = hooks_net::send_parts(fd, &[bytes], 0) {
            return errno_result(r) as ssize_t;
        }
    }
    // SAFETY: the caller's arguments, unchanged.
    if let Some(r) = unsafe { hooks_fs::write(fd, buf, len) } {
        return errno_result(r) as ssize_t;
    }
    // SAFETY: the caller's arguments, unchanged.
    let r = unsafe { raw::syscall(libc::SYS_write, [i64::from(fd), buf as i64, len as i64, 0, 0, 0]) };
    if fd > 2 {
        enter(|c| {
            c.wake(Wait::Epoll, usize::MAX);
            c.preempt(Event::Write, len as u64);
        });
    }
    errno_result(r) as ssize_t
}

/// A socket pair is ready the moment it is registered, with no `write` to say so: pollers look again.
#[unsafe(no_mangle)]
unsafe extern "C" fn epoll_ctl(ep: c_int, op: c_int, fd: c_int, event: *mut epoll_event) -> c_int {
    // SAFETY: the caller's arguments, unchanged.
    let r = unsafe { raw::syscall(libc::SYS_epoll_ctl, [i64::from(ep), i64::from(op), i64::from(fd), event as i64, 0, 0]) };
    enter(|c| c.wake(Wait::Epoll, usize::MAX));
    errno_result(r) as c_int
}

/// What a trace says of bytes: enough to tell two apart.
pub(crate) fn digest(b: &[u8]) -> u64 {
    b.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3))
}

// --- refused ---

/// The kernel's pipes, for the ends of a spawn. A thread that waits on one is found by the watchdog.
#[unsafe(no_mangle)]
unsafe extern "C" fn pipe2(ends: *mut c_int, flags: c_int) -> c_int {
    // SAFETY: the caller's two descriptors, as libc's contract.
    errno_result(unsafe { raw::syscall(libc::SYS_pipe2, [ends as i64, i64::from(flags), 0, 0, 0, 0]) }) as c_int
}

/// Calls that would let the code under simulation leave it: another process, a real network, a wait the scheduler cannot see. A simulated thread
/// that makes one ends the run, naming it; anyone else gets libc's.
macro_rules! refused {
    ($($name:ident)*) => {
        $(
            /// Every argument of these calls is an integer register or unused, so passing six registers on passes the call on.
            #[unsafe(no_mangle)]
            unsafe extern "C" fn $name(a: usize, b: usize, c: usize, d: usize, e: usize, f: usize) -> usize {
                if simulated() {
                    unsimulated(format_args!(stringify!($name)));
                }
                static REAL: OnceLock<usize> = OnceLock::new();
                let real = *REAL.get_or_init(|| next(&CString::new(stringify!($name)).expect("a name")) as usize);
                // SAFETY: libc's function of this name, with the caller's arguments.
                unsafe { std::mem::transmute::<usize, unsafe extern "C" fn(usize, usize, usize, usize, usize, usize) -> usize>(real)(a, b, c, d, e, f) }
            }
        )*
        /// Referring to them puts them in every binary that simulates.
        fn link_refused() {
            std::hint::black_box([$($name as *const ()),*, epoll_ctl as *const (), pipe2 as *const ()]);
        }
    };
}

refused!(exit _exit kill fork execvp pidfd_spawnp waitid pause select accept getaddrinfo
    chdir chroot setuid setgid setgroups setpgid setsid mount umount2 fanotify_init fanotify_mark shmget shmat shmdt symlink setxattr lsetxattr
    dlopen pthread_cond_clockwait pthread_condattr_setclock pthread_mutex_timedlock pthread_mutex_clocklock
    pthread_rwlock_timedrdlock pthread_rwlock_timedwrlock);

pub(crate) fn unsimulated(what: std::fmt::Arguments) -> ! {
    raw::complain(&format!("simos: a simulated thread made {what}, which is not simulated\n"));
    std::process::abort()
}

pub fn assert_linked() {
    let ours: [(usize, usize, &str); 18] = [
        (clock_gettime as *const () as usize, libc::clock_gettime as *const () as usize, "clock_gettime"),
        (clock_nanosleep as *const () as usize, libc::clock_nanosleep as *const () as usize, "clock_nanosleep"),
        (getrandom as *const () as usize, libc::getrandom as *const () as usize, "getrandom"),
        (pthread_create as *const () as usize, libc::pthread_create as *const () as usize, "pthread_create"),
        (pthread_join as *const () as usize, libc::pthread_join as *const () as usize, "pthread_join"),
        (pthread_setname_np as *const () as usize, libc::pthread_setname_np as *const () as usize, "pthread_setname_np"),
        (prctl as *const () as usize, libc::prctl as *const () as usize, "prctl"),
        (sched_yield as *const () as usize, libc::sched_yield as *const () as usize, "sched_yield"),
        (gettid as *const () as usize, libc::gettid as *const () as usize, "gettid"),
        (syscall as *const () as usize, libc::syscall as *const () as usize, "syscall"),
        (epoll_wait as *const () as usize, libc::epoll_wait as *const () as usize, "epoll_wait"),
        (write as *const () as usize, libc::write as *const () as usize, "write"),
        (time as *const () as usize, libc::time as *const () as usize, "time"),
        (gettimeofday as *const () as usize, libc::gettimeofday as *const () as usize, "gettimeofday"),
        (getentropy as *const () as usize, libc::getentropy as *const () as usize, "getentropy"),
        (getpid as *const () as usize, libc::getpid as *const () as usize, "getpid"),
        (sysconf as *const () as usize, libc::sysconf as *const () as usize, "sysconf"),
        (usleep as *const () as usize, libc::usleep as *const () as usize, "usleep"),
    ];
    for (here, there, name) in ours {
        assert_eq!(here, there, "{name} still reaches libc: the simulation would not be one");
    }
    std::hint::black_box([ppoll as *const (), poll as *const (), sched_getaffinity as *const (), sched_getcpu as *const (), get_nprocs as *const (), random_device_getval as *const ()]);
    link_refused();
    pids::assert_linked();
    node::assert_linked();
    crate::hooks_timer::assert_linked();
    real();
}
