//! libc, as the code under simulation sees it.
//!
//! These symbols are defined in the binary, so the static linker binds every Rust crate's call to them instead of libc's. A thread that is not
//! simulated, and the simulator itself, go straight to the kernel. [`assert_linked`] fails the run if a call would still reach libc.
#![allow(clippy::missing_safety_doc)]
use crate::hooks_fs;
use crate::raw::{self, errno_result, set_errno};
use crate::sched::{self, Wait, Woke, enter};
use libc::{c_int, c_long, c_void, clockid_t, epoll_event, pthread_attr_t, pthread_t, size_t, ssize_t, timespec};
use std::sync::OnceLock;
use std::sync::atomic::AtomicU32;

// What a call is, in the fingerprint.
const FUTEX_WAKE: u64 = 10;
const SPAWN: u64 = 11;
const WRITE: u64 = 12;

fn ns(t: &timespec) -> u64 {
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

// --- entropy ---

#[unsafe(no_mangle)]
unsafe extern "C" fn getrandom(buf: *mut c_void, len: size_t, flags: libc::c_uint) -> ssize_t {
    // SAFETY: the caller's buffer, as libc's contract.
    let filled = enter(|c| c.fill(unsafe { std::slice::from_raw_parts_mut(buf.cast::<u8>(), len) }));
    match filled {
        Some(()) => len as ssize_t,
        // SAFETY: the caller's arguments, unchanged.
        None => errno_result(unsafe { raw::syscall(libc::SYS_getrandom, [buf as i64, len as i64, i64::from(flags), 0, 0, 0]) }) as ssize_t,
    }
}

// --- threads ---

type Start = extern "C" fn(*mut c_void) -> *mut c_void;
type PthreadCreate = unsafe extern "C" fn(*mut pthread_t, *const pthread_attr_t, Start, *mut c_void) -> c_int;
type PthreadJoin = unsafe extern "C" fn(pthread_t, *mut *mut c_void) -> c_int;

struct Libc {
    create: PthreadCreate,
    join: PthreadJoin,
    /// Its destructor runs after the thread's Rust thread-locals are gone (glibc runs `__cxa_thread_atexit` destructors first).
    exit_key: libc::pthread_key_t,
}

fn real() -> &'static Libc {
    static REAL: OnceLock<Libc> = OnceLock::new();
    REAL.get_or_init(|| {
        extern "C" fn at_exit(_: *mut c_void) {
            sched::dying();
        }
        // SAFETY: libc exports both names with these signatures.
        unsafe {
            let sym = |name: &std::ffi::CStr| {
                let p = libc::dlsym(libc::RTLD_NEXT, name.as_ptr());
                assert!(!p.is_null(), "libc has no {name:?}");
                p
            };
            let mut exit_key = 0;
            assert_eq!(libc::pthread_key_create(&raw mut exit_key, Some(std::mem::transmute::<extern "C" fn(*mut c_void), unsafe extern "C" fn(*mut c_void)>(at_exit))), 0);
            Libc {
                create: std::mem::transmute::<*mut c_void, PthreadCreate>(sym(c"pthread_create")),
                join: std::mem::transmute::<*mut c_void, PthreadJoin>(sym(c"pthread_join")),
                exit_key,
            }
        }
    })
}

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
    unsafe { libc::pthread_setspecific(real().exit_key, std::ptr::dangling::<c_void>()) };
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
            return e;
        }
        // SAFETY: written by a successful create.
        c.born(me, unsafe { *out });
        c.preempt(SPAWN, me as u64);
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
            while !c.exited(i) {
                c.block(Wait::Join(i), None);
            }
        }
    });
    // SAFETY: the caller's arguments, unchanged. A simulated thread that has exited is past its last hook, so this returns at once.
    unsafe { (real.join)(t, out) }
}

#[unsafe(no_mangle)]
extern "C" fn sched_yield() -> c_int {
    if enter(|c| c.reschedule()).is_none() {
        // SAFETY: no arguments.
        unsafe { raw::syscall(libc::SYS_sched_yield, [0; 6]) };
    }
    0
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

// --- sleeping and waking ---

/// `syscall(2)` is variadic; every argument here is an integer register, so a fixed list reads the same call (an argument not passed is never used).
#[unsafe(no_mangle)]
unsafe extern "C" fn syscall(n: c_long, a: c_long, b: c_long, c: c_long, d: c_long, e: c_long, f: c_long) -> c_long {
    if n == libc::SYS_futex {
        // SAFETY: the futex contract the caller follows.
        if let Some(r) = enter(|ctx| unsafe { futex(ctx, a, b as c_int, c as u32, d as *const timespec) }) {
            return errno_result(r);
        }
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
unsafe fn futex(ctx: &mut sched::Ctx, addr: c_long, op: c_int, val: u32, timeout: *const timespec) -> i64 {
    let key = Wait::Futex(addr as usize);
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
            ctx.preempt(FUTEX_WAKE, woken as u64);
            woken as i64
        }
        other => {
            raw::complain(&format!("simos: futex op {other} is not simulated\n"));
            std::process::abort()
        }
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn epoll_wait(ep: c_int, events: *mut epoll_event, max: c_int, timeout_ms: c_int) -> c_int {
    // SAFETY: the caller's arguments, with a given timeout.
    let poll = |ms: c_int| unsafe { raw::syscall(libc::SYS_epoll_wait, [i64::from(ep), events as i64, i64::from(max), i64::from(ms), 0, 0]) };
    let r = enter(|c| {
        let deadline = (timeout_ms >= 0).then(|| c.now().saturating_add(timeout_ms as u64 * 1_000_000));
        loop {
            let r = poll(0);
            if r != 0 || timeout_ms == 0 || c.block(Wait::Epoll, deadline) == Woke::TimedOut {
                return r;
            }
        }
    });
    errno_result(r.unwrap_or_else(|| poll(timeout_ms))) as c_int
}

/// Any write may be what a poller waits for (tokio wakes its driver through an eventfd), so every poller looks again.
#[unsafe(no_mangle)]
unsafe extern "C" fn write(fd: c_int, buf: *const c_void, len: size_t) -> ssize_t {
    // SAFETY: the caller's arguments, unchanged.
    if let Some(r) = unsafe { hooks_fs::write(fd, buf, len) } {
        return errno_result(r) as ssize_t;
    }
    // SAFETY: the caller's arguments, unchanged.
    let r = unsafe { raw::syscall(libc::SYS_write, [i64::from(fd), buf as i64, len as i64, 0, 0, 0]) };
    if fd > 2 {
        enter(|c| {
            c.wake(Wait::Epoll, usize::MAX);
            c.preempt(WRITE, len as u64);
        });
    }
    errno_result(r) as ssize_t
}

pub fn assert_linked() {
    let ours: [(usize, usize, &str); 9] = [
        (clock_gettime as *const () as usize, libc::clock_gettime as *const () as usize, "clock_gettime"),
        (clock_nanosleep as *const () as usize, libc::clock_nanosleep as *const () as usize, "clock_nanosleep"),
        (getrandom as *const () as usize, libc::getrandom as *const () as usize, "getrandom"),
        (pthread_create as *const () as usize, libc::pthread_create as *const () as usize, "pthread_create"),
        (pthread_join as *const () as usize, libc::pthread_join as *const () as usize, "pthread_join"),
        (sched_yield as *const () as usize, libc::sched_yield as *const () as usize, "sched_yield"),
        (syscall as *const () as usize, libc::syscall as *const () as usize, "syscall"),
        (epoll_wait as *const () as usize, libc::epoll_wait as *const () as usize, "epoll_wait"),
        (write as *const () as usize, libc::write as *const () as usize, "write"),
    ];
    for (here, there, name) in ours {
        assert_eq!(here, there, "{name} still reaches libc: the simulation would not be one");
    }
    real();
}
