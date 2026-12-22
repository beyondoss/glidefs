//! pthread's locks and condition variables, those RocksDB and libstdc++ take (other waits are refused by name). A thread that must wait sleeps in
//! the scheduler, not in the kernel, where nothing could deschedule it.
//!
//! A mutex and a reader-writer lock stay glibc's: the object says who holds it, of every kind, and a simulated thread only ever tries it. So a
//! killed process's locks are held in its own objects and nowhere else. A condition variable cannot be tried, so for simulated threads it is the
//! scheduler's alone; its waiters are not in the object, so killing one leaves nothing behind. Every wait is a [`Wait::Futex`] on the object's address,
//! and every caller looks again when it wakes.
#![allow(clippy::missing_safety_doc)]
use crate::hooks::{next, next_versioned, ns};
use crate::sched::{Ctx, Event, Wait, Woke, enter};
use libc::{c_int, pthread_cond_t, pthread_mutex_t, pthread_once_t, pthread_rwlock_t, timespec};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::OnceLock;

/// glibc's own function of this name and signature.
macro_rules! real {
    ($find:expr, $ty:ty) => {{
        static REAL: OnceLock<usize> = OnceLock::new();
        // SAFETY: libc exports the name with this signature.
        unsafe { std::mem::transmute::<usize, $ty>(*REAL.get_or_init(|| $find as usize)) }
    }};
}

/// The condition variable functions have an older version too, which a lookup by name alone may find.
const COND: &std::ffi::CStr = c"GLIBC_2.3.2";

type MutexFn = unsafe extern "C" fn(*mut pthread_mutex_t) -> c_int;
type RwlockFn = unsafe extern "C" fn(*mut pthread_rwlock_t) -> c_int;
type CondFn = unsafe extern "C" fn(*mut pthread_cond_t) -> c_int;

/// Try until the lock is not held by another, asleep in between.
fn acquire(c: &mut Ctx, lock: usize, mut attempt: impl FnMut() -> c_int) -> c_int {
    loop {
        let r = attempt();
        if r != libc::EBUSY {
            return r;
        }
        c.block(Wait::Futex(lock), None);
    }
}

/// Everyone waiting for `lock` tries again, in the order the seed picks.
fn released(c: &mut Ctx, lock: usize) {
    let woken = c.wake(Wait::Futex(lock), usize::MAX);
    c.preempt(Event::FutexWake, woken as u64);
}

/// A simulated thread takes `lock` by trying it; anyone else blocks in glibc.
fn lock(lock: usize, attempt: impl FnMut() -> c_int, block: impl FnOnce() -> c_int) -> c_int {
    enter(|c| {
        c.preempt(Event::Lock, lock as u64);
        acquire(c, lock, attempt)
    })
    .unwrap_or_else(block)
}

fn unlock(lock: usize, unlock: impl FnOnce() -> c_int) -> c_int {
    let r = unlock();
    enter(|c| released(c, lock));
    r
}

// --- mutexes ---

unsafe fn real_trylock(m: *mut pthread_mutex_t) -> c_int {
    // SAFETY: the caller's mutex.
    unsafe { real!(next(c"pthread_mutex_trylock"), MutexFn)(m) }
}

unsafe fn real_unlock(m: *mut pthread_mutex_t) -> c_int {
    // SAFETY: the caller's mutex.
    unsafe { real!(next(c"pthread_mutex_unlock"), MutexFn)(m) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_mutex_lock(m: *mut pthread_mutex_t) -> c_int {
    // SAFETY: the caller's mutex, as libc's contract.
    lock(m as usize, || unsafe { real_trylock(m) }, || unsafe { real!(next(c"pthread_mutex_lock"), MutexFn)(m) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_mutex_trylock(m: *mut pthread_mutex_t) -> c_int {
    enter(|c| c.preempt(Event::Lock, m as u64));
    // SAFETY: the caller's mutex, as libc's contract.
    unsafe { real_trylock(m) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_mutex_unlock(m: *mut pthread_mutex_t) -> c_int {
    // SAFETY: the caller's mutex, as libc's contract.
    unlock(m as usize, || unsafe { real_unlock(m) })
}

// --- reader-writer locks ---

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_rwlock_rdlock(l: *mut pthread_rwlock_t) -> c_int {
    // SAFETY: the caller's lock, as libc's contract.
    lock(l as usize, || unsafe { real!(next(c"pthread_rwlock_tryrdlock"), RwlockFn)(l) }, || unsafe { real!(next(c"pthread_rwlock_rdlock"), RwlockFn)(l) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_rwlock_wrlock(l: *mut pthread_rwlock_t) -> c_int {
    // SAFETY: the caller's lock, as libc's contract.
    lock(l as usize, || unsafe { real!(next(c"pthread_rwlock_trywrlock"), RwlockFn)(l) }, || unsafe { real!(next(c"pthread_rwlock_wrlock"), RwlockFn)(l) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_rwlock_unlock(l: *mut pthread_rwlock_t) -> c_int {
    // SAFETY: the caller's lock, as libc's contract.
    unlock(l as usize, || unsafe { real!(next(c"pthread_rwlock_unlock"), RwlockFn)(l) })
}

// --- condition variables ---

/// Unlock, sleep until signalled or `deadline` (virtual ns), lock again. Nobody else runs before the sleep, so no signal falls between.
///
/// # Safety
/// `m` is a live mutex.
unsafe fn wait(c: &mut Ctx, cond: usize, m: *mut pthread_mutex_t, deadline: Option<u64>) -> c_int {
    // SAFETY: the caller's.
    let e = unsafe { real_unlock(m) };
    if e != 0 {
        return e;
    }
    c.wake(Wait::Futex(m as usize), usize::MAX);
    let woke = c.block(Wait::Futex(cond), deadline);
    // SAFETY: the caller's.
    let e = acquire(c, m as usize, || unsafe { real_trylock(m) });
    match woke {
        Woke::TimedOut if e == 0 => libc::ETIMEDOUT,
        _ => e,
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_cond_wait(cond: *mut pthread_cond_t, m: *mut pthread_mutex_t) -> c_int {
    type Real = unsafe extern "C" fn(*mut pthread_cond_t, *mut pthread_mutex_t) -> c_int;
    // SAFETY: the caller's arguments, as libc's contract.
    enter(|c| unsafe { wait(c, cond as usize, m, None) }).unwrap_or_else(|| unsafe { real!(next_versioned(c"pthread_cond_wait", COND), Real)(cond, m) })
}

/// By the wall clock: a condition variable goes by another only through `pthread_condattr_setclock`, which is refused.
#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_cond_timedwait(cond: *mut pthread_cond_t, m: *mut pthread_mutex_t, abstime: *const timespec) -> c_int {
    type Real = unsafe extern "C" fn(*mut pthread_cond_t, *mut pthread_mutex_t, *const timespec) -> c_int;
    enter(|c| {
        // SAFETY: the caller's live time.
        let at = unsafe { &*abstime };
        if !(0..1_000_000_000).contains(&at.tv_nsec) {
            return libc::EINVAL;
        }
        let wall = c.wall() as u64;
        let deadline = c.now().saturating_add(ns(at).saturating_sub(wall));
        // SAFETY: the caller's mutex.
        unsafe { wait(c, cond as usize, m, Some(deadline)) }
    })
    // SAFETY: the caller's arguments, unchanged.
    .unwrap_or_else(|| unsafe { real!(next_versioned(c"pthread_cond_timedwait", COND), Real)(cond, m, abstime) })
}

/// The waiter that has waited longest wakes first. Which of those signalled locks first is the seed's to pick.
fn signal(cond: usize, n: usize, real: impl FnOnce() -> c_int) -> c_int {
    enter(|c| {
        let woken = c.wake(Wait::Futex(cond), n);
        c.preempt(Event::FutexWake, woken as u64);
        0
    })
    .unwrap_or_else(real)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_cond_signal(cond: *mut pthread_cond_t) -> c_int {
    // SAFETY: the caller's condition variable, as libc's contract.
    signal(cond as usize, 1, || unsafe { real!(next_versioned(c"pthread_cond_signal", COND), CondFn)(cond) })
}

#[unsafe(no_mangle)]
unsafe extern "C" fn pthread_cond_broadcast(cond: *mut pthread_cond_t) -> c_int {
    // SAFETY: the caller's condition variable, as libc's contract.
    signal(cond as usize, usize::MAX, || unsafe { real!(next_versioned(c"pthread_cond_broadcast", COND), CondFn)(cond) })
}

// --- once ---

/// glibc's bits of a `pthread_once_t`.
const ONCE_RUNNING: i32 = 1;
const ONCE_DONE: i32 = 2;

/// Wakes those waiting for a `pthread_once` when its function returns or unwinds.
struct Ran(usize);

impl Drop for Ran {
    fn drop(&mut self) {
        enter(|c| released(c, self.0));
    }
}

/// glibc runs the function; a simulated thread only calls in when no other is running it, so glibc never waits.
#[unsafe(no_mangle)]
unsafe extern "C-unwind" fn pthread_once(once: *mut pthread_once_t, init: unsafe extern "C-unwind" fn()) -> c_int {
    type Real = unsafe extern "C-unwind" fn(*mut pthread_once_t, unsafe extern "C-unwind" fn()) -> c_int;
    let real = real!(next(c"pthread_once"), Real);
    // SAFETY: the caller's live word, which glibc reads and writes atomically.
    let state = unsafe { AtomicI32::from_ptr(once) };
    let ran = enter(|c| {
        c.preempt(Event::Lock, once as u64);
        loop {
            match state.load(Ordering::Acquire) {
                s if s & ONCE_DONE != 0 => return None,
                s if s & ONCE_RUNNING != 0 => c.block(Wait::Futex(once as usize), None),
                _ => return Some(Ran(once as usize)),
            };
        }
    });
    // Outside the hook: the function is the program's, and simulated.
    // SAFETY: the caller's arguments, unchanged.
    let r = unsafe { real(once, init) };
    drop(ran);
    r
}

/// Referring to them puts them in every binary that simulates.
pub(crate) fn assert_linked() {
    let ours: [(usize, usize, &str); 8] = [
        (pthread_mutex_lock as *const () as usize, libc::pthread_mutex_lock as *const () as usize, "pthread_mutex_lock"),
        (pthread_mutex_unlock as *const () as usize, libc::pthread_mutex_unlock as *const () as usize, "pthread_mutex_unlock"),
        (pthread_rwlock_rdlock as *const () as usize, libc::pthread_rwlock_rdlock as *const () as usize, "pthread_rwlock_rdlock"),
        (pthread_cond_wait as *const () as usize, libc::pthread_cond_wait as *const () as usize, "pthread_cond_wait"),
        (pthread_cond_timedwait as *const () as usize, libc::pthread_cond_timedwait as *const () as usize, "pthread_cond_timedwait"),
        (pthread_cond_signal as *const () as usize, libc::pthread_cond_signal as *const () as usize, "pthread_cond_signal"),
        (pthread_cond_broadcast as *const () as usize, libc::pthread_cond_broadcast as *const () as usize, "pthread_cond_broadcast"),
        (pthread_once as *const () as usize, libc::pthread_once as *const () as usize, "pthread_once"),
    ];
    for (here, there, name) in ours {
        assert_eq!(here, there, "{name} still reaches libc: a wait there would stop the run");
    }
    std::hint::black_box([
        pthread_mutex_trylock as *const (),
        pthread_rwlock_wrlock as *const (),
        pthread_rwlock_unlock as *const (),
    ]);
}
