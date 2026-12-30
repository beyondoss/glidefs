//! `timerfd` by the run's clock. A timer's descriptor is an eventfd, as a socket's is: what is due is written to it when somebody looks, and a
//! poller sleeps no longer than until the next is.

use crate::hooks::{ns, unsimulated};
use crate::raw::{self, errno_result};
use crate::sched::{Ctx, Proc, Wait, enter};
use libc::{c_int, itimerspec};
use std::sync::{Mutex, MutexGuard};

struct Timer {
    fd: c_int,
    proc: Proc,
    /// In the run's time; none while disarmed.
    due: Option<u64>,
    /// 0: once.
    every: u64,
}

/// Locked only around code that makes no hooked call and gives up no baton.
static TIMERS: Mutex<Vec<Timer>> = Mutex::new(Vec::new());

fn timers() -> MutexGuard<'static, Vec<Timer>> {
    TIMERS.lock().expect("the timers are whole")
}

fn sys(n: i64, a: [i64; 6]) -> i64 {
    // SAFETY: the callers pass what the call asks for.
    unsafe { raw::syscall(n, a) }
}

/// Raise what is due. When the next is.
pub(crate) fn deliver(c: &Ctx) -> Option<u64> {
    let mut timers = timers();
    for t in timers.iter_mut() {
        let Some(due) = t.due.filter(|due| *due <= c.now()) else { continue };
        let more = (c.now() - due).checked_div(t.every);
        let times = 1 + more.unwrap_or(0);
        t.due = more.map(|_| due + times * t.every);
        let wrote = sys(libc::SYS_write, [i64::from(t.fd), &raw const times as i64, 8, 0, 0, 0]);
        assert_eq!(wrote, 8, "a timer's eventfd takes a count");
    }
    timers.iter().filter_map(|t| t.due).min()
}

pub(crate) fn close(fd: c_int) {
    timers().retain(|t| t.fd != fd);
}

pub(crate) fn release(proc: Proc) {
    timers().retain(|t| t.proc != proc);
}

#[unsafe(no_mangle)]
unsafe extern "C" fn timerfd_create(clock: c_int, flags: c_int) -> c_int {
    let made = enter(|c| {
        if ![libc::CLOCK_MONOTONIC, libc::CLOCK_BOOTTIME].contains(&clock) {
            unsimulated(format_args!("a timerfd of clock {clock}"));
        }
        // The two flags have an eventfd's values.
        let fd = sys(libc::SYS_eventfd2, [0, i64::from(flags), 0, 0, 0, 0]);
        if fd >= 0 {
            timers().push(Timer { fd: fd as c_int, proc: c.proc(), due: None, every: 0 });
        }
        fd
    });
    errno_result(made.unwrap_or_else(|| sys(libc::SYS_timerfd_create, [i64::from(clock), i64::from(flags), 0, 0, 0, 0]))) as c_int
}

#[unsafe(no_mangle)]
unsafe extern "C" fn timerfd_settime(fd: c_int, flags: c_int, new: *const itimerspec, old: *mut itimerspec) -> c_int {
    let set = enter(|c| {
        let mut timers = timers();
        let Some(t) = timers.iter_mut().find(|t| t.fd == fd) else { return i64::from(-libc::EINVAL) };
        let time = |ns: u64| libc::timespec { tv_sec: (ns / 1_000_000_000) as i64, tv_nsec: (ns % 1_000_000_000) as i64 };
        if !old.is_null() {
            let left = t.due.map_or(0, |due| due.saturating_sub(c.now()).max(1));
            // SAFETY: the caller's.
            unsafe { *old = itimerspec { it_interval: time(t.every), it_value: time(left) } };
        }
        // SAFETY: the caller's.
        let new = unsafe { &*new };
        let at = ns(&new.it_value);
        t.every = ns(&new.it_interval);
        t.due = (at != 0).then(|| if flags & libc::TFD_TIMER_ABSTIME != 0 { c.from_monotonic(at) } else { c.now().saturating_add(at) });
        // What had fired and was not read is forgotten.
        let mut look = libc::pollfd { fd, events: libc::POLLIN, revents: 0 };
        if sys(libc::SYS_poll, [&raw mut look as i64, 1, 0, 0, 0, 0]) == 1 {
            let mut fired = 0_u64;
            sys(libc::SYS_read, [i64::from(fd), &raw mut fired as i64, 8, 0, 0, 0]);
        }
        drop(timers);
        // Sleepers go by the timers as they were.
        c.wake(Wait::Epoll, usize::MAX);
        0
    });
    errno_result(set.unwrap_or_else(|| sys(libc::SYS_timerfd_settime, [i64::from(fd), i64::from(flags), new as i64, old as i64, 0, 0]))) as c_int
}

/// Referring to them puts them in every binary that simulates.
pub(crate) fn assert_linked() {
    std::hint::black_box([timerfd_create as *const (), timerfd_settime as *const ()]);
}
