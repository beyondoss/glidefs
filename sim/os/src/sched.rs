//! The scheduler: one baton, one running thread, one virtual clock.
//!
//! Every simulated thread is a real OS thread. It runs only while it holds the baton, and gives it up only inside a hook. So the state below needs no
//! lock: whoever holds the baton owns it. Time moves a little at every hooked call and jumps to the next deadline when every thread is asleep, so an
//! hour of backoff costs nothing.
use crate::raw;
use crate::rng::{Rng, mix};
use std::cell::{Cell, UnsafeCell};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

/// A simulated OS process: what is killed together, and what shares a wall clock. A thread belongs to its creator's.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash, PartialOrd, Ord)]
pub struct Proc(pub u32);

impl Proc {
    /// The simulation itself (the test's own threads).
    pub const WORLD: Proc = Proc(0);
}

#[derive(Clone, Debug)]
pub struct Config {
    pub seed: u64,
    /// One in this many preemption points hands the baton to a random runnable thread. 1 = every one.
    pub preempt_one_in: usize,
}

/// What a run did. Two runs of one seed must agree on all of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Report {
    /// A running hash of every decision and event, in order.
    pub fingerprint: u64,
    pub events: u64,
    pub threads: usize,
    pub virtual_time: Duration,
}

/// Why a thread is not running. `Ready` is the only state [`pick`] chooses from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Wait {
    Ready,
    Futex(usize),
    Epoll,
    Sleep,
    Join(usize),
    Exited,
    Killed,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Woke {
    Signaled,
    TimedOut,
}

struct Thread {
    baton: &'static AtomicU32,
    proc: Proc,
    wait: Wait,
    deadline: Option<u64>,
    woke: Woke,
    pthread: libc::pthread_t,
}

struct Sim {
    threads: Vec<Thread>,
    now: u64,
    rng: Rng,
    /// Entropy handed to the code under test: its own stream, so a program that asks for one more byte does not reshuffle the schedule.
    entropy: Rng,
    preempt_one_in: usize,
    fingerprint: u64,
    events: u64,
    skew: Vec<(Proc, i64)>,
    birth_proc: Option<Proc>,
    ready: Vec<usize>,
}

struct Baton(UnsafeCell<Option<Sim>>);
// SAFETY: only the baton's holder touches it, and handing the baton over is a release/acquire pair on the next thread's word.
unsafe impl Sync for Baton {}
static SIM: Baton = Baton(UnsafeCell::new(None));

thread_local! {
    /// This thread's index, `NONE` outside the simulation. Const and without a destructor: a hook may run while other thread-locals are torn down.
    static ME: Cell<usize> = const { Cell::new(NONE) };
    /// Set while simulator code runs, so what it calls itself (an allocation's syscalls, a `Vec` that grows) is not simulated.
    static INSIDE: Cell<bool> = const { Cell::new(false) };
}
const NONE: usize = usize::MAX;

/// Boot offset of the monotonic clock: code subtracts durations from `Instant::now()`.
const MONOTONIC_BASE: u64 = 1_000_000 * 1_000_000_000;
/// 2026-01-01T00:00:00Z.
const WALL_BASE: i64 = 1_767_225_600 * 1_000_000_000;

/// Run `f` on the state if this thread is simulated and not already inside the simulator; `None` sends the hook to the real kernel.
pub fn enter<R>(f: impl FnOnce(&mut Ctx) -> R) -> Option<R> {
    let me = ME.get();
    if me == NONE || INSIDE.replace(true) {
        return None;
    }
    let r = f(&mut Ctx { me });
    INSIDE.set(false);
    Some(r)
}

/// The baton's holder, inside a hook.
pub struct Ctx {
    pub me: usize,
}

#[allow(clippy::mut_from_ref)]
fn sim() -> &'static mut Sim {
    // SAFETY: called by the baton's holder only ([`enter`], `start`, a newborn or dying thread at its turn); no reference is kept across a switch.
    unsafe { (*SIM.0.get()).as_mut().expect("the simulation is running") }
}

impl Sim {
    fn note(&mut self, kind: u64, a: u64) {
        self.events += 1;
        self.fingerprint = mix(self.fingerprint ^ mix(kind.wrapping_mul(0x100_0000_01b3) ^ a) ^ self.now);
    }

    /// The next thread to run. Expired deadlines are ready; with nobody ready the clock jumps to the earliest one.
    fn pick(&mut self) -> usize {
        loop {
            let now = self.now;
            self.ready.clear();
            let mut earliest = None;
            for (i, t) in self.threads.iter_mut().enumerate() {
                if t.deadline.is_some_and(|d| d <= now) {
                    (t.wait, t.woke, t.deadline) = (Wait::Ready, Woke::TimedOut, None);
                }
                match (t.wait, t.deadline) {
                    (Wait::Ready, _) => self.ready.push(i),
                    (_, Some(d)) => earliest = Some(earliest.map_or(d, |e: u64| e.min(d))),
                    _ => {}
                }
            }
            if !self.ready.is_empty() {
                let n = self.ready[self.rng.below(self.ready.len())];
                self.note(1, n as u64);
                return n;
            }
            match earliest {
                Some(d) => self.now = d,
                None => self.deadlock(),
            }
        }
    }

    fn deadlock(&self) -> ! {
        raw::complain(&format!("simos: every thread is asleep and no deadline is pending, at {:?}\n", Duration::from_nanos(self.now)));
        for (i, t) in self.threads.iter().enumerate().filter(|(_, t)| !matches!(t.wait, Wait::Exited | Wait::Killed)) {
            raw::complain(&format!("  thread {i} of {:?}: {:?}\n", t.proc, t.wait));
        }
        std::process::abort()
    }
}

impl Ctx {
    pub fn now(&self) -> u64 {
        sim().now
    }

    /// The process of the running thread.
    pub fn proc(&self) -> Proc {
        sim().threads[self.me].proc
    }

    pub fn monotonic(&mut self) -> u64 {
        // Reading the clock takes time: a loop that waits for `Instant` to pass must end.
        sim().now += 40;
        MONOTONIC_BASE + sim().now
    }

    /// The virtual time of an absolute monotonic timestamp the program computed from [`Self::monotonic`].
    pub fn from_monotonic(&self, ns: u64) -> u64 {
        ns.saturating_sub(MONOTONIC_BASE)
    }

    pub fn wall(&mut self) -> i64 {
        let s = sim();
        s.now += 40;
        let proc = s.threads[self.me].proc;
        WALL_BASE + s.now as i64 + s.skew.iter().find(|(p, _)| *p == proc).map_or(0, |(_, d)| *d)
    }

    pub fn fill(&mut self, buf: &mut [u8]) {
        for c in buf.chunks_mut(8) {
            c.copy_from_slice(&sim().entropy.next().to_le_bytes()[..c.len()]);
        }
    }

    /// A call that took real time and at which the kernel could have run someone else.
    pub fn preempt(&mut self, kind: u64, detail: u64) {
        let s = sim();
        s.now += 200 + s.rng.next() % 2_000;
        s.note(kind, detail);
        if s.rng.below(s.preempt_one_in) == 0 {
            self.reschedule();
        }
    }

    pub fn reschedule(&mut self) {
        let next = sim().pick();
        self.switch(next);
    }

    /// Sleep until another thread makes this one ready or `deadline` (virtual ns) passes.
    pub fn block(&mut self, wait: Wait, deadline: Option<u64>) -> Woke {
        let s = sim();
        s.now += 200;
        let t = &mut s.threads[self.me];
        (t.wait, t.deadline, t.woke) = (wait, deadline, Woke::Signaled);
        self.reschedule();
        sim().threads[self.me].woke
    }

    /// Wake up to `n` threads in `wait`, longest-registered thread first. How many woke.
    pub fn wake(&mut self, wait: Wait, n: usize) -> usize {
        let mut woken = 0;
        for t in sim().threads.iter_mut().filter(|t| t.wait == wait).take(n) {
            (t.wait, t.woke, t.deadline) = (Wait::Ready, Woke::Signaled, None);
            woken += 1;
        }
        woken
    }

    fn switch(&mut self, next: usize) {
        if next == self.me {
            return;
        }
        let mine = sim().threads[self.me].baton;
        pass(sim().threads[next].baton);
        take(mine);
    }

    /// Register a thread about to be created; it is ready once [`Self::born`] says it exists.
    pub fn conceive(&mut self) -> usize {
        let s = sim();
        let proc = s.birth_proc.unwrap_or(s.threads[self.me].proc);
        s.threads.push(Thread { baton: Box::leak(Box::new(AtomicU32::new(0))), proc, wait: Wait::Exited, deadline: None, woke: Woke::Signaled, pthread: 0 });
        s.threads.len() - 1
    }

    pub fn born(&mut self, t: usize, pthread: libc::pthread_t) {
        let t = &mut sim().threads[t];
        (t.wait, t.pthread) = (Wait::Ready, pthread);
    }

    pub fn thread_of(&self, pthread: libc::pthread_t) -> Option<usize> {
        // the newest: glibc reuses a joined thread's pthread_t
        sim().threads.iter().rposition(|t| t.pthread == pthread)
    }

    pub fn exited(&self, t: usize) -> bool {
        sim().threads[t].wait == Wait::Exited
    }
}

fn pass(baton: &AtomicU32) {
    baton.store(1, Ordering::Release);
    raw::futex_wake(baton);
}

fn take(baton: &AtomicU32) {
    while baton.swap(0, Ordering::Acquire) == 0 {
        raw::futex_wait(baton, 0);
    }
}

/// A new thread's first act: become simulated thread `me` and wait for the baton. `baton` is read by the creator, before the thread runs.
pub fn newborn(me: usize, baton: &'static AtomicU32) {
    take(baton);
    ME.set(me);
}

pub fn baton_of(t: usize) -> &'static AtomicU32 {
    sim().threads[t].baton
}

/// A thread's last act, after its thread-locals are gone: hand the baton on and never touch the simulation again.
pub fn dying() {
    let me = ME.get();
    if me == NONE {
        return;
    }
    INSIDE.set(true);
    let mut c = Ctx { me };
    sim().threads[me].wait = Wait::Exited;
    c.wake(Wait::Join(me), usize::MAX);
    let next = sim().pick();
    let baton = sim().threads[next].baton;
    ME.set(NONE);
    pass(baton);
}

pub fn start(config: Config) {
    // SAFETY: no simulated thread exists yet.
    let slot = unsafe { &mut *SIM.0.get() };
    assert!(slot.is_none(), "one simulation per OS process");
    *slot = Some(Sim {
        threads: Vec::with_capacity(256),
        now: 0,
        rng: Rng::new(mix(config.seed)),
        entropy: Rng::new(mix(config.seed ^ 0x656e_7472_6f70_79)),
        preempt_one_in: config.preempt_one_in.max(1),
        fingerprint: config.seed,
        events: 0,
        skew: Vec::new(),
        birth_proc: None,
        ready: Vec::with_capacity(256),
    });
    // SAFETY: always valid.
    let pthread = unsafe { libc::pthread_self() };
    sim().threads.push(Thread { baton: Box::leak(Box::new(AtomicU32::new(0))), proc: Proc::WORLD, wait: Wait::Ready, deadline: None, woke: Woke::Signaled, pthread });
    ME.set(0);
}

/// The first thread leaves the simulation holding the baton, so no other simulated thread runs again.
pub fn stop() -> Report {
    let s = sim();
    ME.set(NONE);
    Report { fingerprint: s.fingerprint, events: s.events, threads: s.threads.len(), virtual_time: Duration::from_nanos(s.now) }
}

pub fn with_proc<R>(proc: Proc, f: impl FnOnce() -> R) -> R {
    enter(|_| sim().birth_proc = Some(proc)).expect("inside a simulation");
    let r = f();
    enter(|_| sim().birth_proc = None);
    r
}

pub fn kill(proc: Proc) {
    enter(|c| {
        let s = sim();
        s.note(2, u64::from(proc.0));
        for t in s.threads.iter_mut().filter(|t| t.proc == proc && t.wait != Wait::Exited) {
            (t.wait, t.deadline) = (Wait::Killed, None);
        }
        if s.threads[c.me].proc == proc {
            c.reschedule();
        }
    })
    .expect("inside a simulation");
}

pub fn set_skew(proc: Proc, skew: Duration, ahead: bool) {
    let ns = skew.as_nanos() as i64 * if ahead { 1 } else { -1 };
    enter(|_| {
        sim().skew.retain(|(p, _)| *p != proc);
        sim().skew.push((proc, ns));
    })
    .expect("inside a simulation");
}

pub fn random() -> u64 {
    enter(|_| sim().rng.next()).expect("inside a simulation")
}

pub fn now() -> Duration {
    Duration::from_nanos(enter(|c| c.now()).expect("inside a simulation"))
}
