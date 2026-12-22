//! The scheduler: one baton, one running thread, one virtual clock.
//!
//! Every simulated thread is a real OS thread. It runs only while it holds the baton, and gives it up only inside a hook. So the state below needs no
//! lock: whoever holds the baton owns it. Time moves a little at every hooked call and jumps to the next deadline when every thread is asleep, so an
//! hour of backoff costs nothing.
//!
//! A run that cannot go on is a verdict, never a hang: the process prints what every thread waits on and exits with one of the codes below.
use crate::raw;
use crate::rng::{Rng, mix};
use std::cell::{Cell, UnsafeCell};
use std::fmt::Write as _;
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

/// Exit status: every thread sleeps and nothing will wake one, or a thread waits for one that was killed.
pub const EXIT_HANG: i32 = 3;
/// Exit status: a thread ran [`STUCK_SECS`] real seconds without reaching a point where it could be descheduled.
pub const EXIT_STUCK: i32 = 4;
/// Exit status: virtual time passed [`Config::limit`].
pub const EXIT_LIMIT: i32 = 5;

const STUCK_SECS: u32 = 10;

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
    pub schedule: Schedule,
    /// Write one line per event here: virtual nanoseconds, thread, its name, what it did.
    pub trace: Option<PathBuf>,
    /// The most virtual time a run may take.
    pub limit: Duration,
}

/// Who runs next.
#[derive(Clone, Copy, Debug)]
pub enum Schedule {
    /// One in `one_in` preemption points hands the baton to a random runnable thread. 1 = every one.
    Random { one_in: usize },
    /// Probabilistic concurrency testing (Burckhardt et al., ASPLOS 2010): the runnable thread of the highest priority runs, priorities are random,
    /// and at `depth - 1` random steps the running thread drops below the rest. It finds a bug that needs `depth` ordering constraints with a
    /// probability that does not fall off with the length of the run the way a random walk's does.
    Pct { depth: u32 },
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

/// Why a thread is not running. `Ready` is the only state [`Sim::pick`] chooses from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Wait {
    Ready,
    Futex(usize),
    Epoll,
    Sleep,
    Join(usize),
    /// For a [`Door`] to open: the thread that waits for it.
    Trap(usize),
    /// In a doorway, until whoever waited for it lets it on.
    Held(usize),
    Exited,
    Killed,
}

/// A thing a process does that can be waited for. Said before it takes effect and after.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Door {
    /// `fsync` or `fdatasync` of a file or directory of a disk.
    Sync,
    Rename,
    Unlink,
    Truncate,
    /// A write to a file of a disk.
    Write,
    /// One of the caller's own, said with [`pass`].
    Own(u8),
}

enum Trapped {
    /// Waits for the `left`th such door of one of `procs`.
    Armed { procs: std::ops::Range<u32>, door: Door, after: bool, left: u32 },
    /// The thread that came through waits to be let on.
    Sprung { released: bool },
    Off,
}

/// A wait for one door ([`arm`]).
pub struct Trap(usize);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Woke {
    Signaled,
    TimedOut,
}

/// A hooked call that can deschedule its caller.
#[derive(Clone, Copy, Debug)]
pub enum Event {
    FutexWake = 10,
    Spawn = 11,
    Write = 12,
    Open = 20,
    Data = 21,
    Name = 22,
    Sync = 23,
    Lock = 24,
}

struct Thread {
    baton: &'static AtomicU32,
    proc: Proc,
    wait: Wait,
    deadline: Option<u64>,
    woke: Woke,
    pthread: libc::pthread_t,
    /// As `pthread_setname_np` keeps it: 15 bytes and a NUL.
    name: [u8; 16],
    /// When it began to wait: a futex wakes in this order.
    arrived: u64,
    priority: i64,
    /// The step it was last chosen at.
    ran: u64,
    /// The process of the threads it creates, while it is inside [`with_proc`].
    births_in: Option<Proc>,
}

impl Thread {
    fn name(&self) -> &str {
        let end = self.name.iter().position(|b| *b == 0).unwrap_or(self.name.len());
        std::str::from_utf8(&self.name[..end]).unwrap_or("?")
    }
}

enum Policy {
    Random { one_in: usize },
    Pct(Pct),
}

struct Pct {
    depth: u32,
    steps: u64,
    /// The steps of the change points still to come, the next one last, each with the priority it gives.
    changes: Vec<(u64, i64)>,
    /// Below every priority given so far: where a thread that yields goes.
    floor: i64,
    /// Above every priority given so far: where a thread that has been passed over too long goes.
    ceiling: i64,
    /// The step at which the next such thread is raised.
    fair_at: u64,
}

/// Every this many preemption points, the runnable thread that has not run for longest goes to the top. Linux runs every runnable thread; strict
/// priorities do not, and a thread that wakes must not wait for ever behind one that spins, or behind a chain of threads each making the next.
const FAIR: u64 = 10_000;

impl Pct {
    fn new(depth: u32, rng: &mut Rng) -> Self {
        // PCT draws change points uniformly over the run's length, which nobody knows: a random power of two first covers any length.
        let horizon = 1usize << (1 + rng.below(16));
        let mut changes: Vec<_> = (1..depth).map(|i| (1 + rng.below(horizon) as u64, i64::from(depth - i))).collect();
        changes.sort_unstable_by(|a, b| b.cmp(a));
        Self { depth, steps: 0, changes, floor: 0, ceiling: 1 << 62, fair_at: FAIR }
    }

    /// A new thread's priority, above every change point's.
    fn priority(&self, rng: &mut Rng) -> i64 {
        i64::from(self.depth) + 1 + (rng.next() >> 3) as i64
    }

    fn demoted(&mut self) -> i64 {
        self.floor -= 1;
        self.floor
    }
}

struct Trace {
    file: std::fs::File,
}

/// Whether this run writes a trace: what a door costs to describe is paid only then.
static TRACING: AtomicBool = AtomicBool::new(false);

/// A trace line, on the stack: a traced run must allocate what an untraced one does. A longer line is cut.
struct Line {
    at: [u8; 512],
    len: usize,
}

impl std::fmt::Write for Line {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let n = s.len().min(self.at.len() - 1 - self.len);
        self.at[self.len..self.len + n].copy_from_slice(&s.as_bytes()[..n]);
        self.len += n;
        Ok(())
    }
}

/// Write what a door was asked and answered to the trace, if there is one. It is no scheduling point and changes nothing about the run.
pub fn door(what: impl FnOnce(&mut dyn FnMut(std::fmt::Arguments))) {
    if TRACING.load(Ordering::Relaxed) {
        enter(|c| what(&mut |a| sim().trace(c.me, a)));
    }
}

/// [`door`] for a caller already inside a hook.
pub fn door_of(c: &Ctx, what: std::fmt::Arguments) {
    if TRACING.load(Ordering::Relaxed) {
        sim().trace(c.me, what);
    }
}

struct Sim {
    /// Every thread there ever was; a thread's index is its identity.
    threads: Vec<Thread>,
    /// The ones that can still run.
    live: Vec<usize>,
    now: u64,
    limit: u64,
    rng: Rng,
    /// Entropy handed to the code under test: its own stream, so a program that asks for one more byte does not reshuffle the schedule.
    entropy: Rng,
    policy: Policy,
    fingerprint: u64,
    events: u64,
    arrivals: u64,
    skew: Vec<(Proc, i64)>,
    stalled: Vec<Proc>,
    /// Every trap ever set; its index is its identity.
    traps: Vec<Trapped>,
    ready: Vec<usize>,
    trace: Option<Trace>,
    /// A thread that has passed the baton on and is still exiting.
    leaving: Option<i64>,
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

// What the watchdog reads: it is not simulated and may not look at `SIM`.
static ARMED: AtomicBool = AtomicBool::new(false);
static PROGRESS: AtomicU64 = AtomicU64::new(0);
static HOLDER: AtomicI64 = AtomicI64::new(0);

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

/// Whether a libc call made now is the code under simulation's.
pub fn simulated() -> bool {
    ME.get() != NONE && !INSIDE.get()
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
        PROGRESS.store(self.events, Ordering::Relaxed);
    }

    fn trace(&mut self, t: usize, what: std::fmt::Arguments) {
        if let Some(trace) = &self.trace {
            let mut line = Line { at: [0; 512], len: 0 };
            let _ = write!(line, "{} t{t} {} {what}", self.now, self.threads[t].name());
            line.at[line.len] = b'\n';
            raw::write(trace.file.as_raw_fd(), &line.at[..=line.len]);
        }
    }

    /// Say why the run cannot go on, with what every thread is doing, and end it.
    fn verdict(&self, code: i32, why: &str) -> ! {
        raw::complain(&format!("simos: {why}, at {:?}\n", Duration::from_nanos(self.now)));
        for &i in &self.live {
            let t = &self.threads[i];
            let stalled = if self.stalled.contains(&t.proc) { " (stalled)" } else { "" };
            raw::complain(&format!("  thread {i} \"{}\" of {:?}: {:?}{stalled}\n", t.name(), t.proc, t.wait));
        }
        raw::exit(code)
    }

    fn check_limit(&self) {
        if self.now > self.limit {
            self.verdict(EXIT_LIMIT, "virtual time passed the limit");
        }
    }

    /// The next thread to run. Expired deadlines are ready; with nobody to run the clock jumps to the earliest deadline.
    fn pick(&mut self) -> usize {
        loop {
            let now = self.now;
            self.ready.clear();
            let mut earliest = None;
            for &i in &self.live {
                let t = &mut self.threads[i];
                if t.deadline.is_some_and(|d| d <= now) {
                    (t.wait, t.woke, t.deadline) = (Wait::Ready, Woke::TimedOut, None);
                }
                match (t.wait, t.deadline) {
                    (Wait::Ready, _) if !self.stalled.contains(&t.proc) => self.ready.push(i),
                    (_, Some(d)) => earliest = Some(earliest.map_or(d, |e: u64| e.min(d))),
                    _ => {}
                }
            }
            if !self.ready.is_empty() {
                let n = match &mut self.policy {
                    Policy::Random { .. } => self.ready[self.rng.below(self.ready.len())],
                    Policy::Pct(p) => {
                        if p.steps >= p.fair_at {
                            let passed_over = self.ready.iter().copied().min_by_key(|&i| self.threads[i].ran).expect("not empty");
                            self.threads[passed_over].priority = p.ceiling;
                            (p.ceiling, p.fair_at) = (p.ceiling + 1, p.steps + FAIR);
                        }
                        let n = self.ready.iter().copied().max_by_key(|&i| self.threads[i].priority).expect("not empty");
                        self.threads[n].ran = p.steps;
                        n
                    }
                };
                self.note(1, n as u64);
                return n;
            }
            match earliest {
                Some(d) => self.now = d,
                None => self.verdict(EXIT_HANG, "every thread is asleep or stalled and no deadline is pending"),
            }
            self.check_limit();
        }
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
    pub fn preempt(&mut self, event: Event, detail: u64) {
        let s = sim();
        s.now += 200 + s.rng.next() % 2_000;
        s.note(event as u64, detail);
        s.trace(self.me, format_args!("{event:?} {detail}"));
        s.check_limit();
        match &mut s.policy {
            Policy::Random { one_in } => {
                if s.rng.below(*one_in) != 0 {
                    return;
                }
            }
            Policy::Pct(p) => {
                p.steps += 1;
                while let Some(&(_, priority)) = p.changes.last().filter(|(at, _)| *at <= p.steps) {
                    s.threads[self.me].priority = priority;
                    p.changes.pop();
                }
            }
        }
        self.reschedule();
    }

    /// `sched_yield`: the caller asks for someone else to run.
    pub fn yield_now(&mut self) {
        let s = sim();
        s.now += 200;
        s.note(3, self.me as u64);
        s.check_limit();
        if let Policy::Pct(p) = &mut s.policy {
            // Or the highest thread, spinning on yield, would be picked again for ever.
            s.threads[self.me].priority = p.demoted();
        }
        self.reschedule();
    }

    fn reschedule(&mut self) {
        let next = sim().pick();
        self.switch(next);
    }

    /// The running thread is at `door`, before it takes effect or `after`. If a trap waited for this one, the thread stays here until it is
    /// [released](Trap::release).
    pub fn pass(&mut self, door: Door, after: bool) {
        let s = sim();
        if s.traps.is_empty() {
            return;
        }
        let proc = s.threads[self.me].proc.0;
        let mut sprung = Vec::new();
        for (id, trap) in s.traps.iter_mut().enumerate() {
            let Trapped::Armed { procs, door: at, after: side, left } = trap else { continue };
            if *at != door || *side != after || !procs.contains(&proc) {
                continue;
            }
            *left -= 1;
            if *left == 0 {
                *trap = Trapped::Sprung { released: false };
                sprung.push(id);
            }
        }
        // Every waiter is woken before the thread stays for any: one of them may kill it here.
        for &id in &sprung {
            sim().note(8, id as u64);
            self.wake(Wait::Trap(id), usize::MAX);
        }
        for id in sprung {
            while matches!(sim().traps[id], Trapped::Sprung { released: false }) {
                self.block(Wait::Held(id), None);
            }
        }
    }

    /// Sleep until another thread makes this one ready or `deadline` (virtual ns) passes.
    pub fn block(&mut self, wait: Wait, deadline: Option<u64>) -> Woke {
        let s = sim();
        s.now += 200;
        s.arrivals += 1;
        let t = &mut s.threads[self.me];
        (t.wait, t.deadline, t.woke, t.arrived) = (wait, deadline, Woke::Signaled, s.arrivals);
        s.note(4, self.me as u64);
        s.trace(self.me, format_args!("block {wait:?}"));
        s.check_limit();
        self.reschedule();
        sim().threads[self.me].woke
    }

    /// Wake up to `n` threads in `wait`, the one that has waited longest first. How many woke.
    pub fn wake(&mut self, wait: Wait, n: usize) -> usize {
        let s = sim();
        let mut woken = 0;
        while woken < n {
            let first = s.live.iter().copied().filter(|&i| s.threads[i].wait == wait).min_by_key(|&i| s.threads[i].arrived);
            let Some(i) = first else { break };
            let t = &mut s.threads[i];
            (t.wait, t.woke, t.deadline) = (Wait::Ready, Woke::Signaled, None);
            woken += 1;
        }
        woken
    }

    fn switch(&mut self, next: usize) {
        if next == self.me {
            return;
        }
        let s = sim();
        s.trace(next, format_args!("run"));
        let mine = s.threads[self.me].baton;
        pass(s.threads[next].baton);
        take(mine);
        resumed(self.me);
    }

    /// Register a thread about to be created; it is ready once [`Self::born`] says it exists.
    pub fn conceive(&mut self) -> usize {
        let s = sim();
        let parent = &s.threads[self.me];
        let (proc, name) = (parent.births_in.unwrap_or(parent.proc), parent.name);
        let priority = match &s.policy {
            Policy::Random { .. } => 0,
            Policy::Pct(p) => p.priority(&mut s.rng),
        };
        let mut thread = Thread::new(proc, name, priority, Wait::Exited);
        // Not passed over yet: it has only just come to be.
        if let Policy::Pct(p) = &s.policy {
            thread.ran = p.steps;
        }
        s.threads.push(thread);
        s.threads.len() - 1
    }

    /// Take a heap or stack address into the fingerprint. The run's addresses follow from its seed alone, so anything from outside that reaches the
    /// allocator (a number that sizes or orders an allocation) shows as two plays that differ, the first time and not only when a lock's wait table
    /// is shared by chance.
    pub fn saw(&mut self, address: u64) {
        sim().note(7, address);
    }

    pub fn born(&mut self, t: usize, pthread: libc::pthread_t) {
        let s = sim();
        (s.threads[t].wait, s.threads[t].pthread) = (Wait::Ready, pthread);
        s.live.push(t);
    }

    /// The creation failed: the thread [`Self::conceive`] registered never was.
    pub fn miscarry(&mut self) {
        sim().threads.pop();
    }

    pub fn thread_of(&self, pthread: libc::pthread_t) -> Option<usize> {
        // the newest: glibc reuses a joined thread's pthread_t
        sim().threads.iter().rposition(|t| t.pthread == pthread)
    }

    /// Wait for thread `t` to exit.
    pub fn join(&mut self, t: usize) {
        loop {
            match sim().threads[t].wait {
                Wait::Exited => return,
                Wait::Killed => sim().verdict(EXIT_HANG, &format!("thread {} joins killed thread {t}: a killed process is never reaped by another", self.me)),
                _ => self.block(Wait::Join(t), None),
            };
        }
    }

    pub fn set_name(&mut self, t: usize, name: &[u8]) {
        let mut n = [0; 16];
        let len = name.len().min(15);
        n[..len].copy_from_slice(&name[..len]);
        sim().threads[t].name = n;
    }
}

impl Thread {
    fn new(proc: Proc, name: [u8; 16], priority: i64, wait: Wait) -> Self {
        let baton = Box::leak(Box::new(AtomicU32::new(0)));
        Self { baton, proc, wait, deadline: None, woke: Woke::Signaled, pthread: 0, name, arrived: 0, priority, ran: 0, births_in: None }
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
    // A thread that exited passed the baton before glibc took it apart. Let that finish while nothing else runs: it frees memory and returns its
    // stack to a cache, and a run must not depend on how far it got.
    if let Some(tid) = sim().leaving.take() {
        while raw::alive(tid) {
            raw::yield_cpu();
        }
    }
    HOLDER.store(my_tid(), Ordering::Relaxed);
}

/// This thread's kernel id, asked once: the baton changes hands too often for a syscall each time.
fn my_tid() -> i64 {
    thread_local! {
        static TID: Cell<i64> = const { Cell::new(0) };
    }
    if TID.get() == 0 {
        TID.set(raw::tid());
    }
    TID.get()
}

/// A new thread's first act: become simulated thread `me` and wait for the baton. `baton` is read by the creator, before the thread runs.
/// It does not spin before sleeping on it: that halves a switch on an idle machine and doubles it on a loaded one, and stories run one per core.
pub fn newborn(me: usize, baton: &'static AtomicU32) {
    take(baton);
    ME.set(me);
    resumed(me);
}

static ON_RUN: OnceLock<fn(Proc)> = OnceLock::new();

/// Tell `f` whose thread runs, each time the baton reaches one. A static of the code under simulation is one for all its processes; one that is
/// a process's own in production is set from here. `f` makes no hooked call.
pub fn on_run(f: fn(Proc)) {
    ON_RUN.set(f).expect("one listener");
}

fn resumed(me: usize) {
    if let Some(f) = ON_RUN.get() {
        f(sim().threads[me].proc);
    }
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
    let s = sim();
    s.threads[me].wait = Wait::Exited;
    s.live.retain(|&i| i != me);
    s.trace(me, format_args!("exit"));
    c.wake(Wait::Join(me), usize::MAX);
    let next = sim().pick();
    let s = sim();
    s.leaving = Some(my_tid());
    s.trace(next, format_args!("run"));
    let baton = s.threads[next].baton;
    ME.set(NONE);
    pass(baton);
}

pub fn start(config: Config) {
    // SAFETY: no simulated thread exists yet.
    let slot = unsafe { &mut *SIM.0.get() };
    assert!(slot.is_none(), "one simulation per OS process");
    let trace = config.trace.map(|path| {
        let file = std::fs::File::create(&path).unwrap_or_else(|e| panic!("trace file {}: {e}", path.display()));
        TRACING.store(true, Ordering::Relaxed);
        Trace { file }
    });
    let mut rng = Rng::new(mix(config.seed));
    let policy = match config.schedule {
        Schedule::Random { one_in } => Policy::Random { one_in: one_in.max(1) },
        Schedule::Pct { depth } => Policy::Pct(Pct::new(depth.max(1), &mut rng)),
    };
    let priority = match &policy {
        Policy::Random { .. } => 0,
        Policy::Pct(p) => p.priority(&mut rng),
    };
    let mut main = Thread::new(Proc::WORLD, *b"main\0\0\0\0\0\0\0\0\0\0\0\0", priority, Wait::Ready);
    // SAFETY: always valid.
    main.pthread = unsafe { libc::pthread_self() };
    let mut threads = Vec::with_capacity(256);
    threads.push(main);
    let mut live = Vec::with_capacity(256);
    live.push(0);
    *slot = Some(Sim {
        threads,
        live,
        now: 0,
        limit: u64::try_from(config.limit.as_nanos()).unwrap_or(u64::MAX),
        rng,
        entropy: Rng::new(mix(config.seed ^ 0x656e_7472_6f70_79)),
        policy,
        fingerprint: config.seed,
        events: 0,
        arrivals: 0,
        skew: Vec::new(),
        stalled: Vec::new(),
        traps: Vec::new(),
        ready: Vec::with_capacity(256),
        trace,
        leaving: None,
    });
    HOLDER.store(raw::tid(), Ordering::Relaxed);
    ME.set(0);
    ARMED.store(true, Ordering::Release);
}

/// The first thread leaves the simulation holding the baton, so no other simulated thread runs again.
pub fn stop() -> Report {
    ARMED.store(false, Ordering::Release);
    let s = sim();
    ME.set(NONE);
    Report { fingerprint: s.fingerprint, events: s.events, threads: s.threads.len(), virtual_time: Duration::from_nanos(s.now) }
}

/// Start the thread outside the simulation that ends a run no hook can end: the baton's holder blocked in the real kernel, or looping without
/// reaching a preemption point. Returns once it is running, so that nothing of its start happens beside a simulated thread.
pub fn watch() {
    let up = std::sync::Arc::new(AtomicBool::new(false));
    let started = std::sync::Arc::clone(&up);
    std::thread::Builder::new()
        .name("watchdog".into())
        .spawn(move || {
            started.store(true, Ordering::Release);
            let (mut last, mut still) = (0, 0);
            loop {
                raw::sleep_secs(1);
                let now = PROGRESS.load(Ordering::Relaxed);
                still = if ARMED.load(Ordering::Acquire) && now == last { still + 1 } else { 0 };
                last = now;
                if still >= STUCK_SECS {
                    let tid = HOLDER.load(Ordering::Relaxed);
                    let name = std::fs::read_to_string(format!("/proc/self/task/{tid}/comm")).unwrap_or_default();
                    raw::complain(&format!("simos: thread \"{}\" ran {STUCK_SECS} real seconds without reaching a preemption point\n", name.trim()));
                    raw::exit(EXIT_STUCK);
                }
            }
        })
        .expect("the watchdog starts");
    while !up.load(Ordering::Acquire) {
        raw::yield_cpu();
    }
}

pub fn with_proc<R>(proc: Proc, f: impl FnOnce() -> R) -> R {
    let set = |p| enter(|c| std::mem::replace(&mut sim().threads[c.me].births_in, p)).expect("inside a simulation");
    let before = set(Some(proc));
    let r = f();
    set(before);
    r
}

pub fn kill(proc: Proc) {
    assert_ne!(proc, Proc::WORLD, "the world is not a process that can die");
    enter(|c| {
        let s = sim();
        s.note(2, u64::from(proc.0));
        s.trace(c.me, format_args!("kill {proc:?}"));
        for &i in &s.live {
            let t = &mut s.threads[i];
            if t.proc == proc {
                (t.wait, t.deadline) = (Wait::Killed, None);
            }
        }
        s.live.retain(|&i| s.threads[i].wait != Wait::Killed);
        s.stalled.retain(|p| *p != proc);
        let orphaned = s.live.iter().find(|&&i| matches!(s.threads[i].wait, Wait::Join(t) if s.threads[t].wait == Wait::Killed));
        if let Some(&i) = orphaned {
            s.verdict(EXIT_HANG, &format!("thread {i} joins a thread of killed {proc:?}: a killed process is never reaped by another"));
        }
        if s.threads[c.me].proc == proc {
            c.reschedule();
        }
    })
    .expect("inside a simulation");
}

pub fn stall(proc: Proc) {
    assert_ne!(proc, Proc::WORLD, "nothing could resume the world");
    enter(|c| {
        let s = sim();
        if s.stalled.contains(&proc) {
            return;
        }
        s.note(5, u64::from(proc.0));
        s.trace(c.me, format_args!("stall {proc:?}"));
        s.stalled.push(proc);
        // A stop interrupts a futex wait, and the kernel restarts it on continue: meanwhile the thread is in no queue, so a wake cannot be spent on
        // it. Here it returns as from a spurious wake, which every futex caller allows for.
        for &i in &s.live {
            let t = &mut s.threads[i];
            if t.proc == proc && matches!(t.wait, Wait::Futex(_)) {
                (t.wait, t.woke, t.deadline) = (Wait::Ready, Woke::Signaled, None);
            }
        }
        if s.threads[c.me].proc == proc {
            c.reschedule();
        }
    })
    .expect("inside a simulation");
}

pub fn arm(procs: std::ops::Range<u32>, door: Door, after: bool, nth: u32) -> Trap {
    enter(|_| {
        let traps = &mut sim().traps;
        traps.push(Trapped::Armed { procs, door, after, left: nth.max(1) });
        Trap(traps.len() - 1)
    })
    .expect("inside a simulation")
}

pub fn pass_door(door: Door, after: bool) {
    enter(|c| c.pass(door, after));
}

pub fn disarm() {
    enter(|c| {
        for id in 0..sim().traps.len() {
            if matches!(sim().traps[id], Trapped::Armed { .. }) {
                sim().traps[id] = Trapped::Off;
                c.wake(Wait::Trap(id), usize::MAX);
            }
        }
    })
    .expect("inside a simulation");
}

impl Trap {
    /// Sleep until the door is come to (`true`) or the traps are [disarmed](disarm).
    pub fn wait(&self) -> bool {
        enter(|c| loop {
            match sim().traps[self.0] {
                Trapped::Sprung { .. } => return true,
                Trapped::Off => return false,
                Trapped::Armed { .. } => drop(c.block(Wait::Trap(self.0), None)),
            }
        })
        .expect("inside a simulation")
    }

    /// Let the thread in the doorway go on, unless it was killed there.
    pub fn release(self) {
        enter(|c| {
            sim().traps[self.0] = Trapped::Sprung { released: true };
            c.wake(Wait::Held(self.0), usize::MAX);
        })
        .expect("inside a simulation");
    }
}

pub fn resume(proc: Proc) {
    enter(|c| {
        let s = sim();
        s.note(6, u64::from(proc.0));
        s.trace(c.me, format_args!("resume {proc:?}"));
        s.stalled.retain(|p| *p != proc);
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
