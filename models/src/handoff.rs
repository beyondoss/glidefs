//! The live handoff, predecessor to successor (`glidefs/src/handoff/`), as a Stateright model whose every decision is a call into
//! `glidefs-kernels`: `handoff_phase` (the gates `enter`/`exit`/`freeze`/`cut`/`unfreeze`/`flush_enter`, `takeover_verdict`,
//! `abort_verdict`, `abort_quiet`, `gate_after`, `revival_complete`, `end_reopens`), `durability::freeze_verdict` and `wal_lock`
//! (`observe`, `claim`). No decision is restated here: a mutant of a kernel (`--features mut_x`) is a mutant of this model.
//!
//! Actors: up to [`N`] daemons (a cold one, a predecessor, its successor, the successor's successor), the guest, the local disk, the
//! store's head, the kernel's two flock slots, the ublk device, and the faults (a process killed at any step, a power loss, a supervisor
//! restart). A daemon's steps are the production lines `correspondence::Site` names; `Act::site` is that table.
//!
//! Properties (the tests in `tests/handoff.rs` run them):
//! * H1 one writer: at most one live daemon is reachable by the guest (device or listener) and admits a write or a store PUT.
//! * H1b a live successor past PREDS_DEAD is the only daemon admitting a write or a PUT (its replay writes the shared files).
//! * H2 no acknowledged write is lost: a daemon that admits writes has applied every acknowledged write and holds the store's head; no
//!   append is made from a view that lacks an earlier append. After a power loss only writes a FLUSH covered are owed.
//! * H3 never stuck: a state in which nothing can move has every live daemon's gates open and the device served, or the failure was
//!   raised (`loud`: a `NotServed`), or no daemon is left and a restart was not possible only because the budget is spent.
//!   Fairness axiom (environment, named): every wait ends: a timeout may fire at any step of a waiting actor and a failed reap is
//!   reported, so the only states without a move are the ends. The model is acyclic (every cycle of production is bounded by a budget).
//!
//! FINDING-1 (fixed): the successor holds the write gate of every device it recovers (`succ_hold`) until the predecessor's COMMIT, which the
//! predecessor sends after ALIVE; it revives only when COMMIT was not delivered. The model takes every interleaving: a write reaches the
//! successor at any step after the device recovery, ALIVE and COMMIT are separate steps, and a timeout may fire at any wait.
//!
//! The writer mark (bug 22, `cache_loss`): the head holds `hmark`, the id of the attach whose acknowledged writes may be unpublished (`0` = none),
//! and the local directory holds `disk`, the id it persisted (`0` = a lost or fresh directory). Every attach (a cold open, the successor's takeover)
//! decides through `cache_loss::attach_verdict` and sets the mark `cache_loss::mark_to_set` says, in `head_kernel::step_fresh` (Seize); a drain
//! that published everything clears it (`step_fresh` Clear). A lost directory (`DiskLoss`: the node or its SSD, with every process and every byte
//! not published) leaves the acknowledged writes owed only by the head, so a cold open over it is refused (`refused`, `loud`), never served: H2a
//! sees a daemon that serves with `app < acked` (`mut_cache_loss_today` is main: no mark, red). A handoff successor shares the predecessor's
//! directory, so its verdict is `Replay` and the mark stays.
//!
//! Abstractions (each over-approximates production unless a bound says otherwise, see the PR body for what is NOT covered): one volume;
//! the WAL is a prefix of numbered entries (`wal`), the store's head a number (`head`); a pipelined write is one in-flight counter; the
//! socket is a set of latched messages and "closed" is the peer's life; a process's every `Err` return is `SExit`.
use crate::correspondence::Site;
use glidefs_kernels::cache_loss::{self, Local, Verdict};
use glidefs_kernels::durability::{Freeze, freeze_verdict};
use glidefs_kernels::head_kernel as hk;
use glidefs_kernels::handoff_phase as hp;
use glidefs_kernels::handoff_phase::{Abort, Ended, Failed, Fetch, Gate, Phase, Takeover};
use glidefs_kernels::wal_lock::{self, Hold, Mode};
use stateright::{Model, Property};

/// Daemons that can ever exist in one run.
pub const N: usize = 4;
const NONE: u8 = 255;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Life {
    Unborn,
    Alive,
    Dead,
}

/// A daemon's place in its life: a cold start, or a handoff successor's progress through `run_successor`.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Ss {
    Cold,
    Preparing,
    HelloSent,
    Warm,
    ReadySent,
    GotCutover,
    GotPd,
    Replayed,
    Adopted,
    Recovered,
    /// ALIVE sent, waiting for COMMIT with every gate held.
    AliveSent,
    /// No COMMIT (timeout, EOF, an abort): `release_gates(false)` ran; the process is about to exit.
    NoCommit,
    Serving,
}

/// A gate as the kernel holds it (the kernel's `Gate` does not derive `Hash`).
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub struct G(u8, u8);
impl G {
    const OPEN: G = G(0, 0);
    fn k(self) -> Gate {
        let phase = match self.0 {
            0 => Phase::Serving,
            1 => Phase::Frozen,
            _ => Phase::Cut,
        };
        Gate { phase, inflight: u64::from(self.1) }
    }
    fn of(g: Gate) -> G {
        let p = match g.phase {
            Phase::Serving => 0,
            Phase::Frozen => 1,
            Phase::Cut => 2,
        };
        G(p, g.inflight as u8)
    }
    fn admits(self) -> bool {
        hp::enter(self.k()).is_some()
    }
    fn serving(self) -> bool {
        self.0 == 0
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct Dm {
    pub lf: Life,
    pub ss: Ss,
    /// The process that spawned it (its handoff parent), `NONE` for a cold start.
    pub par: u8,
    /// The write gate (`BlockHandler`) and the flush gate (`WriteCache::flush_gate`).
    pub gp: G,
    pub gf: G,
    /// Highest WAL entry its memory holds; the store head its manifest names.
    pub app: u8,
    pub man: u8,
    /// The guest (ublk device or an NBD listener) can reach it.
    pub lis: bool,
}

/// The predecessor's side of the attempt in flight.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Pp {
    Idle,
    Spawned,
    Acked,
    Freezing,
    Flushing,
    Frozen,
    CutoverSent,
    CutDone,
    PdSent,
    /// ALIVE received: COMMIT is next.
    AliveRecvd,
    /// A failure past the freeze (`abort_after_freeze`): the `Failed` kind is in `State::fail`.
    Aborting,
    Reviving,
    /// `finish_attempt` with the outcome (an `Ended`).
    Ending(En),
    /// `Succeeded` or `NotServed`: the caches reopened where `end_reopens` says, the process is about to exit.
    Exiting(En),
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum En {
    Aborted,
    Revived,
    Succeeded,
    NotServed,
}
impl En {
    fn k(self) -> Ended {
        match self {
            En::Aborted => Ended::Aborted,
            En::Revived => Ended::Revived,
            En::Succeeded => Ended::Succeeded,
            En::NotServed => Ended::NotServed,
        }
    }
}

const HELLO: u8 = 1;
const ACK: u8 = 2;
const READY: u8 = 4;
const CUT: u8 = 8;
const PD: u8 = 16;
const ALIVE: u8 = 32;
const COMMIT: u8 = 64;

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct State {
    pub d: [Dm; N],
    /// The flock holder of each lockfile inode (`wal.lock`, `wal.handoff.lock`); released on the holder's death.
    pub slot: [u8; 2],
    /// The ublk device's owner; `NONE` = quiesced.
    pub dev: u8,
    /// WAL entries appended (page cache), the prefix fsynced, the store's head, the guest's acknowledged and durably acknowledged prefixes.
    pub wal: u8,
    pub synced: u8,
    pub head: u8,
    pub acked: u8,
    pub durable: u8,
    // the attempt
    pub pp: Pp,
    pub ap: u8,
    pub sx: u8,
    pub snap: u8,
    pub fail: u8,
    pub reaped: bool,
    /// The predecessor's cutover dropped its devices and they are not back.
    pub dropped: bool,
    pub msg: u8,
    // budgets and ledgers
    pub w: u8,
    pub fl: u8,
    pub kills: u8,
    pub power: u8,
    pub restarts: u8,
    pub attempts: u8,
    pub done: u8,
    pub aborted: u8,
    pub revived: u8,
    pub loud: bool,
    /// Sticky: an append made by a daemon whose view lacked an earlier append.
    pub stale: bool,
    /// The head's writer mark (`0` = none) and the attach id the local directory holds (`0` = lost or fresh); the ids minted so far.
    pub hmark: u8,
    pub disk: u8,
    pub ids: u8,
    /// Ledgers: directories lost, volumes drained, attaches refused for a cache the head's mark does not name.
    pub lost: u8,
    pub drains: u8,
    pub refused: u8,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Act {
    WriteBegin(u8),
    WriteEnd(u8),
    Flush(u8),
    PackBegin(u8),
    PackEnd(u8),
    Kill(u8),
    PowerLoss,
    /// The node or its SSD is lost: every process and every byte not published.
    DiskLoss,
    /// A clean detach: everything published, the head's mark cleared, the process gone.
    Drain(u8),
    ColdStart,
    PSpawn,
    PRecvHello,
    PRecvReady,
    PEarlyAbort,
    PCut,
    PCutTimeout,
    PFlushSync,
    PFlushFail,
    PSendCutover(bool),
    PCutoverStep(u8),
    PSendPd(bool),
    PRecvAlive,
    PAliveFail,
    PSendCommit(bool),
    PReap(bool),
    PRevive(u8),
    PFinishReap(bool),
    PEnd,
    PExit,
    SHello,
    SRecvAck,
    SReady,
    SRecvCutover,
    SRecvPd,
    SReplay,
    SFetch(u8),
    SRecover,
    SAlive,
    SRecvCommit,
    SNoCommit,
    SExit(u8),
}

impl Act {
    /// The production line this step stands for (`models/CORRESPONDENCE.md`).
    pub fn site(&self) -> Site {
        match self {
            Act::WriteBegin(_) => Site::HoWriteEnter,
            Act::WriteEnd(_) => Site::HoWalAppend,
            Act::Flush(_) => Site::HoGuestFlush,
            Act::PackBegin(_) => Site::HoPackEnter,
            Act::PackEnd(_) => Site::HoPackCommit,
            Act::Kill(_) => Site::HoProcessDies,
            Act::PowerLoss => Site::HoPowerLoss,
            Act::DiskLoss => Site::HoDiskLoss,
            Act::Drain(_) => Site::HoDrain,
            Act::ColdStart => Site::HoColdOpen,
            Act::PSpawn => Site::HoSpawn,
            Act::PRecvHello => Site::HoRecvHello,
            Act::PRecvReady => Site::HoRecvReady,
            Act::PEarlyAbort => Site::HoEarlyAbort,
            Act::PCut => Site::HoCut,
            Act::PCutTimeout => Site::HoCutTimeout,
            Act::PFlushSync => Site::HoFlushSync,
            Act::PFlushFail => Site::HoFreezeVerdict,
            Act::PSendCutover(_) => Site::HoSendCutover,
            Act::PCutoverStep(_) => Site::HoCutoverStep,
            Act::PSendPd(_) => Site::HoSendPd,
            Act::PRecvAlive => Site::HoRecvAlive,
            Act::PAliveFail => Site::HoAliveFail,
            Act::PSendCommit(_) => Site::HoSendCommit,
            Act::PReap(_) => Site::HoReap,
            Act::PRevive(_) => Site::HoRevive,
            Act::PFinishReap(_) => Site::HoFinishReap,
            Act::PEnd => Site::HoEnd,
            Act::PExit => Site::HoExit,
            Act::SHello => Site::HoSendHello,
            Act::SRecvAck => Site::HoWalClaim,
            Act::SReady => Site::HoSendReady,
            Act::SRecvCutover => Site::HoRecvCutover,
            Act::SRecvPd => Site::HoRecvPd,
            Act::SReplay => Site::HoReplayTail,
            Act::SFetch(_) => Site::HoTakeoverVerdict,
            Act::SRecover => Site::HoRecoverDevices,
            Act::SAlive => Site::HoSendAlive,
            Act::SRecvCommit => Site::HoRecvCommit,
            Act::SNoCommit => Site::HoNoCommit,
            Act::SExit(_) => Site::HoSuccessorErr,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Cfg {
    pub writes: u8,
    pub packs: u8,
    pub kills: u8,
    pub power: u8,
    pub restarts: u8,
    pub attempts: u8,
    /// A successor's takeover may fail its manifest read (a lost reply).
    pub fetch_faults: bool,
    /// Directories that may be lost (bug 22), and clean drains of the serving daemon.
    pub disk_loss: u8,
    pub drains: u8,
}

pub struct Handoff {
    pub cfg: Cfg,
}

/// The head the register holds with writer mark `mark`, as the kernel decodes it (a live head at token 1, incarnation 1).
fn head_with(mark: u8) -> hk::Fresh {
    let w = hk::Wire {
        fmt: hk::FMT,
        vol: 1,
        inc: 1,
        ver: 1,
        tok: 1,
        life_tag: 1,
        def: 0,
        published: 1,
        cut_hw: 0,
        indexed_tag: 0,
        man_tag: 0,
        man: 0,
        holder: 0,
        class_tag: 0,
        mark: u128::from(mark),
        mark_since: u64::from(mark != 0),
        rollbacks: 0,
    };
    hk::decode(&w, hk::WIRE_LEN, true).expect("a valid head decodes")
}

/// An attach over the head's mark `hmark` and the directory's `disk`, minting `id` for a `Proceed`: the head's mark and the directory's id after it, and
/// whether `id` was used. `None`: the verdict is `CacheLost` (nothing opens). The directory persists the id before the seize's CAS sets it in the head.
fn attach(hmark: u8, disk: u8, id: u8) -> Option<(u8, u8, bool)> {
    let local = if disk == 0 { Local::Absent } else { Local::Attached(u128::from(disk)) };
    let verdict = cache_loss::attach_verdict(u128::from(hmark), local);
    if verdict == Verdict::CacheLost {
        return None;
    }
    let mark = cache_loss::mark_to_set(verdict, u128::from(id));
    if mark == 0 {
        return Some((hmark, disk, false));
    }
    let seize = hk::FreshEvent::Seize { inc: 1, tok: 1, holder: 0, class: hk::Class::Instance, mark };
    let c = hk::step_fresh(&head_with(hmark), &seize).expect("a seize over a head with no mark is admitted");
    Some((c.head().mark as u8, mark as u8, true))
}

/// The drain that published everything clears the head's mark (`head_kernel::step_fresh` Clear, fenced by the token the writer holds).
fn clear(hmark: u8) -> u8 {
    let c = hk::step_fresh(&head_with(hmark), &hk::FreshEvent::Clear { inc: 1, held: 1 }).expect("a clear by the holder is admitted");
    c.head().mark as u8
}

fn failed(code: u8) -> Failed {
    match code {
        0 => Failed::CutoverSend,
        1 => Failed::CutoverStep,
        2 => Failed::PredsDeadSend,
        3 => Failed::AfterPredsDead,
        _ => Failed::CommitSend,
    }
}

impl State {
    fn alive(&self, i: usize) -> bool {
        self.d[i].lf == Life::Alive
    }
    /// Reachable by the guest and admitting a write or a store PUT: the writers of H1.
    fn writer(&self, i: usize) -> bool {
        self.alive(i) && self.d[i].lis && (self.d[i].gp.admits() || hp::flush_enter(self.d[i].gf.k()).is_some())
    }
    fn s_alive(&self) -> bool {
        self.sx != NONE && self.alive(self.sx as usize)
    }
    fn first_unborn(&self) -> Option<usize> {
        (0..N).find(|&i| self.d[i].lf == Life::Unborn)
    }
    /// The process dies (killed, crashed, exited): its flocks release, the device it held quiesces, its attempt ends.
    fn die(&mut self, i: usize) {
        self.d[i].lf = Life::Dead;
        self.d[i].lis = false;
        for k in 0..2 {
            if self.slot[k] == i as u8 {
                self.slot[k] = NONE;
            }
        }
        if self.dev == i as u8 {
            self.dev = NONE;
        }
        if self.ap == i as u8 && self.pp != Pp::Idle {
            self.pp = Pp::Idle;
        }
    }
    fn unfreeze_all(&mut self, quiet: bool) {
        let p = self.ap as usize;
        self.d[p].gp = G::of(hp::unfreeze(self.d[p].gp.k(), quiet));
        self.d[p].gf = G::of(hp::unfreeze(self.d[p].gf.k(), quiet));
    }
    fn slot_view(&self, i: usize, mode: Mode) -> (wal_lock::Slot, wal_lock::Slot) {
        let mut v = [wal_lock::Slot::Busy; 2];
        for k in 0..2 {
            let free = self.slot[k] == NONE;
            // The direct parent holds the kernel's exclusive lock on this inode (`parent_holds`, /proc/locks).
            let parent = !free && mode == Mode::Passive && self.d[i].par != NONE && self.slot[k] == self.d[i].par && self.alive(self.d[i].par as usize);
            v[k] = wal_lock::observe(true, true, true, true, free, parent);
        }
        (v[0], v[1])
    }
}

impl Model for Handoff {
    type State = State;
    type Action = Act;

    fn init_states(&self) -> Vec<State> {
        let mut d = std::array::from_fn(|_| Dm { lf: Life::Unborn, ss: Ss::Cold, par: NONE, gp: G::OPEN, gf: G::OPEN, app: 0, man: 0, lis: false });
        d[0].lf = Life::Alive;
        d[0].lis = true;
        // The first daemon attached before the model starts: through the same verdict, so a kernel that sets no mark leaves none.
        let (hmark, disk, _) = attach(0, 0, 1).expect("an attach over no mark proceeds");
        vec![State {
            d,
            slot: [0, NONE],
            dev: 0,
            wal: 0,
            synced: 0,
            head: 0,
            acked: 0,
            durable: 0,
            pp: Pp::Idle,
            ap: NONE,
            sx: NONE,
            snap: 0,
            fail: 0,
            reaped: false,
            dropped: false,
            msg: 0,
            w: 0,
            fl: 0,
            kills: 0,
            power: 0,
            restarts: 0,
            attempts: 0,
            done: 0,
            aborted: 0,
            revived: 0,
            loud: false,
            stale: false,
            hmark,
            disk,
            ids: 1,
            lost: 0,
            drains: 0,
            refused: 0,
        }]
    }

    fn actions(&self, s: &State, out: &mut Vec<Act>) {
        let c = &self.cfg;
        let sa = s.s_alive();
        for i in 0..N {
            let d = &s.d[i];
            let u = i as u8;
            if d.lf != Life::Alive {
                continue;
            }
            // the guest
            if d.lis && s.w < c.writes && d.gp.admits() {
                out.push(Act::WriteBegin(u));
            }
            if d.gp.1 > 0 {
                out.push(Act::WriteEnd(u));
            }
            if d.lis && s.acked > s.durable {
                out.push(Act::Flush(u));
            }
            if d.lis && s.fl < c.packs && hp::flush_enter(d.gf.k()).is_some() {
                out.push(Act::PackBegin(u));
            }
            if d.gf.1 > 0 {
                out.push(Act::PackEnd(u));
            }
            if s.kills < c.kills {
                out.push(Act::Kill(u));
            }
            // A clean detach of the serving daemon, between handoffs: everything published, the head and the guest agree.
            if s.drains < c.drains
                && s.pp == Pp::Idle
                && matches!(d.ss, Ss::Cold | Ss::Serving)
                && d.lis
                && d.gp.serving()
                && d.gf.serving()
                && d.gp.1 == 0
                && d.gf.1 == 0
                && d.app == s.head
                && d.man == s.head
                && s.wal == s.head
                && s.acked <= s.head
            {
                out.push(Act::Drain(u));
            }
            // a successor's own failure at any step before it serves
            if !matches!(d.ss, Ss::Cold | Ss::Serving) {
                out.push(Act::SExit(u));
            }
        }
        if s.power < c.power && (0..N).any(|i| s.alive(i)) {
            out.push(Act::PowerLoss);
        }
        if s.lost < c.disk_loss && (0..N).any(|i| s.alive(i)) {
            out.push(Act::DiskLoss);
        }
        if s.restarts < c.restarts {
            if let Some(_c) = s.first_unborn() {
                let (a, b) = s.slot_view(0, Mode::Cold);
                if wal_lock::claim(Mode::Cold, a, b) == Hold::Primary && s.slot[0] == NONE {
                    out.push(Act::ColdStart);
                }
            }
        }
        // the predecessor
        if s.pp == Pp::Idle && s.attempts < c.attempts && s.first_unborn().is_some() {
            let any = (0..N).any(|i| s.alive(i) && matches!(s.d[i].ss, Ss::Cold | Ss::Serving) && s.d[i].lis && s.d[i].gp.serving() && s.d[i].gf.serving());
            if any {
                out.push(Act::PSpawn);
            }
        }
        let p = s.ap as usize;
        match s.pp {
            Pp::Idle => {}
            Pp::Spawned => {
                if sa && s.msg & HELLO != 0 {
                    out.push(Act::PRecvHello);
                }
                out.push(Act::PEarlyAbort);
            }
            Pp::Acked => {
                if sa && s.msg & READY != 0 {
                    out.push(Act::PRecvReady);
                }
                out.push(Act::PEarlyAbort);
            }
            Pp::Freezing => {
                if hp::cut(s.d[p].gp.k()).is_some() && hp::cut(s.d[p].gf.k()).is_some() {
                    out.push(Act::PCut);
                }
                out.push(Act::PCutTimeout);
            }
            Pp::Flushing => {
                out.push(Act::PFlushSync);
                out.push(Act::PFlushFail);
            }
            Pp::Frozen => {
                out.push(Act::PSendCutover(sa));
            }
            Pp::CutoverSent => {
                for r in 0..3 {
                    out.push(Act::PCutoverStep(r));
                }
            }
            Pp::CutDone => out.push(Act::PSendPd(sa)),
            Pp::PdSent => {
                if s.msg & ALIVE != 0 {
                    out.push(Act::PRecvAlive);
                }
                // A timeout may fire at any step of a wait (the fairness axiom), also with ALIVE on its way.
                out.push(Act::PAliveFail);
            }
            Pp::AliveRecvd => {
                if sa {
                    out.push(Act::PSendCommit(true));
                }
                out.push(Act::PSendCommit(false));
            }
            Pp::Aborting => {
                out.push(Act::PReap(true));
                if sa {
                    out.push(Act::PReap(false));
                }
            }
            Pp::Reviving => {
                for r in 0..3 {
                    out.push(Act::PRevive(r));
                }
            }
            Pp::Exiting(_) => out.push(Act::PExit),
            Pp::Ending(k) => {
                if sa && !matches!(k, En::Succeeded | En::NotServed) {
                    out.push(Act::PFinishReap(true));
                    out.push(Act::PFinishReap(false));
                } else {
                    out.push(Act::PEnd);
                }
            }
        }
        // the successor. While the predecessor decides to reap it (`Aborting`, `Ending`) the kill is already on its way: the successor takes
        // no protocol step (only its own failure, above); a reap that fails (`PReap(false)`) lets it run on.
        let reaping = matches!(s.pp, Pp::Aborting) || matches!(s.pp, Pp::Ending(k) if k != En::Succeeded);
        if s.sx != NONE && sa && !reaping {
            let x = s.sx as usize;
            let pa = s.ap != NONE && s.alive(s.ap as usize);
            match s.d[x].ss {
                Ss::Preparing if pa => out.push(Act::SHello),
                Ss::HelloSent if s.msg & ACK != 0 && pa => out.push(Act::SRecvAck),
                Ss::Warm if pa => out.push(Act::SReady),
                Ss::ReadySent if s.msg & CUT != 0 => out.push(Act::SRecvCutover),
                Ss::GotCutover if s.msg & PD != 0 => out.push(Act::SRecvPd),
                Ss::GotPd => out.push(Act::SReplay),
                Ss::Replayed => {
                    out.push(Act::SFetch(0));
                    if s.head == 0 {
                        out.push(Act::SFetch(1));
                    }
                    if c.fetch_faults {
                        out.push(Act::SFetch(2));
                    }
                }
                Ss::Adopted if s.dev == NONE => out.push(Act::SRecover),
                Ss::Recovered if pa => out.push(Act::SAlive),
                Ss::AliveSent => {
                    if s.msg & COMMIT != 0 {
                        out.push(Act::SRecvCommit);
                    }
                    // No COMMIT: a timeout (at any step), the predecessor's EOF or an abort.
                    out.push(Act::SNoCommit);
                }
                _ => {}
            }
        }
    }

    fn next_state(&self, s: &State, a: Act) -> Option<State> {
        let mut n = s.clone();
        let _site = a.site();
        let p = s.ap as usize;
        match a {
            Act::WriteBegin(i) => {
                let i = i as usize;
                n.d[i].gp = G::of(hp::enter(s.d[i].gp.k())?);
                n.w += 1;
            }
            Act::WriteEnd(i) => {
                let i = i as usize;
                if s.d[i].app != s.wal {
                    n.stale = true;
                }
                n.wal = s.wal + 1;
                n.d[i].app = n.wal;
                n.acked = n.wal;
                n.d[i].gp = G::of(hp::exit(s.d[i].gp.k()));
            }
            Act::Flush(_) => {
                n.synced = s.wal;
                n.durable = s.acked;
            }
            Act::PackBegin(i) => {
                let i = i as usize;
                n.d[i].gf = G::of(hp::flush_enter(s.d[i].gf.k())?);
                n.fl += 1;
            }
            Act::PackEnd(i) => {
                let i = i as usize;
                // The head CAS is conditioned on the manifest the daemon holds: a stale holder commits nothing.
                if s.d[i].man == s.head {
                    n.head = s.d[i].app;
                    n.d[i].man = s.d[i].app;
                }
                n.d[i].gf = G::of(hp::exit(s.d[i].gf.k()));
            }
            Act::Kill(i) => {
                n.kills += 1;
                n.die(i as usize);
            }
            Act::PowerLoss => {
                n.power += 1;
                for i in 0..N {
                    if n.alive(i) {
                        n.die(i);
                    }
                }
                n.wal = s.synced;
                n.acked = s.durable;
                n.pp = Pp::Idle;
            }
            Act::DiskLoss => {
                n.lost += 1;
                for i in 0..N {
                    if n.alive(i) {
                        n.die(i);
                    }
                }
                // The directory and its WAL are gone: only the published head survives. The guest's acknowledgements stand, owed by nobody now.
                n.disk = 0;
                n.wal = s.head;
                n.synced = s.head;
                n.pp = Pp::Idle;
            }
            Act::Drain(i) => {
                n.drains += 1;
                n.hmark = clear(s.hmark);
                n.die(i as usize);
            }
            Act::ColdStart => {
                let c = s.first_unborn()?;
                n.restarts += 1;
                // The cold open decides through the verdict before it opens anything (`cache_loss_verdict`): a refusal opens no daemon and is loud.
                match attach(s.hmark, s.disk, s.ids + 1) {
                    Some((hmark, disk, minted)) => {
                        n.hmark = hmark;
                        n.disk = disk;
                        n.ids += u8::from(minted);
                    }
                    None => {
                        n.refused += 1;
                        n.loud = true;
                        return Some(n);
                    }
                }
                n.slot[0] = c as u8;
                n.d[c] = Dm { lf: Life::Alive, ss: Ss::Cold, par: NONE, gp: G::OPEN, gf: G::OPEN, app: s.wal, man: s.head, lis: true };
                if s.dev == NONE {
                    n.dev = c as u8;
                }
            }
            Act::PSpawn => {
                let pr = (0..N).find(|&i| s.alive(i) && matches!(s.d[i].ss, Ss::Cold | Ss::Serving) && s.d[i].lis && s.d[i].gp.serving() && s.d[i].gf.serving())?;
                let x = s.first_unborn()?;
                n.attempts += 1;
                n.dropped = false;
                n.ap = pr as u8;
                n.sx = x as u8;
                n.msg = 0;
                n.pp = Pp::Spawned;
                n.d[x] = Dm { lf: Life::Alive, ss: Ss::Preparing, par: pr as u8, gp: G::OPEN, gf: G::OPEN, app: 0, man: 0, lis: false };
            }
            Act::PRecvHello => {
                n.snap = s.d[p].app;
                n.msg |= ACK;
                n.pp = Pp::Acked;
            }
            Act::PRecvReady => {
                n.d[p].gp = G::of(hp::freeze(s.d[p].gp.k()));
                n.d[p].gf = G::of(hp::freeze(s.d[p].gf.k()));
                n.pp = Pp::Freezing;
            }
            Act::PEarlyAbort => n.pp = Pp::Ending(En::Aborted),
            Act::PCut => {
                n.d[p].gp = G::of(hp::cut(s.d[p].gp.k())?);
                n.d[p].gf = G::of(hp::cut(s.d[p].gf.k())?);
                n.pp = Pp::Flushing;
            }
            Act::PCutTimeout => {
                // the cut did not complete in `CUT_WAIT`: freeze_verdict(false, _) aborts, Failed::FreezeFailed serves
                if freeze_verdict(false, false) != Freeze::Abort {
                    return None;
                }
                let v = hp::abort_verdict(Failed::FreezeFailed, false);
                if hp::gate_after(v, false) {
                    n.unfreeze_all(hp::abort_quiet(Failed::FreezeFailed, false));
                }
                n.pp = Pp::Ending(En::Aborted);
            }
            Act::PFlushSync => {
                n.synced = s.wal;
                if freeze_verdict(true, true) != Freeze::Frozen {
                    return None;
                }
                n.pp = Pp::Frozen;
            }
            Act::PFlushFail => {
                // The FLUSH after the cut failed: only `freeze_verdict` may let the handoff go on.
                if freeze_verdict(true, false) == Freeze::Frozen {
                    n.pp = Pp::Frozen;
                } else {
                    let v = hp::abort_verdict(Failed::FreezeFailed, false);
                    if hp::gate_after(v, false) {
                        n.unfreeze_all(hp::abort_quiet(Failed::FreezeFailed, false));
                    }
                    n.pp = Pp::Ending(En::Aborted);
                }
            }
            Act::PSendCutover(ok) => {
                if ok {
                    n.msg |= CUT;
                    n.pp = Pp::CutoverSent;
                } else {
                    n.fail = 0;
                    n.pp = Pp::Aborting;
                }
            }
            Act::PCutoverStep(r) => match r {
                0 => {
                    if s.dev == s.ap {
                        n.dev = NONE;
                        n.dropped = true;
                    }
                    n.pp = Pp::CutDone;
                }
                // the cutover failed having dropped the server (devices QUIESCED), or before
                1 => {
                    if s.dev == s.ap {
                        n.dev = NONE;
                        n.dropped = true;
                    }
                    n.fail = 1;
                    n.pp = Pp::Aborting;
                }
                _ => {
                    n.fail = 1;
                    n.pp = Pp::Aborting;
                }
            },
            Act::PSendPd(ok) => {
                if ok {
                    n.msg |= PD;
                    n.pp = Pp::PdSent;
                } else {
                    n.fail = 2;
                    n.pp = Pp::Aborting;
                }
            }
            Act::PRecvAlive => n.pp = Pp::AliveRecvd,
            Act::PSendCommit(ok) => {
                if ok {
                    n.msg |= COMMIT;
                    n.done += 1;
                    n.pp = Pp::Ending(En::Succeeded);
                } else {
                    n.fail = 4;
                    n.pp = Pp::Aborting;
                }
            }
            Act::PAliveFail => {
                n.fail = 3;
                n.pp = Pp::Aborting;
            }
            Act::PReap(ok) => {
                if ok && s.s_alive() {
                    n.die(s.sx as usize);
                    // `die` ends the attempt only when the predecessor died
                }
                let reaped = ok;
                n.reaped = reaped;
                let f = failed(s.fail);
                let v = hp::abort_verdict(f, reaped);
                let q = hp::abort_quiet(f, reaped);
                match v {
                    Abort::Serve => {
                        if hp::gate_after(v, false) {
                            n.unfreeze_all(q);
                        }
                        n.pp = Pp::Ending(En::Aborted);
                    }
                    Abort::Revive => n.pp = Pp::Reviving,
                    Abort::NotServed => n.pp = Pp::Ending(En::NotServed),
                }
            }
            Act::PRevive(r) => {
                let f = failed(s.fail);
                let v = hp::abort_verdict(f, s.reaped);
                let q = hp::abort_quiet(f, s.reaped);
                // 0: every device back; 1: one of two missing; 2: the revival failed
                let (complete, back) = match r {
                    0 => (hp::revival_complete(2, 0), true),
                    1 => (hp::revival_complete(2, 1), false),
                    _ => (false, false),
                };
                if back {
                    n.dev = s.ap;
                    n.dropped = false;
                }
                if r == 2 {
                    if hp::gate_after(v, false) {
                        n.unfreeze_all(q);
                    }
                    n.pp = Pp::Ending(En::NotServed);
                } else {
                    if hp::gate_after(v, complete) {
                        n.unfreeze_all(q);
                    }
                    n.pp = Pp::Ending(if complete { En::Revived } else { En::NotServed });
                }
            }
            Act::PFinishReap(ok) => {
                if ok {
                    n.die(s.sx as usize);
                    n.pp = s.pp;
                } else {
                    // `finish_attempt`: a successor that cannot be reaped while the export-set fence is held is `NotServed`
                    n.pp = Pp::Ending(En::NotServed);
                }
            }
            Act::PEnd => {
                let Pp::Ending(k) = s.pp else { return None };
                if hp::end_reopens(k.k()) {
                    n.d[p].gf = G::of(hp::unfreeze(s.d[p].gf.k(), true));
                }
                match k {
                    En::Aborted => {
                        n.aborted += 1;
                        n.pp = Pp::Idle;
                    }
                    En::Revived => {
                        n.revived += 1;
                        n.pp = Pp::Idle;
                    }
                    En::Succeeded => n.pp = Pp::Exiting(k),
                    En::NotServed => {
                        n.loud = true;
                        n.pp = Pp::Exiting(k);
                    }
                }
            }
            Act::PExit => n.die(p),
            Act::SHello => {
                n.msg |= HELLO;
                n.d[s.sx as usize].ss = Ss::HelloSent;
            }
            Act::SRecvAck => {
                let x = s.sx as usize;
                let (a, b) = s.slot_view(x, Mode::Passive);
                match wal_lock::claim(Mode::Passive, a, b) {
                    Hold::Primary => n.slot[0] = s.sx,
                    Hold::Alternate => n.slot[1] = s.sx,
                    _ => {
                        // refused: the successor returns the error and exits
                        n.die(x);
                        return Some(n);
                    }
                }
                n.d[x].app = s.wal;
                n.d[x].man = s.head;
                n.d[x].gf = G::of(hp::freeze(Gate { phase: Phase::Serving, inflight: 0 }));
                n.d[x].ss = Ss::Warm;
            }
            Act::SReady => {
                n.msg |= READY;
                n.d[s.sx as usize].ss = Ss::ReadySent;
            }
            Act::SRecvCutover => n.d[s.sx as usize].ss = Ss::GotCutover,
            Act::SRecvPd => n.d[s.sx as usize].ss = Ss::GotPd,
            Act::SReplay => {
                let x = s.sx as usize;
                n.d[x].app = s.wal;
                n.d[x].ss = Ss::Replayed;
            }
            Act::SFetch(r) => {
                let x = s.sx as usize;
                let fetch = match r {
                    // The head fetch is the successor's attach, decided through the verdict like every writer's: the predecessor's directory is the
                    // successor's, so the verdict is `Replay` and the mark stays; a mark this directory does not own fails the fetch.
                    0 => match attach(s.hmark, s.disk, s.ids + 1) {
                        Some((hmark, disk, minted)) => {
                            n.hmark = hmark;
                            n.disk = disk;
                            n.ids += u8::from(minted);
                            Fetch::Fetched
                        }
                        None => {
                            n.refused += 1;
                            Fetch::Failed
                        }
                    },
                    1 => Fetch::Absent,
                    _ => Fetch::Failed,
                };
                match hp::takeover_verdict(u64::from(s.d[x].app), u64::from(s.snap), fetch, s.d[x].man == 0) {
                    Takeover::Adopt => {
                        if r == 0 {
                            n.d[x].man = s.head;
                        }
                        n.d[x].ss = Ss::Adopted;
                    }
                    Takeover::Refuse => n.die(x),
                }
            }
            Act::SRecover => {
                let x = s.sx as usize;
                // `hold_gates` runs before the devices are recovered: the guest's writes reach a held gate.
                n.d[x].gp = G::of(hp::succ_hold(s.d[x].gp.k()));
                n.dev = s.sx;
                n.d[x].lis = true;
                n.d[x].ss = Ss::Recovered;
            }
            Act::SAlive => {
                let x = s.sx as usize;
                n.msg |= ALIVE;
                n.d[x].ss = Ss::AliveSent;
            }
            Act::SRecvCommit => {
                let x = s.sx as usize;
                n.d[x].gp = G::of(hp::succ_release(s.d[x].gp.k(), true));
                // `reopen_caches(true)` (server.rs), after `run_successor` returned.
                n.d[x].gf = G::of(hp::unfreeze(s.d[x].gf.k(), true));
                n.d[x].ss = Ss::Serving;
            }
            Act::SNoCommit => {
                let x = s.sx as usize;
                n.d[x].gp = G::of(hp::succ_release(s.d[x].gp.k(), false));
                n.d[x].ss = Ss::NoCommit;
            }
            Act::SExit(i) => n.die(i as usize),
        }
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("H1 one writer: at most one live daemon admits a write or a PUT and is reachable", |_, s: &State| {
                (0..N).filter(|&i| s.writer(i)).count() <= 1
            }),
            // Replay writes the shared data file and the flushing file (`replay_wal_tail`, `recover_pending_flush_file`): from PREDS_DEAD to its
            // end a live successor is the only daemon that may admit a write or a PUT. Since FINDING-1 the successor admits none itself until
            // COMMIT, so H1 alone no longer sees a predecessor reopened beside an unreaped successor (`mut_h_serves_unreaped`).
            Property::always("H1b a live successor past PREDS_DEAD is the only daemon admitting a write or a PUT", |_, s: &State| {
                !s.s_alive()
                    || !matches!(s.d[s.sx as usize].ss, Ss::GotPd | Ss::Replayed | Ss::Adopted | Ss::Recovered | Ss::AliveSent | Ss::NoCommit)
                    || (0..N).all(|i| i == s.sx as usize || !s.writer(i))
            }),
            Property::always("H2a no acknowledged write is lost: no append from a stale view, every writer has applied every ack", |_, s: &State| {
                !s.stale && (0..N).filter(|&i| s.writer(i)).all(|i| s.d[i].app >= s.acked)
            }),
            Property::always("H2b a writer holds the store's head (the manifest it serves is current)", |_, s: &State| {
                (0..N).filter(|&i| s.writer(i)).all(|i| s.d[i].man == s.head)
            }),
            Property::always("H4 a writer's directory owns the head's mark: an attach set it, only a drain clears it", |_, s: &State| {
                s.hmark == 0 || (0..N).filter(|&i| s.writer(i)).all(|_| s.hmark == s.disk)
            }),
            Property::always("H3b a gate reopens after a cutover only with the device back", |_, s: &State| {
                !(s.dropped && s.ap != NONE && s.alive(s.ap as usize) && s.d[s.ap as usize].gp.serving())
            }),
            Property::always("H3 never stuck: where nothing can move, the gates are open and the device served, or the failure was raised", |m, s: &State| {
                let mut v = vec![];
                m.actions(s, &mut v);
                if !v.is_empty() {
                    return true;
                }
                let live: Vec<usize> = (0..N).filter(|&i| s.alive(i)).collect();
                if live.is_empty() {
                    // nothing alive and no restart possible: only the spent budget or the end of the daemons explains it
                    return s.loud || s.restarts >= m.cfg.restarts || s.first_unborn().is_none() || s.power > 0;
                }
                if s.loud {
                    return true;
                }
                live.iter().all(|&i| s.d[i].gp.serving() && s.d[i].gf.serving()) && live.iter().any(|&i| s.dev == i as u8)
            }),
            Property::sometimes("a cold open over a lost cache is refused", |_, s: &State| s.lost >= 1 && s.refused >= 1 && s.loud),
            Property::sometimes("a drained volume opens on an empty cache", |_, s: &State| s.lost >= 1 && s.drains >= 1 && s.restarts >= 1 && (0..N).any(|i| s.writer(i))),
            Property::sometimes("a handoff succeeds", |_, s: &State| s.done >= 1),
            Property::sometimes("two handoffs in a row succeed", |_, s: &State| s.done >= 2),
            Property::sometimes("an aborted handoff leaves the predecessor serving", |_, s: &State| s.aborted >= 1 && s.pp == Pp::Idle && (0..N).any(|i| s.writer(i))),
            Property::sometimes("a failed handoff after the cutover is revived", |_, s: &State| s.revived >= 1),
            Property::sometimes("a handoff fails loudly", |_, s: &State| s.loud),
            Property::sometimes("a COMMIT that was not delivered is revived over a successor that acknowledged nothing", |_, s: &State| s.fail == 4 && s.revived >= 1),
            Property::sometimes("a successor that got no COMMIT exits holding its gates", |_, s: &State| s.d.iter().any(|d| d.ss == Ss::NoCommit && d.lf == Life::Alive)),
            Property::sometimes("a cold restart takes the slot of a dead owner", |_, s: &State| s.restarts >= 1 && s.d[1..].iter().any(|d| d.ss == Ss::Cold && d.lf == Life::Alive)),
        ]
    }
}
