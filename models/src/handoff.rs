//! The live handoff, predecessor to successor (`glidefs/src/handoff/`), as a Stateright model whose every decision is a call into
//! `glidefs-kernels`: `handoff_phase` (the gates `enter`/`exit`/`freeze`/`cut`/`unfreeze`/`flush_enter`, `takeover_verdict`,
//! `abort_verdict`, `abort_quiet`, `gate_after`, `revival_complete`, `end_reopens` via `pred_reopens`), `durability::freeze_verdict` and `wal_lock`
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
//! directory, so its verdict is `Replay` and the mark stays. The volume's first daemon is not an attach: its head is BORN with the creator's mark
//! (`birth`, `head_kernel::create`, bug 23), so the first session is covered like every later one (`mut_create_births_no_mark`: no mark, red).
//!
//! Abstractions (each over-approximates production unless a bound says otherwise, see the PR body for what is NOT covered): one volume;
//! the WAL is a prefix of numbered entries (`wal`), the store's head a number (`head`); a pipelined write is one in-flight counter; the
//! socket is a set of latched messages and "closed" is the peer's life; a process's every `Err` return is `SExit`.
use crate::correspondence::Site;
use glidefs_kernels::cache_loss::{self, Local};
use glidefs_kernels::durability::{Freeze, freeze_verdict};
use glidefs_kernels::fence_kernel::{self, Fence};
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
    fn of(e: Ended) -> En {
        match e {
            Ended::Aborted => En::Aborted,
            Ended::Revived => En::Revived,
            Ended::Succeeded => En::Succeeded,
            Ended::NotServed => En::NotServed,
        }
    }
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

/// A head read as the attach sees it: the store's version, the writer mark, the fence token and the holder.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub struct Rd {
    ver: u8,
    mark: u8,
    tok: u8,
    hold: u8,
}

/// Where an attach is: read the head, decide over that read, or the CAS on the read's version.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Ph {
    Idle,
    Read,
    Decide,
    Cas,
}

/// The local attach in flight (`HeadRegister::attach_marked`): a read, the verdict and mark decided over it (`cache_loss::attach_go`, the id persisted),
/// a CAS conditioned on the read's version, and after a lost CAS a read again. A cold open's attach (`who` is the daemon it creates) is followed, in a
/// wake, by `enforce_attach_fence_on`'s (`fence`), which decides on `first`, the read the route made before the open, unless the handle has passed it.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub struct Att {
    pub ph: Ph,
    pub who: u8,
    pub fence: bool,
    /// The route's read, taken before the open (`WakeRead`); `None` once an attach consumed it.
    pub first: Option<Rd>,
    /// The read the decision and the CAS are on.
    pub rd: Rd,
    /// The mark the decision carries (`AttachGo::mark`), kept across a lost CAS unless `Cfg::redecide`.
    pub go: u8,
    /// A CAS was lost: the next read is a re-read of the same attach.
    pub kept: bool,
    /// The fence token this wake's attaches hold; the version the cache's handle holds after the open's seize.
    pub tok: u8,
    pub hv: u8,
}
impl Att {
    const IDLE: Att = Att { ph: Ph::Idle, who: NONE, fence: false, first: None, rd: Rd { ver: 0, mark: 0, tok: 0, hold: 0 }, go: 0, kept: false, tok: 0, hv: 0 };
}

/// The holder every attach on this node is (`Holder::id`); another node's is [`FOREIGN_HOLD`], its mark [`FOREIGN_MARK`].
const ME: u8 = 1;
const FOREIGN_HOLD: u8 = 2;
const FOREIGN_MARK: u8 = 9;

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
    /// `finish_attempt`'s last reap ran (it runs once per attempt).
    pub fin: bool,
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
    /// Sticky: a successor's wait for COMMIT ended without it and the successor returned an error (`commit_wait` = `FailLoud`).
    pub raised: bool,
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
    /// The head as the store holds it besides the mark: its version (every write moves it), token and holder.
    pub hver: u8,
    pub htok: u8,
    pub hhold: u8,
    pub att: Att,
    /// Foreign attaches landed, and sticky: an attach this node's own history never justified refusing was refused (`MarkHeld`, `CacheLost`).
    pub foreign: u8,
    /// Wakes whose fence attach completed (a grant).
    pub wakes: u8,
    pub wrongly_refused: bool,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Act {
    /// The route's read of the head before a wake (`first`).
    WakeRead,
    AttRead,
    AttDecide,
    AttCas,
    /// Another node's attach lands.
    Foreign,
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
    ColdStart(u8),
    PSpawn(u8),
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
    /// The COMMIT datagram was delivered and the send then returned an error (`Cfg::commit_err_after_delivery`).
    PSendCommitErr,
    PReap(bool),
    PRevive(u8),
    PFinishReap(bool),
    PEnd,
    PExit,
    SHello,
    SRecvAck(u8),
    SReady,
    SRecvCutover,
    SRecvPd,
    SReplay,
    SFetch(u8),
    SRecover(u8),
    SAlive,
    SRecvCommit,
    SNoCommit,
    SExit(u8),
}

impl Act {
    /// The production line this step stands for (`models/CORRESPONDENCE.md`).
    pub fn site(&self) -> Site {
        match self {
            Act::WakeRead => Site::HoWakeRead,
            Act::AttRead => Site::HoAttRead,
            Act::AttDecide => Site::HoAttDecide,
            Act::AttCas => Site::HoAttCas,
            Act::Foreign => Site::HoForeign,
            Act::WriteBegin(_) => Site::HoWriteEnter,
            Act::WriteEnd(_) => Site::HoWalAppend,
            Act::Flush(_) => Site::HoGuestFlush,
            Act::PackBegin(_) => Site::HoPackEnter,
            Act::PackEnd(_) => Site::HoPackCommit,
            Act::Kill(_) => Site::HoProcessDies,
            Act::PowerLoss => Site::HoPowerLoss,
            Act::DiskLoss => Site::HoDiskLoss,
            Act::Drain(_) => Site::HoDrain,
            Act::ColdStart(_) => Site::HoColdOpen,
            Act::PSpawn(_) => Site::HoSpawn,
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
            Act::PSendCommit(_) | Act::PSendCommitErr => Site::HoSendCommit,
            Act::PReap(_) => Site::HoReap,
            Act::PRevive(_) => Site::HoRevive,
            Act::PFinishReap(_) => Site::HoFinishReap,
            Act::PEnd => Site::HoEnd,
            Act::PExit => Site::HoExit,
            Act::SHello => Site::HoSendHello,
            Act::SRecvAck(_) => Site::HoWalClaim,
            Act::SReady => Site::HoSendReady,
            Act::SRecvCutover => Site::HoRecvCutover,
            Act::SRecvPd => Site::HoRecvPd,
            Act::SReplay => Site::HoReplayTail,
            Act::SFetch(_) => Site::HoTakeoverVerdict,
            Act::SRecover(_) => Site::HoRecoverDevices,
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
    /// A lockfile a daemon opens may be foreign: replaced, linked, on another device (`wal_lock::observe` answers `Busy`).
    pub lock_faults: bool,
    /// The successor's device recovery may bring back some or none of the devices (`recover_verdict`).
    pub recover_faults: bool,
    /// Negative control, never set by a protocol test: the predecessor's wait for ALIVE has no timeout and no EOF, so a successor that dies
    /// leaves it waiting for good. H3 must be red (`order_h3_*`): it is how the property is shown not to be vacuous.
    pub no_alive_timeout: bool,
    /// Over-approximation of production, never set by a protocol test: the COMMIT send may return an error after the datagram was delivered.
    /// Production relies on the named axiom E-seqpacket-atomic (`models/ARCHITECTURE.md`; `send` on a connected SOCK_SEQPACKET queues the whole datagram or fails with nothing queued,
    /// `predecessor.rs::send_one`), so the step cannot happen; the model takes it anyway to show what that reliance protects.
    pub commit_err_after_delivery: bool,
    /// Directories that may be lost (bug 22), and clean drains of the serving daemon.
    pub disk_loss: u8,
    pub drains: u8,
    /// A cold open is a wake: the route reads the head (`WakeRead`), the open seizes it at a raised token, and `enforce_attach_fence_on` attaches again
    /// on the read taken before the open (`first`).
    pub wake: bool,
    /// Another node's attach (a rollback cleared the mark, then its seize set a foreign one at the same token) may land while no daemon here lives:
    /// in the window of a local attach between its read and its CAS.
    pub foreigns: u8,
    /// `HeadRegister::attach_marked` after a lost CAS: `false` is production today (it re-reads and keeps the verdict and mark decided on the first
    /// read, `glidefs/src/head.rs`), `true` is the redecide fix (it decides again over the re-read).
    pub redecide: bool,
    /// The fence attach decides on the route's read though the open's own seize moved the head: the router before #436 (glidefs `mut_fence_decides_on_stale_read`).
    /// A control, never set by a protocol test (`order_h6_*`): the model is red with it.
    pub fence_reuses_first_read: bool,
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
    let mark = cache_loss::attach_go(u128::from(hmark), local_of(disk), u128::from(id))?.mark();
    if mark == 0 {
        return Some((hmark, disk, false));
    }
    let seize = hk::FreshEvent::Seize { inc: 1, tok: 1, holder: 0, class: hk::Class::Instance, mark };
    let c = hk::step_fresh(&head_with(hmark), &seize).expect("a seize over a head with no mark is admitted");
    Some((c.head().mark as u8, mark as u8, true))
}

fn local_of(disk: u8) -> Local {
    if disk == 0 { Local::Absent } else { Local::Attached(u128::from(disk)) }
}

/// The head a read shows, as the kernel decodes it.
fn head_at(rd: Rd) -> hk::Fresh {
    let w = hk::Wire {
        fmt: hk::FMT,
        vol: 1,
        inc: 1,
        ver: u64::from(rd.ver),
        tok: u128::from(rd.tok) << 64,
        life_tag: 1,
        def: 0,
        published: 1,
        cut_hw: 0,
        indexed_tag: 0,
        man_tag: 0,
        man: 0,
        holder: u128::from(rd.hold),
        class_tag: 0,
        mark: u128::from(rd.mark),
        mark_since: u64::from(rd.mark != 0),
        rollbacks: 0,
    };
    hk::decode(&w, hk::WIRE_LEN, true).expect("a valid head decodes")
}

/// The first session of a volume (bug 23): a head is BORN carrying the writer mark (`head_kernel::create`), the id the directory persisted before the
/// create's CAS (`cache_loss::mark_to_set` of a `Proceed`, the verdict over a head that does not exist yet): the head's mark and the directory's id.
fn birth(id: u8) -> (u8, u8) {
    let mark = cache_loss::mark_to_set(cache_loss::attach_verdict(0, Local::Absent), u128::from(id));
    let c = hk::create(1, 1, 0, 1, hk::Life::Live, 0, hk::Manifest::Inline(0), 0, hk::Class::Instance, mark).expect("a create at a token below MAX is admitted");
    (c.head().mark as u8, mark as u8)
}

/// The drain that published everything clears the head's mark (`head_kernel::step_fresh` Clear, fenced by the token the writer holds).
fn clear(hmark: u8) -> u8 {
    let c = hk::step_fresh(&head_with(hmark), &hk::FreshEvent::Clear { inc: 1, held: 1 }).expect("a clear by the holder is admitted");
    c.head().mark as u8
}

/// The version a flush cycle's head commit is conditioned on: the kernel's own `Checked::cond` of a `Commit` over the head the writer holds
/// (`head_kernel::attach` adopts the read, `step_owned` builds the write). Version `man + 1` is the writer's view (the register's `ver`).
fn commit_cond(man: u8) -> u64 {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    struct Held(hk::Fresh);
    impl hk::HeadStore for Held {
        type Error = std::convert::Infallible;
        async fn read(&self) -> Result<Option<hk::Fresh>, Self::Error> {
            Ok(Some(self.0.clone()))
        }
        async fn cas(&self, _: &hk::Checked) -> Result<hk::Cas, Self::Error> {
            unreachable!("the model reads the writer's head and builds the write; the store compares it")
        }
    }
    let w = hk::Wire { fmt: hk::FMT, vol: 1, inc: 1, ver: u64::from(man) + 1, tok: 1, life_tag: 1, def: 0, published: 1, cut_hw: 0, indexed_tag: 0, man_tag: 0, man: 0, holder: 0, class_tag: 0, mark: 0, mark_since: 0, rollbacks: 0 };
    let held = Held(hk::decode(&w, hk::WIRE_LEN, true).expect("a valid head decodes"));
    let mut read = std::pin::pin!(hk::attach(&held));
    let Poll::Ready(Ok(Some(own))) = read.as_mut().poll(&mut Context::from_waker(Waker::noop())) else { unreachable!("an in-memory read is ready and finds the head") };
    let ev = hk::OwnedEvent::Commit { inc: 1, held: 1, manifest: hk::Manifest::Inline(0), content_stored: true, cut: false, keys: vec![] };
    hk::step_owned(&own, &ev).expect("a commit by the holder is admitted").cond()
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
    /// A daemon the operator can hand off from: in its serve loop (a cold daemon or a finished successor) and reachable. Production's guard is the
    /// `handoff_in_progress` lock (`pp == Idle`, checked at the call) and the loop itself; whether the gates are open then is NOT a guard but a
    /// consequence the properties check (a daemon whose revival failed is `NotServed` and exits).
    fn can_hand_off(&self, i: usize) -> bool {
        let d = &self.d[i];
        self.alive(i) && matches!(d.ss, Ss::Cold | Ss::Serving) && d.lis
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
        // The attach a daemon was making dies with it (a cold open's has no daemon yet: only a power loss or a disk loss ends it).
        if self.att.who == i as u8 && self.att.fence {
            self.att = Att { first: None, ..Att::IDLE };
        }
    }
    /// An attach refused: the open fails loudly (a cold open creates no daemon, a fence attach's daemon dies). Counted, and sticky when this node's own
    /// history (no foreign attach, no lost directory) never justified it.
    fn refuse(&mut self) {
        self.refused += 1;
        self.loud = true;
        if self.foreign == 0 && self.lost == 0 {
            self.wrongly_refused = true;
        }
        let who = self.att.who;
        self.att = Att { first: None, ..Att::IDLE };
        if who != NONE && self.alive(who as usize) {
            self.die(who as usize);
        }
    }
    /// Both gates of the predecessor are cut: the cut loop's `cut_done`.
    fn cut_done(&self) -> bool {
        let p = self.ap as usize;
        self.d[p].gp.0 == 2 && self.d[p].gf.0 == 2
    }
    /// `freeze_all`'s end: the predecessor reports frozen only on `freeze_verdict`; an abort reopens the gates (`Failed::FreezeFailed`).
    fn freeze_outcome(&mut self, cut_done: bool, flush_done: bool) {
        match freeze_verdict(cut_done, flush_done) {
            Freeze::Frozen => self.pp = Pp::Frozen,
            Freeze::Abort => {
                let v = hp::abort_verdict(Failed::FreezeFailed, false);
                if hp::gate_after(v, false) {
                    self.unfreeze_all(hp::abort_quiet(Failed::FreezeFailed, false));
                }
                self.pp = Pp::Ending(En::Aborted);
            }
        }
    }
    fn unfreeze_all(&mut self, quiet: bool) {
        let p = self.ap as usize;
        self.d[p].gp = G::of(hp::unfreeze(self.d[p].gp.k(), quiet));
        self.d[p].gf = G::of(hp::unfreeze(self.d[p].gf.k(), quiet));
    }
    /// What `wal_lock::observe` answers for each lockfile a daemon opens in `mode`. `f` is the observation of the named inodes: 0 every check
    /// passes; `1 + 4k + j` the lockfile of slot `k` fails check `j` (not a single link, not a regular file, another device, another inode).
    fn slot_view(&self, i: usize, mode: Mode, f: u8) -> (wal_lock::Slot, wal_lock::Slot) {
        let mut v = [wal_lock::Slot::Busy; 2];
        for k in 0..2 {
            let free = self.slot[k] == NONE;
            // The direct parent holds the kernel's exclusive lock on this inode (`parent_holds`, /proc/locks).
            let parent = !free && mode == Mode::Passive && self.d[i].par != NONE && self.slot[k] == self.d[i].par && self.alive(self.d[i].par as usize);
            let check = |j: u8| f != 1 + 4 * k as u8 + j;
            v[k] = wal_lock::observe(check(0), check(1), check(2), check(3), free, parent);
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
        // The first daemon created the volume before the model starts: the head is born with its mark, so a kernel that births none leaves none.
        let (hmark, disk) = birth(1);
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
            fin: false,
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
            raised: false,
            stale: false,
            hmark,
            disk,
            ids: 1,
            lost: 0,
            drains: 0,
            refused: 0,
            hver: 1,
            htok: 1,
            hhold: ME,
            att: Att::IDLE,
            foreign: 0,
            wakes: 0,
            wrongly_refused: false,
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
            // A wake's fence attach runs before the export serves I/O (`enforce_attach_fence_on`, "before serving I/O"): the daemon only fails or finishes.
            if s.att.ph != Ph::Idle && s.att.who == u {
                if s.kills < c.kills {
                    out.push(Act::Kill(u));
                }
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
            if s.fl < c.packs && hp::flush_enter(d.gf.k()).is_some() {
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
        if s.lost < c.disk_loss {
            out.push(Act::DiskLoss);
        }
        // The attach in flight takes its steps in order: read, decide over that read, CAS on its version (a lost CAS reads again).
        match s.att.ph {
            Ph::Idle => {}
            Ph::Read => out.push(Act::AttRead),
            Ph::Decide => out.push(Act::AttDecide),
            Ph::Cas => out.push(Act::AttCas),
        }
        // Another node's attach lands while nothing here lives (a live writer here would be fenced: the model has one volume and no second token).
        // In an attach's window only one that outranks it: an equal token written by another holder is a no-write grant here, and that writer's
        // next commit is refused on the version (`step_owned`), which the model does not take as a step.
        if s.foreign < c.foreigns && !(0..N).any(|i| s.alive(i)) && (s.att.ph == Ph::Idle || s.att.tok > s.htok) {
            out.push(Act::Foreign);
        }
        if c.wake && s.att.ph == Ph::Idle && s.att.first.is_none() && s.first_unborn().is_some() && !(0..N).any(|i| s.alive(i)) {
            out.push(Act::WakeRead);
        }
        if s.restarts < c.restarts && s.att.ph == Ph::Idle {
            if s.first_unborn().is_some() {
                // The supervisor starts a cold daemon; the lockfiles it opens may be foreign (`lock_faults`). Whether it is admitted is
                // `wal_lock::claim`'s answer, in `next_state`: a refused start is a step (the process exits, a restart is spent).
                for f in 0..if c.lock_faults { 9 } else { 1 } {
                    out.push(Act::ColdStart(f));
                }
            }
        }
        // the predecessor. `pp == Idle` is production's `handoff_in_progress.try_lock_owned()` (`cli/server.rs:688`, SIGHUP; `:894`, the control
        // socket), held for the whole `dispatch_handoff` and dropped after it; `can_hand_off` is the serve loop itself (it runs only in a daemon
        // that serves: `Cold`/`Serving`, listeners up; a `NotServed` or `Succeeded` outcome breaks the loop, `server.rs:694`/`:708`). `attempts` and
        // `first_unborn` are the model's resource bounds, not guards of production.
        if s.pp == Pp::Idle && s.att.ph == Ph::Idle && s.attempts < c.attempts && s.first_unborn().is_some() {
            // The operator (SIGHUP, `glidefs handoff`) reaches any daemon that serves; which one is the environment's choice.
            for i in 0..N {
                if s.can_hand_off(i) {
                    out.push(Act::PSpawn(i as u8));
                }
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
                } else {
                    // The cut loop checks the gates before its deadline: a timeout fires only on a pass that found a write or a flush in flight.
                    out.push(Act::PCutTimeout);
                }
            }
            Pp::Flushing => {
                out.push(Act::PFlushSync);
                out.push(Act::PFlushFail);
            }
            Pp::Frozen => {
                // A send to a dead successor fails; a send to a live one may fail too (a full or reset socket).
                if sa {
                    out.push(Act::PSendCutover(true));
                }
                out.push(Act::PSendCutover(false));
            }
            Pp::CutoverSent => {
                for r in 0..3 {
                    out.push(Act::PCutoverStep(r));
                }
            }
            Pp::CutDone => {
                if sa {
                    out.push(Act::PSendPd(true));
                }
                out.push(Act::PSendPd(false));
            }
            Pp::PdSent => {
                if s.msg & ALIVE != 0 {
                    out.push(Act::PRecvAlive);
                }
                // A timeout may fire at any step of a wait (the fairness axiom), also with ALIVE on its way; EOF is the same step.
                if !c.no_alive_timeout {
                    out.push(Act::PAliveFail);
                }
            }
            Pp::AliveRecvd => {
                if sa {
                    out.push(Act::PSendCommit(true));
                }
                out.push(Act::PSendCommit(false));
                if c.commit_err_after_delivery {
                    out.push(Act::PSendCommitErr);
                }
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
                if sa && !s.fin && !matches!(k, En::Succeeded | En::NotServed) {
                    out.push(Act::PFinishReap(true));
                    out.push(Act::PFinishReap(false));
                } else {
                    out.push(Act::PEnd);
                }
            }
        }
        // the successor. While the predecessor decides to reap it (`Aborting`, `Ending`) the kill is already on its way: the successor takes
        // no protocol step (only its own failure, above); a reap that fails (`PReap(false)`) lets it run on.
        let reaping = matches!(s.pp, Pp::Aborting) || (!s.fin && matches!(s.pp, Pp::Ending(k) if k != En::Succeeded));
        if s.sx != NONE && sa && !reaping {
            let x = s.sx as usize;
            let pa = s.ap != NONE && s.alive(s.ap as usize);
            match s.d[x].ss {
                Ss::Preparing if pa => out.push(Act::SHello),
                Ss::HelloSent if s.msg & ACK != 0 && pa => {
                    for f in 0..if c.lock_faults { 9 } else { 1 } {
                        out.push(Act::SRecvAck(f));
                    }
                }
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
                Ss::Adopted if s.dev == NONE => {
                    out.push(Act::SRecover(0));
                    if c.recover_faults {
                        out.push(Act::SRecover(1));
                        out.push(Act::SRecover(2));
                    }
                }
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
        // Every step is a row of `CORRESPONDENCE.md` (`tests/handoff.rs` runs the model and checks the set of rows it takes is the table's).
        debug_assert!(crate::handoff_sites::info(a.site()).is_some(), "{a:?} names no production line");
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
                // The head CAS is conditioned on the version the daemon holds (`commit_cond`, the kernel's `Checked::cond`; it echoes the writer's own
                // view `man + 1` by construction, the kernel decides only WHICH version a commit is conditioned on). The compare against the stored
                // version is ENVIRONMENT, not a restated decision: production's is the metadata store's `put_if` (If-Match on the etag,
                // `glidefs/src/head.rs:384`), which returns `Cas::Precondition` (`Refused`) and decides nothing in any kernel; the model's store takes
                // the same step. A stale holder commits nothing.
                if commit_cond(s.d[i].man) == u64::from(s.head) + 1 {
                    n.hver += 1;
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
                n.att = Att::IDLE;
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
                n.att = Att::IDLE;
                // The directory and its WAL are gone: only the published head survives. The guest's acknowledgements stand, owed by nobody now.
                n.disk = 0;
                n.wal = s.head;
                n.synced = s.head;
                n.pp = Pp::Idle;
            }
            Act::Drain(i) => {
                n.drains += 1;
                n.hmark = clear(s.hmark);
                n.hver += 1;
                n.die(i as usize);
            }
            Act::ColdStart(f) => {
                let c = s.first_unborn()?;
                n.restarts += 1;
                let (a, b) = s.slot_view(0, Mode::Cold, f);
                if wal_lock::claim(Mode::Cold, a, b) != Hold::Primary {
                    // refused: the open fails, the process exits, the supervisor will try again (a restart is spent)
                    return Some(n);
                }
                // The cold open attaches before it opens anything (`WriteCache::attach_go_on`, `HeadRegister::attach_marked`): a read, a decision over that
                // read, a CAS on its version. A refusal opens no daemon and is loud. A wake raises the token (the API's new lease).
                let tok = if s.att.first.is_some() { s.htok + 1 } else { s.htok };
                n.att = Att { ph: Ph::Read, who: c as u8, fence: false, tok, ..Att { first: s.att.first, ..Att::IDLE } };
            }
            Act::WakeRead => n.att.first = Some(Rd { ver: s.hver, mark: s.hmark, tok: s.htok, hold: s.hhold }),
            Act::AttRead => {
                let a = s.att;
                // The fence's `first` is the route's read, used while the cache's handle has not passed it: `enforce_attach_fence_on` reads again when
                // the open's own seize moved the head (bug 31; `Cfg::fence_reuses_first_read` is the code before that).
                let stale = a.first.filter(|f| a.fence && (self.cfg.fence_reuses_first_read || a.hv <= f.ver));
                let rd = stale.unwrap_or(Rd { ver: s.hver, mark: s.hmark, tok: s.htok, hold: s.hhold });
                if a.fence {
                    n.att.first = None;
                }
                n.att.rd = rd;
                // A re-read after a lost CAS keeps the verdict decided on the first read (`attach_marked` today), or decides again.
                n.att.ph = if a.kept && !self.cfg.redecide { Ph::Cas } else { Ph::Decide };
            }
            Act::AttDecide => {
                // The verdict over the read and this directory's id, and the id it persists before the CAS (`decide_attach`, `persist_attach_id`).
                let Some(go) = cache_loss::attach_go(u128::from(s.att.rd.mark), local_of(s.disk), u128::from(s.ids + 1)) else {
                    n.refuse();
                    return Some(n);
                };
                let mark = go.mark() as u8;
                if mark != 0 {
                    n.disk = mark;
                    n.ids += 1;
                }
                n.att.go = mark;
                n.att.ph = Ph::Cas;
            }
            Act::AttCas => {
                let a = s.att;
                let held = u64::from(a.tok);
                // The fence's verdict and whether the grant stamps (`fence_kernel::attach_seize`): nothing to write when the token is held by this holder.
                let f = fence_kernel::attach_seize(u64::from(a.rd.tok), 0, u128::from(a.rd.hold), held, 0, u128::from(ME), true);
                if f.fence == Fence::Reject {
                    n.refuse();
                    return Some(n);
                }
                let mut landed = true;
                if f.write || (a.go != 0 && a.go != a.rd.mark) {
                    let seize = hk::FreshEvent::Seize { inc: 1, tok: u128::from(a.tok) << 64, holder: u128::from(ME), class: hk::Class::Instance, mark: u128::from(a.go) };
                    match hk::step_fresh(&head_at(a.rd), &seize) {
                        // `MarkHeld`: a decision made over a head that no longer shows the mark it was decided on (the kernel's own refusal).
                        Err(_) => {
                            n.refuse();
                            return Some(n);
                        }
                        // The store's compare on the read's version: a head that moved is a lost CAS.
                        Ok(c) if a.rd.ver == s.hver => {
                            n.hmark = c.head().mark as u8;
                            n.htok = a.tok;
                            n.hhold = ME;
                            n.hver += 1;
                        }
                        Ok(_) => landed = false,
                    }
                }
                if !landed {
                    n.att.kept = true;
                    n.att.ph = Ph::Read;
                } else if a.fence {
                    n.wakes += 1;
                    n.att = Att { first: None, ..Att::IDLE };
                } else {
                    // The open's seize landed: the daemon exists, the cache's handle holds the version it wrote.
                    let c = a.who as usize;
                    n.slot[0] = c as u8;
                    n.d[c] = Dm { lf: Life::Alive, ss: Ss::Cold, par: NONE, gp: G::OPEN, gf: G::OPEN, app: s.wal, man: s.head, lis: true };
                    if s.dev == NONE {
                        n.dev = c as u8;
                    }
                    n.att = if a.first.is_some() { Att { ph: Ph::Read, who: a.who, fence: true, first: a.first, tok: a.tok, hv: n.hver, ..Att::IDLE } } else { Att::IDLE };
                }
            }
            Act::Foreign => {
                // Another node's rollback cleared the mark and its attach set its own, at the token the head holds (a lower one than a wake's): the head
                // is written by `step_fresh` over the cleared head.
                let rd = Rd { ver: s.hver, mark: 0, tok: s.htok, hold: s.hhold };
                let seize = hk::FreshEvent::Seize { inc: 1, tok: u128::from(s.htok) << 64, holder: u128::from(FOREIGN_HOLD), class: hk::Class::Instance, mark: u128::from(FOREIGN_MARK) };
                let c = hk::step_fresh(&head_at(rd), &seize).ok()?;
                n.hmark = c.head().mark as u8;
                n.hhold = FOREIGN_HOLD;
                n.hver += 1;
                n.foreign += 1;
            }
            Act::PSpawn(pr) => {
                let pr = pr as usize;
                if !s.can_hand_off(pr) {
                    return None;
                }
                let x = s.first_unborn()?;
                n.attempts += 1;
                n.dropped = false;
                n.fin = false;
                n.ap = pr as u8;
                n.sx = x as u8;
                n.msg = 0;
                n.pp = Pp::Spawned;
                // A successor's caches are born passive: its flush gate is frozen from construction (`set_successor_passive`).
                n.d[x] = Dm { lf: Life::Alive, ss: Ss::Preparing, par: pr as u8, gp: G::OPEN, gf: G::of(hp::freeze(G::OPEN.k())), app: 0, man: 0, lis: false };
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
                // The cut did not complete in `CUT_WAIT`: the loop saw a gate that would not cut (the cut is observed, never assumed). The FLUSH
                // is not attempted, so `freeze_verdict` answers for the cut alone.
                let cut_done = hp::cut(s.d[p].gp.k()).is_some() && hp::cut(s.d[p].gf.k()).is_some();
                n.freeze_outcome(cut_done, false);
            }
            Act::PFlushSync => {
                n.synced = s.wal;
                n.freeze_outcome(s.cut_done(), true);
            }
            // The FLUSH after the cut failed: only `freeze_verdict` may let the handoff go on.
            Act::PFlushFail => n.freeze_outcome(s.cut_done(), false),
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
            Act::PSendCommitErr => {
                n.msg |= COMMIT;
                n.fail = 4;
                n.pp = Pp::Aborting;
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
                // 0: the call returned and both devices are back; 1: it returned and one of two is missing; 2: the call failed.
                let missing = match r {
                    0 => Some(0),
                    1 => Some(1),
                    _ => None,
                };
                if r == 0 {
                    n.dev = s.ap;
                    n.dropped = false;
                }
                let ended = hp::revival_ended(2, missing);
                if hp::gate_after(v, ended == Ended::Revived) {
                    n.unfreeze_all(q);
                }
                n.pp = Pp::Ending(En::of(ended));
            }
            Act::PFinishReap(ok) => {
                // `finish_attempt`: the successor is killed again; the export-set fence is held from HELLO_ACK (`ACK` latched) to the end.
                if ok {
                    n.die(s.sx as usize);
                }
                n.fin = true;
                if hp::finish_not_served(ok, s.msg & ACK != 0) {
                    n.pp = Pp::Ending(En::of(Ended::NotServed));
                }
            }
            Act::PEnd => {
                let Pp::Ending(k) = s.pp else { return None };
                // `reopen_caches(ended)` reopens only where `pred_reopens(ended, held)` says (which includes `end_reopens(ended)`) and passes `true` as the flush gate's `successor_quiet`. The predecessor never ran `hold_gates` (a successor-side step), so `held` is `false` here.
                let reopen = hp::pred_reopens(k.k(), false);
                if reopen {
                    n.d[p].gf = G::of(hp::unfreeze(s.d[p].gf.k(), reopen));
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
            Act::SRecvAck(f) => {
                let x = s.sx as usize;
                let (a, b) = s.slot_view(x, Mode::Passive, f);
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
                            n.hver += u8::from(minted);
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
            Act::SRecover(r) => {
                let x = s.sx as usize;
                // `hold_gates` runs before the devices are recovered: the guest's writes reach a held gate.
                n.d[x].gp = G::of(hp::succ_hold(s.d[x].gp.k()));
                // 0: both devices recovered; 1: one of two; 2: none (the recovery call failed). `recover_verdict` is the successor's answer.
                match hp::recover_verdict(u64::from(r)) {
                    Takeover::Refuse => {
                        // `successor_takeover` returns the error before ALIVE: the process exits with every gate held.
                        n.die(x);
                    }
                    Takeover::Adopt => {
                        if r == 0 {
                            n.dev = s.sx;
                        }
                        n.d[x].lis = true;
                        n.d[x].ss = Ss::Recovered;
                    }
                }
            }
            Act::SAlive => {
                let x = s.sx as usize;
                n.msg |= ALIVE;
                n.d[x].ss = Ss::AliveSent;
            }
            Act::SRecvCommit => {
                let x = s.sx as usize;
                // The wait returned `COMMIT` (the action is enabled only when it is latched): both gates open (`reopen_caches_after_commit`, server.rs, after
                // `run_successor` returned).
                let committed = s.msg & COMMIT != 0;
                // `release_gates`: the verdict mints the go-ahead (`serve_token(commit_wait)`), and the gates open only with it (`succ_open`).
                let go = hp::serve_token(hp::commit_wait(committed));
                n.d[x].gp = G::of(hp::succ_open(s.d[x].gp.k(), go.as_ref()));
                n.d[x].gf = G::of(hp::succ_release(s.d[x].gf.k(), go.is_some()));
                n.d[x].ss = Ss::Serving;
            }
            Act::SNoCommit => {
                let x = s.sx as usize;
                n.d[x].gp = G::of(hp::succ_open(s.d[x].gp.k(), hp::serve_token(hp::commit_wait(false)).as_ref()));
                // The wait ended without COMMIT, also when the predecessor delivered one a moment later: `commit_wait(false)` says whether the
                // successor returns an error (loud, exits with its devices released) or goes on to serve with its gate held.
                match hp::commit_wait(false) {
                    hp::CommitWait::FailLoud => {
                        n.raised = true;
                        n.d[x].ss = Ss::NoCommit;
                    }
                    hp::CommitWait::Serve => n.d[x].ss = Ss::Serving,
                }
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
            Property::always("H5 a writer's directory owns the head's mark: an attach set it, only a drain clears it", |_, s: &State| {
                s.hmark == 0 || (0..N).filter(|&i| s.writer(i)).all(|_| s.hmark == s.disk)
            }),
            // The verdict is decided over the head's mark and this directory's id, and the kernel then refuses a seize over a mark it did not decide on
            // (`MarkHeld`): an attach whose history holds no foreign attach and no lost directory is never refused. A refusal there is a decision made on
            // a read the head has passed (bug 31, the fence on the route's read; the attach that keeps its verdict across a lost CAS).
            Property::always("H6 an attach over a head only this node touched is never refused", |_, s: &State| !s.wrongly_refused),
            Property::sometimes("a wake attaches twice and serves", |_, s: &State| s.wakes >= 1),
            Property::sometimes("a lost CAS re-reads the head", |_, s: &State| s.att.kept),
            Property::sometimes("a foreign attach lands in an attach's window and the attach is refused", |_, s: &State| s.foreign >= 1 && s.refused >= 1 && s.loud),
            Property::always("H3b a gate reopens after a cutover only with the device back", |_, s: &State| {
                !(s.dropped && s.ap != NONE && s.alive(s.ap as usize) && s.d[s.ap as usize].gp.serving())
            }),
            // Liveness under the named fairness axiom FA-wait-ends: every wait ends (a timeout or an EOF is always enabled for a waiting actor, a
            // failed reap is reported, a daemon's every `Err` return is `SExit`), so no run stops waiting. Every maximal run reaches a state where
            // nothing can move and the gates are open and the device is served, or the failure was raised. `eventually`, not `always`: a run
            // that stops anywhere else, or cycles without arriving, is the counterexample (`order_h3_*` removes the axiom's timeout).
            Property::eventually("H3 never stuck: where nothing can move, the gates are open and the device served, or the failure was raised", |m, s: &State| {
                let mut v = vec![];
                m.actions(s, &mut v);
                if !v.is_empty() {
                    return false;
                }
                let live: Vec<usize> = (0..N).filter(|&i| s.alive(i)).collect();
                if live.is_empty() {
                    // nothing alive and no restart possible: only the spent budget or the end of the daemons explains it
                    return s.loud || s.restarts >= m.cfg.restarts || s.first_unborn().is_none();
                }
                if s.loud {
                    return true;
                }
                live.iter().all(|&i| s.d[i].gp.serving() && s.d[i].gf.serving()) && live.iter().any(|&i| s.dev == i as u8)
            }),
            // `finish_attempt` lifts the export-set fence (the predecessor resumes) only after the successor is reaped: an unreaped one holds a WAL slot
            // (`NotServed` instead, `finish_not_served`). A successor whose COMMIT was sent is the new owner.
            Property::always("H4 the predecessor resumes with no successor beside it that holds a WAL slot", |_, s: &State| {
                let claimed = |ss: Ss| matches!(ss, Ss::Warm | Ss::ReadySent | Ss::GotCutover | Ss::GotPd | Ss::Replayed | Ss::Adopted | Ss::Recovered | Ss::AliveSent | Ss::NoCommit);
                !(s.pp == Pp::Idle && s.ap != NONE && s.alive(s.ap as usize) && s.s_alive() && claimed(s.d[s.sx as usize].ss) && s.msg & COMMIT == 0)
            }),
            // A wait for COMMIT that ended without it (a timeout, also one that raced a delivered COMMIT) ends in an error, never in a successor that
            // serves with its gate held: the export fails loudly, its devices released when the process exits.
            Property::always("H3c a successor whose COMMIT wait failed raised an error and never serves with a held gate", |_, s: &State| {
                (0..N).filter(|&i| s.alive(i) && s.d[i].ss == Ss::NoCommit).all(|_| s.raised)
                    && (0..N).filter(|&i| s.alive(i) && s.d[i].ss == Ss::Serving && s.ap != i as u8).all(|i| s.d[i].gp.serving())
            }),
            Property::sometimes("a COMMIT delivered, then the successor's wait expired: it fails loudly", |_, s: &State| {
                s.msg & COMMIT != 0 && s.raised && s.d.iter().any(|d| d.ss == Ss::NoCommit)
            }),
            Property::sometimes("a COMMIT delivered and the send then failed", |_, s: &State| s.fail == 4 && s.msg & COMMIT != 0 && s.pp == Pp::Aborting),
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
