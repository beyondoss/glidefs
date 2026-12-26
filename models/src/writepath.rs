//! The write path's durability contract, model-checked against the code production runs.
//!
//! **The contract** (the guest's): a write acknowledged and then followed by a FLUSH the guest saw complete, and a write with FUA the guest
//! saw acknowledged, is read back after any crash of the daemon and recovery (D1); a read returns a value some write to that block carried,
//! and a block the guest was acknowledged for in this incarnation never reads older (D2); recovery ends (D3); a trim leaves a block alone only
//! when it is empty (T1); a snapshot holds what was acknowledged before it (S1); a compaction writes no entry of an empty block (C1), and changes
//! no read, which D1, D2 and S1 judge: they compare what a reader finds, through the packs, with a plain record of what the guest was told.
//!
//! **What is modelled.** One volume of [`NB`] blocks, each a whole-block atom (a write is one value; sector tearing inside a block is not
//! modelled). The guest issues a scripted sequence of writes, zeroes and trims of a block (each with or without FUA), FLUSHes and snapshots. The daemon is the production write
//! path as steps: admission and the FUA bit, promote, the data landing, marking DIRTY and taking the sequence, the WAL append, the group
//! commit of FLUSHes, a FLUSH's syncs and marker, rotation, upload (pack PUT, head CAS), eviction, checkpoint (`.meta`, WAL truncate), the
//! retirement of the flushing file; a trim's two reads (the block's state, then what the manifest names, the index in memory or not); a
//! compaction beside all of it, its read of the list, its swap and its publish each a step; a snapshot's pass and cut; and recovery, from a power
//! loss or a process death the machine survives: WAL replay, the plan, the copy back from the flushing file, the unlink. Every
//! decision in them is a call into `glidefs_kernels`: the model restates none (`CORRESPONDENCE.md` ties each step to its production line).
//!
//! **The disk** (`Disk`) is what a power loss acts on. A data file's cell has the value a read sees now and the value an fsync made durable,
//! and the values written since (any one of which, or the durable one, survives a crash). The WAL is a list of records of which the first
//! `wal_dur` are synced; any subset of the rest survives, and a lost record with a later survivor is a hole (a bad record the replay judges
//! with `wal_record_verdict`). Directory changes (a rotation, the `.meta` rename, an unlink) are durable only once a directory fsync covers
//! them; a crash keeps a prefix of the pending ones (E-dir-order: a journalling filesystem commits them in order. Weaker than "any subset";
//! the model does not explore subsets).
//!
//! **The store** is `store.rs`: a pack PUT (create-only) and the head CAS (If-Match), each a call that lands as its own step and whose reply
//! may be lost (a lost reply is "ambiguous": the flush gives its blocks back). A crash leaves a call in flight that may land later.
//!
//! **Fairness axioms** (the liveness property D3 holds under them): FA-restart (a down daemon restarts), E-sync-returns (a running fsync
//! returns, with success or an error), FA-store (a store call lands, is lost, or is dropped).
//!
//! **Not modelled on day one** (the PR body repeats this): a handoff (the WAL lock, freeze, successor passive mode) waits for #367; fencing and
//! degraded exports; the SSD-full refusal; V1 WALs and their rewrite; a CLEAN block but between its write's landing and its mark (fills from the store are `preimage`'s); sub-block
//! writes and trims (every one is a whole block; the rounding is `trim_kernel`'s proof); the full disk; the collector; what a compaction's own
//! upload meets (it lands or the compaction gives up); a process death beside a failed sync; more than one volume, or more than one head incarnation; the head protocol's slots, DynamoDB
//! spills, SlotLost (its own model is `v51.rs`); the checkpoint timer, but for a checkpoint between a flush that stopped for an attach and the next (otherwise a
//! checkpoint runs only as a flush cycle's step); stranded blocks (a
//! failed copy-back); a WAL truncate that is lost by the crash (its records would all be at or below the `.meta`'s sequence); recovery's WAL
//! rewrite is atomic and its rename durable.
use crate::store::{Body, Cond, Key, Op, Reply, Store};
use glidefs_kernels::durability::{
    self as dur, Admit, Ckpt, Group, GroupState, Mark, Recover, RecoverFacts, Record, Tally, Transport, WriteFacts, checkpoint_data_plan, checkpoint_verdict,
    FlushPlan, FlushStep, decode_io, flush_marker, flush_next, flush_plan, owed_ack, recover_plan, replay_action, replay_floor, wal_record_verdict, write_admit,
};
use glidefs_kernels::compaction_kernel::{self, Merged, Trigger};
use glidefs_kernels::flush_kernel::{self, Event, Phase};
use glidefs_kernels::flushing_file::{self, Held, Presence, Recopy, Rotate, Unlink, held_claims, recopy_verdict, recovered_phase, rotate_verdict, unlink_verdict};
use glidefs_kernels::manifest_cover;
use glidefs_kernels::pack_put;
use glidefs_kernels::promote::{self, CopyV, ReadV};
use glidefs_kernels::read_locate::{self, Cold, Walk};
use glidefs_kernels::trim_kernel::{self, Known, Stored};
use glidefs_kernels::write_order::{self, ObEv};
use stateright::{Model, Property};
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};

pub const NB: usize = 2;
pub const MAXW: usize = 4;
pub const MAXF: usize = 2;
/// Pack ids are 1..MAXP: a manifest's list is written as four-bit ids ([`listed`]).
const MAXP: usize = 7;
const MARKER: u8 = 255;
const NOPACK: u8 = 255;
/// No flushing file was cloned.
const NOFILE: u8 = 255;
/// `UBLK_IO_OP_WRITE` (`ublk_cmd.h`).
const OP_WRITE: u32 = 1;
/// The dead share that starts a compaction (`compact::DEFAULT_DEAD_RATIO_THRESHOLD`), in millionths.
const DEAD_PPM: u32 = 500_000;
/// The pack count that starts one whatever its share is (`compact::DEFAULT_COMPACTION_THRESHOLD` is 16; this small model has fewer packs).
const MANY_PACKS: usize = 3;

/// A manifest's list of packs, oldest first.
fn listed(packs: u16) -> Vec<u8> {
    (0..4).map(|i| (packs >> (4 * i) & 15) as u8).take_while(|p| *p != 0).collect()
}

fn list_of(packs: &[u8]) -> Option<u16> {
    (packs.len() <= 4).then(|| packs.iter().rev().fold(0, |l, p| l << 4 | *p as u16))
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Small types
// ---------------------------------------------------------------------------------------------------------------------------------

fn ph(c: u8) -> Phase {
    match c {
        0 => Phase::NotPresent,
        1 => Phase::Clean,
        2 => Phase::Dirty,
        _ => Phase::Syncing,
    }
}

fn pc(p: Phase) -> u8 {
    match p {
        Phase::NotPresent => 0,
        Phase::Clean => 1,
        Phase::Dirty => 2,
        Phase::Syncing => 3,
    }
}

/// The kernel's group-commit state, hashed through its `Debug` text (the kernel's type derives no `Hash`; the fields are private by design).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Grp(GroupState);

impl Hash for Grp {
    fn hash<H: Hasher>(&self, h: &mut H) {
        format!("{:?}", self.0).hash(h);
    }
}

/// One cell of a data file. `vol` is what a read sees; `dur` survives a crash whatever happens; `pend` is the set of values (a bit per value)
/// written since the last fsync, any of which may survive too.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
struct Cell {
    dur: u8,
    vol: u8,
    pend: u8,
}

type File = [Cell; NB];

fn put(c: &mut Cell, v: u8) {
    c.vol = v;
    c.pend |= 1 << v;
}

fn fsync(f: &mut File) {
    for c in f.iter_mut() {
        c.dur = c.vol;
        c.pend = 0;
    }
}

/// A WAL record: a block's dirty mark (`blk`) or a FLUSH's marker (`blk == MARKER`, `seq` is its `trusted_below`), with the sync counters and
/// session it was appended under (`wal_record_verdict` reads them). `hole`: a record a crash lost that a later one survived: a bad record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Rec {
    blk: u8,
    seq: u8,
    started: u8,
    done: u8,
    sess: u8,
    hole: bool,
}

/// The `.meta`: the phase of each block it lists, the sequence it covers, the rotation sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Meta {
    ph: [u8; NB],
    max_seq: u8,
    rot_seq: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
struct Dir {
    active: u8,
    flushing: Option<u8>,
    meta: Option<Meta>,
}

/// A directory change: a rotation's two (the active file renamed to the flushing name, then a new one created under the active name; a crash
/// may keep the first alone), the flushing file unlinked, the `.meta` renamed into place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum DirOp {
    Rename,
    Create(u8),
    Unlink,
    Meta(Meta),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Disk {
    ino: Vec<File>,
    /// The directory a power loss leaves, before the pending changes.
    dd: Dir,
    /// Changes not yet covered by a directory fsync, each with the daemon's `dir_epoch` after it.
    pend: Vec<(u8, DirOp)>,
    wal: Vec<Rec>,
    wal_dur: u8,
    /// The durable rotation marker (`rotation_seq` written and synced before the rename); none: the file is empty. A boundary of 0 is a marker (a rotation before any write).
    rot_marker: Option<u8>,
}

impl Disk {
    fn vdir(&self) -> Dir {
        let mut d = self.dd;
        for (_, op) in &self.pend {
            apply(&mut d, *op);
        }
        d
    }
}

fn apply(d: &mut Dir, op: DirOp) {
    match op {
        DirOp::Rename => {
            d.flushing = Some(d.active);
            d.active = NOFILE;
        }
        DirOp::Create(new) => d.active = new,
        DirOp::Unlink => d.flushing = None,
        DirOp::Meta(m) => d.meta = Some(m),
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The guest
// ---------------------------------------------------------------------------------------------------------------------------------

/// What the guest scripts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GOp {
    /// A write of one block, with or without FUA.
    W { blk: u8, fua: bool },
    /// The same, with bytes named by `body` (1 to 9): two writes of one body carry the same bytes.
    Same { blk: u8, body: u8 },
    /// WRITE_ZEROES of one block.
    Zero { blk: u8, fua: bool },
    /// A trim of one whole block.
    Trim { blk: u8, fua: bool },
    Flush,
    /// A snapshot (a fork copies the same manifest).
    Cut,
}

/// What a script's operation does to a block.
struct Op1 {
    blk: u8,
    fua: bool,
    body: u8,
    trim: bool,
}

impl GOp {
    /// `at`: the operation's place in the script, which names the bytes of a plain write.
    fn write(self, at: usize) -> Option<Op1> {
        Some(match self {
            GOp::W { blk, fua } => Op1 { blk, fua, body: 10 + at as u8, trim: false },
            GOp::Same { blk, body } => Op1 { blk, fua: false, body, trim: false },
            GOp::Zero { blk, fua } => Op1 { blk, fua, body: 0, trim: false },
            GOp::Trim { blk, fua } => Op1 { blk, fua, body: 0, trim: true },
            GOp::Flush | GOp::Cut => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum WSt {
    Idle,
    /// A trim, admitted: the block's local state is read next, then the manifest that names its stored copy.
    Look,
    LookStored,
    /// The trim empties the block: it takes the rotation gate as a write does.
    Enter,
    /// The trim leaves the block, known to be empty.
    Left,
    /// Admitted and holding the rotation gate; the flushing file's copy of its block is to be promoted.
    Promoting,
    /// Promoted a block: its record is to be appended.
    PromoAppend,
    Promoted,
    Landed,
    Marked,
    /// Appended; owes a flush and waits for the flush numbered `need`.
    Wait(u8),
    Acked,
    /// Acknowledged in an incarnation that has since crashed, without a promise of durability.
    Old,
    /// The sync it owed failed: the guest got EIO.
    Failed,
    /// A crash took the daemon while it was in flight: the guest got no answer.
    Lost,
}

impl WSt {
    fn holds_gate(self) -> bool {
        matches!(self, WSt::Promoting | WSt::PromoAppend | WSt::Promoted | WSt::Landed | WSt::Marked)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Wr {
    blk: u8,
    fua: bool,
    st: WSt,
    /// The value this write carries: its landing order (0 until it lands).
    val: u8,
    /// Marked, and the record owed.
    owes_rec: bool,
    /// Entered the obligation counter before its marking CAS.
    joined: bool,
    /// Sync after (the kernel's `write_admit`).
    sync_after: bool,
    /// The sequence of the record it owes (0: none).
    seq: u8,
    /// Acknowledged and the guest was told it is durable.
    dur: bool,
    /// The state of its block when the promote last read it, and the flushing file the promoter cloned at entry (`NOFILE`: none).
    seen: u8,
    ff: u8,
    /// Its bytes (0: zeros).
    body: u8,
    trim: bool,
    /// A trim: the newest value acknowledged when the guest sent it.
    after: u8,
}

/// The guest's snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Snap {
    No,
    /// Asked for: per block, the newest value acknowledged by then.
    Asked([u8; NB]),
    /// The packs its manifest names.
    Taken([u8; NB], u16),
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum GSt {
    Idle,
    Wait(u8),
    Done,
    Failed,
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Gf {
    st: GSt,
    /// The writes acknowledged when the guest issued it (a bit per write): the ones it covers.
    cover: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Guest {
    next: u8,
    ws: [Wr; MAXW],
    gf: [Gf; MAXF],
    /// Per block, the highest value of a write the guest was told is durable: what every read must reach (D1).
    floor: [u8; NB],
    /// Per block, the highest value acknowledged in this incarnation (D2).
    acked: [u8; NB],
    /// Per block, the values that landed (a bit each): the values a read may return (D2).
    landed: [u8; NB],
    lctr: u8,
    /// Per value, the bytes it carries (0: zeros, and value 0 is the unwritten block).
    body: [u8; 8],
    snap: Snap,
    /// A trim left a block that held data written before it.
    left_data: bool,
}

impl Guest {
    /// Whether `v`, read from block `b`, is what some write no older than `least` put there. Values of equal bytes are one to a reader: a zero
    /// entry a compaction dropped reads as value 0.
    fn is_read_of(&self, b: usize, v: u8, least: u8) -> bool {
        (least..8).any(|w| (w == 0 || self.landed[b] >> w & 1 == 1) && self.body[w as usize] == self.body[v as usize])
    }

    /// No write, trim or FLUSH waits for its answer.
    fn answered(&self) -> bool {
        self.ws.iter().all(|w| matches!(w.st, WSt::Idle | WSt::Acked | WSt::Old | WSt::Failed | WSt::Lost)) && self.gf.iter().all(|f| !matches!(f.st, GSt::Wait(_)))
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The daemon
// ---------------------------------------------------------------------------------------------------------------------------------

impl Run {
    fn next(&self) -> FlushStep {
        let [sync_active, sync_rotated, sync_wal, sync_dir] = self.left;
        flush_next(FlushPlan { sync_active, sync_rotated, sync_wal, sync_dir })
    }
}

/// A FLUSH's run (`flush_once`). Stages: 0 the plan, 1 the next sync the kernel names, 2 and 3 the WAL sync begun and done, 4 the end.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Run {
    stage: u8,
    /// What is left of the plan: active, rotated, WAL, directory.
    left: [bool; 4],
    next_seq: u8,
    cap_epoch: u8,
    covers: u8,
    ok: bool,
    /// The flushing file the plan cloned under the rotation gate (`NOFILE`: none); its sync runs on that handle even if the file is retired meanwhile.
    rot: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Bg {
    Idle,
    WaitGet,
    Got,
    RotA,
    /// The directory fsync before the marker is rewritten (a directory change is unsynced): under the write lock; it may fail.
    RotSync,
    RotB,
    RotDir(u8),
    PackPut,
    WaitPack,
    /// The packs are uploaded: the manifest in memory names them, and is PUT when the stored one lacks something.
    Name,
    HeadPut,
    WaitHead,
    Evict(bool),
    /// The flush failed: the next claimed block goes back to the active file (or none is left).
    Fail,
    /// A block given back turned DIRTY: its record is appended next.
    FailLog(u8),
    CkSnap,
    CkData,
    CkRename,
    CkDir(u8),
    CkTrunc,
    Retire,
    RetireSync,
    RetireDir(u8),
    /// The pass of a snapshot is done: its manifest is written.
    Cut,
}

/// The compaction that follows a flush, outside the flush lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Cp {
    No,
    /// A pass uploaded a pack: the chunk is looked at once the pass has let the flush lock go.
    Owed,
    Due,
    /// The list it read, and the pack it built and uploaded (0: no block is live).
    Swap { old: u16, new: u8 },
    /// Swapped in memory: the manifest is to be published under the flush lock.
    Publish,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum CutPass {
    No,
    Running,
    Done,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Dmn {
    ph: [u8; NB],
    seq: u8,
    unlogged: u8,
    marker_below: u8,
    w_started: u8,
    w_done: u8,
    sess: u8,
    group: Grp,
    act: u8,
    rot: Option<u8>,
    rot_synced: bool,
    dir_epoch: u8,
    dir_synced: u8,
    evicted: u8,
    checkpointed: u8,
    copied: u8,
    synced: u8,
    rotation_seq: u8,
    fl: Option<Run>,
    bg: Bg,
    /// Holds the data-file write lock: between a rotation's marker and its rename.
    wlock: bool,
    snap: u8,
    pack_vals: [u8; NB],
    head_etag: u32,
    head_pub: u8,
    /// The stored manifest's list as this daemon last read or wrote it, and the list in memory, which every read goes by.
    head_packs: u16,
    list: u16,
    cp: Cp,
    /// The flush lock is a compaction's: the manifest is published, no block is claimed.
    publish_only: bool,
    cut: CutPass,
    ck_seq: u8,
    ck_evicted: u8,
    ck_meta: Option<Meta>,
    ck_rename: u8,
    ck_quiet: bool,
    copied_at_sync: u8,
    ck_done: bool,
    pack_id: u8,
    paused: Paused,
}

/// The claims of a flush that stopped for an attach, kept with their CRC baselines for the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Paused {
    No,
    Kept,
    /// A checkpoint ran since.
    Checkpointed,
}

/// Recovery (`WriteCache::open`), one step per effect.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Rcv {
    stage: u8,
    /// The machine kept running since the last open.
    same_boot: bool,
    ph: [u8; NB],
    meta: Option<Meta>,
    persisted: u8,
    entries: Vec<(u8, u8)>,
    initial_seq: u8,
    copy_back: bool,
    sync_data: bool,
    sync_dir: bool,
    unlink: bool,
    rewrite: bool,
    sync_rotated: bool,
    boundary: u8,
    act: u8,
    flushing: Option<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Up {
    Run(Box<Dmn>),
    Down,
    /// The process died and the machine runs on: the page cache is whole.
    Killed,
    Rcv(Box<Rcv>),
    /// Recovery refused to open the cache: the volume stays down (D3 is red when it is reached).
    Refused,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct S {
    disk: Disk,
    up: Up,
    g: Guest,
    store: Store,
    req: Option<Op>,
    orphans: Vec<Op>,
    /// Ghost: the value each pack holds per block (`NOPACK`: not in it).
    packs: [[u8; NB]; MAXP],
    /// The slot in each pack's name.
    slots: [u8; MAXP],
    pk: u8,
    crashes: u8,
    kills: u8,
    timeouts: u8,
    fails: u8,
    cycles: u8,
    attaches: u8,
    sess: u8,
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The model
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Wp {
    pub script: Vec<GOp>,
    pub transport: Transport,
    pub crashes: u8,
    /// Process deaths the machine survives.
    pub kills: u8,
    pub timeouts: u8,
    pub fails: u8,
    pub cycles: u8,
    /// How many attaches stop a flush's uploads (`CutLock::attach_waits`). Each leaves the claimed blocks where they are, and one checkpoint may run
    /// before the next flush takes them up.
    pub attaches: u8,
    /// Check D3 (the liveness hook).
    pub liveness: bool,
    /// The directory fsync after retiring the flushing file may fail (finding F1: the next rotation used to go on and rewrite the marker; it now
    /// syncs the directory first, `flushing_file::rotate_verdict`, and `mut_f1_today` is the old behaviour).
    pub unlink_sync_fails: bool,
    /// The guest sends a write or a trim only once every one before it is answered (a scenario too large with them all in flight together).
    pub in_order: bool,
    /// The interleavings the scenario must reach.
    pub reaches: Vec<Reach>,
}

/// A dangerous moment of a trim or a compaction (each a `sometimes` property).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    /// A trim enters a block that is being uploaded.
    TrimOfAnUploadingBlock,
    /// A block a trim read as being uploaded is evicted before the trim reads the manifest.
    EvictedBetweenTheTrimsReads,
    /// A trim leaves a block known to be empty.
    TrimLeavesAnEmptyBlock,
    /// A chunk with no data has left the manifest in memory, and the stored one still names its old bytes.
    EmptiedOnlyInMemory,
    /// The chunk left the stored manifest.
    EmptiedInTheStore,
    /// A pack was appended after the compaction read the list.
    AppendedBeforeTheSwap,
    /// A flush pass left a block out of its pack before a swap, and evicts it after.
    LeftOutBeforeTheSwap,
    /// A flush pass with no pack of its own finds the swapped list unpublished.
    NothingNewOverAnUnpublishedSwap,
    /// One pack is named twice: the block went back to its bytes while commits failed.
    NamedTwice,
    /// A snapshot holds data the volume no longer names.
    SnapshotOutlivesTheData,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum A {
    Issue(u8),
    Promote(u8),
    PromoAppend(u8),
    Land(u8),
    Mark(u8),
    Append(u8),
    Resolve(u8),
    GfIssue(u8),
    GfResolve(u8),
    Fl { fail: bool },
    Bg { fail: bool },
    Crash,
    Restart(u16),
    Rc,
    StoreLand { lost: bool },
    StoreTimeout,
    OrphanLand(u8),
    OrphanDrop(u8),
    /// An attach waits for the flush lock: the flush stops uploading.
    Attach,
    /// The checkpoint timer, between a stopped flush and the one that takes it up.
    Checkpoint,
    /// A trim's two reads; `cold`: a pack index of the chunk is not in memory.
    Look(u8),
    LookStored { i: u8, cold: bool },
    Enter(u8),
    /// The process dies and starts again on the same machine.
    Kill,
    Rise,
    CutIssue,
    /// The pass of the snapshot asked for takes the flush lock.
    CutPass,
    Compact { fail: bool },
    /// The compaction takes the flush lock to publish its swap.
    Publish,
}

impl Wp {
    pub fn new(script: Vec<GOp>, transport: Transport) -> Wp {
        Wp { script, transport, crashes: 0, kills: 0, timeouts: 0, fails: 0, cycles: 0, attaches: 0, liveness: true, unlink_sync_fails: true, in_order: false, reaches: vec![] }
    }
    pub fn crashes(mut self, n: u8) -> Wp {
        self.crashes = n;
        self
    }
    pub fn kills(mut self, n: u8) -> Wp {
        self.kills = n;
        self
    }
    pub fn in_order(mut self) -> Wp {
        self.in_order = true;
        self
    }
    pub fn reaches(mut self, r: &[Reach]) -> Wp {
        self.reaches = r.to_vec();
        self
    }
    pub fn timeouts(mut self, n: u8) -> Wp {
        self.timeouts = n;
        self
    }
    pub fn fails(mut self, n: u8) -> Wp {
        self.fails = n;
        self
    }
    pub fn cycles(mut self, n: u8) -> Wp {
        self.cycles = n;
        self
    }
    pub fn attaches(mut self, n: u8) -> Wp {
        self.attaches = n;
        self
    }
    pub fn unlink_sync_fails(mut self, on: bool) -> Wp {
        self.unlink_sync_fails = on;
        self
    }
    pub fn liveness(mut self, on: bool) -> Wp {
        self.liveness = on;
        self
    }

    fn write_ord(&self, op: usize) -> usize {
        self.script[..op].iter().filter(|o| o.write(0).is_some()).count()
    }
    fn flush_ord(&self, op: usize) -> usize {
        self.script[..op].iter().filter(|o| matches!(o, GOp::Flush)).count()
    }
}

fn head_key() -> Key {
    Key::head(1)
}

impl S {
    fn init(m: &Wp) -> S {
        let store = Store::with([(head_key(), Body::Head { packs: 0, inc: 1, tok: 1, published: 0, creating: false })]);
        let blank = Wr { blk: 0, fua: false, st: WSt::Idle, val: 0, owes_rec: false, joined: false, sync_after: false, seq: 0, dur: false, seen: 0, ff: NOFILE, body: 0, trim: false, after: 0 };
        let mut ws = [blank; MAXW];
        let mut i = 0;
        for (at, op) in m.script.iter().enumerate() {
            if let Some(Op1 { blk, fua, body, trim }) = op.write(at) {
                (ws[i].blk, ws[i].fua, ws[i].body, ws[i].trim) = (blk, fua, body, trim);
                i += 1;
            }
        }
        let disk = Disk { ino: vec![[Cell::default(); NB]], dd: Dir { active: 0, flushing: None, meta: None }, pend: vec![], wal: vec![], wal_dur: 0, rot_marker: None };
        let dmn = Dmn::fresh([0; NB], 0, 1, 1, 0, 0);
        S {
            disk,
            up: Up::Run(Box::new(dmn)),
            g: Guest { next: 0, ws, gf: [Gf { st: GSt::Idle, cover: 0 }; MAXF], floor: [0; NB], acked: [0; NB], landed: [0; NB], lctr: 1, body: [0; 8], snap: Snap::No, left_data: false },
            store,
            req: None,
            orphans: vec![],
            packs: [[NOPACK; NB]; MAXP],
            slots: [0; MAXP],
            pk: 0,
            crashes: m.crashes,
            kills: m.kills,
            timeouts: m.timeouts,
            fails: m.fails,
            cycles: m.cycles,
            attaches: m.attaches,
            sess: 1,
        }
    }

    /// What a read of block `b` returns now, if the daemon is up.
    fn readable(&self, b: usize) -> Option<u8> {
        let Up::Run(d) = &self.up else { return None };
        Some(match ph(d.ph[b]) {
            Phase::Dirty | Phase::Clean => self.disk.ino[d.act as usize][b].vol,
            Phase::Syncing => match d.rot {
                Some(r) => self.disk.ino[r as usize][b].vol,
                None => self.disk.ino[d.act as usize][b].vol,
            },
            Phase::NotPresent => stored(&self.packs, &self.g.body, d.list, b),
        })
    }

    /// The list of the stored manifest.
    fn stored_list(&self) -> u16 {
        match self.store.get(&head_key()).map(|o| &o.body) {
            Some(Body::Head { packs, .. }) => *packs,
            _ => 0,
        }
    }
}

/// What a reader finds for block `b` in the packs of `list`, every index in hand: the newest entry (Site::WpWalk), and zeros for a zero entry
/// or none (Site::WpLocate).
fn stored(packs: &[[u8; NB]; MAXP], body: &[u8; 8], list: u16, b: usize) -> u8 {
    let newest = newest_entry(packs, list, b);
    match read_locate::cold_location(newest.is_some(), newest.map_or(0, |v| body[v as usize] as u32), false) {
        Cold::Zero => 0,
        Cold::Cached | Cold::Fetch => newest.unwrap_or(0),
    }
}

fn newest_entry(packs: &[[u8; NB]; MAXP], list: u16, b: usize) -> Option<u8> {
    listed(list).into_iter().rev().map(|p| packs[p as usize][b]).find(|v| {
        read_locate::walk_step(if *v == NOPACK { read_locate::Index::Lacks } else { read_locate::Index::Names }) == Walk::Answer
    })
}

/// The pack of these blocks under the head's next slot: its name is the slot and its bytes, so the same bytes under one slot are one pack.
fn name_pack(packs: &mut [[u8; NB]; MAXP], slots: &mut [u8; MAXP], pk: &mut u8, body: &[u8; 8], slot: u8, vals: [u8; NB]) -> Option<u8> {
    // Site::WpNamePack
    let bytes = |v: &u8| if *v == NOPACK { NOPACK } else { body[*v as usize] };
    if let Some(p) = (1..=*pk).find(|p| slots[*p as usize] == slot && packs[*p as usize].iter().map(bytes).eq(vals.iter().map(bytes))) {
        return Some(p);
    }
    *pk += 1;
    let p = *pk as usize;
    if p >= MAXP {
        return None;
    }
    (packs[p], slots[p]) = (vals, slot);
    Some(*pk)
}

impl Dmn {
    fn fresh(ph: [u8; NB], seq: u8, dir_epoch: u8, sess: u8, act: u8, list: u16) -> Dmn {
        Dmn {
            ph,
            seq,
            unlogged: 0,
            marker_below: 0,
            w_started: 0,
            w_done: 0,
            sess,
            group: Grp(GroupState::new()),
            act,
            rot: None,
            rot_synced: false,
            dir_epoch,
            dir_synced: 0,
            evicted: 0,
            checkpointed: 0,
            copied: 0,
            synced: 0,
            rotation_seq: 0,
            fl: None,
            bg: Bg::Idle,
            wlock: false,
            snap: 0,
            pack_vals: [NOPACK; NB],
            head_etag: 0,
            head_pub: 0,
            head_packs: list,
            list,
            cp: Cp::No,
            publish_only: false,
            cut: CutPass::No,
            ck_seq: 0,
            ck_evicted: 0,
            ck_meta: None,
            ck_rename: 0,
            ck_quiet: false,
            copied_at_sync: 0,
            ck_done: false,
            pack_id: 0,
            paused: Paused::No,
        }
    }

    fn syncing(&self) -> u64 {
        self.ph.iter().filter(|p| ph(**p) == Phase::Syncing).count() as u64
    }
}

impl Model for Wp {
    type State = S;
    type Action = A;

    fn init_states(&self) -> Vec<S> {
        vec![S::init(self)]
    }

    fn actions(&self, s: &S, out: &mut Vec<A>) {
        // Store calls and orphans land whatever the daemon does.
        if s.req.is_some() {
            out.push(A::StoreLand { lost: false });
            if s.timeouts > 0 {
                out.push(A::StoreLand { lost: true });
                out.push(A::StoreTimeout);
            }
        }
        for i in 0..s.orphans.len() {
            out.push(A::OrphanLand(i as u8));
            out.push(A::OrphanDrop(i as u8));
        }
        match &s.up {
            Up::Down => {
                for i in 0..crash_images(&s.disk).len() {
                    out.push(A::Restart(i as u16));
                }
            }
            Up::Killed => out.push(A::Rise),
            Up::Rcv(_) => {
                out.push(A::Rc);
                if s.crashes > 0 {
                    out.push(A::Crash);
                }
            }
            Up::Refused => {}
            Up::Run(d) => {
                if s.crashes > 0 {
                    out.push(A::Crash);
                }
                if s.kills > 0 {
                    out.push(A::Kill);
                }
                self.guest_actions(s, d, out);
                self.compact_actions(s, d, out);
                self.flush_actions(s, d, out);
                self.bg_actions(s, d, out);
            }
        }
    }

    fn next_state(&self, s: &S, a: A) -> Option<S> {
        let mut n = s.clone();
        match a {
            A::StoreLand { lost } => n.store_land(lost)?,
            A::StoreTimeout => {
                n.timeouts = n.timeouts.checked_sub(1)?;
                let op = n.req.take()?;
                n.orphans.push(op);
                if let Up::Run(d) = &mut n.up {
                    d.bg = ambiguous(d.bg);
                }
            }
            A::OrphanLand(i) => {
                let op = n.orphans.get(i as usize)?.clone();
                n.orphans.remove(i as usize);
                let (st, _) = n.store.outcomes(&op, 1).into_iter().next()?;
                n.store = st;
            }
            A::OrphanDrop(i) => {
                n.orphans.get(i as usize)?;
                n.orphans.remove(i as usize);
            }
            A::Crash => {
                n.crashes = n.crashes.checked_sub(1)?;
                n.crash();
            }
            A::Restart(i) => {
                let img = crash_images(&n.disk).into_iter().nth(i as usize)?;
                n.disk = img;
                n.sess += 1;
                n.start_recovery(false);
            }
            A::Kill => {
                n.kills = n.kills.checked_sub(1)?;
                n.kill();
            }
            A::Rise => {
                n.sess += 1;
                n.start_recovery(true);
            }
            A::Attach => {
                // Site::WpAttachStops: nothing names the pack yet; the claimed blocks stay SYNCING in the flushing file.
                n.attaches = n.attaches.checked_sub(1)?;
                n.orphans.extend(n.req.take());
                let d = n.dmn()?;
                d.paused = Paused::Kept;
                d.bg = Bg::Idle;
            }
            A::Checkpoint => {
                let d = n.dmn()?;
                d.paused = Paused::Checkpointed;
                d.bg = Bg::CkSnap;
            }
            A::Rc => n.recover_step(self)?,
            a => n.run_step(self, a)?,
        }
        n.unlock();
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut p = vec![
            Property::always("D1 an acknowledged FLUSH's writes and an acknowledged FUA write are read back, after any crash and recovery", |_, s: &S| {
                (0..NB).all(|b| s.readable(b).is_none_or(|v| s.g.is_read_of(b, v, s.g.floor[b])))
            }),
            Property::always("D2 a read returns a value some write to its block carried, and never one older than an acknowledged write of this incarnation", |_, s: &S| {
                (0..NB).all(|b| s.readable(b).is_none_or(|v| s.g.is_read_of(b, v, s.g.acked[b])))
            }),
            Property::always("T1 a trim leaves a block only when it is empty", |_, s: &S| !s.g.left_data),
            Property::always("S1 a snapshot holds every write acknowledged before it was asked for, whatever the volume does after", |_, s: &S| match s.g.snap {
                Snap::Taken(least, list) => (0..NB).all(|b| s.g.is_read_of(b, stored(&s.packs, &s.g.body, list, b), least[b])),
                _ => true,
            }),
            Property::always("C1 a compaction writes no entry of an empty block, and no pack for a chunk with no data", |_, s: &S| match &s.up {
                Up::Run(d) => match d.cp {
                    Cp::Swap { new, .. } if new != 0 => {
                        let mut entries = s.packs[new as usize].iter().filter(|v| **v != NOPACK).peekable();
                        entries.peek().is_some() && entries.all(|v| s.g.body[*v as usize] != 0)
                    }
                    _ => true,
                },
                _ => true,
            }),
        ];
        p.extend(self.reaches.iter().map(|r| r.property()));
        if self.liveness {
            p.push(Property::eventually("D3 recovery ends and every guest operation is answered", |m: &Wp, s: &S| m.settled(s)));
        }
        p
    }
}

impl Reach {
    fn property(self) -> Property<Wp> {
        /// The daemon is up and `f` holds.
        fn up(s: &S, f: impl Fn(&Dmn) -> bool) -> bool {
            matches!(&s.up, Up::Run(d) if f(d))
        }
        fn trims(s: &S, f: impl Fn(&Wr) -> bool) -> bool {
            s.g.ws.iter().any(|w| w.trim && f(w))
        }
        fn data(s: &S, list: u16) -> bool {
            (0..NB).any(|b| stored(&s.packs, &s.g.body, list, b) != 0)
        }
        match self {
            Reach::TrimOfAnUploadingBlock => Property::sometimes("a trim enters a block that is being uploaded", |_, s: &S| {
                trims(s, |w| w.st == WSt::Promoting && ph(w.seen) == Phase::Syncing)
            }),
            Reach::EvictedBetweenTheTrimsReads => Property::sometimes("a block is evicted between a trim's two reads", |_, s: &S| {
                up(s, |d| trims(s, |w| w.st == WSt::LookStored && ph(w.seen) == Phase::Syncing && ph(d.ph[w.blk as usize]) == Phase::NotPresent))
            }),
            Reach::TrimLeavesAnEmptyBlock => Property::sometimes("a trim leaves an empty block", |_, s: &S| trims(s, |w| w.st == WSt::Left)),
            Reach::EmptiedOnlyInMemory => Property::sometimes("a chunk has left the manifest in memory and not the stored one", |_, s: &S| {
                up(s, |d| d.list == 0 && listed(s.stored_list()).iter().any(|p| data(s, *p as u16)))
            }),
            Reach::EmptiedInTheStore => Property::sometimes("a chunk has left the stored manifest", |_, s: &S| s.pk > 0 && s.stored_list() == 0 && up(s, |d| d.head_pub > 1)),
            Reach::AppendedBeforeTheSwap => Property::sometimes("a pack was appended after the compaction read the list", |_, s: &S| {
                up(s, |d| matches!(d.cp, Cp::Swap { old, .. } if old != d.list))
            }),
            Reach::LeftOutBeforeTheSwap => Property::sometimes("a pass has left a block out of its pack and a swap comes next", |_, s: &S| {
                up(s, |d| matches!(d.cp, Cp::Swap { .. }) && matches!(d.bg, Bg::Name | Bg::Evict(_)) && (0..NB).any(|b| d.snap >> b & 1 == 1 && d.pack_vals[b] == NOPACK))
            }),
            Reach::NothingNewOverAnUnpublishedSwap => Property::sometimes("a pass with no pack of its own finds the swapped list unpublished", |_, s: &S| {
                up(s, |d| d.bg == Bg::Name && d.pack_id == 0 && d.cp == Cp::Publish && d.list != d.head_packs)
            }),
            Reach::NamedTwice => Property::sometimes("a pack is named twice", |_, s: &S| {
                up(s, |d| {
                    let l = listed(d.list);
                    l.iter().enumerate().any(|(i, p)| l[..i].contains(p))
                })
            }),
            Reach::SnapshotOutlivesTheData => Property::sometimes("a snapshot holds data the volume no longer names", |_, s: &S| {
                matches!(s.g.snap, Snap::Taken(_, list) if data(s, list)) && s.pk > 0 && s.stored_list() == 0
            }),
        }
    }
}

impl Wp {
    /// One line of a state for a counterexample: the directory, the files' cells, the WAL, the daemon's view of block 0, what a read returns.
    pub fn brief(&self, s: &S) -> String {
        let up = match &s.up {
            Up::Run(d) => format!("run act={} rot={:?} ph={:?} bg={:?} seq={} ep={}/{} list={:x} cp={:?}", d.act, d.rot, d.ph, d.bg, d.seq, d.dir_epoch, d.dir_synced, d.list, d.cp),
            Up::Down => "down".into(),
            Up::Killed => "killed".into(),
            Up::Rcv(r) => format!("rcv stage={} ph={:?}", r.stage, r.ph),
            Up::Refused => "refused".into(),
        };
        let cells: Vec<String> = s.disk.ino.iter().map(|f| format!("{:?}", f.iter().map(|c| (c.dur, c.vol, c.pend)).collect::<Vec<_>>())).collect();
        format!("{up} | dd={:?} pend={:?} marker={:?} | cells(dur,vol,pend)={} | wal={:?}/{} | floor={:?} read0={:?} | head={:?}", s.disk.dd, s.disk.pend, s.disk.rot_marker, cells.join(" "), s.disk.wal.iter().map(|r| (r.blk, r.seq, r.hole)).collect::<Vec<_>>(), s.disk.wal_dur, s.g.floor, s.readable(0), s.store.get(&head_key()).map(|o| format!("{:?}", o.body)))
    }

    /// The daemon is up and no guest operation is still waiting.
    pub fn settled(&self, s: &S) -> bool {
        matches!(s.up, Up::Run(_)) && s.g.next as usize == self.script.len() && s.g.answered()
    }

    fn guest_actions(&self, s: &S, d: &Dmn, out: &mut Vec<A>) {
        if (s.g.next as usize) < self.script.len() && (!self.in_order || s.g.answered()) {
            match self.script[s.g.next as usize] {
                GOp::Flush => out.push(A::GfIssue(s.g.next)),
                GOp::Cut => out.push(A::CutIssue),
                // A write takes the rotation gate; a trim first reads what is known of its block, without it.
                GOp::Trim { .. } => out.push(A::Issue(s.g.next)),
                _ if !d.wlock => out.push(A::Issue(s.g.next)),
                _ => {}
            }
        }
        for (i, w) in s.g.ws.iter().enumerate() {
            let i = i as u8;
            match w.st {
                WSt::Look => out.push(A::Look(i)),
                WSt::LookStored => {
                    out.push(A::LookStored { i, cold: false });
                    if d.list != 0 {
                        out.push(A::LookStored { i, cold: true });
                    }
                }
                WSt::Enter if !d.wlock => out.push(A::Enter(i)),
                WSt::Left => out.push(A::Append(i)),
                WSt::Promoting => out.push(A::Promote(i)),
                WSt::PromoAppend => out.push(A::PromoAppend(i)),
                WSt::Promoted => out.push(A::Land(i)),
                WSt::Landed => out.push(A::Mark(i)),
                WSt::Marked => out.push(A::Append(i)),
                WSt::Wait(need) => {
                    let v = d.group.0.verdict(need as u64);
                    if v != Group::Wait && (v != Group::Lead || d.fl.is_none()) {
                        out.push(A::Resolve(i));
                    }
                }
                _ => {}
            }
        }
        for (k, f) in s.g.gf.iter().enumerate() {
            if let GSt::Wait(need) = f.st {
                let v = d.group.0.verdict(need as u64);
                if v != Group::Wait && (v != Group::Lead || d.fl.is_none()) {
                    out.push(A::GfResolve(k as u8));
                }
            }
        }
    }

    fn flush_actions(&self, s: &S, d: &Dmn, out: &mut Vec<A>) {
        let Some(r) = &d.fl else { return };
        // Stage 0 takes the rotation gate (a read lock): it waits for a rotation's write lock.
        if r.stage == 0 && d.wlock {
            return;
        }
        out.push(A::Fl { fail: false });
        if s.fails > 0 && (r.stage == 3 || r.stage == 1 && r.next() == FlushStep::Dir) {
            out.push(A::Fl { fail: true });
        }
    }

    /// The compaction runs beside the guest and beside a flush pass; only its publish takes the flush lock.
    fn compact_actions(&self, s: &S, d: &Dmn, out: &mut Vec<A>) {
        let locked = d.bg != Bg::Idle || s.req.is_some();
        match d.cp {
            Cp::Due => {
                out.push(A::Compact { fail: false });
                if s.timeouts > 0 {
                    out.push(A::Compact { fail: true });
                }
            }
            Cp::Swap { .. } => out.push(A::Compact { fail: false }),
            Cp::Publish if !locked => out.push(A::Publish),
            _ => {}
        }
        if matches!(s.g.snap, Snap::Asked(_)) && !locked {
            out.push(A::CutPass);
        }
    }

    fn bg_actions(&self, s: &S, d: &Dmn, out: &mut Vec<A>) {
        let readers = s.g.ws.iter().any(|w| w.st.holds_gate()) || d.fl.as_ref().is_some_and(|r| r.stage > 0);
        let go = |out: &mut Vec<A>| out.push(A::Bg { fail: false });
        let go_fail = |out: &mut Vec<A>| {
            out.push(A::Bg { fail: false });
            if s.fails > 0 {
                out.push(A::Bg { fail: true });
            }
        };
        if s.attaches > 0 && matches!(d.bg, Bg::PackPut | Bg::WaitPack) {
            out.push(A::Attach);
        }
        if d.bg == Bg::Idle && d.paused == Paused::Kept {
            out.push(A::Checkpoint);
        }
        match d.bg {
            Bg::Idle => {
                if s.cycles > 0 && s.req.is_none() {
                    go(out);
                }
            }
            Bg::WaitGet | Bg::WaitPack | Bg::WaitHead => {}
            Bg::PackPut | Bg::HeadPut => {
                if s.req.is_none() {
                    go(out);
                }
            }
            Bg::Got | Bg::RotB | Bg::Name | Bg::Cut | Bg::CkSnap | Bg::CkData | Bg::CkRename | Bg::CkTrunc | Bg::Retire | Bg::RetireSync | Bg::Fail | Bg::FailLog(_) => go(out),
            Bg::RotA | Bg::Evict(_) => {
                if !readers {
                    go(out);
                }
            }
            Bg::RetireDir(_) if !self.unlink_sync_fails => go(out),
            Bg::RotSync | Bg::RotDir(_) | Bg::CkDir(_) | Bg::RetireDir(_) => go_fail(out),
        }
    }
}

fn ambiguous(b: Bg) -> Bg {
    match b {
        Bg::WaitGet => Bg::Idle,
        Bg::WaitPack | Bg::WaitHead => Bg::Fail,
        o => o,
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Steps
// ---------------------------------------------------------------------------------------------------------------------------------

impl S {
    fn dmn(&mut self) -> Option<&mut Dmn> {
        match &mut self.up {
            Up::Run(d) => Some(d),
            _ => None,
        }
    }

    fn store_land(&mut self, lost: bool) -> Option<()> {
        let op = self.req.take()?;
        let (st, reply) = self.store.outcomes(&op, 1).into_iter().next()?;
        self.store = st;
        if lost {
            self.timeouts = self.timeouts.checked_sub(1)?;
            let d = self.dmn()?;
            d.bg = ambiguous(d.bg);
            return Some(());
        }
        let bg = self.dmn()?.bg;
        // Site::WpPackExists: the name is taken by the same bytes (an earlier pass uploaded them), so the pack is there.
        let reply = match reply {
            Reply::Refused if bg == Bg::WaitPack && pack_put::after_exists(pack_put::Probe::Present { size_matches: true }, 0) == pack_put::Verdict::Stored => Reply::PutOk { etag: 0 },
            r => r,
        };
        match (bg, &op, reply) {
            (Bg::WaitGet, Op::Get { .. }, Reply::Got { etag, body: Body::Head { packs, published, .. } }) => {
                let d = self.dmn()?;
                d.head_etag = etag;
                d.head_pub = published;
                d.head_packs = packs;
                d.bg = Bg::Got;
            }
            (Bg::WaitPack, Op::Put { .. }, Reply::PutOk { .. }) => self.dmn()?.bg = Bg::Name,
            (Bg::WaitHead, Op::Put { body: Body::Head { packs, published, .. }, .. }, Reply::PutOk { .. }) => {
                // Site::WpCovered: the manifest the flush put names the packs it evicts for.
                let d = self.dmn()?;
                (d.head_packs, d.head_pub) = (*packs, *published);
                d.bg = Bg::Evict(manifest_cover::covered(true, true));
            }
            // A refused CAS or create (`Refused`), or an answer the flush cannot use: the flush gives its blocks back.
            _ => self.dmn()?.bg = if matches!(bg, Bg::WaitGet) { Bg::Idle } else { Bg::Fail },
        }
        Some(())
    }

    /// A crash: memory is gone, the disk is as the images below say. The guest's in-flight operations are lost; a store call in flight
    /// may still land.
    fn crash(&mut self) {
        // Site::WpCrash
        self.end_incarnation();
        for w in &mut self.g.ws {
            if w.st == WSt::Acked && !w.dur {
                w.st = WSt::Old;
            }
        }
        self.up = Up::Down;
        // What the guest was acknowledged for in the incarnation that ended is promised only as far as the durable floor.
        self.g.acked = self.g.floor;
    }

    /// The process dies and the machine runs on: every byte it wrote to a file is there for the next one (E-page-cache), so what the guest was
    /// acknowledged for stays promised.
    fn kill(&mut self) {
        // Site::WpKill
        self.end_incarnation();
        self.up = Up::Killed;
        // The next open counts its directory changes from 1, those the dead process left unsynced among them.
        for (e, _) in &mut self.disk.pend {
            *e = 1;
        }
    }

    /// What was in flight is answered by nobody; a store call may still land.
    fn end_incarnation(&mut self) {
        self.orphans.extend(self.req.take());
        for w in &mut self.g.ws {
            if !matches!(w.st, WSt::Idle | WSt::Acked | WSt::Old | WSt::Failed | WSt::Lost) {
                w.st = WSt::Lost;
            }
        }
        for f in &mut self.g.gf {
            if matches!(f.st, GSt::Wait(_)) {
                f.st = GSt::Lost;
            }
        }
        if matches!(self.g.snap, Snap::Asked(_)) {
            self.g.snap = Snap::Failed;
        }
    }

    /// The holder of the flush lock is done: a snapshot's pass goes on to its manifest under the same hold, or the snapshot starts over.
    fn unlock(&mut self) {
        let Up::Run(d) = &mut self.up else { return };
        if d.bg == Bg::Idle {
            d.publish_only = false;
            if d.cp == Cp::Owed {
                d.cp = Cp::Due;
            }
            if std::mem::replace(&mut d.cut, CutPass::No) == CutPass::Done {
                d.bg = Bg::Cut;
            }
        }
    }

    fn start_recovery(&mut self, same_boot: bool) {
        self.up = Up::Rcv(Box::new(Rcv {
            stage: 0,
            same_boot,
            ph: [0; NB],
            meta: None,
            persisted: 0,
            entries: vec![],
            initial_seq: 0,
            copy_back: false,
            sync_data: false,
            sync_dir: false,
            unlink: false,
            rewrite: false,
            sync_rotated: false,
            boundary: 0,
            act: 0,
            flushing: None,
        }));
    }
}

/// Every disk a power loss can leave from `d`: a prefix of the pending directory changes, and in each file cell the durable value or any
/// value written since; the WAL's synced records and any subset of the rest, a lost record with a later survivor being a hole.
fn crash_images(d: &Disk) -> Vec<Disk> {
    let mut out: Vec<Disk> = vec![];
    for k in 0..=d.pend.len() {
        let mut base = d.clone();
        let mut dd = d.dd;
        for (_, op) in &d.pend[..k] {
            apply(&mut dd, *op);
        }
        base.dd = dd;
        base.pend.clear();
        // Only files the directory names survive.
        let named: Vec<u8> = [Some(dd.active), dd.flushing].into_iter().flatten().collect();
        let mut variants: Vec<Vec<File>> = vec![d.ino.clone()];
        for (i, f) in d.ino.iter().enumerate() {
            if !named.contains(&(i as u8)) {
                for v in &mut variants {
                    v[i] = [Cell::default(); NB];
                }
                continue;
            }
            for b in 0..NB {
                let c = f[b];
                let mut choices: Vec<u8> = vec![c.dur];
                choices.extend((0..8u8).filter(|v| c.pend >> v & 1 == 1 && *v != c.dur));
                let mut next = vec![];
                for v in &variants {
                    for ch in &choices {
                        let mut w = v.clone();
                        w[i][b] = Cell { dur: *ch, vol: *ch, pend: 0 };
                        next.push(w);
                    }
                }
                variants = next;
            }
        }
        // The WAL.
        let dur = d.wal_dur as usize;
        let tail = d.wal.len() - dur;
        let mut wals: Vec<Vec<Rec>> = vec![];
        for mask in 0..(1u32 << tail) {
            let mut kept: Vec<Rec> = d.wal[..dur].to_vec();
            for (j, r) in d.wal[dur..].iter().enumerate() {
                kept.push(if mask >> j & 1 == 1 { *r } else { Rec { hole: true, ..*r } });
            }
            // Trailing lost records are not in the file.
            while kept.len() > dur && kept.last().is_some_and(|r| r.hole) {
                kept.pop();
            }
            wals.push(kept);
        }
        wals.sort_by_key(|w| format!("{w:?}"));
        wals.dedup();
        for ino in variants {
            for w in &wals {
                let mut img = base.clone();
                img.ino = ino.clone();
                img.wal = w.clone();
                img.wal_dur = w.len() as u8;
                if !out.contains(&img) {
                    out.push(img);
                }
            }
        }
    }
    out
}


macro_rules! parts {
    ($s:expr) => {{
        let S { up, disk, g, .. } = $s;
        match up {
            Up::Run(d) => (d.as_mut(), disk, g),
            _ => return None,
        }
    }};
}

/// Site::WpRotMarker: the boundary is durable before the rename, under the write lock.
fn rot_marker(d: &mut Dmn, disk: &mut Disk) {
    d.rotation_seq = d.seq;
    disk.rot_marker = Some(d.seq);
}

/// A directory fsync covering the changes with `dir_epoch <= epoch`.
fn sync_dir(d: &mut Dmn, disk: &mut Disk, epoch: u8) {
    d.dir_synced = d.dir_synced.max(epoch);
    let k = disk.pend.iter().take_while(|(e, _)| *e <= epoch).count();
    let done: Vec<(u8, DirOp)> = disk.pend.drain(..k).collect();
    for (_, op) in done {
        apply(&mut disk.dd, op);
    }
}

fn ack(g: &mut Guest, i: usize) {
    let w = &mut g.ws[i];
    let b = w.blk as usize;
    w.st = WSt::Acked;
    g.acked[b] = g.acked[b].max(w.val);
    if w.fua {
        w.dur = true;
        g.floor[b] = g.floor[b].max(w.val);
    }
}

impl S {
    /// A step of the running daemon or the guest.
    fn run_step(&mut self, m: &Wp, a: A) -> Option<()> {
        match a {
            A::Issue(op) => self.issue(m, op),
            A::Promote(i) => self.promote(i),
            A::PromoAppend(i) => self.promo_append(i),
            A::Land(i) => self.land(i),
            A::Mark(i) => self.mark(i),
            A::Append(i) => self.append(i),
            A::Resolve(i) => self.resolve_write(i),
            A::GfIssue(op) => self.gf_issue(m, op),
            A::GfResolve(k) => self.gf_resolve(k),
            A::Look(i) => self.look(i),
            A::LookStored { i, cold } => self.look_stored(i, cold),
            A::Enter(i) => self.enter(i),
            A::CutIssue => {
                self.g.snap = Snap::Asked(self.g.acked);
                self.g.next += 1;
                Some(())
            }
            A::CutPass => {
                self.dmn()?.cut = CutPass::Running;
                self.get_head()
            }
            A::Publish => {
                let d = self.dmn()?;
                d.cp = Cp::No;
                d.publish_only = true;
                self.get_head()
            }
            A::Compact { fail } => self.compact(fail),
            A::Fl { fail } => self.fl_step(fail),
            A::Bg { fail } => self.bg_step(fail),
            _ => None,
        }
    }

    fn issue(&mut self, m: &Wp, op: u8) -> Option<()> {
        let Op1 { blk, fua, trim, .. } = m.script[op as usize].write(op as usize)?;
        let i = m.write_ord(op as usize);
        // Site::WpDecodeIo: the descriptor's FUA bit, as the transport decodes it.
        let flags = OP_WRITE | if fua { dur::UBLK_IO_F_FUA } else { 0 };
        let io = decode_io(m.transport, flags);
        // Site::WpAdmit: the admission of the write, taken at the call.
        let facts = WriteFacts { readonly: false, in_bounds: true, empty: false, fenced: false, degraded: false, ssd_over_threshold: false, has_new_blocks: false, fua: io.fua };
        let Admit::Write { sync_after } = write_admit(facts) else { return None };
        let (_, _, g) = parts!(self);
        let w = &mut g.ws[i];
        w.sync_after = sync_after;
        g.next += 1;
        if trim {
            w.after = g.acked[blk as usize];
            w.st = WSt::Look;
            return Some(());
        }
        self.enter(i as u8)
    }

    /// Site::WpTrimLocal: the first of a trim's two reads, the block's state on this node.
    fn look(&mut self, i: u8) -> Option<()> {
        let (d, _, g) = parts!(self);
        let w = &mut g.ws[i as usize];
        w.seen = d.ph[w.blk as usize];
        w.st = WSt::LookStored;
        Some(())
    }

    /// Site::WpTrimStored: the second, what the manifest names for the block. Site::WpTrimRuns: the kernel's verdict over both.
    fn look_stored(&mut self, i: u8, cold: bool) -> Option<()> {
        let S { packs, .. } = self;
        let packs = *packs;
        let (d, _, g) = parts!(self);
        let w = g.ws[i as usize];
        let stored = match newest_entry(&packs, d.list, w.blk as usize) {
            _ if cold => Stored::Unknown,
            Some(v) if g.body[v as usize] != 0 => Stored::Data,
            _ => Stored::Empty,
        };
        let (first, end) = trim_kernel::whole_blocks(w.blk as u64 * 8, 8, 8);
        let known = vec![Known { local: ph(w.seen), stored }; (end - first) as usize];
        if trim_kernel::trim_runs(first, &known).is_empty() {
            // Answered as of the newest zeros: every write acknowledged before the trim must be no newer.
            let zeros = (1..8).rev().find(|v| g.landed[w.blk as usize] >> v & 1 == 1 && g.body[*v as usize] == 0).unwrap_or(0);
            g.left_data |= zeros < w.after;
            g.ws[i as usize].val = zeros;
            g.ws[i as usize].st = WSt::Left;
        } else {
            g.ws[i as usize].st = WSt::Enter;
        }
        Some(())
    }

    /// A write, or a trim that empties the block, takes the rotation gate.
    fn enter(&mut self, i: u8) -> Option<()> {
        let (d, _, g) = parts!(self);
        if d.wlock {
            return None;
        }
        let w = &mut g.ws[i as usize];
        let seen = ph(d.ph[w.blk as usize]);
        // Site::WpReadVerdict: does the write promote the flushing file's copy of its block?
        let promotes = promote::read_verdict(d.rot.is_some(), seen, false, false, false) == ReadV::Claim;
        w.seen = pc(seen);
        w.ff = d.rot.unwrap_or(NOFILE);
        w.st = if promotes { WSt::Promoting } else { WSt::Promoted };
        Some(())
    }

    fn promote(&mut self, i: u8) -> Option<()> {
        let (d, disk, g) = parts!(self);
        let w = &mut g.ws[i as usize];
        let b = w.blk as usize;
        let now = ph(d.ph[b]);
        // Site::WpRecheck: the claim is held; go on only if the block is in the state the promoter read it in, else read it again.
        if !promote::recheck_verdict(ph(w.seen), now) {
            w.seen = pc(now);
            if promote::read_verdict(w.ff != NOFILE, now, false, false, true) != ReadV::Claim {
                w.st = WSt::Promoted;
            }
            return Some(());
        }
        let seen = now;
        let ff = w.ff as usize;
        let zero = g.body[disk.ino[ff][b].vol as usize] == 0;
        // Site::WpPromote: copy the flushing file's block into the active file, or leave it.
        match promote::copy_verdict(seen, zero, false, true) {
            CopyV::Copy | CopyV::CopyLocked => {
                let v = disk.ino[ff][b].vol;
                put(&mut disk.ino[d.act as usize][b], v);
                d.copied = d.copied.saturating_add(1);
                d.unlogged = write_order::obligation_after(d.unlogged as usize, ObEv::Enter) as u8;
                d.ph[b] = pc(flush_kernel::step(seen, Event::Write));
                w.joined = true;
                w.st = WSt::PromoAppend;
            }
            CopyV::Skip | CopyV::Retry | CopyV::Bail => w.st = WSt::Promoted,
        }
        Some(())
    }

    fn promo_append(&mut self, i: u8) -> Option<()> {
        let (d, disk, g) = parts!(self);
        let b = g.ws[i as usize].blk;
        d.seq += 1;
        disk.wal.push(Rec { blk: b, seq: d.seq, started: d.w_started, done: d.w_done, sess: d.sess, hole: false });
        d.unlogged = write_order::obligation_after(d.unlogged as usize, ObEv::Settle { ok: true }) as u8;
        let w = &mut g.ws[i as usize];
        w.joined = false;
        w.st = WSt::Promoted;
        Some(())
    }

    fn land(&mut self, i: u8) -> Option<()> {
        // Site::WpLand: the data lands in the active file. Site::WpPresent: a block that is not present is made CLEAN before it, which a
        // promoter that has not copied yet sees (or, had it claimed the block already, its claim is void: `preimage`'s proof, not this model's).
        let (d, disk, g) = parts!(self);
        let b = g.ws[i as usize].blk as usize;
        if ph(d.ph[b]) == Phase::NotPresent {
            d.ph[b] = pc(Phase::Clean);
        }
        let v = g.lctr;
        g.lctr += 1;
        put(&mut disk.ino[d.act as usize][b], v);
        g.landed[b] |= 1 << v;
        g.body[v as usize] = g.ws[i as usize].body;
        let w = &mut g.ws[i as usize];
        w.val = v;
        w.st = WSt::Landed;
        Some(())
    }

    fn mark(&mut self, i: u8) -> Option<()> {
        let (d, _, g) = parts!(self);
        let w = &mut g.ws[i as usize];
        let b = w.blk as usize;
        let cur = ph(d.ph[b]);
        if cur != Phase::Dirty {
            d.unlogged = write_order::obligation_after(d.unlogged as usize, ObEv::Enter) as u8;
            w.joined = true;
        }
        // Site::WpMark: the block turns DIRTY; `fresh` is whether this write's CAS made it so.
        d.ph[b] = pc(flush_kernel::step(cur, Event::Write));
        let fresh = cur != Phase::Dirty;
        // Site::WpAppendNeeded
        w.owes_rec = write_order::append_needed(fresh, d.unlogged as usize);
        if w.owes_rec {
            d.seq += 1;
            w.seq = d.seq;
        }
        w.st = WSt::Marked;
        Some(())
    }

    fn append(&mut self, i: u8) -> Option<()> {
        let (d, disk, g) = parts!(self);
        let w = g.ws[i as usize];
        // Site::WpAppend
        if w.owes_rec {
            disk.wal.push(Rec { blk: w.blk, seq: w.seq, started: d.w_started, done: d.w_done, sess: d.sess, hole: false });
        }
        // Site::WpSettle
        if w.joined {
            d.unlogged = write_order::obligation_after(d.unlogged as usize, ObEv::Settle { ok: true }) as u8;
        }
        g.ws[i as usize].joined = false;
        if w.sync_after {
            // Site::WpArrive: the write that owes a sync calls the group commit once its record is appended.
            let need = d.group.0.arrive() as u8;
            g.ws[i as usize].st = WSt::Wait(need);
        } else {
            ack(g, i as usize);
        }
        Some(())
    }

    /// A caller of the group commit takes its verdict: it is answered, or it leads the next flush.
    fn verdict(d: &mut Dmn, need: u8) -> Option<Group> {
        // Site::WpVerdict
        let v = d.group.0.verdict(need as u64);
        if v == Group::Lead {
            // Site::WpStart: `Lead` means none runs; the kernel starts one.
            d.group.0.start()?;
            d.fl = Some(Run { stage: 0, left: [false; 4], next_seq: 0, cap_epoch: 0, covers: 0, ok: true, rot: NOFILE });
        }
        Some(v)
    }

    fn resolve_write(&mut self, i: u8) -> Option<()> {
        let (d, _, g) = parts!(self);
        let WSt::Wait(need) = g.ws[i as usize].st else { return None };
        match Self::verdict(d, need)? {
            Group::Done => ack(g, i as usize),
            Group::Failed => {
                // Site::WpOwedAck: a write that owed a sync is acknowledged only if the sync was.
                if owed_ack(0, false) >= 0 {
                    ack(g, i as usize);
                } else {
                    g.ws[i as usize].st = WSt::Failed;
                }
            }
            Group::Wait | Group::Lead => {}
        }
        Some(())
    }

    fn gf_issue(&mut self, m: &Wp, op: u8) -> Option<()> {
        let k = m.flush_ord(op as usize);
        let (d, _, g) = parts!(self);
        let mut cover = 0u8;
        for (i, w) in g.ws.iter().enumerate() {
            if w.st == WSt::Acked {
                cover |= 1 << i;
            }
        }
        let need = d.group.0.arrive() as u8;
        g.gf[k] = Gf { st: GSt::Wait(need), cover };
        g.next += 1;
        Some(())
    }

    fn gf_resolve(&mut self, k: u8) -> Option<()> {
        let (d, _, g) = parts!(self);
        let GSt::Wait(need) = g.gf[k as usize].st else { return None };
        match Self::verdict(d, need)? {
            Group::Done => {
                let cover = g.gf[k as usize].cover;
                for i in 0..MAXW {
                    if cover >> i & 1 == 1 {
                        let w = &mut g.ws[i];
                        w.dur = true;
                        let b = w.blk as usize;
                        g.floor[b] = g.floor[b].max(w.val);
                    }
                }
                g.gf[k as usize].st = GSt::Done;
            }
            Group::Failed => g.gf[k as usize].st = GSt::Failed,
            Group::Wait | Group::Lead => {}
        }
        Some(())
    }

    /// One stage of a FLUSH (`flush_once`).
    fn fl_step(&mut self, fail: bool) -> Option<()> {
        if fail {
            self.fails = self.fails.checked_sub(1)?;
        }
        let (d, disk, _) = parts!(self);
        let mut r = d.fl?;
        match r.stage {
            0 => {
                // Site::WpFlushPlan: the plan, taken under the rotation gate.
                let p = flush_plan(d.rot.is_some(), d.rot_synced, d.dir_epoch as u64, d.dir_synced as u64);
                r.left = [p.sync_active, p.sync_rotated, p.sync_wal, p.sync_dir];
                r.next_seq = d.seq + 1;
                r.cap_epoch = d.dir_epoch;
                r.rot = d.rot.unwrap_or(NOFILE);
            }
            1 => match r.next() {
                FlushStep::Active => {
                    // Site::WpSyncActive
                    fsync(&mut disk.ino[d.act as usize]);
                    r.left[0] = false;
                    r.stage = 0;
                }
                FlushStep::Rotated => {
                    // Site::WpSyncRotated
                    if r.rot != NOFILE {
                        fsync(&mut disk.ino[r.rot as usize]);
                        d.rot_synced = true;
                    }
                    r.left[1] = false;
                    r.stage = 0;
                }
                FlushStep::Dir => {
                    // Site::WpDirSync
                    if fail {
                        r.ok = false;
                        r.stage = 3;
                    } else {
                        sync_dir(d, disk, r.cap_epoch);
                        r.left[3] = false;
                        r.stage = 0;
                    }
                }
                FlushStep::Wal => {
                    // Site::WpMarker: a marker over every record whose data the syncs above made durable.
                    if let Some(below) = flush_marker(r.next_seq as u64, d.marker_below as u64) {
                        disk.wal.push(Rec { blk: MARKER, seq: below as u8, started: d.w_started, done: d.w_done, sess: d.sess, hole: false });
                        d.marker_below = d.marker_below.max(below as u8);
                    }
                    r.left[2] = false;
                }
                FlushStep::Done => r.stage = 3,
            },
            2 => {
                // Site::WpWalSync: counted as begun before the fdatasync.
                d.w_started += 1;
                r.covers = disk.wal.len() as u8;
            }
            3 => {
                if fail {
                    r.ok = false;
                } else {
                    disk.wal_dur = disk.wal_dur.max(r.covers.min(disk.wal.len() as u8));
                    d.w_done += 1;
                    // Back to stage 1 for what is left.
                    r.stage = 0;
                }
            }
            _ => {
                // Site::WpEnd
                d.group.0.end(r.ok);
                d.fl = None;
                return Some(());
            }
        }
        r.stage += 1;
        d.fl = Some(r);
        Some(())
    }

    /// Site::WpGetHead: the head is read before anything is named (`resolve_head`).
    fn get_head(&mut self) -> Option<()> {
        self.req = Some(Op::Get { key: head_key() });
        let d = self.dmn()?;
        d.bg = Bg::WaitGet;
        d.ck_done = false;
        d.snap = 0;
        Some(())
    }

    /// One step of the compaction. The chunk's pack indexes are immutable, so what it decides over them is one step with its read of the list.
    fn compact(&mut self, fail: bool) -> Option<()> {
        if fail {
            self.timeouts = self.timeouts.checked_sub(1)?;
        }
        let S { up, g, packs, slots, pk, .. } = self;
        let Up::Run(d) = up else { return None };
        match d.cp {
            Cp::Due => {
                let list = listed(d.list);
                let row: Vec<(u32, u8)> = list.iter().flat_map(|p| (0..NB).map(move |b| (b as u32, *p))).filter(|(b, p)| packs[*p as usize][*b as usize] != NOPACK).collect();
                let offs: Vec<u32> = row.iter().map(|(b, _)| *b).collect();
                let vals: Vec<u8> = row.iter().map(|(b, p)| packs[*p as usize][*b as usize]).collect();
                let comp: Vec<u32> = vals.iter().map(|v| g.body[*v as usize] as u32).collect();
                // Site::WpCompactTrigger, Site::WpCompactDead
                let due = match compaction_kernel::trigger(list.len(), MANY_PACKS, 0, 0) {
                    Trigger::Compact => true,
                    Trigger::EvalDeadRatio => compaction_kernel::dead_exceeds(compaction_kernel::dead_entries(&offs, &comp), offs.len(), DEAD_PPM),
                    Trigger::Skip => false,
                };
                // A failed fetch or upload: the chunk stays as it is, and the next flush that uploads looks again.
                if !due || fail {
                    d.cp = Cp::No;
                    return Some(());
                }
                // Site::WpCompactPlan
                let new = match compaction_kernel::plan(&offs, &comp) {
                    Merged::Empty => 0,
                    Merged::Pack(live) => {
                        let mut base = [NOPACK; NB];
                        for i in live {
                            base[offs[i] as usize] = vals[i];
                        }
                        name_pack(packs, slots, pk, &g.body, d.head_pub + 1, base)?
                    }
                };
                d.cp = Cp::Swap { old: d.list, new };
            }
            Cp::Swap { old, new } => {
                let ids = |l: u16| listed(l).into_iter().map(u64::from).collect::<Vec<u64>>();
                let current = (d.list != 0).then(|| ids(d.list));
                // Site::WpCompactSwap: over the list as it is now.
                d.cp = match compaction_kernel::swap_packs(current.as_deref(), &ids(old), &ids(new as u16)) {
                    Some(swapped) => {
                        d.list = list_of(&swapped.iter().map(|p| *p as u8).collect::<Vec<u8>>())?;
                        Cp::Publish
                    }
                    None => Cp::No,
                };
            }
            Cp::No | Cp::Owed | Cp::Publish => return None,
        }
        Some(())
    }

    /// One step of the background flush cycle.
    fn bg_step(&mut self, fail: bool) -> Option<()> {
        if fail {
            self.fails = self.fails.checked_sub(1)?;
        }
        if self.dmn()?.bg == Bg::Idle {
            self.cycles = self.cycles.checked_sub(1)?;
            return self.get_head();
        }
        let S { up, disk, g, req, packs, slots, pk, .. } = self;
        let Up::Run(d) = up else { return None };
        match d.bg {
            Bg::Got if d.publish_only => d.bg = Bg::HeadPut,
            Bg::Got => {
                // Site::WpHeldClaims: what a flush that stopped for an attach left claimed is uploaded from the flushing file, with no rotation.
                let kept = std::mem::replace(&mut d.paused, Paused::No) != Paused::No;
                d.bg = if held_claims(kept) == Held::Resume && d.syncing() > 0 {
                    d.snap = (0..NB).filter(|&b| ph(d.ph[b]) == Phase::Syncing).fold(0, |s, b| s | 1 << b);
                    Bg::PackPut
                } else if disk.vdir().flushing.is_some() {
                    Bg::Retire
                } else {
                    Bg::RotA
                };
            }
            Bg::RotA => {
                // Site::WpRotVerdict: under the write lock, the kernel's verdict over the flushing file and the directory epochs.
                d.wlock = true;
                let held = disk.vdir().flushing.is_some();
                match rotate_verdict(if held { Presence::Present } else { Presence::Absent }, d.dir_epoch as u64, d.dir_synced as u64) {
                    Rotate::Refuse => {
                        d.wlock = false;
                        d.bg = Bg::Idle;
                    }
                    Rotate::SyncDirFirst => d.bg = Bg::RotSync,
                    Rotate::Rotate => {
                        rot_marker(d, disk);
                        d.bg = Bg::RotB;
                    }
                }
            }
            Bg::RotSync => {
                // Site::WpRotSync: the directory fsync before the marker; a failure ends the flush (the rotation did not run) and the next one retries.
                if fail {
                    d.wlock = false;
                    d.bg = Bg::Idle;
                } else {
                    sync_dir(d, disk, d.dir_epoch);
                    rot_marker(d, disk);
                    d.bg = Bg::RotB;
                }
            }
            Bg::RotB => {
                // Site::WpRename: the active file becomes the flushing file, a new one the active; the dirty blocks are claimed.
                let new = disk.ino.len() as u8;
                disk.ino.push([Cell::default(); NB]);
                for b in 0..NB {
                    if ph(d.ph[b]) == Phase::Dirty {
                        // Site::WpClaim
                        d.ph[b] = pc(flush_kernel::step(Phase::Dirty, Event::Claim));
                        d.snap |= 1 << b;
                    }
                }
                d.dir_epoch += 1;
                disk.pend.push((d.dir_epoch, DirOp::Rename));
                disk.pend.push((d.dir_epoch, DirOp::Create(new)));
                d.rot = Some(d.act);
                d.act = new;
                d.rot_synced = false;
                d.wlock = false;
                d.bg = Bg::RotDir(d.dir_epoch);
            }
            Bg::RotDir(e) => {
                // Site::WpRotDir: best effort; a failure leaves the change pending for every FLUSH to retry.
                if !fail {
                    sync_dir(d, disk, e);
                }
                if d.snap == 0 && d.cut == CutPass::Running {
                    d.cut = CutPass::Done;
                }
                d.bg = if d.snap == 0 { Bg::Retire } else { Bg::PackPut };
            }
            Bg::PackPut => {
                // Site::V51AdderPackPut: the pack of the claimed blocks (read from the flushing file), create-only.
                let rot = d.rot?;
                d.pack_vals = [NOPACK; NB];
                for b in (0..NB).filter(|b| d.snap >> b & 1 == 1) {
                    let v = disk.ino[rot as usize][b].vol;
                    // Site::WpLeftOut
                    let bytes = g.body[v as usize];
                    let same = newest_entry(packs, d.list, b).map(|e| g.body[e as usize] == bytes);
                    if !flush_kernel::already_stored(same, bytes == 0) {
                        d.pack_vals[b] = v;
                    }
                }
                if d.pack_vals == [NOPACK; NB] {
                    d.pack_id = 0;
                    d.bg = Bg::Name;
                } else {
                    d.pack_id = name_pack(packs, slots, pk, &g.body, d.head_pub + 1, d.pack_vals)?;
                    *req = Some(Op::Put { key: Key::pack(d.pack_id), body: Body::Pack, cond: Cond::Create });
                    d.bg = Bg::WaitPack;
                }
            }
            Bg::Name => {
                // Site::WpName: the manifest in memory names the pack, as the newest, whether or not it names it already.
                if d.pack_id != 0 {
                    let mut l = listed(d.list);
                    l.push(d.pack_id);
                    d.list = list_of(&l)?;
                }
                // Site::WpNeedsPut: something new to name, or the manifest in memory is ahead of the stored one.
                d.bg = if manifest_cover::needs_put(d.pack_id != 0, d.list != d.head_packs) { Bg::HeadPut } else { Bg::Evict(manifest_cover::covered(false, false)) };
            }
            Bg::Cut => {
                // Site::WpCutManifest: the snapshot's manifest is the one in memory, under the flush lock of its pass.
                if let Snap::Asked(least) = g.snap {
                    g.snap = Snap::Taken(least, d.list);
                }
                d.bg = Bg::Idle;
            }
            Bg::HeadPut => {
                // Site::V51AdderCommit: the head CAS naming the pack, If-Match the version read.
                let body = Body::Head { packs: d.list, inc: 1, tok: 1, published: d.head_pub + 1, creating: false };
                *req = Some(Op::Put { key: head_key(), body, cond: Cond::IfMatch(d.head_etag) });
                d.bg = Bg::WaitHead;
            }
            Bg::Evict(covered) => {
                // Site::WpEvict: SYNCING to NOT_PRESENT only when the manifest names the packs (`Event::Evict { covered }`).
                for b in 0..NB {
                    if d.snap >> b & 1 == 1 {
                        let p = ph(d.ph[b]);
                        let np = flush_kernel::step(p, Event::Evict { covered });
                        if p == Phase::Syncing && np == Phase::NotPresent {
                            d.evicted += 1;
                        }
                        d.ph[b] = pc(np);
                    }
                }
                if d.pack_id != 0 && !d.publish_only && d.cp == Cp::No {
                    d.cp = Cp::Owed;
                }
                if d.cut == CutPass::Running {
                    d.cut = CutPass::Done;
                }
                d.bg = Bg::CkSnap;
            }
            // The publish of a swap failed: the manifest in memory stays ahead, and the next pass publishes it.
            Bg::Fail if d.publish_only => d.bg = Bg::Idle,
            Bg::Fail => {
                // Site::WpRequeue: the next block still SYNCING is copied back to the active file and made DIRTY, beside guest writes, under the
                // block's claim: a write that has read the state but not promoted yet finds it changed (`recheck_verdict`), as beside another write.
                let rot = d.rot?;
                match (0..NB).find(|&b| d.snap >> b & 1 == 1 && ph(d.ph[b]) == Phase::Syncing) {
                    Some(b) => {
                        let v = disk.ino[rot as usize][b].vol;
                        put(&mut disk.ino[d.act as usize][b], v);
                        d.copied = d.copied.saturating_add(1);
                        d.unlogged = write_order::obligation_after(d.unlogged as usize, ObEv::Enter) as u8;
                        d.ph[b] = pc(flush_kernel::step(Phase::Syncing, Event::Write));
                        d.bg = Bg::FailLog(b as u8);
                    }
                    None => {
                        d.ck_done = true;
                        d.bg = Bg::Retire;
                    }
                }
            }
            Bg::FailLog(b) => {
                // The block's record, appended after it turned DIRTY (Site::WpPromote's).
                d.seq += 1;
                disk.wal.push(Rec { blk: b, seq: d.seq, started: d.w_started, done: d.w_done, sess: d.sess, hole: false });
                d.unlogged = write_order::obligation_after(d.unlogged as usize, ObEv::Settle { ok: true }) as u8;
                d.bg = Bg::Fail;
            }
            Bg::CkSnap => {
                // Site::WpCkSnapshot: the sequence and the evictions counted before the states are read.
                d.ck_done = true;
                d.ck_seq = d.seq;
                d.ck_evicted = d.evicted;
                let mut ps = [0u8; NB];
                for b in 0..NB {
                    if ph(d.ph[b]) != Phase::NotPresent {
                        ps[b] = d.ph[b];
                    }
                }
                d.ck_meta = Some(Meta { ph: ps, max_seq: d.seq, rot_seq: 0 });
                d.bg = Bg::CkData;
            }
            Bg::CkData => {
                // Site::WpCkData: the data a snapshot names DIRTY is synced first.
                let p = checkpoint_data_plan(d.rot.is_some(), d.rot_synced);
                if p.active {
                    fsync(&mut disk.ino[d.act as usize]);
                }
                if p.rotated {
                    if let Some(rot) = d.rot {
                        fsync(&mut disk.ino[rot as usize]);
                        d.rot_synced = true;
                    }
                }
                d.bg = Bg::CkRename;
            }
            Bg::CkRename => {
                // Site::WpCkRename
                let mut m = d.ck_meta?;
                m.rot_seq = d.rotation_seq;
                d.dir_epoch += 1;
                d.ck_rename = d.dir_epoch;
                disk.pend.push((d.dir_epoch, DirOp::Meta(m)));
                d.bg = Bg::CkDir(d.dir_epoch);
            }
            Bg::CkDir(e) => {
                // Site::WpCkDir: a failed directory fsync is logged; the checkpoint goes on.
                if !fail {
                    sync_dir(d, disk, e);
                }
                // Site::WpCkEpoch: the evictions the `.meta` now names.
                d.checkpointed = d.checkpointed.max(d.ck_evicted);
                d.bg = Bg::CkTrunc;
            }
            Bg::CkTrunc => {
                // Site::WpCkTruncate: the WAL is emptied only when the verdict says so, with appends excluded.
                let quiet = d.seq == d.ck_seq;
                if checkpoint_verdict(true, d.ck_rename as u64, d.dir_synced as u64, quiet, false, false) == Ckpt::Truncate {
                    disk.wal.clear();
                    disk.wal_dur = 0;
                    d.marker_below = 0;
                    if let Some(r) = &mut d.fl {
                        r.covers = 0;
                    }
                }
                // The timer's checkpoint retires nothing.
                d.bg = if d.paused == Paused::No { Bg::Retire } else { Bg::Idle };
            }
            Bg::Retire => {
                // Site::WpRetire: the kernel's verdict on the flushing file.
                let v = unlink_verdict(d.syncing(), d.evicted as u64, d.checkpointed as u64, d.copied as u64, d.synced as u64);
                match v {
                    Unlink::KeepUnsynced => {
                        d.copied_at_sync = d.copied;
                        d.bg = Bg::RetireSync;
                    }
                    Unlink::KeepUncheckpointed if !d.ck_done => d.bg = Bg::CkSnap,
                    Unlink::KeepStranded => d.bg = Bg::Idle,
                    Unlink::KeepUncheckpointed => {
                        d.rot = None;
                        d.rotation_seq = 0;
                        d.bg = Bg::Idle;
                    }
                    Unlink::Unlink => {
                        // Site::WpUnlink
                        d.rot = None;
                        d.rotation_seq = 0;
                        d.dir_epoch += 1;
                        disk.pend.push((d.dir_epoch, DirOp::Unlink));
                        d.bg = Bg::RetireDir(d.dir_epoch);
                    }
                }
            }
            Bg::RetireSync => {
                // Site::WpRetireSync: the copies made before the sync began are durable.
                fsync(&mut disk.ino[d.act as usize]);
                d.synced = d.synced.max(d.copied_at_sync);
                d.bg = Bg::Retire;
            }
            Bg::RetireDir(e) => {
                if !fail {
                    sync_dir(d, disk, e);
                }
                d.bg = Bg::Idle;
            }
            Bg::Idle | Bg::WaitGet | Bg::WaitPack | Bg::WaitHead => return None,
        }
        Some(())
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Recovery
// ---------------------------------------------------------------------------------------------------------------------------------

impl S {
    fn recover_step(&mut self, _m: &Wp) -> Option<()> {
        let sess = self.sess;
        let list = self.stored_list();
        let S { up, disk, orphans, .. } = self;
        let Up::Rcv(r) = up else { return None };
        match r.stage {
            0 => {
                let dir = disk.vdir();
                r.meta = dir.meta;
                r.persisted = dir.meta.map_or(0, |m| m.max_seq);
                let rot_seq = dir.meta.map_or(0, |m| m.rot_seq);
                r.ph = dir.meta.map_or([0; NB], |m| m.ph);
                // Site::WpFloor
                let min_seq = replay_floor(r.persisted as u64, rot_seq as u64) as u8;
                // Site::WpReplay: every record judged as `Wal::replay_outcome` does, from the end.
                let (entries, max_seen, corrupt) = replay(&disk.wal, min_seq, r.same_boot);
                r.entries = entries;
                // Site::WpRecoverPlan
                let facts = RecoverFacts { flushing_exists: dir.flushing.is_some(), passive: false, wal_corrupt: corrupt > 0, wal_torn: false, trust: dur::open_trust(false, r.same_boot, false), persisted_max_seq: r.persisted as u64, wal_max_seq: max_seen as u64 };
                let Recover::Go(plan) = recover_plan(facts) else {
                    *up = Up::Refused;
                    return Some(());
                };
                r.initial_seq = plan.initial_seq() as u8;
                r.copy_back = plan.copy_back();
                r.sync_data = plan.sync_data_before_unlink();
                r.sync_dir = plan.sync_dir_before_unlink();
                r.unlink = plan.unlink();
                r.rewrite = plan.rewrite_wal();
                r.sync_rotated = plan.sync_rotated_before_rewrite();
                r.act = dir.active;
                if r.act == NOFILE {
                    // A crash kept a rotation's rename and lost the file it created: the open creates an empty one.
                    r.act = disk.ino.len() as u8;
                    disk.ino.push([Cell::default(); NB]);
                    disk.pend.push((1, DirOp::Create(r.act)));
                }
                r.flushing = dir.flushing;
                // The durable marker, else a `.meta` written during the rotation (its rotation sequence), else recovery refuses.
                let boundary = match disk.rot_marker {
                    Some(m) => Some(m),
                    None if rot_seq > 0 => Some(rot_seq),
                    None => None,
                };
                r.boundary = boundary.unwrap_or(0);
                if r.copy_back && boundary.is_none() {
                    // The rotation boundary is lost: recovery refuses (`CacheError::RotationBoundaryLost`).
                    *up = Up::Refused;
                    return Some(());
                }
            }
            1 => {
                // Site::WpWalMark: a block the WAL names after the `.meta` is DIRTY.
                for (blk, _) in &r.entries {
                    let b = *blk as usize;
                    if ph(r.ph[b]) != Phase::Dirty {
                        r.ph[b] = pc(recovered_phase(ph(r.ph[b]), true));
                    }
                }
            }
            2 => {
                // Site::WpRewrite: the WAL is rewritten with the records recovery trusts, over a marker, once their data is synced.
                if r.rewrite {
                    let mut recs: Vec<Rec> = r.entries.iter().map(|(b, s)| Rec { blk: *b, seq: *s, started: 0, done: 0, sess: 0, hole: false }).collect();
                    if let Some(km) = r.entries.iter().map(|(_, s)| *s).max() {
                        fsync(&mut disk.ino[r.act as usize]);
                        if let (true, Some(f)) = (r.sync_rotated, r.flushing) {
                            fsync(&mut disk.ino[f as usize]);
                        }
                        recs.push(Rec { blk: MARKER, seq: km + 1, started: 0, done: 0, sess: 0, hole: false });
                    }
                    disk.wal = recs;
                    disk.wal_dur = disk.wal.len() as u8;
                    // The directory fsync that makes the rename durable covers every change before it.
                    for (_, op) in std::mem::take(&mut disk.pend) {
                        apply(&mut disk.dd, op);
                    }
                }
            }
            3 => {
                let mut latest = [None::<u64>; NB];
                for (b, s) in &r.entries {
                    let l = &mut latest[*b as usize];
                    *l = Some(l.map_or(*s as u64, |x| x.max(*s as u64)));
                }
                let meta_ph = r.meta.map_or([0; NB], |m| m.ph);
                for b in 0..NB {
                    let p = ph(r.ph[b]);
                    if p == Phase::NotPresent {
                        continue;
                    }
                    if r.copy_back {
                        // Site::WpRecopy: copy the block from the flushing file, or keep the active file's.
                        match recopy_verdict(p, latest[b], ph(meta_ph[b]), r.persisted as u64, r.boundary as u64) {
                            Recopy::Skip => continue,
                            Recopy::KeepActive => {}
                            Recopy::CopyFromFlushing => {
                                if let Some(f) = r.flushing {
                                    let v = disk.ino[f as usize][b].vol;
                                    put(&mut disk.ino[r.act as usize][b], v);
                                }
                            }
                        }
                    }
                    if p == Phase::Syncing {
                        r.ph[b] = pc(recovered_phase(Phase::Syncing, false));
                    }
                }
                if !r.copy_back {
                    r.stage = 6;
                }
            }
            4 => {
                // Site::WpFinishSync
                if r.sync_data {
                    fsync(&mut disk.ino[r.act as usize]);
                }
            }
            5 => {
                // Site::WpFinishDir
                if r.sync_dir {
                    let all: Vec<(u8, DirOp)> = disk.pend.drain(..).collect();
                    for (_, op) in all {
                        apply(&mut disk.dd, op);
                    }
                }
            }
            6 => {
                // Site::WpFinishUnlink: the unlink is a directory change the first FLUSH covers (`dir_epoch` starts at 1).
                if r.unlink {
                    disk.pend.push((1, DirOp::Unlink));
                }
            }
            _ => {
                // Site::V51AttachSeize: the open reads the manifest and takes the head, so a commit an earlier process left in flight is refused.
                orphans.retain(|op| !matches!(op, Op::Put { body: Body::Head { .. }, .. }));
                let d = Dmn::fresh(r.ph, r.initial_seq, 1, sess, r.act, list);
                *up = Up::Run(Box::new(d));
                return Some(());
            }
        }
        // Stage 3 sets the stage to 6 itself when there is no flushing file to finish with.
        r.stage += 1;
        Some(())
    }
}

/// `Wal::replay_outcome` over the model's WAL: the records to replay as `(block, sequence)`, the highest sequence seen, the corrupt count.
fn replay(wal: &[Rec], min_seq: u8, same_boot: bool) -> (Vec<(u8, u8)>, u8, u64) {
    let mut tally = Tally::default();
    let mut verdicts = vec![Record::Accept; wal.len()];
    let mut best_done: BTreeMap<u8, u8> = BTreeMap::new();
    let mut first_after: Option<(u8, u8)> = None;
    for (i, r) in wal.iter().enumerate().rev() {
        let intact = !r.hole;
        let (ref_started, witness_done) = match (intact, first_after) {
            (true, _) | (false, None) => (None, None),
            (false, Some((sess, started))) => (Some(started as u32), best_done.get(&sess).map(|d| *d as u32)),
        };
        // Site::WpRecordVerdict
        // The file is whole while the machine has kept running since the last open.
        let j = wal_record_verdict(true, intact, same_boot, ref_started, witness_done, tally);
        tally = j.tally;
        verdicts[i] = j.record;
        if intact {
            best_done.entry(r.sess).and_modify(|d| *d = (*d).max(r.done)).or_insert(r.done);
            first_after = Some((r.sess, r.started));
        }
    }
    let intact: Vec<&Rec> = wal.iter().zip(&verdicts).filter(|(r, v)| !r.hole && **v == Record::Accept).map(|(r, _)| r).collect();
    let trusted = intact.iter().filter(|r| r.blk == MARKER).map(|r| r.seq).max().unwrap_or(0);
    let mut entries = vec![];
    let mut max_seen = 0;
    for r in intact {
        let marker = r.blk == MARKER;
        if !marker {
            max_seen = max_seen.max(r.seq);
        }
        if marker || r.seq <= min_seq {
            continue;
        }
        // Site::WpReplayAction: after a power loss a record marks its block only below a durable marker.
        if replay_action(false, r.seq as u64, trusted as u64, !same_boot) == Mark::Dirty {
            entries.push((r.blk, r.seq));
        }
    }
    (entries, max_seen, tally.corrupt)
}

#[allow(dead_code)]
fn unused(_: flushing_file::Fresh) {}
