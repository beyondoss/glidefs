//! What survives a crash: the decisions that make a write the guest was told is durable (an acknowledged write, then an acknowledged FLUSH, or a
//! write with FUA) still there after power loss and recovery. Pure functions proven with Verus, called verbatim by `glidefs` (`handler.rs`,
//! `write_cache/{write,flush,inner,init}.rs`, `wal.rs`, `ublk/device.rs`).
//!
//! The environment the proof assumes (the rest of the machine is allowed to do anything a power loss and a journaling filesystem allow):
//! * E-fsync: `fsync(file)` makes that file's bytes durable and nothing else (not another file, not its directory entry).
//! * E-rename, E-unlink, E-create: a directory change (a rename, an unlink, a new file) is durable only after an fsync of the directory.
//! * E-powerloss: bytes not covered by an fsync may be absent or torn after the crash.
//!
//! Decisions:
//! * [`write_admit`]: whether a write is admitted, whatever the path (async, NBD, zero-copy pre-write and commit), and whether it syncs after.
//! * [`decode_io`]: the operation and the FUA bit of a ublk descriptor's `op_flags`.
//! * [`flush_plan`]: what a guest FLUSH syncs: the active file, the rotated file still being uploaded, the WAL, and the directory.
//! * [`checkpoint_verdict`]: whether a checkpoint may truncate the WAL.
//! * [`replay_floor`], [`recover_plan`], [`wal_record_verdict`]: crash recovery.
//!
//! The model ([`Vol`], [`vstep`]) composes them over every write (no bound on how many) with Write, Flush, Rotate, UploadDone, Checkpoint,
//! Crash and Recover; [`inv`] is the inductive invariant and [`thm_d_a_covered_write_survives_a_crash_and_recovery`] the theorem.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): the behaviour of origin/main for each suspect.
//! `mut_d1_today` (a FLUSH never syncs the rotated file), `mut_d2_today` (the FUA bit is dropped), `mut_d4_today` (recovery unlinks the flushing
//! file before its copied data is synced), `mut_d5_today` (a bad-CRC WAL record that is not the tail is skipped), `mut_d7_today` (a checkpoint
//! truncates the WAL though its directory fsync failed), `mut_d7b_today` (a FLUSH ignores the directory changes still unsynced),
//! `mut_w1_today` (a write is admitted on a fenced or degraded export).

use vstd::prelude::*;

verus! {

// ---------------------------------------------------------------------------------------------------------------------------------
// Admission
// ---------------------------------------------------------------------------------------------------------------------------------

/// Why a write is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    Degraded,
    Fenced,
    ReadOnly,
    OutOfBounds,
    NoSpace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admit {
    Refuse(Refusal),
    /// A zero-length write: acknowledged, nothing to do.
    Empty,
    /// Perform the write; `sync_after` is whether a FLUSH (data, WAL, rotated file, directory) must complete before the acknowledgement.
    Write { sync_after: bool },
}

/// The facts a write's admission reads, taken at the call.
#[derive(Debug, Clone, Copy)]
pub struct WriteFacts {
    pub readonly: bool,
    pub in_bounds: bool,
    pub empty: bool,
    /// A strictly newer generation took the volume: this writer's writes can never commit.
    pub fenced: bool,
    /// A mutating handler panicked: every operation answers EIO.
    pub degraded: bool,
    pub ssd_over_threshold: bool,
    /// The write touches a block not yet on the SSD.
    pub has_new_blocks: bool,
    pub fua: bool,
}

pub open spec fn admit_spec(f: WriteFacts) -> Admit {
    if f.degraded && !cfg!(feature = "mut_w1_today") {
        Admit::Refuse(Refusal::Degraded)
    } else if f.fenced && !cfg!(feature = "mut_w1_today") {
        Admit::Refuse(Refusal::Fenced)
    } else if f.readonly {
        Admit::Refuse(Refusal::ReadOnly)
    } else if !f.in_bounds {
        Admit::Refuse(Refusal::OutOfBounds)
    } else if f.empty {
        Admit::Empty
    } else if f.ssd_over_threshold && f.has_new_blocks {
        Admit::Refuse(Refusal::NoSpace)
    } else {
        Admit::Write { sync_after: f.fua }
    }
}

/// The admission of a write, the same function on every path.
/// Safety (the rows' text): a write is performed only when the export is neither degraded, fenced nor read-only, the range is in bounds and
/// non-empty and the SSD has room for any new block; it syncs after exactly when the guest asked for FUA.
/// Liveness partner (a validator's completeness): every refusal names a fact that holds, and when no fact holds the write is performed.
pub fn write_admit(f: WriteFacts) -> (r: Admit)
    ensures
        r == admit_spec(f),
        r is Write ==> !f.degraded && !f.fenced && !f.readonly && f.in_bounds && !f.empty && !(f.ssd_over_threshold && f.has_new_blocks),
        r == (Admit::Refuse(Refusal::Fenced)) ==> f.fenced,
        r == (Admit::Refuse(Refusal::Degraded)) ==> f.degraded,
        r == (Admit::Refuse(Refusal::ReadOnly)) ==> f.readonly,
        r == (Admit::Refuse(Refusal::OutOfBounds)) ==> !f.in_bounds,
        r == (Admit::Refuse(Refusal::NoSpace)) ==> f.ssd_over_threshold && f.has_new_blocks,
        r is Empty ==> f.empty,
        (!f.degraded && !f.fenced && !f.readonly && f.in_bounds && !f.empty && !(f.ssd_over_threshold && f.has_new_blocks))
            ==> r == (Admit::Write { sync_after: f.fua }),
{
    if f.degraded && !cfg!(feature = "mut_w1_today") {
        Admit::Refuse(Refusal::Degraded)
    } else if f.fenced && !cfg!(feature = "mut_w1_today") {
        Admit::Refuse(Refusal::Fenced)
    } else if f.readonly {
        Admit::Refuse(Refusal::ReadOnly)
    } else if !f.in_bounds {
        Admit::Refuse(Refusal::OutOfBounds)
    } else if f.empty {
        Admit::Empty
    } else if f.ssd_over_threshold && f.has_new_blocks {
        Admit::Refuse(Refusal::NoSpace)
    } else {
        Admit::Write { sync_after: f.fua }
    }
}

/// The `UBLK_IO_F_FUA` bit of a descriptor's `op_flags` (`ublk_cmd.h`: `1U << 13`; glidefs's `ublk_fua_bit_is_the_kernels` test checks it).
pub const UBLK_IO_F_FUA: u32 = 0x2000;

/// A ublk descriptor's operation and FUA bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Io {
    pub op: u8,
    pub fua: bool,
}

pub open spec fn io_op_spec(f: u32) -> u8 {
    (f & 0xffu32) as u8
}

/// The FUA bit as the guest set it.
pub open spec fn guest_wants_fua(f: u32) -> bool {
    f & 0x2000u32 != 0
}

/// The FUA flag the decoder reports (`mut_d2_today`: origin/main's zero-copy path never sees it).
pub open spec fn io_fua_spec(f: u32) -> bool {
    f & 0x2000u32 != 0 && !cfg!(feature = "mut_d2_today")
}

/// The operation (the low byte) and the FUA flag of `op_flags`, on every transport (USER_COPY, need-get-data, zero-copy).
/// The row's text: a write whose descriptor carries FUA is decoded as FUA, whatever the transport.
pub fn decode_io(op_flags: u32) -> (r: Io)
    ensures
        r.op == io_op_spec(op_flags),
        r.fua == io_fua_spec(op_flags),
{
    Io { op: (op_flags & 0xff) as u8, fua: (op_flags & 0x2000) != 0 && !cfg!(feature = "mut_d2_today") }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// FLUSH, rotation, checkpoint
// ---------------------------------------------------------------------------------------------------------------------------------

/// What a guest FLUSH syncs before it is acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlushPlan {
    /// The active data file.
    pub sync_active: bool,
    /// The rotated file the upload is still reading: its bytes were acknowledged before the rotation.
    pub sync_rotated: bool,
    pub sync_wal: bool,
    /// The cache directory: a rotation's rename and new file, a metadata snapshot's rename.
    pub sync_dir: bool,
}

pub open spec fn flush_plan_spec(rotated_exists: bool, rotated_synced: bool, dir_epoch: int, dir_synced_epoch: int) -> FlushPlan {
    FlushPlan {
        sync_active: true,
        sync_rotated: rotated_exists && !rotated_synced && !cfg!(feature = "mut_d1_today"),
        sync_wal: true,
        sync_dir: dir_epoch > dir_synced_epoch && !cfg!(feature = "mut_d7b_today"),
    }
}

/// The plan of a FLUSH, taken under the rotation gate (no rotation between the plan and its syncs).
/// `dir_epoch` counts the directory changes made (a rotation, a metadata rename); `dir_synced_epoch` is the highest count a directory fsync
/// has covered. The row's text: an acknowledged FLUSH has synced the active file, the rotated file if one holds unsynced acknowledged writes,
/// the WAL, and the directory if any change of it is unsynced.
pub fn flush_plan(rotated_exists: bool, rotated_synced: bool, dir_epoch: u64, dir_synced_epoch: u64) -> (r: FlushPlan)
    ensures
        r == flush_plan_spec(rotated_exists, rotated_synced, dir_epoch as int, dir_synced_epoch as int),
        r.sync_active && r.sync_wal,
        rotated_exists && !rotated_synced ==> r.sync_rotated,
        dir_epoch > dir_synced_epoch ==> r.sync_dir,
        // Nothing is synced for nothing: the rotated file once, the directory once per change.
        !(rotated_exists && !rotated_synced) ==> !r.sync_rotated,
        dir_epoch <= dir_synced_epoch ==> !r.sync_dir,
{
    FlushPlan {
        sync_active: true,
        sync_rotated: rotated_exists && !rotated_synced && !cfg!(feature = "mut_d1_today"),
        sync_wal: true,
        sync_dir: dir_epoch > dir_synced_epoch && !cfg!(feature = "mut_d7b_today"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ckpt {
    /// The metadata snapshot is durable and covers every WAL entry: truncate the WAL.
    Truncate,
    /// Keep the WAL (and retry the checkpoint later).
    KeepWal,
}

pub open spec fn checkpoint_spec(saved: bool, rename_epoch: int, dir_synced_epoch: int, quiet: bool, handoff: bool) -> Ckpt {
    if saved && (dir_synced_epoch >= rename_epoch || cfg!(feature = "mut_d7_today")) && quiet && !handoff { Ckpt::Truncate } else { Ckpt::KeepWal }
}

/// Whether a checkpoint may truncate the WAL: only when its metadata snapshot is written and fsynced, the rename that put it in place is
/// covered by a directory fsync (`rename_epoch` is the directory change count the rename made), no write was appended since the snapshot, and
/// no handoff is in progress.
/// The row's text: the WAL is truncated only after the metadata that replaces it is durable, so a failed directory fsync never loses a dirty mark.
/// Liveness partner (completeness): when the snapshot is saved and durable, nothing was appended and no handoff runs, the WAL is truncated.
pub fn checkpoint_verdict(saved: bool, rename_epoch: u64, dir_synced_epoch: u64, quiet: bool, handoff: bool) -> (r: Ckpt)
    ensures
        r == checkpoint_spec(saved, rename_epoch as int, dir_synced_epoch as int, quiet, handoff),
        r == Ckpt::Truncate ==> saved && dir_synced_epoch >= rename_epoch && quiet && !handoff,
        (saved && dir_synced_epoch >= rename_epoch && quiet && !handoff) ==> r == Ckpt::Truncate,
{
    if saved && (dir_synced_epoch >= rename_epoch || cfg!(feature = "mut_d7_today")) && quiet && !handoff { Ckpt::Truncate } else { Ckpt::KeepWal }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Recovery
// ---------------------------------------------------------------------------------------------------------------------------------

/// The WAL sequence below which the metadata snapshot already holds every entry. A crash in the middle of a flush (a rotation sequence above
/// zero and below the snapshot's) replays from the rotation, so every post-rotation write is told apart from the pre-rotation ones.
/// The row's text: replay skips no entry the metadata snapshot does not hold, and starts at or below a rotation's sequence.
pub fn replay_floor(persisted_max_seq: u64, rotation_seq: u64) -> (r: u64)
    ensures
        r <= persisted_max_seq,
        (rotation_seq > 0 && rotation_seq < persisted_max_seq) ==> r == rotation_seq,
        !(rotation_seq > 0 && rotation_seq < persisted_max_seq) ==> r == persisted_max_seq,
{
    if rotation_seq > 0 && rotation_seq < persisted_max_seq { rotation_seq } else { persisted_max_seq }
}

/// What recovery found.
#[derive(Debug, Clone, Copy)]
pub struct RecoverFacts {
    /// A rotated (flushing) file is on disk: the crash came in the middle of a flush.
    pub flushing_exists: bool,
    /// A handoff successor still sharing the predecessor's files: recovery is deferred to the cutover.
    pub passive: bool,
    /// The WAL holds a record with a bad CRC that is not its tail.
    pub wal_corrupt: bool,
    pub persisted_max_seq: u64,
    /// The highest sequence a replayed WAL entry carries (0 with none).
    pub wal_max_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoverPlan {
    /// Copy the rotated file's pre-rotation blocks back into the active file.
    pub copy_back: bool,
    /// fsync the active file after the copy and before the rotated file is unlinked.
    pub sync_data_before_unlink: bool,
    /// fsync the directory before the rotated file is unlinked.
    pub sync_dir_before_unlink: bool,
    /// Unlink the rotated file.
    pub unlink: bool,
    /// Rewrite the WAL without a torn tail.
    pub rewrite_wal: bool,
    /// The write sequence counter starts here: at least every sequence seen.
    pub initial_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recover {
    /// Refuse to open: a record of the WAL that may have held an acknowledged dirty mark is unreadable.
    Refuse,
    Go(RecoverPlan),
}

pub open spec fn recover_spec(f: RecoverFacts) -> Recover {
    if f.wal_corrupt && !cfg!(feature = "mut_d5_today") {
        Recover::Refuse
    } else {
        let copy = f.flushing_exists && !f.passive;
        Recover::Go(RecoverPlan {
            copy_back: copy,
            sync_data_before_unlink: copy && !cfg!(feature = "mut_d4_today"),
            sync_dir_before_unlink: copy && !cfg!(feature = "mut_d4_today"),
            unlink: copy,
            rewrite_wal: !f.passive,
            initial_seq: if f.wal_max_seq > f.persisted_max_seq { f.wal_max_seq } else { f.persisted_max_seq },
        })
    }
}

/// The recovery plan. The row's text: recovery copies the rotated file's data back, syncs it and the directory, and only then unlinks the
/// rotated file; it refuses to open on a corrupt WAL record that is not the tail; the sequence counter restarts at or above every sequence seen.
/// Liveness partner (completeness): a WAL with no corrupt record is always opened.
pub fn recover_plan(f: RecoverFacts) -> (r: Recover)
    ensures
        r == recover_spec(f),
        f.wal_corrupt ==> r == Recover::Refuse,
        !f.wal_corrupt ==> r is Go,
        r is Go ==> {
            let p = r->Go_0;
            &&& p.unlink ==> p.copy_back && p.sync_data_before_unlink && p.sync_dir_before_unlink
            &&& p.copy_back == (f.flushing_exists && !f.passive)
            &&& p.initial_seq >= f.persisted_max_seq && p.initial_seq >= f.wal_max_seq
        },
{
    if f.wal_corrupt && !cfg!(feature = "mut_d5_today") {
        Recover::Refuse
    } else {
        let copy = f.flushing_exists && !f.passive;
        Recover::Go(RecoverPlan {
            copy_back: copy,
            sync_data_before_unlink: copy && !cfg!(feature = "mut_d4_today"),
            sync_dir_before_unlink: copy && !cfg!(feature = "mut_d4_today"),
            unlink: copy,
            rewrite_wal: !f.passive,
            initial_seq: if f.wal_max_seq > f.persisted_max_seq { f.wal_max_seq } else { f.persisted_max_seq },
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Record {
    /// An intact record.
    Accept,
    /// The last record of the file is short or fails its CRC: a write torn by the power loss, never acknowledged durable. Dropped and counted.
    TornTail,
    /// A complete record that fails its CRC with more of the file after it: it may hold an acknowledged dirty mark. Fail closed, counted.
    Corrupt,
}

pub open spec fn record_spec(complete: bool, crc_ok: bool, last: bool) -> Record {
    if complete && crc_ok {
        Record::Accept
    } else if !complete || last || cfg!(feature = "mut_d5_today") {
        Record::TornTail
    } else {
        Record::Corrupt
    }
}

/// The verdict on one WAL record: `complete` is a full record read, `crc_ok` its CRC matched, `last` nothing follows it.
/// The row's text: a WAL record that fails its CRC and is not the tail is never skipped: replay refuses; only the torn tail is dropped.
/// Liveness partner (completeness): an intact record, and a torn last record, never make replay refuse.
pub fn wal_record_verdict(complete: bool, crc_ok: bool, last: bool) -> (r: Record)
    ensures
        r == record_spec(complete, crc_ok, last),
        r == Record::Corrupt ==> complete && !crc_ok && !last,
        (complete && crc_ok) ==> r == Record::Accept,
        (!complete || last) && !(complete && crc_ok) ==> r == Record::TornTail,
{
    if complete && crc_ok {
        Record::Accept
    } else if !complete || last || cfg!(feature = "mut_d5_today") {
        Record::TornTail
    } else {
        Record::Corrupt
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The model: every write of one volume through writes, flushes, rotations, uploads, checkpoints, crashes and recoveries
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Loc {
    /// In the active data file.
    Active,
    /// In the rotated file (the upload reads it).
    Rotated,
    /// In the store: the manifest names it.
    Uploaded,
}

/// One write, by id. Ids are any integer, so there is no bound on how many writes.
#[derive(Clone, Copy)]
pub struct W {
    /// The write was acknowledged and has not been lost.
    pub live: bool,
    pub loc: Loc,
    /// The bytes are durable (an fsync of the file that holds them came after the write).
    pub data_sync: bool,
    /// Its entry is in the WAL (appended before the acknowledgement).
    pub wal_app: bool,
    /// ... and the WAL was fsynced after it.
    pub wal_sync: bool,
    /// A metadata snapshot that names it is written and renamed into place.
    pub meta_pend: bool,
    /// ... and a directory fsync followed the rename.
    pub meta: bool,
    /// The file that holds it is durably linked in the directory.
    pub ent_ok: bool,
    /// The guest was told it is durable: an acknowledged FLUSH came after the write, or the write carried FUA.
    pub covered: bool,
    /// The export was neither fenced nor degraded when the write was admitted.
    pub admitted: bool,
}

#[derive(Clone, Copy)]
pub struct G {
    /// A rotated file exists.
    pub rotated: bool,
    /// Every write in the rotated file is durable.
    pub rotated_synced: bool,
    /// Directory changes made, and the count a directory fsync has covered.
    pub dir_epoch: int,
    pub dir_synced: int,
    pub fenced: bool,
    pub degraded: bool,
}

pub struct Vol {
    pub g: G,
    pub ws: spec_fn(int) -> W,
}

pub enum VEvent {
    /// The guest's write `w` (its descriptor's `op_flags`) arrives.
    Write { w: int, op_flags: u32 },
    /// A guest FLUSH completes.
    Flush,
    Rotate,
    /// The upload of the rotated file finishes: the manifest names its blocks and the file is deleted.
    UploadDone,
    /// A checkpoint: the snapshot is written; `dir_ok` is whether the directory fsync after its rename succeeded.
    Checkpoint { dir_ok: bool },
    /// Power loss: whatever the environment allows is lost.
    Crash,
    Recover,
    Fence,
    Degrade,
}

pub open spec fn durable(x: W) -> bool {
    x.data_sync && x.ent_ok && (x.wal_sync || x.meta)
}

pub open spec fn pending(g: G) -> bool {
    g.dir_epoch > g.dir_synced
}

pub open spec fn plan_of(g: G) -> FlushPlan {
    flush_plan_spec(g.rotated, g.rotated_synced, g.dir_epoch, g.dir_synced)
}

pub open spec fn sync_after_of(a: Admit) -> bool {
    match a {
        Admit::Write { sync_after } => sync_after,
        _ => false,
    }
}

pub open spec fn facts_of(g: G, op_flags: u32) -> WriteFacts {
    WriteFacts {
        readonly: false,
        in_bounds: true,
        empty: false,
        fenced: g.fenced,
        degraded: g.degraded,
        ssd_over_threshold: false,
        has_new_blocks: false,
        fua: io_fua_spec(op_flags),
    }
}

pub open spec fn admitted(g: G, op_flags: u32) -> bool {
    admit_spec(facts_of(g, op_flags)) is Write
}

pub open spec fn flush_g(g: G, p: FlushPlan) -> G {
    G { rotated_synced: g.rotated_synced || p.sync_rotated, dir_synced: if p.sync_dir { g.dir_epoch } else { g.dir_synced }, ..g }
}

/// A completed FLUSH on one write.
pub open spec fn flush_w(x: W, p: FlushPlan) -> W {
    if !x.live {
        x
    } else {
        W {
            data_sync: x.data_sync || (if x.loc == Loc::Active { p.sync_active } else if x.loc == Loc::Rotated { p.sync_rotated } else { false }),
            wal_sync: x.wal_sync || (p.sync_wal && x.wal_app),
            ent_ok: x.ent_ok || p.sync_dir,
            meta: x.meta || (p.sync_dir && x.meta_pend),
            covered: true,
            ..x
        }
    }
}

pub open spec fn fresh_w(g: G, op_flags: u32) -> W {
    W {
        live: true,
        loc: Loc::Active,
        data_sync: false,
        wal_app: true,
        wal_sync: false,
        meta_pend: false,
        meta: false,
        ent_ok: !pending(g),
        covered: guest_wants_fua(op_flags),
        admitted: !g.fenced && !g.degraded,
    }
}

pub open spec fn g_after_checkpoint_rename(g: G) -> G {
    G { dir_epoch: g.dir_epoch + 1, ..g }
}

pub open spec fn g_after_checkpoint_sync(g: G, dir_ok: bool) -> G {
    let g1 = g_after_checkpoint_rename(g);
    if dir_ok { G { dir_synced: g1.dir_epoch, ..g1 } } else { g1 }
}

pub open spec fn truncates(g: G, dir_ok: bool) -> bool {
    let g1 = g_after_checkpoint_rename(g);
    let g2 = g_after_checkpoint_sync(g, dir_ok);
    checkpoint_spec(true, g1.dir_epoch, g2.dir_synced, true, false) == Ckpt::Truncate
}

pub open spec fn recover_plan_of(g: G) -> RecoverPlan {
    match recover_spec(RecoverFacts { flushing_exists: g.rotated, passive: false, wal_corrupt: false, persisted_max_seq: 0, wal_max_seq: 0 }) {
        Recover::Go(p) => p,
        Recover::Refuse => RecoverPlan {
            copy_back: false,
            sync_data_before_unlink: false,
            sync_dir_before_unlink: false,
            unlink: false,
            rewrite_wal: false,
            initial_seq: 0,
        },
    }
}

pub open spec fn gstep(g: G, e: VEvent) -> G {
    match e {
        VEvent::Write { w, op_flags } => if sync_after_of(admit_spec(facts_of(g, op_flags))) { flush_g(g, plan_of(g)) } else { g },
        VEvent::Flush => flush_g(g, plan_of(g)),
        VEvent::Rotate => G { rotated: true, rotated_synced: false, dir_epoch: g.dir_epoch + 1, ..g },
        VEvent::UploadDone => G { rotated: false, rotated_synced: false, ..g },
        VEvent::Checkpoint { dir_ok } => g_after_checkpoint_sync(g, dir_ok),
        VEvent::Crash => G { dir_synced: g.dir_epoch, ..g },
        VEvent::Recover => {
            let p = recover_plan_of(g);
            G {
                rotated: g.rotated && !p.unlink,
                rotated_synced: g.rotated_synced && !p.unlink,
                dir_synced: if p.sync_dir_before_unlink { g.dir_epoch } else { g.dir_synced },
                ..g
            }
        },
        VEvent::Fence => G { fenced: true, ..g },
        VEvent::Degrade => G { degraded: true, ..g },
    }
}

pub open spec fn wstep(g: G, e: VEvent, i: int, x: W) -> W {
    match e {
        VEvent::Write { w, op_flags } => {
            let sa = sync_after_of(admit_spec(facts_of(g, op_flags)));
            let x1 = if i == w { fresh_w(g, op_flags) } else { x };
            if sa { flush_w(x1, plan_of(g)) } else { x1 }
        },
        VEvent::Flush => flush_w(x, plan_of(g)),
        VEvent::Rotate => if x.live && x.loc == Loc::Active { W { loc: Loc::Rotated, ..x } } else { x },
        VEvent::UploadDone => if x.live && x.loc == Loc::Rotated { W { loc: Loc::Uploaded, ..x } } else { x },
        VEvent::Checkpoint { dir_ok } => {
            if !x.live || x.loc == Loc::Uploaded {
                x
            } else {
                let x1 = W { meta_pend: true, meta: x.meta || dir_ok, ent_ok: x.ent_ok || dir_ok, ..x };
                if truncates(g, dir_ok) { W { wal_app: false, wal_sync: false, ..x1 } } else { x1 }
            }
        },
        VEvent::Crash => {
            if x.live && (x.loc == Loc::Uploaded || durable(x)) {
                W { wal_app: x.wal_sync, meta_pend: x.meta, ..x }
            } else {
                W { live: false, ..x }
            }
        },
        VEvent::Recover => {
            let p = recover_plan_of(g);
            if !x.live || x.loc == Loc::Uploaded {
                x
            } else if x.loc == Loc::Rotated && p.copy_back {
                W { loc: Loc::Active, data_sync: p.sync_data_before_unlink, ent_ok: x.ent_ok || p.sync_dir_before_unlink,
                    meta: x.meta || (p.sync_dir_before_unlink && x.meta_pend), ..x }
            } else {
                W { ent_ok: x.ent_ok || p.sync_dir_before_unlink, meta: x.meta || (p.sync_dir_before_unlink && x.meta_pend), ..x }
            }
        },
        VEvent::Fence => x,
        VEvent::Degrade => x,
    }
}

pub open spec fn vstep(v: Vol, e: VEvent) -> Vol {
    Vol { g: gstep(v.g, e), ws: |i: int| wstep(v.g, e, i, (v.ws)(i)) }
}

/// Whether the event can happen: a write is performed only if its admission says so; a rotation only with no rotated file; an upload only with one.
pub open spec fn enabled(v: Vol, e: VEvent) -> bool {
    match e {
        VEvent::Write { w, op_flags } => !(v.ws)(w).live && admitted(v.g, op_flags),
        VEvent::Rotate => !v.g.rotated,
        VEvent::UploadDone => v.g.rotated,
        _ => true,
    }
}

/// The invariant of one write.
pub open spec fn inv_w(g: G, x: W) -> bool {
    &&& x.covered ==> x.live
    &&& x.live ==> {
        &&& x.covered ==> (x.loc == Loc::Uploaded || durable(x))
        &&& x.loc != Loc::Uploaded ==> (x.wal_app || x.meta_pend || x.meta)
        &&& x.wal_sync ==> x.wal_app
        &&& (x.loc != Loc::Uploaded && x.meta_pend && !pending(g)) ==> x.meta
        &&& (x.loc != Loc::Uploaded && !pending(g)) ==> x.ent_ok
        &&& (g.rotated_synced && x.loc == Loc::Rotated) ==> x.data_sync
        &&& x.loc == Loc::Rotated ==> g.rotated
        &&& x.admitted
    }
}

pub open spec fn inv(v: Vol) -> bool {
    &&& v.g.dir_synced <= v.g.dir_epoch
    &&& forall|i: int| #[trigger] inv_w(v.g, (v.ws)(i))
}

/// A volume nothing was written to.
pub open spec fn fresh(v: Vol) -> bool {
    &&& v.g.dir_synced <= v.g.dir_epoch
    &&& forall|i: int| !(#[trigger] (v.ws)(i)).live && !(v.ws)(i).covered
}

pub proof fn lemma_a_fresh_volume_is_in_the_invariant(v: Vol)
    requires
        fresh(v),
    ensures
        inv(v),
{
}

pub proof fn lemma_every_event_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
    ensures
        inv(vstep(v, e)),
{
    let g = v.g;
    let n = vstep(v, e);
    assert forall|i: int| #[trigger] inv_w(n.g, (n.ws)(i)) by {
        let x = (v.ws)(i);
        assert(inv_w(g, x));
        assert((n.ws)(i) == wstep(g, e, i, x));
    }
}

/// P.durability.a-covered-write-survives-a-crash: in every state the environment allows, a write the guest was told is durable (acknowledged and
/// then covered by an acknowledged FLUSH, or written with FUA) is in the image recovery produces, and stays so through any number of further
/// crashes and recoveries. No bound on the number of writes, flushes, rotations, checkpoints or crashes.
pub proof fn thm_d_a_covered_write_survives_a_crash_and_recovery(v: Vol, w: int)
    requires
        inv(v),
        (v.ws)(w).covered,
    ensures
        ({
            let c = vstep(v, VEvent::Crash);
            let r = vstep(c, VEvent::Recover);
            &&& inv(c) && inv(r)
            &&& (c.ws)(w).live && (c.ws)(w).covered
            &&& (r.ws)(w).live && (r.ws)(w).covered
        }),
{
    lemma_every_event_keeps_the_invariant(v, VEvent::Crash);
    let c = vstep(v, VEvent::Crash);
    lemma_every_event_keeps_the_invariant(c, VEvent::Recover);
    let r = vstep(c, VEvent::Recover);
    assert(inv_w(v.g, (v.ws)(w)));
    assert((c.ws)(w) == wstep(v.g, VEvent::Crash, w, (v.ws)(w)));
    assert((c.ws)(w).live && (c.ws)(w).covered);
    assert(inv_w(c.g, (c.ws)(w)));
    assert((r.ws)(w) == wstep(c.g, VEvent::Recover, w, (c.ws)(w)));
}

/// P.durability.a-corrupt-wal-record-is-never-skipped: a WAL record that fails its CRC and is not the tail makes replay refuse; only the torn
/// tail is dropped.
pub proof fn thm_d_a_bad_record_that_is_not_the_tail_is_never_skipped(complete: bool, crc_ok: bool, last: bool)
    requires
        complete && !crc_ok && !last,
    ensures
        record_spec(complete, crc_ok, last) == Record::Corrupt,
{
}

/// A WAL with such a record is never opened over: recovery refuses.
pub proof fn thm_d_a_recovery_refuses_a_corrupt_wal(f: RecoverFacts)
    requires
        f.wal_corrupt,
    ensures
        recover_spec(f) == Recover::Refuse,
{
}

/// The refusal of a fenced or degraded export is complete in the model: no write is admitted after the fence or the degrade.
pub proof fn thm_w_no_write_is_acknowledged_on_a_fenced_or_degraded_export(v: Vol, w: int, op_flags: u32)
    requires
        inv(v),
        v.g.fenced || v.g.degraded,
    ensures
        !enabled(v, VEvent::Write { w, op_flags }),
{
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    fn facts() -> WriteFacts {
        WriteFacts {
            readonly: false,
            in_bounds: true,
            empty: false,
            fenced: false,
            degraded: false,
            ssd_over_threshold: false,
            has_new_blocks: false,
            fua: false,
        }
    }

    /// Red under `mut_w1_today`: the zero-copy path admitted writes on a fenced or degraded export.
    #[test]
    fn a_fenced_or_degraded_export_admits_no_write() {
        assert_eq!(write_admit(WriteFacts { fenced: true, ..facts() }), Admit::Refuse(Refusal::Fenced));
        assert_eq!(write_admit(WriteFacts { degraded: true, ..facts() }), Admit::Refuse(Refusal::Degraded));
        assert_eq!(write_admit(WriteFacts { degraded: true, fenced: true, ..facts() }), Admit::Refuse(Refusal::Degraded));
        assert_eq!(write_admit(facts()), Admit::Write { sync_after: false });
        assert_eq!(write_admit(WriteFacts { fua: true, ..facts() }), Admit::Write { sync_after: true });
        assert_eq!(write_admit(WriteFacts { empty: true, ..facts() }), Admit::Empty);
        assert_eq!(
            write_admit(WriteFacts { ssd_over_threshold: true, has_new_blocks: true, ..facts() }),
            Admit::Refuse(Refusal::NoSpace)
        );
    }

    /// Red under `mut_d2_today`: the FUA bit never reached the handler on the zero-copy path.
    #[test]
    fn a_descriptor_with_fua_decodes_as_fua() {
        let write_op = 1u32;
        assert_eq!(decode_io(write_op | UBLK_IO_F_FUA), Io { op: 1, fua: true });
        assert_eq!(decode_io(write_op), Io { op: 1, fua: false });
        assert_eq!(decode_io(0xdead_0000 | 0x0003 | UBLK_IO_F_FUA).op, 3);
    }

    /// Red under `mut_d1_today` (rotated file) and `mut_d7b_today` (directory).
    #[test]
    fn a_flush_syncs_the_rotated_file_and_the_directory_while_either_is_unsynced() {
        let p = flush_plan(true, false, 3, 3);
        assert!(p.sync_active && p.sync_wal && p.sync_rotated && !p.sync_dir);
        let p = flush_plan(true, true, 4, 3);
        assert!(!p.sync_rotated && p.sync_dir);
        let p = flush_plan(false, false, 3, 3);
        assert!(!p.sync_rotated && !p.sync_dir);
    }

    /// Red under `mut_d7_today`: a checkpoint truncated the WAL though its directory fsync failed.
    #[test]
    fn a_checkpoint_truncates_only_after_its_rename_is_durable() {
        assert_eq!(checkpoint_verdict(true, 5, 4, true, false), Ckpt::KeepWal);
        assert_eq!(checkpoint_verdict(true, 5, 5, true, false), Ckpt::Truncate);
        assert_eq!(checkpoint_verdict(true, 5, 6, true, false), Ckpt::Truncate);
        assert_eq!(checkpoint_verdict(true, 5, 5, false, false), Ckpt::KeepWal);
        assert_eq!(checkpoint_verdict(true, 5, 5, true, true), Ckpt::KeepWal);
        assert_eq!(checkpoint_verdict(false, 5, 5, true, false), Ckpt::KeepWal);
    }

    fn rfacts() -> RecoverFacts {
        RecoverFacts { flushing_exists: true, passive: false, wal_corrupt: false, persisted_max_seq: 10, wal_max_seq: 12 }
    }

    /// Red under `mut_d4_today`: recovery unlinked the flushing file before the copy and the directory were synced.
    #[test]
    fn recovery_syncs_the_copy_before_it_unlinks_the_flushing_file() {
        let Recover::Go(p) = recover_plan(rfacts()) else { panic!("refused") };
        assert!(p.copy_back && p.sync_data_before_unlink && p.sync_dir_before_unlink && p.unlink);
        assert_eq!(p.initial_seq, 12);
        let Recover::Go(p) = recover_plan(RecoverFacts { passive: true, ..rfacts() }) else { panic!("refused") };
        assert!(!p.copy_back && !p.unlink && !p.rewrite_wal);
        let Recover::Go(p) = recover_plan(RecoverFacts { flushing_exists: false, wal_max_seq: 3, ..rfacts() }) else { panic!("refused") };
        assert!(!p.copy_back && !p.unlink && p.rewrite_wal);
        assert_eq!(p.initial_seq, 10);
    }

    /// Red under `mut_d5_today`: a bad-CRC record that is not the tail was skipped.
    #[test]
    fn recovery_refuses_a_corrupt_wal_and_a_bad_record_that_is_not_the_tail_is_corrupt() {
        assert_eq!(recover_plan(RecoverFacts { wal_corrupt: true, ..rfacts() }), Recover::Refuse);
        assert_eq!(wal_record_verdict(true, false, false), Record::Corrupt);
        assert_eq!(wal_record_verdict(true, false, true), Record::TornTail);
        assert_eq!(wal_record_verdict(false, false, true), Record::TornTail);
        assert_eq!(wal_record_verdict(true, true, false), Record::Accept);
    }

    #[test]
    fn the_replay_floor_starts_at_a_rotation_below_the_snapshot() {
        assert_eq!(replay_floor(100, 40), 40);
        assert_eq!(replay_floor(100, 0), 100);
        assert_eq!(replay_floor(100, 100), 100);
        assert_eq!(replay_floor(100, 150), 100);
    }
}
