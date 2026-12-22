//! What survives a crash: the decisions that make a write the guest was told is durable (an acknowledged write, then an acknowledged FLUSH, or a
//! write with FUA) still there after power loss and recovery. Pure functions proven with Verus, called verbatim by `glidefs` (`handler.rs`,
//! `write_cache/{write,flush,inner,init}.rs`, `wal.rs`, `ublk/device.rs`).
//!
//! The environment the proof assumes (the rest of the machine is allowed to do anything a power loss and a journaling filesystem allow):
//! * E-fsync: `fsync(file)` makes that file's bytes durable and nothing else (not another file, not its directory entry).
//! * E-rename, E-unlink, E-create: a directory change (a rename, an unlink, a new file) is durable only after an fsync of the directory.
//! * E-sync-returns: a running `fsync` or `fdatasync` returns, with success or an error (what a waiting FLUSH's exit rests on).
//! * E-powerloss: bytes not covered by an fsync may be absent or torn after the crash.
//!
//! Decisions:
//! * [`write_admit`]: whether a write is admitted, whatever the path (async, NBD, zero-copy pre-write and commit), and whether it syncs after.
//! * [`decode_io`]: the operation and the FUA bit of a ublk descriptor's `op_flags`.
//! * [`flush_plan`]: what a guest FLUSH syncs: the active file, the rotated file still being uploaded, the WAL, and the directory.
//! * [`checkpoint_verdict`]: whether a checkpoint may truncate the WAL.
//! * [`open_trust`]: what an open may believe of the files it finds: a daemon restart is not a power loss.
//! * [`replay_floor`], [`recover_plan`], [`wal_record_verdict`]: crash recovery.
//!
//! The model ([`Vol`], [`vstep`]) composes them over every write (no bound on how many) with Write, Flush, Rotate, UploadDone, Checkpoint,
//! Crash and Recover; [`inv`] is the inductive invariant and [`thm_d_a_covered_write_survives_a_crash_and_recovery`] the theorem.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): the behaviour of origin/main for each suspect.
//! `mut_d1_today` (a FLUSH never syncs the rotated file), `mut_d2_today` (the FUA bit is dropped), `mut_d4_today` (recovery unlinks the flushing
//! file before its copied data is synced), `mut_d5_today` (a bad-CRC WAL record that is not the tail is skipped), `mut_d7_today` (a checkpoint
//! truncates the WAL though its directory fsync failed), `mut_d7b_today` (a FLUSH ignores the directory changes still unsynced),
//! `mut_w1_today` (a write is admitted on a fenced or degraded export), `mut_failed_sync_forgotten` (a failed sync leaves no trace),
//! `mut_restart_is_power_loss` (every open is taken for one after a power loss), `mut_restart_forgets_failed_sync` (a restart clears the latch),
//! `mut_latched_open_rewrites_wal` (an open after a failed sync rewrites the WAL and so claims it), `mut_open_recorded_after_failed_sync` (the
//! record a failed sync dropped is written again), `mut_unmarked_record_kept` (a record that could not be marked stays),
//! `mut_successor_ignores_failed_sync` (a handoff successor opens unlatched over a failed sync), `mut_takeover_never_looks` (nobody looks at the
//! record when the other process of a handoff is gone).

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

/// How a queue receives I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// `UBLK_F_USER_COPY`: the payload is read and written through the char device.
    UserCopy,
    /// The kernel copies the payload to and from a buffer the server registers.
    NeedGetData,
    /// `UBLK_F_AUTO_BUF_REG` and `UBLK_F_SUPPORT_ZERO_COPY`: a shared worker moves the payload with fixed-buffer io_uring ops.
    ZeroCopy,
}

pub open spec fn transport_spec(zero_copy: bool, user_copy: bool) -> Transport {
    if zero_copy { Transport::ZeroCopy } else if user_copy { Transport::UserCopy } else { Transport::NeedGetData }
}

/// The transport of a queue, from the device's flags (`dev_info.flags`) read at the queue's setup.
pub fn transport_of(zero_copy: bool, user_copy: bool) -> (r: Transport)
    ensures
        r == transport_spec(zero_copy, user_copy),
{
    if zero_copy { Transport::ZeroCopy } else if user_copy { Transport::UserCopy } else { Transport::NeedGetData }
}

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

/// The FUA flag the decoder reports on `tr` (`mut_d2_today`: origin/main's zero-copy path masks the flags down to the operation and never
/// sees FUA; USER_COPY and need-get-data decoded it).
pub open spec fn io_fua_spec(tr: Transport, f: u32) -> bool {
    f & 0x2000u32 != 0 && !(tr == Transport::ZeroCopy && cfg!(feature = "mut_d2_today"))
}

/// The operation (the low byte) and the FUA flag of `op_flags`, on every transport.
/// The row's text: a write whose descriptor carries FUA is decoded as FUA, whatever the transport.
pub fn decode_io(tr: Transport, op_flags: u32) -> (r: Io)
    ensures
        r.op == io_op_spec(op_flags),
        r.fua == io_fua_spec(tr, op_flags),
        r.fua == guest_wants_fua(op_flags),
{
    Io { op: (op_flags & 0xff) as u8, fua: (op_flags & 0x2000) != 0 && !(matches!(tr, Transport::ZeroCopy) && cfg!(feature = "mut_d2_today")) }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// A failed sync
// ---------------------------------------------------------------------------------------------------------------------------------
//
// E-fsync-error: a failed `fsync` or `fdatasync` may leave any byte it covered off the disk, and a later one of the same file succeeds without
// writing it (Linux reports a write-back error once per open file and marks the pages clean).

/// Whether any sync of a cache's data file, rotated data file or WAL has failed since the cache was opened. The field is private: only
/// [`SyncLatch::record`] changes it, and nothing clears it (`mut_failed_sync_forgotten`: origin/main, which keeps no trace of a failure).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncLatch {
    failed: bool,
}

pub open spec fn latch_step(failed: bool, ok: bool) -> bool {
    failed || (!ok && !cfg!(feature = "mut_failed_sync_forgotten"))
}

/// The latch after the outcomes `oks`, in order.
pub open spec fn latch_run(failed: bool, oks: Seq<bool>) -> bool
    decreases oks.len(),
{
    if oks.len() == 0 { failed } else { latch_run(latch_step(failed, oks[0]), oks.drop_first()) }
}

impl SyncLatch {
    pub closed spec fn failed_of(&self) -> bool {
        self.failed
    }

    pub fn new() -> (r: SyncLatch)
        ensures
            !r.failed_of(),
    {
        SyncLatch { failed: false }
    }

    /// The latch a cache is opened with: still set when a sync failed in this boot, whichever process saw it ([`open_trust`]).
    pub fn reopened(trust: Trust) -> (r: SyncLatch)
        ensures
            r.failed_of() == (trust == Trust::PageCacheSyncFailed),
    {
        SyncLatch { failed: matches!(trust, Trust::PageCacheSyncFailed) }
    }

    /// A sync ended, with `ok`.
    /// The row's text: once a sync has failed the latch stays set whatever succeeds after it.
    /// Liveness partner (completeness): a success never sets it.
    pub fn record(&mut self, ok: bool)
        ensures
            final(self).failed_of() == latch_step(old(self).failed_of(), ok),
            !ok ==> final(self).failed_of(),
            old(self).failed_of() ==> final(self).failed_of(),
            ok && !old(self).failed_of() ==> !final(self).failed_of(),
    {
        if !ok && !cfg!(feature = "mut_failed_sync_forgotten") {
            self.failed = true;
        }
    }

    pub fn failed(&self) -> (r: bool)
        ensures
            r == self.failed_of(),
    {
        self.failed
    }

    /// Another process may have synced these files (a handoff), and a failed sync it was told of before this one opened them is told to no
    /// descriptor of this one. `marked`: the record says
    /// a sync failed in this boot. `had_record` and `has_record`: the record said "opened in this boot" before, and says it now; a record that
    /// is gone was dropped by a sync that could not mark it ([`record_is_dropped`]).
    /// The row's text: a sync that failed in either process of a handoff latches the one that goes on.
    /// Liveness partner (completeness): an unmarked record that stands changes nothing.
    pub fn look_again(&mut self, marked: bool, had_record: bool, has_record: bool)
        ensures
            final(self).failed_of() == (old(self).failed_of() || marked || (had_record && !has_record)),
    {
        if (marked || (had_record && !has_record)) && !cfg!(feature = "mut_takeover_never_looks") {
            self.failed = true;
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// What the store is given
// ---------------------------------------------------------------------------------------------------------------------------------
//
// Until a checkpoint lands, the local state (`.meta`, WAL, the rotated file) still names a block a flush published, and recovery after a power
// loss puts the local bytes back over the store's. So they are made durable before the store is given theirs.

/// Whether a flush must sync its rotated file before it publishes that file's blocks. The checkpoint after the publish then does not sync it
/// again (`checkpoint_data_plan`), so a flush whose syncs succeed does no more of them.
/// The row's text: a rotated file whose blocks are about to be published has been synced. Liveness partner (completeness): a synced one is not
/// synced again. `mut_publish_before_sync` (origin/main) publishes first.
pub fn publish_syncs_rotated(rotated_synced: bool) -> (r: bool)
    ensures
        r == publish_syncs_rotated_spec(rotated_synced),
{
    !rotated_synced && !cfg!(feature = "mut_publish_before_sync")
}

pub open spec fn publish_syncs_rotated_spec(rotated_synced: bool) -> bool {
    !rotated_synced && !cfg!(feature = "mut_publish_before_sync")
}

/// Whether a snapshot may be reported by a cache whose latch is `latched`. A latched cache cannot make its local bytes durable, so after a power
/// loss the volume may be behind what its flush published: the publish saves the data, and no snapshot is promised.
/// The row's text: no snapshot is reported by a cache with a failed sync. Liveness partner (completeness): every other cache's is.
/// `mut_latched_cut_reported` (origin/main) reports it.
pub fn cut_reportable(latched: bool) -> (r: bool)
    ensures
        latched ==> !r,
        !latched ==> r,
{
    !latched || cfg!(feature = "mut_latched_cut_reported")
}

/// Over any number of syncs the latch is set exactly when one of them failed (or it was set already).
pub proof fn lemma_the_latch_is_set_exactly_when_a_sync_failed(failed: bool, oks: Seq<bool>)
    ensures
        latch_run(failed, oks) <==> failed || exists|i: int| 0 <= i < oks.len() && !#[trigger] oks[i],
    decreases oks.len(),
{
    if oks.len() > 0 {
        let rest = oks.drop_first();
        lemma_the_latch_is_set_exactly_when_a_sync_failed(latch_step(failed, oks[0]), rest);
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] == oks[i + 1] by {}
        if exists|i: int| 0 <= i < oks.len() && !#[trigger] oks[i] {
            let i = choose|i: int| 0 <= i < oks.len() && !#[trigger] oks[i];
            if i > 0 {
                assert(!rest[i - 1]);
            }
        }
        if exists|i: int| 0 <= i < rest.len() && !#[trigger] rest[i] {
            let i = choose|i: int| 0 <= i < rest.len() && !#[trigger] rest[i];
            assert(!oks[i + 1]);
        }
    }
}

/// Whether a pass to the object store has nothing left to do in a cache whose local sync failed: it can rotate at most once more (retiring
/// the flushing file needs a checkpoint, which needs a sync), so with no block DIRTY or SYNCING it is complete without rotating.
pub fn nothing_to_flush(sync_failed: bool, dirty: u64, syncing: u64) -> (r: bool)
    ensures
        r <==> sync_failed && dirty == 0 && syncing == 0,
{
    sync_failed && dirty == 0 && syncing == 0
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

pub open spec fn checkpoint_spec(saved: bool, rename_epoch: int, dir_synced_epoch: int, quiet: bool, handoff: bool, sync_failed: bool) -> Ckpt {
    if saved && (dir_synced_epoch >= rename_epoch || cfg!(feature = "mut_d7_today")) && quiet && !handoff && !sync_failed { Ckpt::Truncate } else { Ckpt::KeepWal }
}

/// Whether a checkpoint may truncate the WAL: only when its metadata snapshot is written and fsynced, the rename that put it in place is
/// covered by a directory fsync (`rename_epoch` is the directory change count the rename made), no write was appended since the snapshot,
/// no handoff is in progress and no sync of the data files or the WAL has failed ([`SyncLatch`]).
/// The row's text: the WAL is truncated only after the metadata that replaces it is durable, so a failed directory fsync never loses a dirty mark.
/// Liveness partner (completeness): when the snapshot is saved and durable, nothing was appended, no handoff runs
/// and no sync failed, the WAL is truncated.
pub fn checkpoint_verdict(saved: bool, rename_epoch: u64, dir_synced_epoch: u64, quiet: bool, handoff: bool, sync_failed: bool) -> (r: Ckpt)
    ensures
        r == checkpoint_spec(saved, rename_epoch as int, dir_synced_epoch as int, quiet, handoff, sync_failed),
        r == Ckpt::Truncate ==> saved && dir_synced_epoch >= rename_epoch && quiet && !handoff && !sync_failed,
        (saved && dir_synced_epoch >= rename_epoch && quiet && !handoff && !sync_failed) ==> r == Ckpt::Truncate,
{
    if saved && (dir_synced_epoch >= rename_epoch || cfg!(feature = "mut_d7_today")) && quiet && !handoff && !sync_failed { Ckpt::Truncate } else { Ckpt::KeepWal }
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

/// What an open may believe of the files it finds, which depends on what happened to the machine since they were written.
///
/// E-page-cache: while the machine keeps running (one boot), a process's death loses nothing it wrote to a file: the next process reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trust {
    /// The page cache holds every byte written: every intact WAL record marks its block.
    PageCache,
    /// The same, but a sync failed in this boot: pages may be marked clean without having reached the disk, so no later sync says anything about
    /// them. Every intact record marks its block, and nothing is claimed durable: the latch stays set and the WAL is not rewritten.
    PageCacheSyncFailed,
    /// The machine may have lost power: only what a durable marker covers.
    DurableOnly,
}

pub open spec fn open_trust_spec(passive: bool, opened_this_boot: bool, sync_failed_this_boot: bool) -> Trust {
    if !passive && (!opened_this_boot || cfg!(feature = "mut_restart_is_power_loss")) {
        Trust::DurableOnly
    } else if sync_failed_this_boot && !cfg!(feature = "mut_restart_forgets_failed_sync") && !(passive && cfg!(feature = "mut_successor_ignores_failed_sync")) {
        Trust::PageCacheSyncFailed
    } else {
        Trust::PageCache
    }
}

/// `passive`: a handoff successor, whose predecessor is alive. `opened_this_boot`: the cache records that it was last opened in the running
/// boot (false when the record or the boot id is absent or unreadable). `sync_failed_this_boot`: it records a sync that failed in this boot.
/// The rows' text: an open trusts the page cache only when the machine has kept running since the last open, or the predecessor is alive; a
/// sync that failed in this boot is remembered by the next open, a handoff successor's included.
/// Liveness partner (completeness): a restart in the same boot with no failed sync trusts the page cache.
pub fn open_trust(passive: bool, opened_this_boot: bool, sync_failed_this_boot: bool) -> (r: Trust)
    ensures
        r == open_trust_spec(passive, opened_this_boot, sync_failed_this_boot),
        !passive && !opened_this_boot ==> r == Trust::DurableOnly,
        (passive || opened_this_boot) && sync_failed_this_boot ==> r == Trust::PageCacheSyncFailed,
        (passive || opened_this_boot) && !sync_failed_this_boot ==> r == Trust::PageCache,
{
    if !passive && (!opened_this_boot || cfg!(feature = "mut_restart_is_power_loss")) {
        Trust::DurableOnly
    } else if sync_failed_this_boot && !cfg!(feature = "mut_restart_forgets_failed_sync") && !(passive && cfg!(feature = "mut_successor_ignores_failed_sync")) {
        Trust::PageCacheSyncFailed
    } else {
        Trust::PageCache
    }
}

/// The boot record says "opened in this boot" only of a cache no sync has failed on: a record that lost its failed-sync mark
/// ([`record_is_dropped`]) must not come back without it.
/// Liveness partner (completeness): a cache with no failed sync records its open.
pub fn record_open_due(latched: bool) -> (r: bool)
    ensures
        latched ==> !r,
        !latched ==> r,
{
    !latched || cfg!(feature = "mut_open_recorded_after_failed_sync")
}

/// `written`: the failed-sync mark reached the disk. A record that does not hold it is removed, so the next open is [`Trust::DurableOnly`].
/// The row's text: the record is dropped only for a failed sync it could not be marked with.
/// Liveness partner (completeness): a written mark keeps the record.
pub fn record_is_dropped(latched: bool, written: bool) -> (r: bool)
    ensures
        r == (latched && !written),
{
    latched && !written && !cfg!(feature = "mut_unmarked_record_kept")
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
    /// The WAL holds a bad record no completed sync covered (`wal_record_verdict`'s torn tail), dropped by the replay.
    pub wal_torn: bool,
    pub trust: Trust,
    pub persisted_max_seq: u64,
    /// The highest sequence a replayed WAL entry carries (0 with none).
    pub wal_max_seq: u64,
}

#[derive(Debug, PartialEq, Eq)]
/// Only `recover_plan` builds one (the fields are private, and `Recover::Go` holds one): holding a plan is the evidence that it decided.
pub struct RecoverPlan {
    /// Copy the rotated file's pre-rotation blocks back into the active file.
    copy_back: bool,
    /// fsync the active file after the copy and before the rotated file is unlinked.
    sync_data_before_unlink: bool,
    /// fsync the directory before the rotated file is unlinked.
    sync_dir_before_unlink: bool,
    /// Unlink the rotated file.
    unlink: bool,
    /// Rewrite the WAL without a torn tail.
    rewrite_wal: bool,
    /// The write sequence counter starts here: at least every sequence seen.
    initial_seq: u64,
}

impl RecoverPlan {
    pub closed spec fn copy_back_of(&self) -> bool {
        self.copy_back
    }

    pub closed spec fn sync_data_before_unlink_of(&self) -> bool {
        self.sync_data_before_unlink
    }

    pub closed spec fn sync_dir_before_unlink_of(&self) -> bool {
        self.sync_dir_before_unlink
    }

    pub closed spec fn unlink_of(&self) -> bool {
        self.unlink
    }

    pub closed spec fn rewrite_wal_of(&self) -> bool {
        self.rewrite_wal
    }

    pub closed spec fn initial_seq_of(&self) -> u64 {
        self.initial_seq
    }

    pub fn copy_back(&self) -> (r: bool)
        ensures r == self.copy_back_of(),
    {
        self.copy_back
    }

    pub fn sync_data_before_unlink(&self) -> (r: bool)
        ensures r == self.sync_data_before_unlink_of(),
    {
        self.sync_data_before_unlink
    }

    pub fn sync_dir_before_unlink(&self) -> (r: bool)
        ensures r == self.sync_dir_before_unlink_of(),
    {
        self.sync_dir_before_unlink
    }

    pub fn unlink(&self) -> (r: bool)
        ensures r == self.unlink_of(),
    {
        self.unlink
    }

    pub fn rewrite_wal(&self) -> (r: bool)
        ensures r == self.rewrite_wal_of(),
    {
        self.rewrite_wal
    }

    pub fn initial_seq(&self) -> (r: u64)
        ensures r == self.initial_seq_of(),
    {
        self.initial_seq
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Recover {
    /// Refuse to open: a record of the WAL that may have held an acknowledged dirty mark is unreadable.
    Refuse,
    Go(RecoverPlan),
}

/// After a failed sync, a record that does not read back may be a page of the WAL the disk never got: it cannot be told from a torn append, and
/// the write it named cannot be found again.
pub open spec fn lost_record(f: RecoverFacts) -> bool {
    f.trust == Trust::PageCacheSyncFailed && f.wal_torn
}

/// The rewrite syncs the data file and appends a marker over the records it keeps: a claim that they are durable, which no sync can make after
/// one has failed (it succeeds without writing the pages the failed one marked clean).
pub open spec fn rewrites(f: RecoverFacts) -> bool {
    !f.passive && (f.trust != Trust::PageCacheSyncFailed || cfg!(feature = "mut_latched_open_rewrites_wal"))
}

pub closed spec fn recover_spec(f: RecoverFacts) -> Recover {
    if (f.wal_corrupt && !cfg!(feature = "mut_d5_today")) || lost_record(f) {
        Recover::Refuse
    } else {
        let copy = f.flushing_exists && !f.passive;
        Recover::Go(RecoverPlan {
            copy_back: copy,
            sync_data_before_unlink: copy && !cfg!(feature = "mut_d4_today"),
            sync_dir_before_unlink: copy && !cfg!(feature = "mut_d4_today"),
            unlink: copy,
            rewrite_wal: rewrites(f),
            initial_seq: if f.wal_max_seq > f.persisted_max_seq { f.wal_max_seq } else { f.persisted_max_seq },
        })
    }
}

/// The recovery plan. The row's text: recovery copies the rotated file's data back, syncs it and the directory, and only then unlinks the
/// rotated file; it refuses to open on a corrupt WAL record that is not the tail; the sequence counter restarts at or above every sequence seen.
/// It refuses after a failed sync when any record does not read back, and otherwise claims nothing then: no rewrite, so no marker.
/// Liveness partner (completeness): a WAL with no corrupt record is opened, unless a sync failed and a record is torn.
pub fn recover_plan(f: RecoverFacts) -> (r: Recover)
    ensures
        r == recover_spec(f),
        f.wal_corrupt ==> r == Recover::Refuse,
        f.trust == Trust::PageCacheSyncFailed && f.wal_torn ==> r == Recover::Refuse,
        !f.wal_corrupt && !(f.trust == Trust::PageCacheSyncFailed && f.wal_torn) ==> r is Go,
        r is Go && f.trust == Trust::PageCacheSyncFailed ==> !r->Go_0.rewrite_wal_of(),
        r is Go ==> {
            let p = r->Go_0;
            &&& p.unlink_of() ==> p.copy_back_of() && p.sync_data_before_unlink_of() && p.sync_dir_before_unlink_of()
            &&& p.copy_back_of() == (f.flushing_exists && !f.passive)
            &&& p.initial_seq_of() >= f.persisted_max_seq && p.initial_seq_of() >= f.wal_max_seq
        },
{
    let failed = matches!(f.trust, Trust::PageCacheSyncFailed);
    if (f.wal_corrupt && !cfg!(feature = "mut_d5_today")) || (failed && f.wal_torn) {
        Recover::Refuse
    } else {
        let copy = f.flushing_exists && !f.passive;
        Recover::Go(RecoverPlan {
            copy_back: copy,
            sync_data_before_unlink: copy && !cfg!(feature = "mut_d4_today"),
            sync_dir_before_unlink: copy && !cfg!(feature = "mut_d4_today"),
            unlink: copy,
            rewrite_wal: !f.passive && (!failed || cfg!(feature = "mut_latched_open_rewrites_wal")),
            initial_seq: if f.wal_max_seq > f.persisted_max_seq { f.wal_max_seq } else { f.persisted_max_seq },
        })
    }
}

/// What a replayed WAL record does to its block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mark {
    /// Mark the block DIRTY: the record's data is durable (or no power was lost).
    Dirty,
    /// Leave the block as the metadata says: the record is a marker, or its data may not have reached the disk.
    Skip,
}

pub open spec fn replay_action_spec(is_marker: bool, seq: int, trusted_below: int, power_loss: bool) -> Mark {
    if is_marker {
        Mark::Skip
    } else if !power_loss || seq < trusted_below || cfg!(feature = "mut_h2_today") {
        Mark::Dirty
    } else {
        Mark::Skip
    }
}

/// What a WAL record does at replay (`power_loss`: the open's trust is [`Trust::DurableOnly`]). A record's entry can be durable while its data is not (a write landing between a FLUSH's data sync and its
/// WAL sync has its entry made durable by that WAL sync only), and a block marked DIRTY over data that never reached the disk reads zeros where
/// the store holds an older, durable value. So after a power loss a record marks its block only if a durable marker covers it: every FLUSH
/// appends a marker `trusted_below = S + 1` after its data sync completed, `S` being the highest sequence assigned before that sync began, so a
/// record with `seq < trusted_below` had its data written before the sync and is durable. Without a power loss (a handoff's tail replay) every
/// record marks. `mut_h2_today` marks every record (origin/main).
/// The row's text: after a power loss a replayed WAL record marks its block DIRTY only when its data is durable (a durable marker covers its
/// sequence); a marker marks nothing.
/// Liveness partner (completeness): every record below the highest durable marker marks its block; with no power loss every record does.
pub fn replay_action(is_marker: bool, seq: u64, trusted_below: u64, power_loss: bool) -> (r: Mark)
    ensures
        r == replay_action_spec(is_marker, seq as int, trusted_below as int, power_loss),
        is_marker ==> r == Mark::Skip,
        (!is_marker && seq < trusted_below) ==> r == Mark::Dirty,
        (!is_marker && !power_loss) ==> r == Mark::Dirty,
        (!is_marker && power_loss && seq >= trusted_below) ==> r == Mark::Skip,
{
    if is_marker {
        Mark::Skip
    } else if !power_loss || seq < trusted_below || cfg!(feature = "mut_h2_today") {
        Mark::Dirty
    } else {
        Mark::Skip
    }
}

pub open spec fn flush_marker_spec(next_seq: int, last_below: int) -> Option<int> {
    if next_seq > last_below { Some(next_seq) } else { None }
}

/// The marker a FLUSH appends before it syncs the WAL, taken from the sequence counter read before its data sync began (`next_seq`: every
/// record with a smaller sequence had its data written by then) and the highest `trusted_below` already appended: `None` when an earlier marker
/// covers it, so a FLUSH with no new record appends nothing.
pub fn flush_marker(next_seq: u64, last_below: u64) -> (r: Option<u64>)
    ensures
        next_seq > last_below ==> r == Some(next_seq),
        next_seq <= last_below ==> r is None,
{
    if next_seq > last_below { Some(next_seq) } else { None }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Group commit: concurrent FLUSHes (every FUA write is one) share the flush that began after them
// ---------------------------------------------------------------------------------------------------------------------------------

/// What a caller that needs a flush does next (`WriteCache::flush`): flushes run one at a time and are numbered in the order they start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Group {
    /// A flush that began after the caller's append completed successfully: acknowledge.
    Done,
    /// A flush that began after the caller's append failed and none after it succeeded: refuse.
    Failed,
    /// A flush is running and is not yet one that covers the caller: wait for it.
    Wait,
    /// No flush is running and none covers the caller: run the next one.
    Lead,
}

/// The group-commit state: flushes run one at a time and are numbered in the order they start. `started` flushes have begun, `running` is
/// whether flush `started` still runs, `ok_hi` / `failed_hi` are the highest numbers that ended successfully / with an error. The fields are
/// private: `WriteCache::flush` changes them only through [`GroupState::start`] and [`GroupState::end`], so no counter or flag of its own
/// exists beside the proven transitions.
///
/// ```compile_fail
/// let mut g = glidefs_kernels::durability::GroupState::new();
/// g.started = 5; // the fields are private: only `start` and `end` change the state
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupState {
    started: u64,
    running: bool,
    ok_hi: u64,
    failed_hi: u64,
}

/// What happens to the state. `Arrive` (a caller reads its need) changes nothing.
#[derive(Clone, Copy)]
pub enum GroupEvent {
    Arrive,
    Start,
    End { ok: bool },
}

/// The invariant: an ended flush is numbered at most `started`, and the running one has not ended.
pub closed spec fn group_inv(s: GroupState) -> bool {
    s.ok_hi <= s.started && s.failed_hi <= s.started && (s.running ==> s.ok_hi < s.started && s.failed_hi < s.started)
}

/// The number of the first flush that covers a caller arriving in `s`: flush `started`, if still running, began before the caller's write and
/// WAL append, so it proves nothing about them (`mut_d_gc_running_covers` takes it anyway).
pub closed spec fn group_need_spec(s: GroupState) -> u64 {
    if cfg!(feature = "mut_d_gc_running_covers") { s.started } else { (s.started + 1) as u64 }
}

/// A flush starts only when none runs (`mut_d_gc_start_while_running` starts one anyway) and takes the next number.
/// A flush ends by raising `ok_hi` or `failed_hi` to its number (`mut_d_gc_end_forgets_ok` never raises `ok_hi`) and stops running
/// (`mut_d_gc_end_keeps_running` leaves it running).
pub closed spec fn group_step(s: GroupState, e: GroupEvent) -> GroupState {
    match e {
        GroupEvent::Arrive => s,
        GroupEvent::Start => {
            if (s.running && !cfg!(feature = "mut_d_gc_start_while_running")) || s.started == u64::MAX {
                s
            } else {
                GroupState { started: (s.started + 1) as u64, running: true, ..s }
            }
        },
        GroupEvent::End { ok } => {
            if !s.running {
                s
            } else {
                GroupState {
                    running: cfg!(feature = "mut_d_gc_end_keeps_running"),
                    ok_hi: if ok && !cfg!(feature = "mut_d_gc_end_forgets_ok") { s.started } else { s.ok_hi },
                    failed_hi: if !ok { s.started } else { s.failed_hi },
                    ..s
                }
            }
        },
    }
}

pub closed spec fn group_started(s: GroupState) -> u64 {
    s.started
}

pub closed spec fn group_ok_hi(s: GroupState) -> u64 {
    s.ok_hi
}

pub closed spec fn group_running(s: GroupState) -> bool {
    s.running
}

pub closed spec fn group_failed_hi(s: GroupState) -> u64 {
    s.failed_hi
}

pub closed spec fn group_spec(s: GroupState, need: u64) -> Group {
    if s.ok_hi >= need {
        Group::Done
    } else if s.failed_hi >= need {
        Group::Failed
    } else if s.running {
        Group::Wait
    } else {
        Group::Lead
    }
}

impl GroupState {
    pub fn new() -> (r: GroupState)
        ensures
            group_inv(r),
            group_started(r) == 0,
    {
        GroupState { started: 0, running: false, ok_hi: 0, failed_hi: 0 }
    }

    /// Flushes begun so far (for tests and metrics).
    pub fn started(&self) -> (r: u64)
        ensures
            r == group_started(*self),
    {
        self.started
    }

    /// The flush a caller arriving now must wait for.
    pub fn arrive(&self) -> (need: u64)
        requires
            group_started(*self) < u64::MAX,
        ensures
            need == group_need_spec(*self),
    {
        if cfg!(feature = "mut_d_gc_running_covers") { self.started } else { self.started + 1 }
    }

    /// The verdict for a caller that needs flush `need`.
    /// Safety (the row's text): `Done` only when a flush numbered at least `need` ended successfully, `Failed` only when one ended with an error
    /// and none succeeded, `Lead` only when no flush runs.
    /// Liveness partner: a caller waits only while a flush runs, so with none running and none covering it, it leads the next one.
    pub fn verdict(&self, need: u64) -> (r: Group)
        ensures
            r == group_spec(*self, need),
            r is Done ==> group_ok_hi(*self) >= need,
            r is Failed ==> group_failed_hi(*self) >= need && group_ok_hi(*self) < need,
            r is Wait ==> group_running(*self) && group_ok_hi(*self) < need && group_failed_hi(*self) < need,
            r is Lead ==> !group_running(*self) && group_ok_hi(*self) < need && group_failed_hi(*self) < need,
            (!group_running(*self) && group_ok_hi(*self) < need && group_failed_hi(*self) < need) ==> r is Lead,
    {
        if self.ok_hi >= need {
            Group::Done
        } else if self.failed_hi >= need {
            Group::Failed
        } else if self.running {
            Group::Wait
        } else {
            Group::Lead
        }
    }

    /// Begin the next flush: `Some(its number)` when none was running, `None` (nothing changes) when one is.
    pub fn start(&mut self) -> (r: Option<u64>)
        ensures
            *final(self) == group_step(*old(self), GroupEvent::Start),
            r == (if group_started(*final(self)) != group_started(*old(self)) { Some(group_started(*final(self))) } else { None }),
    {
        if (self.running && !cfg!(feature = "mut_d_gc_start_while_running")) || self.started == u64::MAX {
            None
        } else {
            self.started += 1;
            self.running = true;
            Some(self.started)
        }
    }

    /// The running flush ended, with `ok`.
    pub fn end(&mut self, ok: bool)
        ensures
            *final(self) == group_step(*old(self), GroupEvent::End { ok }),
    {
        if self.running {
            self.running = cfg!(feature = "mut_d_gc_end_keeps_running");
            if ok && !cfg!(feature = "mut_d_gc_end_forgets_ok") {
                self.ok_hi = self.started;
            }
            if !ok {
                self.failed_hi = self.started;
            }
        }
    }
}

pub closed spec fn group_run(s: GroupState, es: Seq<GroupEvent>) -> GroupState
    decreases es.len(),
{
    if es.len() == 0 { s } else { group_run(group_step(s, es[0]), es.drop_first()) }
}

/// The invariant holds after every event, and `started` moves only by a `Start` taken while no flush runs, to the next number.
pub proof fn lemma_group_step(s: GroupState, e: GroupEvent)
    requires
        group_inv(s),
    ensures
        group_inv(group_step(s, e)),
        group_started(group_step(s, e)) != group_started(s) ==> (e is Start && !group_running(s) && group_started(group_step(s, e)) == group_started(s) + 1),
        group_started(group_step(s, e)) >= group_started(s),
{
}

/// The same over any sequence of events: `started` grows only if the sequence holds a `Start`.
pub proof fn lemma_group_run(s: GroupState, es: Seq<GroupEvent>)
    requires
        group_inv(s),
    ensures
        group_inv(group_run(s, es)),
        group_started(group_run(s, es)) >= group_started(s),
        group_started(group_run(s, es)) > group_started(s) ==> exists|i: int| 0 <= i < es.len() && es[i] is Start,
    decreases es.len(),
{
    if es.len() > 0 {
        lemma_group_step(s, es[0]);
        let t = group_step(s, es[0]);
        lemma_group_run(t, es.drop_first());
        if group_started(group_run(s, es)) > group_started(s) && !(es[0] is Start) {
            assert(group_started(t) == group_started(s));
            assert(es.drop_first().len() == es.len() - 1);
            let i = choose|i: int| 0 <= i < es.drop_first().len() && es.drop_first()[i] is Start;
            assert(es[i + 1] == es.drop_first()[i]);
        }
    }
}

/// Safety (the row's text: a write that owes a sync is acknowledged only after a flush that began after its append): a caller that arrives in
/// `s0` and is answered `Done` after any events has a flush numbered above `s0.started` that ended successfully; the flush with such a number
/// began (`Start`) after the arrival, because `started` moves only by `Start`.
pub proof fn thm_gc_a_done_caller_was_covered_by_a_flush_that_began_after_it_arrived(s0: GroupState, es: Seq<GroupEvent>)
    requires
        group_inv(s0),
        group_started(s0) < u64::MAX,
    ensures
        ({
            let s1 = group_run(s0, es);
            group_spec(s1, group_need_spec(s0)) is Done ==> (group_ok_hi(s1) > group_started(s0) && exists|i: int| 0 <= i < es.len() && es[i] is Start)
        }),
{
    lemma_group_run(s0, es);
}

/// A successful end answers every caller that needs a flush up to the one that ended.
pub proof fn lemma_gc_a_successful_end_answers_its_callers(s: GroupState, need: u64)
    requires
        group_inv(s),
        group_running(s),
        need <= group_started(s),
    ensures
        group_spec(group_step(s, GroupEvent::End { ok: true }), need) is Done,
{
}

/// Liveness partner. Environment axiom E-sync-returns (a case of E-fsync: `fsync` and `fdatasync` return, with success or an error): the
/// running flush's syncs end, so its `End` event happens. After it no caller's verdict is `Wait`: every one gets `Done`, `Failed` or `Lead`, so
/// every waiter leaves within one flush.
pub proof fn lemma_gc_after_a_flush_ends_nobody_waits(s: GroupState, ok: bool, need: u64)
    requires
        group_inv(s),
    ensures
        !(group_spec(group_step(s, GroupEvent::End { ok }), need) is Wait),
{
}

/// What the guest is told for a write that owes a sync, once the sync it waited for has ended. The row's text: such a write succeeds only if its
/// own result did and the sync did; a failed sync never leaves a success. `-5` is `-EIO`.
pub open spec fn owed_ack_spec(res: i32, sync_ok: bool) -> i32 {
    if res < 0 { res } else if sync_ok || cfg!(feature = "mut_d_ack_ignores_sync") { res } else { -5i32 }
}

pub fn owed_ack(res: i32, sync_ok: bool) -> (r: i32)
    ensures
        r == owed_ack_spec(res, sync_ok),
        res < 0 ==> r == res,
        (res >= 0 && sync_ok) ==> r == res,
        (res >= 0 && !sync_ok) ==> r == -5,
{
    if res < 0 || sync_ok || cfg!(feature = "mut_d_ack_ignores_sync") { res } else { -5 }
}

/// A planned handoff's freeze: whether the predecessor may report itself frozen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Freeze {
    Frozen,
    Abort,
}

pub open spec fn freeze_spec(cut_done: bool, flush_done: bool) -> Freeze {
    if cut_done && (flush_done || cfg!(feature = "mut_h4_today")) { Freeze::Frozen } else { Freeze::Abort }
}

/// The freeze's verdict: `cut_done` is every write admitted before the freeze having completed (`handoff_phase::cut`), `flush_done` the
/// FLUSH after it having completed (data synced, a marker over every acknowledged write appended, WAL synced). No crash happened, so a planned
/// handoff must lose nothing: only after both does the predecessor report frozen, and the successor's replay, and any later crash of it, find
/// every write acknowledged before the freeze. `mut_h4_today` reports frozen without the FLUSH.
/// The row's text: a planned handoff is reported frozen only after every write acknowledged before the freeze is covered by a completed FLUSH.
pub fn freeze_verdict(cut_done: bool, flush_done: bool) -> (r: Freeze)
    ensures
        r == freeze_spec(cut_done, flush_done),
        r == Freeze::Frozen ==> cut_done && flush_done,
        (cut_done && flush_done) ==> r == Freeze::Frozen,
{
    if cut_done && (flush_done || cfg!(feature = "mut_h4_today")) { Freeze::Frozen } else { Freeze::Abort }
}

/// What a checkpoint syncs before its snapshot names any block DIRTY: a durable DIRTY mark over data that never reached the disk is the same
/// corruption as an unsynced WAL record's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataPlan {
    pub active: bool,
    pub rotated: bool,
}

pub open spec fn checkpoint_data_plan_spec(rotated_exists: bool, rotated_synced: bool) -> DataPlan {
    DataPlan { active: !cfg!(feature = "mut_d9_today"), rotated: rotated_exists && !rotated_synced && !cfg!(feature = "mut_d9_today") }
}

/// The data a checkpoint syncs, between collecting the blocks it names and writing the metadata that names them.
/// The row's text: a metadata snapshot names a block DIRTY only after the data of every block it names is durable. `mut_d9_today` syncs nothing.
pub fn checkpoint_data_plan(rotated_exists: bool, rotated_synced: bool) -> (r: DataPlan)
    ensures
        r == checkpoint_data_plan_spec(rotated_exists, rotated_synced),
        r.active == !cfg!(feature = "mut_d9_today"),
{
    DataPlan { active: !cfg!(feature = "mut_d9_today"), rotated: rotated_exists && !rotated_synced && !cfg!(feature = "mut_d9_today") }
}

/// The record format of a WAL file. `V1` is the release before this one's: 20-byte records with no header, read with that release's decoder and
/// verdict unchanged (a bad record is skipped, nothing counted) and rewritten as `V2` on the first append or truncate. `V2` starts with a header
/// and carries the sync witness the rows below are about; every row states its guarantee for `V2` records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalFormat {
    V1,
    V2,
}

pub open spec fn wal_format_spec(len: u64, header_is_v2: bool) -> WalFormat {
    if len == 0 || header_is_v2 || cfg!(feature = "mut_d5c_today") { WalFormat::V2 } else { WalFormat::V1 }
}

/// The format of a WAL file of `len` bytes whose first bytes are, or are not, the V2 header. An empty file is new: V2. A file with the header is
/// V2. Any other file is a previous release's WAL: V1, never refused, never guessed from the record size (a V2 file's header is written and
/// synced when the file is created and survives every truncate, so a torn record never hides it).
/// The row's text: a WAL with no V2 header and at least one byte is read as V1; a WAL with the header, or no bytes, is V2.
/// `mut_d5c_today` reads a header-less WAL as V2, so every export of a previous release is withheld.
pub fn wal_format(len: u64, header_is_v2: bool) -> (r: WalFormat)
    ensures
        r == wal_format_spec(len, header_is_v2),
        len == 0 ==> r == WalFormat::V2,
        header_is_v2 ==> r == WalFormat::V2,
        (len > 0 && !header_is_v2) ==> r == WalFormat::V1,
{
    if len == 0 || header_is_v2 || cfg!(feature = "mut_d5c_today") { WalFormat::V2 } else { WalFormat::V1 }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Record {
    /// An intact record.
    Accept,
    /// A record that is short or fails its CRC and that no completed WAL sync covered (the write was never promised durable): the power loss
    /// tore it. Dropped and counted; the records after it, if any landed, are kept.
    TornTail,
    /// A complete record that fails its CRC although a completed WAL sync covered it: it may hold an acknowledged dirty mark. Fail closed, counted.
    Corrupt,
}

/// What a replay has dropped or refused so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Tally {
    pub torn_tails: u64,
    pub corrupt: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Judged {
    pub record: Record,
    pub tally: Tally,
}

pub open spec fn sat_inc(x: u64) -> u64 {
    if x == u64::MAX { x } else { (x + 1) as u64 }
}

/// Every WAL record carries `started` (the WAL syncs begun) and `done` (the WAL syncs completed) as they were when it was appended, and the
/// session that appended it. A bad record `R` is covered when some later intact record `Q` of the session of the first intact record `F`
/// after `R` has `Q.done > F.started`: more syncs had completed by `Q`'s append than had started by `F`'s, so one of them started after `F`
/// was appended, hence after `R`, and it completed before `Q`'s append (`lemma_a_sync_completed_by_a_later_record_started_after_an_earlier_one`).
/// `R`'s own fields are never read: a bad record's counters are not to be trusted.
pub open spec fn record_spec(complete: bool, crc_ok: bool, ref_started: Option<u32>, witness_done: Option<u32>) -> Record {
    if complete && crc_ok {
        Record::Accept
    } else if !complete {
        Record::TornTail
    } else {
        match (ref_started, witness_done) {
            (Some(s), Some(d)) => if d > s || cfg!(feature = "mut_d5b_today") { Record::Corrupt } else { Record::TornTail },
            _ => Record::TornTail,
        }
    }
}

pub open spec fn tally_spec(t: Tally, r: Record) -> Tally {
    match r {
        Record::Accept => t,
        Record::TornTail => if cfg!(feature = "mut_d5_today") { t } else { Tally { torn_tails: sat_inc(t.torn_tails), ..t } },
        Record::Corrupt => Tally { corrupt: sat_inc(t.corrupt), ..t },
    }
}

/// The verdict on one WAL record and the tally after it. `complete`: a full record was read; `crc_ok`: its CRC matched; `ref_started`: the
/// `started` of the first intact record after it; `witness_done`: the highest `done` among the intact records after it that share that
/// record's session. `mut_d5_today` is origin/main (a bad record is skipped, nothing counted); `mut_d5b_today` refuses every bad record that
/// has a later intact record (a legitimate power loss tears unsynced records anywhere in the unsynced tail).
/// The rows' text: replay refuses a bad record exactly when a completed WAL sync covered it, and drops and counts every other bad record.
/// Liveness partner (completeness): a bad record with such a witness is always refused; a torn, uncovered record never makes replay refuse.
pub fn wal_record_verdict(complete: bool, crc_ok: bool, ref_started: Option<u32>, witness_done: Option<u32>, t: Tally) -> (r: Judged)
    ensures
        r.record == record_spec(complete, crc_ok, ref_started, witness_done),
        r.tally == tally_spec(t, r.record),
        (complete && crc_ok) ==> r.record == Record::Accept && r.tally == t,
        !complete ==> r.record == Record::TornTail && r.tally.torn_tails == sat_inc(t.torn_tails) && r.tally.corrupt == t.corrupt,
        r.record == Record::Corrupt ==> complete && !crc_ok && ref_started is Some && witness_done is Some
            && witness_done->Some_0 > ref_started->Some_0,
        (complete && !crc_ok && ref_started is Some && witness_done is Some && witness_done->Some_0 > ref_started->Some_0)
            ==> r.record == Record::Corrupt && r.tally.corrupt == sat_inc(t.corrupt) && r.tally.torn_tails == t.torn_tails,
        (complete && !crc_ok && !(ref_started is Some && witness_done is Some && witness_done->Some_0 > ref_started->Some_0))
            ==> r.record == Record::TornTail && r.tally.torn_tails == sat_inc(t.torn_tails) && r.tally.corrupt == t.corrupt,
{
    let sat = |x: u64| -> (y: u64) ensures y == sat_inc(x) { if x == u64::MAX { x } else { x + 1 } };
    let record = if complete && crc_ok {
        Record::Accept
    } else if !complete {
        Record::TornTail
    } else {
        match (ref_started, witness_done) {
            (Some(s), Some(d)) => if d > s || cfg!(feature = "mut_d5b_today") { Record::Corrupt } else { Record::TornTail },
            _ => Record::TornTail,
        }
    };
    let tally = match record {
        Record::Accept => t,
        Record::TornTail => if cfg!(feature = "mut_d5_today") { t } else { Tally { torn_tails: sat(t.torn_tails), corrupt: t.corrupt } },
        Record::Corrupt => Tally { torn_tails: t.torn_tails, corrupt: sat(t.corrupt) },
    };
    Judged { record, tally }
}

// ---- Why a witness means a completed sync covered the record: the counting argument, over every number of syncs

/// The WAL syncs counted as started before the record appended at position `p`: sync `k` began once `sp(k)` records were appended.
pub open spec fn started_before(n: int, sp: spec_fn(int) -> int, p: int) -> Set<int> {
    Set::<int>::range(0, n).filter(|k: int| sp(k) <= p)
}

/// The WAL syncs completed before the record at position `p` was appended: sync `k` completed once `dp(k)` records were appended.
pub open spec fn done_by(n: int, dp: spec_fn(int) -> int, p: int) -> Set<int> {
    Set::<int>::range(0, n).filter(|k: int| dp(k) <= p)
}

/// More syncs completed by `j`'s append than started by `f`'s: one of them started after `f` was appended and completed by `j`'s append.
pub proof fn lemma_a_sync_completed_by_a_later_record_started_after_an_earlier_one(n: int, sp: spec_fn(int) -> int, dp: spec_fn(int) -> int, f: int, j: int)
    requires
        done_by(n, dp, j).len() > started_before(n, sp, f).len(),
    ensures
        exists|k: int| 0 <= k < n && #[trigger] sp(k) > f && dp(k) <= j,
{
    if !(exists|k: int| 0 <= k < n && #[trigger] sp(k) > f && dp(k) <= j) {
        assert(done_by(n, dp, j).subset_of(started_before(n, sp, f))) by {
            assert forall|k: int| done_by(n, dp, j).contains(k) implies started_before(n, sp, f).contains(k) by {
                assert(0 <= k < n && dp(k) <= j);
                assert(!(sp(k) > f));
            }
        }
        vstd::set_lib::lemma_len_subset(done_by(n, dp, j), started_before(n, sp, f));
    }
}

/// Whether an append to the WAL may be acknowledged now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwapGate {
    Append,
    /// The WAL was rewritten as V2 in this open and the directory fsync that makes the rename durable has not succeeded: fsync the directory
    /// first; an append acknowledged through the new inode before that is lost with the rename if the crash brings the old inode back.
    SyncDirFirst,
}

pub open spec fn swap_gate_spec(rewrote: bool, dir_synced: bool) -> SwapGate {
    if !rewrote || dir_synced || cfg!(feature = "mut_d5d_today") { SwapGate::Append } else { SwapGate::SyncDirFirst }
}

/// The gate on every append: `rewrote` is whether this open rewrote a previous release's WAL as V2 (a rename), `dir_synced` whether the
/// directory fsync after that rename has succeeded. The row's text: no append is acknowledged through a rewritten WAL before the rewrite's rename
/// is durable. `mut_d5d_today` skips the directory fsync.
pub fn wal_append_gate(rewrote: bool, dir_synced: bool) -> (r: SwapGate)
    ensures
        r == swap_gate_spec(rewrote, dir_synced),
        (!rewrote || dir_synced) ==> r == SwapGate::Append,
        (rewrote && !dir_synced) ==> r == SwapGate::SyncDirFirst,
{
    if !rewrote || dir_synced || cfg!(feature = "mut_d5d_today") { SwapGate::Append } else { SwapGate::SyncDirFirst }
}

/// A previous release's WAL is read, not withheld: a header-less non-empty file is V1.
pub proof fn thm_d_a_a_previous_release_wal_is_read_as_v1(len: u64, header_is_v2: bool)
    requires
        len > 0,
        !header_is_v2,
    ensures
        wal_format_spec(len, header_is_v2) == WalFormat::V1,
{
}

/// P.durability.a-corrupt-wal-record-is-covered: replay refuses a bad record only if a completed WAL sync covered it. `i` is the bad record's
/// position, `f` the first intact record after it, `j` the record whose `done` is the witness: the verdict `Corrupt` implies a sync that began
/// after `i` was appended completed before `j` was appended (so it was durable: the record can only be bad by corruption, not by power loss).
pub proof fn thm_d_a_a_refused_wal_record_was_covered_by_a_completed_sync(
    n: int, sp: spec_fn(int) -> int, dp: spec_fn(int) -> int, i: int, f: int, j: int, ref_started: u32, witness_done: u32,
)
    requires
        i < f,
        f <= j,
        ref_started as int == started_before(n, sp, f).len(),
        witness_done as int == done_by(n, dp, j).len(),
        record_spec(true, false, Some(ref_started), Some(witness_done)) == Record::Corrupt,
    ensures
        exists|k: int| 0 <= k < n && #[trigger] sp(k) > i && dp(k) <= j,
{
    lemma_a_sync_completed_by_a_later_record_started_after_an_earlier_one(n, sp, dp, f, j);
    let k = choose|k: int| 0 <= k < n && #[trigger] sp(k) > f && dp(k) <= j;
    assert(sp(k) > i);
}

/// The other direction: a bad record with a witness is refused, never skipped.
pub proof fn thm_d_a_a_witnessed_bad_wal_record_is_refused(ref_started: u32, witness_done: u32)
    requires
        witness_done > ref_started,
    ensures
        record_spec(true, false, Some(ref_started), Some(witness_done)) == Record::Corrupt,
{
}

/// A bad record no witness covers is dropped and counted, never refused (a legitimate power loss tears unsynced records anywhere in the unsynced
/// tail), whatever records landed after it.
pub proof fn thm_d_a_an_uncovered_bad_wal_record_is_dropped_and_counted(ref_started: Option<u32>, witness_done: Option<u32>, t: Tally)
    requires
        !(ref_started is Some && witness_done is Some && witness_done->Some_0 > ref_started->Some_0),
    ensures
        record_spec(true, false, ref_started, witness_done) == Record::TornTail,
        tally_spec(t, Record::TornTail).torn_tails == sat_inc(t.torn_tails),
{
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
    /// Its sequence number (taken after its data landed, before its WAL entry is appended).
    pub seq: int,
    /// Its WAL record sits in a file whose rewrite (rename) was durable when it was appended: an unsynced rename can bring the old file back.
    pub swap_ok: bool,
    /// The store's manifest was given its bytes (the store may still be the only one that has them: the local file may not).
    pub published: bool,
}

#[derive(Clone, Copy)]
pub struct G {
    /// A rotated file exists.
    pub rotated: bool,
    /// Every write in the rotated file is durable.
    pub rotated_synced: bool,
    /// The manifest names the rotated file's blocks.
    pub published: bool,
    /// Directory changes made, and the count a directory fsync has covered.
    pub dir_epoch: int,
    pub dir_synced: int,
    pub fenced: bool,
    pub degraded: bool,
    /// The WAL was rewritten (renamed) and the directory fsync after it has not succeeded.
    pub swap_pending: bool,
    /// The next sequence number.
    pub next_seq: int,
    /// Every write with a smaller sequence (and not uploaded) has durable data: the highest sequence bound a FLUSH has synced the data files to.
    pub fl_hw: int,
    /// The highest `trusted_below` of a durable WAL marker: after a power loss a record below it marks its block, any other does not.
    pub marker_sync: int,
}

pub struct Vol {
    pub g: G,
    pub ws: spec_fn(int) -> W,
}

pub enum VEvent {
    /// The guest's write `w` (its descriptor's `op_flags`) arrives.
    Write { w: int, tr: Transport, op_flags: u32 },
    /// A guest FLUSH syncs the data files (and the directory), reading the sequence counter first.
    FlushData,
    /// That FLUSH appends its marker `s` and syncs the WAL, then is acknowledged: it covers the writes with a smaller sequence. Writes may land
    /// between the two.
    FlushWal { s: int },
    Rotate,
    /// The rotated file's blocks are uploaded and the manifest names them, after the sync `publish_syncs_rotated` asks for. The file stays, and
    /// the local state still names the blocks.
    Publish,
    /// The blocks are evicted and the rotated file is deleted: only once the manifest names them.
    UploadDone,
    /// A checkpoint: the snapshot is written; `dir_ok` is whether the directory fsync after its rename succeeded.
    Checkpoint { dir_ok: bool, quiet: bool, handoff: bool },
    /// Power loss: whatever the environment allows is lost.
    Crash,
    Recover,
    /// The process dies and opens the cache again in the same boot: the page cache is intact.
    Restart,
    Fence,
    Degrade,
    /// A previous release's WAL is rewritten as V2: the temp file is synced and renamed; `dir_ok` is whether the directory fsync after the rename succeeded.
    WalSwap { dir_ok: bool },
    /// The retried directory fsync after a rewrite succeeded.
    WalSwapSync,
    /// A planned handoff's freeze, after the cut: `flush_done` is whether the FLUSH that follows it (data synced, marker over every acknowledged
    /// write, WAL synced) completed. The successor then replays the WAL.
    Handoff { flush_done: bool },
}

/// Whether recovery replays the WAL record of `x` (`replay_action`): after a power loss, only below a durable marker.
pub open spec fn replayed(g: G, x: W) -> bool {
    replay_action_spec(false, x.seq, g.marker_sync, true) == Mark::Dirty
}

/// Whether the replay of a restart in the same boot marks the block of `x`.
pub open spec fn found_at_restart(g: G, x: W) -> bool {
    replay_action_spec(false, x.seq, g.marker_sync, open_trust_spec(false, true, false) == Trust::DurableOnly) == Mark::Dirty
}

pub open spec fn durable(g: G, x: W) -> bool {
    x.data_sync && x.ent_ok && x.swap_ok && ((x.wal_sync && replayed(g, x)) || x.meta)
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

pub open spec fn facts_of(g: G, tr: Transport, op_flags: u32) -> WriteFacts {
    WriteFacts {
        readonly: false,
        in_bounds: true,
        empty: false,
        fenced: g.fenced,
        degraded: g.degraded,
        ssd_over_threshold: false,
        has_new_blocks: false,
        fua: io_fua_spec(tr, op_flags),
    }
}

pub open spec fn admitted(g: G, tr: Transport, op_flags: u32) -> bool {
    admit_spec(facts_of(g, tr, op_flags)) is Write
}

pub open spec fn flush_g(g: G, p: FlushPlan) -> G {
    G { rotated_synced: g.rotated_synced || p.sync_rotated, dir_synced: if p.sync_dir { g.dir_epoch } else { g.dir_synced }, ..g }
}

/// A FLUSH's data phase on the globals: the plan's syncs, taken with the sequence counter `s` read before them.
pub open spec fn fdata_g(g: G, s: int) -> G {
    let g1 = flush_g(g, plan_of(g));
    G { fl_hw: if s > g.fl_hw { s } else { g.fl_hw }, ..g1 }
}

/// ... on one write.
pub open spec fn fdata_w(x: W, p: FlushPlan) -> W {
    if !x.live {
        x
    } else {
        W {
            data_sync: x.data_sync || (if x.loc == Loc::Active { p.sync_active } else if x.loc == Loc::Rotated { p.sync_rotated } else { false }),
            ent_ok: x.ent_ok || p.sync_dir,
            meta: x.meta || (p.sync_dir && x.meta_pend),
            ..x
        }
    }
}

/// A FLUSH's WAL phase on the globals: its marker `s` is durable with the WAL sync.
pub open spec fn fwal_g(g: G, s: int) -> G {
    G { marker_sync: if s > g.marker_sync { s } else { g.marker_sync }, ..g }
}

/// ... on one write: every entry appended so far is made durable, and the writes below `s` are covered.
pub open spec fn fwal_w(x: W, p: FlushPlan, s: int) -> W {
    if !x.live {
        x
    } else {
        W { wal_sync: x.wal_sync || (p.sync_wal && x.wal_app), covered: x.covered || x.seq < s, ..x }
    }
}

pub open spec fn ckpt_plan_of(g: G) -> DataPlan {
    checkpoint_data_plan_spec(g.rotated, g.rotated_synced)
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
        swap_ok: !g.swap_pending,
        seq: g.next_seq,
        published: false,
    }
}

pub open spec fn g_after_checkpoint_rename(g: G) -> G {
    G { dir_epoch: g.dir_epoch + 1, ..g }
}

pub open spec fn g_after_checkpoint_sync(g: G, dir_ok: bool) -> G {
    let g1 = g_after_checkpoint_rename(g);
    if dir_ok { G { dir_synced: g1.dir_epoch, ..g1 } } else { g1 }
}

/// The globals after a checkpoint: it syncs the data it names (`checkpoint_data_plan`), renames the snapshot, and a truncate takes the WAL's
/// markers with it.
pub open spec fn g_after_checkpoint(g: G, dir_ok: bool, quiet: bool, handoff: bool) -> G {
    let cp = ckpt_plan_of(g);
    let g0 = G { rotated_synced: g.rotated_synced || cp.rotated, ..g };
    let g2 = g_after_checkpoint_sync(g0, dir_ok);
    if truncates(g, dir_ok, quiet, handoff) { G { marker_sync: 0, ..g2 } } else { g2 }
}

pub open spec fn truncates(g: G, dir_ok: bool, quiet: bool, handoff: bool) -> bool {
    let g1 = g_after_checkpoint_rename(g);
    let g2 = g_after_checkpoint_sync(g, dir_ok);
    checkpoint_spec(true, g1.dir_epoch, g2.dir_synced, quiet, handoff, false) == Ckpt::Truncate
}

pub closed spec fn recover_plan_of(g: G) -> RecoverPlan {
    match recover_spec(RecoverFacts {
        flushing_exists: g.rotated, passive: false, wal_corrupt: false, wal_torn: false, trust: Trust::DurableOnly, persisted_max_seq: 0, wal_max_seq: 0,
    }) {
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
        VEvent::Write { w, tr, op_flags } => {
            let g1 = G { next_seq: g.next_seq + 1, ..g };
            if sync_after_of(admit_spec(facts_of(g, tr, op_flags))) { fwal_g(fdata_g(g1, g1.next_seq), g1.next_seq) } else { g1 }
        },
        VEvent::FlushData => fdata_g(g, g.next_seq),
        VEvent::FlushWal { s } => fwal_g(g, s),
        VEvent::Rotate => G { rotated: true, rotated_synced: false, published: false, dir_epoch: g.dir_epoch + 1, ..g },
        VEvent::Publish => G { rotated_synced: g.rotated_synced || publish_syncs_rotated_spec(g.rotated_synced), published: true, ..g },
        VEvent::UploadDone => G { rotated: false, rotated_synced: false, published: false, ..g },
        VEvent::Checkpoint { dir_ok, quiet, handoff } => g_after_checkpoint(g, dir_ok, quiet, handoff),
        VEvent::Crash => G { dir_synced: g.dir_epoch, swap_pending: false, fl_hw: 0, ..g },
        VEvent::Recover => {
            let p = recover_plan_of(g);
            G {
                rotated: g.rotated && !p.unlink_of(),
                rotated_synced: g.rotated_synced && !p.unlink_of(),
                dir_synced: if p.sync_dir_before_unlink_of() { g.dir_epoch } else { g.dir_synced },
                ..g
            }
        },
        // Claims nothing in the model (the real open's rewrite is a FLUSH of the records it keeps).
        VEvent::Restart => g,
        VEvent::Fence => G { fenced: true, ..g },
        VEvent::Degrade => G { degraded: true, ..g },
        VEvent::WalSwap { dir_ok } => G { swap_pending: !dir_ok, ..g },
        VEvent::WalSwapSync => G { swap_pending: false, ..g },
        VEvent::Handoff { flush_done } => if flush_done { fwal_g(fdata_g(g, g.next_seq), g.next_seq) } else { g },
    }
}

pub open spec fn wstep(g: G, e: VEvent, i: int, x: W) -> W {
    match e {
        VEvent::Write { w, tr, op_flags } => {
            let sa = sync_after_of(admit_spec(facts_of(g, tr, op_flags)));
            let x1 = if i == w { fresh_w(g, op_flags) } else { x };
            if sa { fwal_w(fdata_w(x1, plan_of(g)), plan_of(g), g.next_seq + 1) } else { x1 }
        },
        VEvent::FlushData => fdata_w(x, plan_of(g)),
        VEvent::FlushWal { s } => fwal_w(x, plan_of(g), s),
        VEvent::Rotate => if x.live && x.loc == Loc::Active { W { loc: Loc::Rotated, ..x } } else { x },
        VEvent::Publish => {
            if x.live && x.loc == Loc::Rotated {
                W { data_sync: x.data_sync || publish_syncs_rotated_spec(g.rotated_synced), published: true, ..x }
            } else {
                x
            }
        },
        VEvent::UploadDone => if x.live && x.loc == Loc::Rotated { W { loc: Loc::Uploaded, ..x } } else { x },
        VEvent::Checkpoint { dir_ok, quiet, handoff } => {
            if !x.live || x.loc == Loc::Uploaded {
                x
            } else {
                let cp = ckpt_plan_of(g);
                let xd = W { data_sync: x.data_sync || (if x.loc == Loc::Active { cp.active } else { cp.rotated }), ..x };
                let x1 = W { meta_pend: true, meta: xd.meta || dir_ok, ent_ok: xd.ent_ok || dir_ok, ..xd };
                if truncates(g, dir_ok, quiet, handoff) { W { wal_app: false, wal_sync: false, ..x1 } } else { x1 }
            }
        },
        VEvent::Crash => {
            if x.live && (x.loc == Loc::Uploaded || (durable(g, x) && (!x.published || x.data_sync))) {
                W { wal_app: x.wal_sync, meta_pend: x.meta, ..x }
            } else if x.live && x.published && x.data_sync {
                // Nothing durable here names it, or the local bytes that do are these: the store's stand.
                W { loc: Loc::Uploaded, ..x }
            } else {
                // Published over unsynced local bytes: whatever still names the block puts the older bytes back over the store's.
                W { live: false, ..x }
            }
        },
        VEvent::Recover => {
            let p = recover_plan_of(g);
            if !x.live || x.loc == Loc::Uploaded {
                x
            } else if x.loc == Loc::Rotated && p.copy_back_of() {
                W { loc: Loc::Active, data_sync: p.sync_data_before_unlink_of(), ent_ok: x.ent_ok || p.sync_dir_before_unlink_of(),
                    meta: x.meta || (p.sync_dir_before_unlink_of() && x.meta_pend), ..x }
            } else {
                W { ent_ok: x.ent_ok || p.sync_dir_before_unlink_of(), meta: x.meta || (p.sync_dir_before_unlink_of() && x.meta_pend), ..x }
            }
        },
        // Recovery finds a write by the snapshot, or by its WAL record replayed under the open's trust.
        VEvent::Restart => {
            if !x.live || x.loc == Loc::Uploaded || x.meta_pend || x.meta || (x.wal_app && found_at_restart(g, x)) {
                x
            } else if x.published {
                W { loc: Loc::Uploaded, ..x }
            } else {
                W { live: false, ..x }
            }
        },
        VEvent::Fence => x,
        VEvent::Degrade => x,
        // The records already there are durable in the old file or the new one; only later appends depend on the rename.
        VEvent::WalSwap { dir_ok } => x,
        VEvent::WalSwapSync => if x.live { W { swap_ok: true, ..x } } else { x },
        VEvent::Handoff { flush_done } => if flush_done { fwal_w(fdata_w(x, plan_of(g)), plan_of(g), g.next_seq) } else { x },
    }
}

pub open spec fn vstep(v: Vol, e: VEvent) -> Vol {
    Vol { g: gstep(v.g, e), ws: |i: int| wstep(v.g, e, i, (v.ws)(i)) }
}

/// Whether the event can happen: a write is performed only if its admission says so; a rotation only with no rotated file; an upload only with one.
pub open spec fn enabled(v: Vol, e: VEvent) -> bool {
    match e {
        VEvent::Write { w, tr, op_flags } => !(v.ws)(w).live && admitted(v.g, tr, op_flags) && swap_gate_spec(true, !v.g.swap_pending) == SwapGate::Append,
        VEvent::Rotate => !v.g.rotated,
        VEvent::Publish => v.g.rotated,
        VEvent::UploadDone => v.g.rotated && v.g.published,
        VEvent::FlushWal { s } => s <= v.g.fl_hw,
        VEvent::Handoff { flush_done } => freeze_spec(true, flush_done) == Freeze::Frozen,
        _ => true,
    }
}

/// The invariant of one write.
pub open spec fn inv_w(g: G, x: W) -> bool {
    &&& x.covered ==> x.live
    // The store was given it: it is never lost, and until it is the store's alone its local bytes are durable.
    &&& x.published ==> x.live && (x.loc == Loc::Uploaded || x.data_sync)
    &&& x.live ==> {
        &&& x.covered ==> (x.loc == Loc::Uploaded || durable(g, x))
        &&& x.loc != Loc::Uploaded ==> (x.wal_app || x.meta_pend || x.meta)
        &&& x.wal_sync ==> x.wal_app
        &&& (x.loc != Loc::Uploaded && x.meta_pend && !pending(g)) ==> x.meta
        &&& (x.loc != Loc::Uploaded && !pending(g)) ==> x.ent_ok
        &&& (g.rotated_synced && x.loc == Loc::Rotated) ==> x.data_sync
        &&& x.loc == Loc::Rotated ==> g.rotated
        &&& x.admitted
        &&& x.swap_ok
        // The corruption the crash harness found (H-2): a durable mark over data that never reached the disk. A mark recovery acts on (a
        // snapshot that names the block, a WAL record it replays) has durable data; every write below a FLUSH's sequence bound has.
        &&& (x.loc != Loc::Uploaded && x.meta_pend) ==> x.data_sync
        &&& (x.loc != Loc::Uploaded && x.wal_sync && replayed(g, x)) ==> x.data_sync
        &&& (x.loc != Loc::Uploaded && x.seq < g.marker_sync) ==> x.data_sync
        &&& (x.loc != Loc::Uploaded && x.seq < g.fl_hw) ==> (x.data_sync && x.ent_ok && (x.wal_app || x.meta))
        &&& 0 <= x.seq < g.next_seq
    }
}

pub open spec fn inv(v: Vol) -> bool {
    &&& v.g.dir_synced <= v.g.dir_epoch
    &&& 0 <= v.g.fl_hw <= v.g.next_seq
    &&& 0 <= v.g.marker_sync <= v.g.next_seq
    &&& forall|i: int| #[trigger] inv_w(v.g, (v.ws)(i))
}

/// A volume nothing was written to.
pub open spec fn fresh(v: Vol) -> bool {
    &&& v.g.dir_synced <= v.g.dir_epoch
    &&& 0 <= v.g.fl_hw <= v.g.next_seq
    &&& 0 <= v.g.marker_sync <= v.g.next_seq
    &&& forall|i: int| !(#[trigger] (v.ws)(i)).live && !(v.ws)(i).covered && !(v.ws)(i).published
}

pub proof fn lemma_a_fresh_volume_is_in_the_invariant(v: Vol)
    requires
        fresh(v),
    ensures
        inv(v),
{
}

#[verifier::rlimit(100)]
pub proof fn lemma_a_write_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
        e is Write,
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

#[verifier::rlimit(100)]
pub proof fn lemma_a_flush_data_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
        e is FlushData,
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

#[verifier::rlimit(100)]
pub proof fn lemma_a_flush_wal_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
        e is FlushWal,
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

#[verifier::rlimit(100)]
pub proof fn lemma_a_checkpoint_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
        e is Checkpoint,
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

#[verifier::rlimit(100)]
pub proof fn lemma_a_crash_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
        e is Crash,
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

#[verifier::rlimit(100)]
pub proof fn lemma_a_handoff_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
        e is Handoff,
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

#[verifier::rlimit(100)]
pub proof fn lemma_the_other_events_keep_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
        !(e is Write) && !(e is FlushData) && !(e is FlushWal) && !(e is Checkpoint) && !(e is Crash) && !(e is Handoff),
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

/// P.durability.a-planned-handoff-loses-nothing: after a freeze the predecessor reports (`Handoff`), every write acknowledged before it is covered
/// by a completed FLUSH, so the successor's replay finds it and so does a crash of the successor right after: it is in the recovered image of
/// any later crash and recovery. A freeze reported without its FLUSH (`mut_h4_today`) leaves acknowledged writes uncovered.
pub proof fn thm_d_a_planned_handoff_loses_nothing(v: Vol, flush_done: bool, w: int)
    requires
        inv(v),
        enabled(v, VEvent::Handoff { flush_done }),
        (v.ws)(w).live,
    ensures
        inv(vstep(v, VEvent::Handoff { flush_done })),
        (vstep(v, VEvent::Handoff { flush_done }).ws)(w).covered,
        in_image(vstep(v, VEvent::Handoff { flush_done }), w),
{
    lemma_every_event_keeps_the_invariant(v, VEvent::Handoff { flush_done });
    let n = vstep(v, VEvent::Handoff { flush_done });
    assert(inv_w(v.g, (v.ws)(w)));
    assert((n.ws)(w) == wstep(v.g, VEvent::Handoff { flush_done }, w, (v.ws)(w)));
    lemma_a_crash_and_recovery_keep_the_covered_writes(n, w);
}

pub proof fn lemma_every_event_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        inv(v),
        enabled(v, e),
    ensures
        inv(vstep(v, e)),
{
    match e {
        VEvent::Write { .. } => lemma_a_write_keeps_the_invariant(v, e),
        VEvent::FlushData => lemma_a_flush_data_keeps_the_invariant(v, e),
        VEvent::FlushWal { .. } => lemma_a_flush_wal_keeps_the_invariant(v, e),
        VEvent::Checkpoint { .. } => lemma_a_checkpoint_keeps_the_invariant(v, e),
        VEvent::Crash => lemma_a_crash_keeps_the_invariant(v, e),
        VEvent::Handoff { .. } => lemma_a_handoff_keeps_the_invariant(v, e),
        _ => lemma_the_other_events_keep_the_invariant(v, e),
    }
}

/// A sequence of events is one the volume can take: each is enabled where it happens.
pub open spec fn valid_trace(v: Vol, t: Seq<VEvent>) -> bool
    decreases t.len(),
{
    if t.len() == 0 { true } else { enabled(v, t[0]) && valid_trace(vstep(v, t[0]), t.drop_first()) }
}

pub open spec fn run(v: Vol, t: Seq<VEvent>) -> Vol
    decreases t.len(),
{
    if t.len() == 0 { v } else { run(vstep(v, t[0]), t.drop_first()) }
}

pub proof fn lemma_every_trace_keeps_the_invariant(v: Vol, t: Seq<VEvent>)
    requires
        inv(v),
        valid_trace(v, t),
    ensures
        inv(run(v, t)),
    decreases t.len(),
{
    if t.len() > 0 {
        lemma_every_event_keeps_the_invariant(v, t[0]);
        lemma_every_trace_keeps_the_invariant(vstep(v, t[0]), t.drop_first());
    }
}

/// The image recovery produces from the volume as it stands after a crash: the writes that are live once the crash has taken what the
/// environment allows and recovery has run.
pub open spec fn recovered(v: Vol) -> Vol {
    vstep(vstep(v, VEvent::Crash), VEvent::Recover)
}

/// Is write `w` in the image recovery produces from `v`.
pub open spec fn in_image(v: Vol, w: int) -> bool {
    (recovered(v).ws)(w).live
}

/// `n` crashes, each followed by a recovery.
pub open spec fn cycles(v: Vol, n: nat) -> Vol
    decreases n,
{
    if n == 0 { v } else { cycles(recovered(v), (n - 1) as nat) }
}

pub proof fn lemma_a_crash_and_recovery_keep_the_covered_writes(v: Vol, w: int)
    requires
        inv(v),
        (v.ws)(w).covered,
    ensures
        inv(recovered(v)),
        in_image(v, w),
        (recovered(v).ws)(w).covered,
{
    lemma_every_event_keeps_the_invariant(v, VEvent::Crash);
    let c = vstep(v, VEvent::Crash);
    lemma_every_event_keeps_the_invariant(c, VEvent::Recover);
    assert(inv_w(v.g, (v.ws)(w)));
    assert((c.ws)(w) == wstep(v.g, VEvent::Crash, w, (v.ws)(w)));
    assert((c.ws)(w).live && (c.ws)(w).covered);
    assert(inv_w(c.g, (c.ws)(w)));
    assert((recovered(v).ws)(w) == wstep(c.g, VEvent::Recover, w, (c.ws)(w)));
}

pub proof fn lemma_any_number_of_crashes_and_recoveries_keep_the_covered_writes(v: Vol, w: int, n: nat)
    requires
        inv(v),
        (v.ws)(w).covered,
    ensures
        inv(cycles(v, n)),
        (cycles(v, n).ws)(w).live,
        (cycles(v, n).ws)(w).covered,
    decreases n,
{
    assert(inv_w(v.g, (v.ws)(w)));
    if n > 0 {
        assert(cycles(v, n) == cycles(recovered(v), (n - 1) as nat));
        lemma_a_crash_and_recovery_keep_the_covered_writes(v, w);
        lemma_any_number_of_crashes_and_recoveries_keep_the_covered_writes(recovered(v), w, (n - 1) as nat);
    }
}

/// P.durability.a-covered-write-survives-a-crash: from a volume nothing was written to, after ANY finite sequence of writes, flushes,
/// rotations, uploads, checkpoints, fences, crashes and recoveries (a crash and a recovery are events like the others, so they repeat), a write the
/// guest was told is durable (acknowledged and then covered by an acknowledged FLUSH, or written with FUA) is in the image recovery produces
/// from the state the sequence ends in, and it is in the image after any number of further crashes and recoveries. No bound on the number of
/// writes, flushes, rotations, checkpoints or crashes.
pub proof fn thm_d_a_covered_write_survives_a_crash_and_recovery(v0: Vol, t: Seq<VEvent>, w: int)
    requires
        fresh(v0),
        valid_trace(v0, t),
        (run(v0, t).ws)(w).covered,
    ensures
        in_image(run(v0, t), w),
        forall|n: nat| (cycles(run(v0, t), n).ws)(w).live && (cycles(run(v0, t), n).ws)(w).covered,
{
    lemma_a_fresh_volume_is_in_the_invariant(v0);
    lemma_every_trace_keeps_the_invariant(v0, t);
    lemma_a_crash_and_recovery_keep_the_covered_writes(run(v0, t), w);
    assert forall|n: nat| (cycles(run(v0, t), n).ws)(w).live && (cycles(run(v0, t), n).ws)(w).covered by {
        lemma_any_number_of_crashes_and_recoveries_keep_the_covered_writes(run(v0, t), w, n);
    }
}

/// P.durability.a-published-write-is-never-lost: after ANY finite sequence of events, a write the store's manifest was given is there after a
/// power loss and recovery: the local copy that recovery puts back over the store's holds it.
pub proof fn thm_d_a_a_published_write_survives_a_crash_and_recovery(v0: Vol, t: Seq<VEvent>, w: int)
    requires
        fresh(v0),
        valid_trace(v0, t),
        (run(v0, t).ws)(w).published,
    ensures
        in_image(run(v0, t), w),
{
    lemma_a_fresh_volume_is_in_the_invariant(v0);
    lemma_every_trace_keeps_the_invariant(v0, t);
    let v = run(v0, t);
    lemma_every_event_keeps_the_invariant(v, VEvent::Crash);
    let c = vstep(v, VEvent::Crash);
    assert(inv_w(v.g, (v.ws)(w)));
    assert((c.ws)(w) == wstep(v.g, VEvent::Crash, w, (v.ws)(w)));
    assert((recovered(v).ws)(w) == wstep(c.g, VEvent::Recover, w, (c.ws)(w)));
}

/// Each FLUSH retries a pending directory fsync, so a FLUSH completes once the directory fsync has succeeded once: the plan syncs the
/// directory exactly while changes of it are unsynced, one successful sync leaves none unsynced, and the rank (the changes unsynced) falls
/// by that sync, to zero, and no FLUSH adds to it.
pub proof fn lemma_a_flush_completes_once_the_dir_fsync_succeeds(g: G)
    requires
        g.dir_synced <= g.dir_epoch,
    ensures
        pending(g) ==> plan_of(g).sync_dir,
        !pending(g) ==> !plan_of(g).sync_dir,
        !pending(flush_g(g, plan_of(g))),
        pending(g) ==> g.dir_epoch - flush_g(g, plan_of(g)).dir_synced < g.dir_epoch - g.dir_synced,
        flush_g(g, plan_of(g)).dir_epoch == g.dir_epoch,
{
}

/// A WAL with a covered bad record is never opened over: recovery refuses.
pub proof fn thm_d_a_recovery_refuses_a_corrupt_wal(f: RecoverFacts)
    requires
        f.wal_corrupt,
    ensures
        recover_spec(f) == Recover::Refuse,
{
}

/// P.durability.a-restart-loses-nothing: a daemon restart while the machine keeps running keeps every write not yet lost, flushed or not, so the
/// FLUSH the guest sends next covers every write it was told succeeded.
pub proof fn thm_d_a_restart_in_the_same_boot_loses_nothing(v: Vol, w: int)
    requires
        inv(v),
        (v.ws)(w).live,
    ensures
        inv(vstep(v, VEvent::Restart)),
        (vstep(v, VEvent::Restart).ws)(w) == (v.ws)(w),
{
    lemma_every_event_keeps_the_invariant(v, VEvent::Restart);
    assert(inv_w(v.g, (v.ws)(w)));
}

/// The refusal of a fenced or degraded export is complete in the model: no write is admitted after the fence or the degrade.
pub proof fn thm_w_no_write_is_acknowledged_on_a_fenced_or_degraded_export(v: Vol, w: int, tr: Transport, op_flags: u32)
    requires
        inv(v),
        v.g.fenced || v.g.degraded,
    ensures
        !enabled(v, VEvent::Write { w, tr, op_flags }),
{
}

} // verus!

impl Default for SyncLatch {
    fn default() -> Self {
        SyncLatch::new()
    }
}

impl Default for GroupState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Red under `mut_publish_before_sync`.
    #[test]
    fn an_unsynced_rotated_file_is_synced_before_it_is_published() {
        assert!(publish_syncs_rotated(false));
        assert!(!publish_syncs_rotated(true), "once");
    }

    /// Red under `mut_latched_cut_reported`.
    #[test]
    fn a_latched_cache_reports_no_snapshot() {
        assert!(!cut_reportable(true));
        assert!(cut_reportable(false));
    }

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
        for tr in [Transport::UserCopy, Transport::NeedGetData, Transport::ZeroCopy] {
            assert_eq!(decode_io(tr, write_op | UBLK_IO_F_FUA), Io { op: 1, fua: true }, "{tr:?}");
            assert_eq!(decode_io(tr, write_op), Io { op: 1, fua: false }, "{tr:?}");
            assert_eq!(decode_io(tr, 0xdead_0000 | 0x0003 | UBLK_IO_F_FUA).op, 3);
        }
        assert_eq!(transport_of(true, true), Transport::ZeroCopy);
        assert_eq!(transport_of(false, true), Transport::UserCopy);
        assert_eq!(transport_of(false, false), Transport::NeedGetData);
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
        assert_eq!(checkpoint_verdict(true, 5, 4, true, false, false), Ckpt::KeepWal);
        assert_eq!(checkpoint_verdict(true, 5, 5, true, false, false), Ckpt::Truncate);
        assert_eq!(checkpoint_verdict(true, 5, 5, true, false, true), Ckpt::KeepWal);
        assert_eq!(checkpoint_verdict(true, 5, 6, true, false, false), Ckpt::Truncate);
        assert_eq!(checkpoint_verdict(true, 5, 5, false, false, false), Ckpt::KeepWal);
        assert_eq!(checkpoint_verdict(true, 5, 5, true, true, false), Ckpt::KeepWal);
        assert_eq!(checkpoint_verdict(false, 5, 5, true, false, false), Ckpt::KeepWal);
    }

    fn rfacts() -> RecoverFacts {
        RecoverFacts {
            flushing_exists: true, passive: false, wal_corrupt: false, wal_torn: false, trust: Trust::DurableOnly, persisted_max_seq: 10, wal_max_seq: 12,
        }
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

    /// Red under `mut_d5_today` (origin/main skips any bad record and counts nothing) and `mut_d5b_today` (a record no completed sync covered
    /// makes replay refuse, so a legitimate power loss refuses to open).
    #[test]
    fn replay_refuses_a_bad_record_a_completed_sync_covered_and_drops_and_counts_the_rest() {
        assert_eq!(recover_plan(RecoverFacts { wal_corrupt: true, ..rfacts() }), Recover::Refuse);
        let t0 = Tally::default();
        // Covered: the first intact record after it began with 3 syncs started, a later one saw 4 completed.
        let j = wal_record_verdict(true, false, Some(3), Some(4), t0);
        assert_eq!((j.record, j.tally), (Record::Corrupt, Tally { torn_tails: 0, corrupt: 1 }));
        // Uncovered: later records landed but no sync completed after the first of them was appended.
        for (s, d) in [(3, 3), (3, 2), (0, 0)] {
            let j = wal_record_verdict(true, false, Some(s), Some(d), t0);
            assert_eq!((j.record, j.tally), (Record::TornTail, Tally { torn_tails: 1, corrupt: 0 }), "{s} {d}");
        }
        // Nothing after it, or nothing intact after it.
        let j = wal_record_verdict(true, false, None, None, t0);
        assert_eq!((j.record, j.tally), (Record::TornTail, Tally { torn_tails: 1, corrupt: 0 }));
        // A short record is the torn tail.
        let j = wal_record_verdict(false, false, None, None, Tally { torn_tails: 4, corrupt: 0 });
        assert_eq!((j.record, j.tally), (Record::TornTail, Tally { torn_tails: 5, corrupt: 0 }));
        let j = wal_record_verdict(true, true, Some(3), Some(9), t0);
        assert_eq!((j.record, j.tally), (Record::Accept, t0));
    }

    /// Red under `mut_d5c_today`: a WAL with no V2 header is a previous release's and is read, not withheld.
    #[test]
    fn a_wal_without_the_v2_header_is_read_as_v1() {
        assert_eq!(wal_format(0, false), WalFormat::V2);
        assert_eq!(wal_format(8, true), WalFormat::V2);
        assert_eq!(wal_format(100, false), WalFormat::V1);
        assert_eq!(wal_format(5, false), WalFormat::V1);
    }

    /// Red under `mut_d5d_today`: an append through a rewritten WAL waits for the rename's directory fsync.
    #[test]
    fn no_append_is_acknowledged_through_a_rewritten_wal_before_its_rename_is_durable() {
        assert_eq!(wal_append_gate(true, false), SwapGate::SyncDirFirst);
        assert_eq!(wal_append_gate(true, true), SwapGate::Append);
        assert_eq!(wal_append_gate(false, false), SwapGate::Append);
        assert_eq!(wal_append_gate(false, true), SwapGate::Append);
    }

    /// Red under `mut_h2_today`: after a power loss a record no durable marker covers marks no block.
    #[test]
    fn after_a_power_loss_a_record_marks_its_block_only_below_a_durable_marker() {
        assert_eq!(replay_action(false, 3, 4, true), Mark::Dirty);
        assert_eq!(replay_action(false, 4, 4, true), Mark::Skip);
        assert_eq!(replay_action(false, 9, 0, true), Mark::Skip);
        assert_eq!(replay_action(false, 9, 0, false), Mark::Dirty);
        assert_eq!(replay_action(true, 1, 9, true), Mark::Skip);
        assert_eq!(flush_marker(5, 4), Some(5));
        assert_eq!(flush_marker(4, 4), None);
    }

    /// Red under `mut_d9_today`: a checkpoint syncs the data it names.
    #[test]
    fn a_checkpoint_syncs_the_active_file_and_the_rotated_file_once() {
        assert_eq!(checkpoint_data_plan(false, false), DataPlan { active: true, rotated: false });
        assert_eq!(checkpoint_data_plan(true, false), DataPlan { active: true, rotated: true });
        assert_eq!(checkpoint_data_plan(true, true), DataPlan { active: true, rotated: false });
    }

    /// Red under `mut_h4_today`: a handoff is reported frozen only after the FLUSH that covers every acknowledged write.
    #[test]
    fn a_handoff_is_frozen_only_after_its_flush() {
        assert_eq!(freeze_verdict(true, true), Freeze::Frozen);
        assert_eq!(freeze_verdict(true, false), Freeze::Abort);
        assert_eq!(freeze_verdict(false, true), Freeze::Abort);
    }

    /// Red under `mut_d_gc_running_covers`, `mut_d_gc_start_while_running`, `mut_d_gc_end_forgets_ok`, `mut_d_gc_end_keeps_running`.
    #[test]
    fn group_commit_answers_a_caller_with_a_flush_that_began_after_it() {
        let mut g = GroupState::new();
        // Flush 1 runs when a caller arrives: it needs flush 2, and flush 1's success is no answer.
        assert_eq!(g.start(), Some(1));
        let need = g.arrive();
        assert_eq!(need, 2);
        assert_eq!(g.verdict(need), Group::Wait);
        assert_eq!(g.start(), None, "one flush at a time");
        g.end(true);
        assert_eq!(g.verdict(1), Group::Done);
        assert_eq!(g.verdict(need), Group::Lead, "flush 1 began before the caller");
        assert_eq!(g.start(), Some(2));
        g.end(false);
        assert_eq!(g.verdict(need), Group::Failed);
        // A later success answers a caller whose own flush failed.
        assert_eq!(g.start(), Some(3));
        g.end(true);
        assert_eq!(g.verdict(need), Group::Done);
        assert_eq!(g.arrive(), 4);
        assert_eq!(g.verdict(4), Group::Lead);
        assert_eq!(g.started(), 3);
    }

    /// Red under `mut_d_ack_ignores_sync`: a write that owes a sync is acknowledged though the sync failed.
    #[test]
    fn a_failed_sync_never_acknowledges_the_writes_that_waited_for_it() {
        assert_eq!(owed_ack(4096, true), 4096);
        assert_eq!(owed_ack(4096, false), -5);
        assert_eq!(owed_ack(-5, true), -5);
        assert_eq!(owed_ack(-28, false), -28);
    }

    /// Red under `mut_restart_is_power_loss` and `mut_restart_forgets_failed_sync`.
    #[test]
    fn an_open_trusts_the_page_cache_exactly_while_the_machine_kept_running() {
        assert_eq!(open_trust(false, true, false), Trust::PageCache);
        assert_eq!(open_trust(false, false, false), Trust::DurableOnly);
        assert_eq!(open_trust(false, false, true), Trust::DurableOnly);
        assert_eq!(open_trust(false, true, true), Trust::PageCacheSyncFailed);
        assert_eq!(open_trust(true, false, false), Trust::PageCache);
        assert_eq!(open_trust(true, false, true), Trust::PageCacheSyncFailed, "a successor honours the mark");
        assert!(SyncLatch::reopened(Trust::PageCacheSyncFailed).failed());
        assert!(!SyncLatch::reopened(Trust::PageCache).failed() && !SyncLatch::reopened(Trust::DurableOnly).failed());
    }

    /// Red under `mut_takeover_never_looks`.
    #[test]
    fn a_takeover_latches_on_a_mark_or_a_dropped_record() {
        for (marked, had, has, latched) in [(true, true, true, true), (false, true, false, true), (false, true, true, false), (false, false, false, false)] {
            let mut latch = SyncLatch::new();
            latch.look_again(marked, had, has);
            assert_eq!(latch.failed(), latched, "{marked} {had} {has}");
        }
    }

    /// Red under `mut_failed_sync_forgotten`.
    #[test]
    fn a_latch_stays_set_after_a_failed_sync() {
        let mut latch = SyncLatch::new();
        latch.record(true);
        assert!(!latch.failed());
        latch.record(false);
        latch.record(true);
        assert!(latch.failed());
    }

    #[test]
    fn a_record_that_lost_a_failed_sync_mark_is_dropped_and_not_written_again() {
        assert!(record_is_dropped(true, false), "a failed sync that could not be marked");
        assert!(!record_is_dropped(true, true));
        assert!(!record_is_dropped(false, false));
        assert!(record_open_due(false));
        assert!(!record_open_due(true));
    }

    /// Red under `mut_latched_open_rewrites_wal`.
    #[test]
    fn an_open_after_a_failed_sync_claims_nothing_and_refuses_a_torn_record() {
        let failed = RecoverFacts { trust: Trust::PageCacheSyncFailed, ..rfacts() };
        let Recover::Go(p) = recover_plan(failed) else { panic!("refused") };
        assert!(!p.rewrite_wal && p.copy_back);
        assert_eq!(recover_plan(RecoverFacts { wal_torn: true, ..failed }), Recover::Refuse);
        for trust in [Trust::PageCache, Trust::DurableOnly] {
            assert!(matches!(recover_plan(RecoverFacts { trust, wal_torn: true, ..rfacts() }), Recover::Go(p) if p.rewrite_wal));
        }
    }

    #[test]
    fn the_replay_floor_starts_at_a_rotation_below_the_snapshot() {
        assert_eq!(replay_floor(100, 40), 40);
        assert_eq!(replay_floor(100, 0), 100);
        assert_eq!(replay_floor(100, 100), 100);
        assert_eq!(replay_floor(100, 150), 100);
    }
}
