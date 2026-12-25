//! The flushing file's lifecycle and the integrity of what a clean read returns: the decisions `WriteCache` (`glidefs/src/block/write_cache/
//! {flush,init}.rs`), `Wal::replay` (`wal.rs`) and the cold read path (`read.rs`) take, as pure functions proven with Verus.
//!
//! The flush rotates the active file to the flushing file (the only copy of a claimed block's bytes until the store has them), uploads, puts the
//! manifest, evicts, checkpoints the block states to `.meta`, and only then drops the flushing file. Recovery reads `.meta`: a block it lists as
//! SYNCING or DIRTY is flushed again from whichever file holds its bytes, and a block it lists as clear is read from the store.
//!
//! * [`unlink_verdict`]: may the flushing file be unlinked? Only when no block is SYNCING (its bytes are only in the file) and every eviction
//!   is in the `.meta` on disk (otherwise recovery re-flushes the evicted block from a file that is gone: zeros over the store's data). Every
//!   unlink of the file, on every path, executes this verdict.
//! * [`skipped_block`]: a block a flush skipped goes back to DIRTY only once its bytes are in the active file, never with the flushing file
//!   absent.
//! * [`handback_records`]: a block given back from the flushing file (SYNCING to DIRTY with no guest write: a failed flush, a skipped block)
//!   is logged. Its bytes are now in the active file, later writes find it DIRTY and log nothing, and recovery reads a block with no record
//!   newer than the rotation from the flushing file, over every one of those writes.
//! * [`absent_flushing`]: what a missing flushing file means for a block the map says is SYNCING: evicted only if the `.meta` on disk shows the
//!   eviction checkpointed; otherwise DIRTY. Absence alone never means "done".
//! * [`wal_open_verdict`], [`replay_read_verdict`], [`fresh_open_verdict`]: recovery fails closed. A WAL that cannot be opened or read is a typed
//!   refusal and stays on disk; a fresh cache refuses a directory holding an earlier export's unflushed state.
//! * [`clean_read_verdict`]: bytes from the clean cache are served only when they hash to the key they were stored under.
//!
//! The model ([`Fl`], [`fstep`]) composes the flush's steps over every block (no bound): Write, Rotate, Sync, Evict, Requeue, Snapshot and Commit
//! of a checkpoint, SyncData, Unlink, and the crash that loses memory (and any byte not synced, E-fsync) and may undo an unlink (E-dir-fsync) and
//! the recovery that follows. [`inv_a1`], [`inv_a2`], [`inv_b`], [`inv_c`], [`inv_s`], [`inv_w`], [`inv_q`] are its inductive invariants (`inv`); [`thm_f_every_block_is_recoverable`] is the theorem, over every finite sequence of events with crashes and recoveries.
//! The guest's write logs a record only when it finds its block not DIRTY (`write_order::append_needed_spec`), a give-back logs one when
//! [`handback_records`] says so, and recovery takes each block from the file [`recopy_verdict`] names, over the block's newest believed record,
//! the `.meta` and the rotation boundary. So the theorem proves the source recovery picks, not only that some file holds the bytes.
//! Assumed, not proven here: every `Write` is covered (acknowledged and then FLUSHed or FUA, `durability`'s theorem: its bytes, its block's
//! newest record and every earlier directory change are durable); the rotated file's bytes are synced with the guest's FLUSH
//! (`durability::flush_plan`); a give-back's record is believed after a power loss only once a data sync covers its copy (`durability`'s
//! marker); the rotation boundary (`.rotation`) is written and synced before the rename.
//! Not modelled: CLEAN blocks (a claimed `NOT_PRESENT` block mid-materialization; the write buffer carries none across a rotation); an append
//! that fails (`write_order`'s standing obligation).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): the behaviour of origin/main for each suspect.
//! `mut_f2_today` (the file is unlinked with evictions not yet in the `.meta`), `mut_f3_today` (unlinked with blocks stranded SYNCING),
//! `mut_f6_today` (an unreadable WAL is removed and recreated), `mut_f10_today` (an I/O error mid-WAL is a torn tail), `mut_f11_today` (a skipped
//! block with no flushing file is re-dirtied), `mut_f12_today` (a fresh cache ignores an earlier export's unflushed state), `mut_f14_today`
//! (an absent flushing file evicts every SYNCING block), `mut_f15_today` (clean-cache bytes are served without a hash check), `mut_f16_today`
//! (the file is unlinked with a copy from it not yet synced), `mut_f17_today` (recovery ignores the WAL's marks), `mut_f18_today` (recovery
//! copies over a write after the rotation), `mut_f19_today` (recovery treats every WAL-listed block as written after the rotation), `mut_handback_unlogged` (a block is given back with no record),
//! `mut_copy_back_syncing_only` (the handoff successor's pick: only SYNCING blocks are copied back).

#[cfg(verus_only)]
use crate::flush_kernel::{step_spec, Event};
#[cfg(verus_only)]
use crate::write_order::append_needed_spec;
use crate::flush_kernel::Phase;
use vstd::prelude::*;

verus! {

// ---------------------------------------------------------------------------------------------------------------------------------
// The unlink decision
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unlink {
    /// Nothing needs the file: unlink it.
    Unlink,
    /// A block is SYNCING: its bytes are only in the file.
    KeepStranded,
    /// An eviction is not yet in the `.meta` on disk: recovery would need the file.
    KeepUncheckpointed,
    /// A block was copied from the file to the active file and that copy is not yet synced: the file still holds the durable bytes.
    KeepUnsynced,
}

/// `syncing`: blocks in SYNCING (`syncing_block_count`). `evicted`: evictions so far (`evicted_epoch`). `checkpointed`: the evictions the last
/// durable `.meta` covers (`checkpointed_epoch`: the eviction count read before that checkpoint's snapshot). `copied`: copies from the flushing
/// file to the active file so far (`copied_epoch`: a failed flush's give-back, recovery's copy-back). `synced`: the copies the last data-file sync
/// covers (`synced_epoch`: the copy count read before that `fsync`).
#[cfg(not(any(feature = "mut_f2_today", feature = "mut_f3_today", feature = "mut_f16_today")))]
pub open spec fn unlink_spec(syncing: u64, evicted: u64, checkpointed: u64, copied: u64, synced: u64) -> Unlink {
    if syncing > 0 {
        Unlink::KeepStranded
    } else if checkpointed < evicted {
        Unlink::KeepUncheckpointed
    } else if synced < copied {
        Unlink::KeepUnsynced
    } else {
        Unlink::Unlink
    }
}

/// Today's `flush.rs:1048-1073` (a file no rotation owns is unlinked) and `:1719-1735` (the flags are cleared whether or not the checkpoint
/// succeeded): the checkpoint is never asked.
#[cfg(feature = "mut_f2_today")]
pub open spec fn unlink_spec(syncing: u64, evicted: u64, checkpointed: u64, copied: u64, synced: u64) -> Unlink {
    if syncing > 0 { Unlink::KeepStranded } else if synced < copied { Unlink::KeepUnsynced } else { Unlink::Unlink }
}

/// Today's `flush.rs:1814-1823` (`sync_manifest` unlinks after its own checkpoint): stranded blocks are never asked.
#[cfg(feature = "mut_f3_today")]
pub open spec fn unlink_spec(syncing: u64, evicted: u64, checkpointed: u64, copied: u64, synced: u64) -> Unlink {
    if checkpointed < evicted { Unlink::KeepUncheckpointed } else if synced < copied { Unlink::KeepUnsynced } else { Unlink::Unlink }
}

/// Today's `init.rs:262-292` (recovery's copy-back unlinks the flushing file with nothing synced) and `flush.rs:1230` (the failed-flush
/// give-back unlinks it after an unsynced copy): the copies are never asked about.
#[cfg(feature = "mut_f16_today")]
pub open spec fn unlink_spec(syncing: u64, evicted: u64, checkpointed: u64, copied: u64, synced: u64) -> Unlink {
    if syncing > 0 {
        Unlink::KeepStranded
    } else if checkpointed < evicted {
        Unlink::KeepUncheckpointed
    } else {
        Unlink::Unlink
    }
}

pub fn unlink_verdict(syncing: u64, evicted: u64, checkpointed: u64, copied: u64, synced: u64) -> (r: Unlink)
    ensures
        r == unlink_spec(syncing, evicted, checkpointed, copied, synced),
{
    if cfg!(feature = "mut_f2_today") {
        return if syncing > 0 { Unlink::KeepStranded } else if synced < copied { Unlink::KeepUnsynced } else { Unlink::Unlink };
    }
    if cfg!(feature = "mut_f3_today") {
        return if checkpointed < evicted { Unlink::KeepUncheckpointed } else if synced < copied { Unlink::KeepUnsynced } else { Unlink::Unlink };
    }
    if cfg!(feature = "mut_f16_today") {
        return if syncing > 0 { Unlink::KeepStranded } else if checkpointed < evicted { Unlink::KeepUncheckpointed } else { Unlink::Unlink };
    }
    if syncing > 0 {
        Unlink::KeepStranded
    } else if checkpointed < evicted {
        Unlink::KeepUncheckpointed
    } else if synced < copied {
        Unlink::KeepUnsynced
    } else {
        Unlink::Unlink
    }
}

#[cfg(not(feature = "mut_rotated_closed_while_kept"))]
pub open spec fn close_rotated_spec(v: Unlink) -> bool {
    v == Unlink::Unlink
}

/// Before the fix: the handle went with the rotation, while the file stayed for recovery.
#[cfg(feature = "mut_rotated_closed_while_kept")]
pub open spec fn close_rotated_spec(v: Unlink) -> bool {
    v != Unlink::KeepStranded
}

/// Whether retiring lets go of the rotated file's handle. The row's text: the handle is let go only when the file is to be unlinked. A FLUSH
/// syncs the rotated file through it (`durability::flush_plan`'s `rotated_exists`), and recovery copies acknowledged writes out of any file
/// left at the path, so a kept file that had no handle would be read after a power cut without ever having been synced.
/// Liveness partner (completeness): a file that is to be unlinked is closed.
pub fn close_rotated(v: Unlink) -> (r: bool)
    ensures
        r == close_rotated_spec(v),
        r <==> v == Unlink::Unlink,
{
    if cfg!(feature = "mut_rotated_closed_while_kept") {
        return !matches!(v, Unlink::KeepStranded);
    }
    matches!(v, Unlink::Unlink)
}

pub open spec fn rotation_stuck_spec(sync_failed: bool, v: Unlink) -> bool {
    sync_failed && v != Unlink::Unlink && !cfg!(feature = "mut_stuck_drain_retries")
}

/// Whether no later pass can ever retire a flushing file whose verdict is `v`, so a pass it blocked is not one to retry. The row's text: after a
/// failed local sync no checkpoint lands and no sync succeeds (`durability::SyncLatch`), so a file that is kept is kept until the cache is
/// opened again: an eviction never reaches the `.meta`, a copy is never synced, and a stranded block, whose copy back ends in a sync, is never
/// given back.
/// Liveness partner (completeness): with no failed sync, or with a file that only has to be unlinked (the unlink is tried again), a drain goes on.
pub fn rotation_stuck(sync_failed: bool, v: Unlink) -> (r: bool)
    ensures
        r == rotation_stuck_spec(sync_failed, v),
        r <==> sync_failed && v != Unlink::Unlink,
{
    if cfg!(feature = "mut_stuck_drain_retries") {
        return false;
    }
    sync_failed && !matches!(v, Unlink::Unlink)
}

/// F-liveness (stranded), under FA-flushing-file-readable (a readable flushing file is eventually read: each flush cycle reopens the file and
/// retries the copy; the rank is the number of blocks SYNCING, which each successful copy lowers by one): once the stranded blocks are given back,
/// every eviction is checkpointed and every copy synced, the file is unlinked.
pub proof fn lemma_f_stranded_blocks_given_back_release_the_file(evicted: u64, checkpointed: u64, copied: u64, synced: u64)
    requires
        checkpointed >= evicted,
        synced >= copied,
    ensures
        unlink_spec(0, evicted, checkpointed, copied, synced) == Unlink::Unlink,
{
}

/// F-liveness (uncheckpointed / unsynced), under FA-checkpoint-and-fsync-eventually-succeed (the flush retries the checkpoint, and `retire` retries
/// the data-file sync, before it refuses a cycle): a checkpoint whose snapshot began after the last eviction (`started >= evicted`) and a sync that
/// began after the last copy (`sync_started >= copied`) release the file.
pub proof fn lemma_f_a_checkpoint_and_a_sync_after_the_last_change_release_the_file(evicted: u64, started: u64, copied: u64, sync_started: u64)
    requires
        started >= evicted,
        sync_started >= copied,
    ensures
        unlink_spec(0, evicted, started, copied, sync_started) == Unlink::Unlink,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// What recovery makes of a block
// ---------------------------------------------------------------------------------------------------------------------------------

/// A phase `.meta` lists as needing a flush: recovery flushes such a block again.
pub open spec fn stale(p: Phase) -> bool {
    p == Phase::Syncing || p == Phase::Dirty
}

/// The phase recovery gives a block: DIRTY when the `.meta` lists it SYNCING or DIRTY, or the WAL names a write to it after that `.meta`
/// (`marked`); NOT_PRESENT otherwise (a CLEAN block's pwrite may not have landed, so it reads the store).
#[cfg(not(feature = "mut_f17_today"))]
pub open spec fn recovered_spec(meta: Phase, marked: bool) -> Phase {
    if stale(meta) || marked { Phase::Dirty } else { Phase::NotPresent }
}

/// Mutation (`mut_f17_today`): the WAL's marks are ignored, so a write acknowledged after the last `.meta` is read from the store.
#[cfg(feature = "mut_f17_today")]
pub open spec fn recovered_spec(meta: Phase, marked: bool) -> Phase {
    if stale(meta) { Phase::Dirty } else { Phase::NotPresent }
}

pub fn recovered_phase(meta: Phase, marked: bool) -> (r: Phase)
    ensures
        r == recovered_spec(meta, marked),
{
    match meta {
        Phase::Syncing | Phase::Dirty => Phase::Dirty,
        Phase::NotPresent | Phase::Clean => if marked && !cfg!(feature = "mut_f17_today") { Phase::Dirty } else { Phase::NotPresent },
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The model: every block, every sequence of events, crashes and recoveries included
// ---------------------------------------------------------------------------------------------------------------------------------

/// The write cache of one volume, blocks indexed by any integer. A block's "latest bytes" are what the guest last wrote (acknowledged and covered
/// by a FLUSH or FUA: `durability`'s theorem). `av` is the file as the kernel's page cache shows it; `ad` is what survives a power loss (E-fsync:
/// only a synced byte does). In-memory state (`phase`, the counters) is lost by a crash; on-disk state (`meta`, the files, `ad`, `ff`) is not.
pub struct Fl {
    /// The in-memory phase (meaningful while `up`).
    pub phase: spec_fn(int) -> Phase,
    /// The phase the `.meta` on disk lists.
    pub meta: spec_fn(int) -> Phase,
    /// The phases the checkpoint in progress snapshotted (it commits them to `meta`).
    pub snap: spec_fn(int) -> Phase,
    /// The active file holds the block's latest bytes, in the page cache / durably.
    pub av: spec_fn(int) -> bool,
    pub ad: spec_fn(int) -> bool,
    /// The flushing file holds the block's latest bytes (durably: the rotated file is synced with the guest's FLUSH).
    pub ff: spec_fn(int) -> bool,
    /// The manifest in the store names the block's latest content.
    pub store: spec_fn(int) -> bool,
    /// The sequence of the block's newest WAL record that a power loss leaves believed (0: none).
    pub wseq: spec_fn(int) -> int,
    /// The sequence of the newest record appended for the block (a give-back's is not believed until a sync covers it).
    pub wrec: spec_fn(int) -> int,
    /// The sequence of the newest write that was in the active file at the last rotation (the `.rotation` marker).
    pub boundary: int,
    /// Recovery copied from the flushing file and has not yet unlinked it: no write is served.
    pub recovering: bool,
    /// The flushing file's unlink is not yet covered by a directory fsync: a power loss may undo it.
    pub unlinking: bool,
    /// The flushing file exists on disk.
    pub has_f: bool,
    /// The cache is running (not crashed).
    pub up: bool,
    /// Evictions so far (SYNCING to NOT_PRESENT).
    pub evicted: u64,
    /// `evicted` when the checkpoint in progress took its snapshot.
    pub snap_epoch: u64,
    /// The evictions the `.meta` on disk covers.
    pub ckpt: u64,
    /// Copies from the flushing file to the active file so far; the copies the last data-file sync covers.
    pub copied: u64,
    pub synced: u64,
    /// The newest WAL sequence; the sequence the checkpoint in progress covers; the sequence the `.meta` on disk covers (WAL entries above it are
    /// replayed as DIRTY).
    pub seq: int,
    pub snap_seq: int,
    pub meta_seq: int,
}

pub enum FEvent {
    /// The guest's write to block `b` is acknowledged and covered.
    Write { b: int },
    /// A flush rotates: the active file becomes the flushing file, every DIRTY block is claimed.
    Rotate,
    /// The manifest naming the claimed block's content is in the store.
    Sync { b: int },
    Evict { b: int, covered: bool },
    /// A failed flush copies the block's bytes from the flushing file to the active file and gives it back.
    Requeue { b: int },
    /// A checkpoint takes its snapshot of the block states and syncs the data file.
    Snapshot,
    /// The checkpoint's `.meta` is durable.
    Commit,
    /// The active file is synced (`fsync`).
    SyncData,
    /// The flushing file is unlinked; `syncing` is the block counter.
    Unlink { syncing: u64 },
    /// Power loss: memory is gone; an unlink not yet durable may be undone (`resurrect`: E-dir-fsync does not hold for it).
    Crash { resurrect: bool },
    /// Recovery: the `.meta` and the WAL give each block its phase, and a block `recopy_spec` sends to the flushing file is copied from it (the
    /// copy is not synced). `kept`: the blocks whose records at or below the `.meta`'s sequence the WAL still holds (no checkpoint truncated it).
    Recover { kept: spec_fn(int) -> bool },
}

pub open spec fn none_syncing(f: Fl) -> bool {
    forall|b: int| #[trigger] (f.phase)(b) != Phase::Syncing
}

/// `syncing_block_count == 0` exactly when no block is SYNCING (`block_counters`, proven there; the same link `flush_kernel::counts_match` states).
pub open spec fn counts_match(f: Fl, syncing: u64) -> bool {
    syncing == 0 <==> none_syncing(f)
}

/// The WAL names a write to the block that the `.meta` on disk does not cover.
pub open spec fn marked(f: Fl, b: int) -> bool {
    (f.wseq)(b) > f.meta_seq
}

/// Recovery flushes the block again.
pub open spec fn needs(f: Fl, b: int) -> bool {
    recovered_spec((f.meta)(b), marked(f, b)) == Phase::Dirty
}

/// The record a give-back of block `b` in phase `p` leaves as its newest.
pub open spec fn handback_record(f: Fl, b: int, p: Phase) -> int {
    if handback_records_spec(p) { f.seq + 1 } else { (f.wrec)(b) }
}

/// The record a guest write leaves as its block's newest: a new one unless the block is already DIRTY (`write_order::append_needed_spec`, with
/// no obligation standing).
pub open spec fn write_record(f: Fl, b: int) -> int {
    if append_needed_spec((f.phase)(b) != Phase::Dirty, 0) { f.seq + 1 } else { (f.wrec)(b) }
}

/// Recovery's choice for a block it flushes again, over the newest record `latest` it replayed for it.
pub open spec fn source(f: Fl, b: int, latest: Option<u64>) -> Recopy {
    recopy_spec(recovered_spec((f.meta)(b), marked(f, b)), latest, (f.meta)(b), f.meta_seq as u64, f.boundary as u64)
}

/// The newest record recovery sees: the WAL holds every record past the `.meta`, and an older one only if `kept`.
pub open spec fn latest(f: Fl, b: int, kept: bool) -> Option<u64> {
    if (f.wseq)(b) > 0 && (marked(f, b) || kept) { Some((f.wseq)(b) as u64) } else { None }
}

/// Recovery copies the block from the flushing file.
pub open spec fn copies(f: Fl, b: int, kept: bool) -> bool {
    needs(f, b) && f.has_f && source(f, b, latest(f, b, kept)) == Recopy::CopyFromFlushing
}

/// The file the choice `s` names has the block's latest bytes.
pub open spec fn holds(f: Fl, b: int, s: Recopy) -> bool {
    match s {
        Recopy::CopyFromFlushing => (f.ff)(b),
        Recopy::KeepActive => (f.ad)(b),
        Recopy::Skip => false,
    }
}

/// Whatever the WAL still holds, the file recovery takes the block from has its latest bytes.
pub open spec fn right_source(f: Fl, b: int) -> bool {
    holds(f, b, source(f, b, latest(f, b, true))) && holds(f, b, source(f, b, latest(f, b, false)))
}

pub open spec fn enabled(f: Fl, e: FEvent) -> bool {
    match e {
        FEvent::Crash { resurrect } => resurrect ==> !f.has_f && f.unlinking,
        FEvent::Recover { kept } => !f.up,
        _ => f.up && match e {
            // No write is served between recovery's copy-back and its unlink (`init`, `recover_pending_flush_file`). 2^64 records are
            // unreachable.
            FEvent::Write { b } => !f.recovering && f.seq < u64::MAX,
            FEvent::Rotate => !f.has_f && f.synced >= f.copied,
            FEvent::Sync { b } => (f.phase)(b) == Phase::Syncing,
            // An eviction names `covered` only when the store holds the claimed content. (2^64 evictions or copies are unreachable.)
            FEvent::Evict { b, covered } => (covered ==> (f.store)(b)) && f.evicted < u64::MAX,
            // The copy can only read what the flushing file holds.
            FEvent::Requeue { b } => ((f.phase)(b) == Phase::Syncing ==> (f.has_f && (f.ff)(b))) && f.copied < u64::MAX && f.seq < u64::MAX,
            FEvent::Unlink { syncing } => f.has_f && counts_match(f, syncing)
                && unlink_spec(syncing, f.evicted, f.ckpt, f.copied, f.synced) == Unlink::Unlink,
            _ => true,
        },
    }
}

pub open spec fn fstep(f: Fl, e: FEvent) -> Fl {
    match e {
        FEvent::Write { b } => Fl {
            phase: |i: int| if i == b { step_spec((f.phase)(i), Event::Write) } else { (f.phase)(i) },
            av: |i: int| if i == b { true } else { (f.av)(i) },
            ad: |i: int| if i == b { true } else { (f.ad)(i) },
            ff: |i: int| if i == b { false } else { (f.ff)(i) },
            store: |i: int| if i == b { false } else { (f.store)(i) },
            wrec: |i: int| if i == b { write_record(f, b) } else { (f.wrec)(i) },
            wseq: |i: int| if i == b { write_record(f, b) } else { (f.wseq)(i) },
            seq: f.seq + 1,
            unlinking: false,
            ..f
        },
        FEvent::Rotate => Fl {
            phase: |i: int| step_spec((f.phase)(i), Event::Claim),
            ff: |i: int| (f.ad)(i),
            av: |i: int| false,
            ad: |i: int| false,
            has_f: true,
            boundary: f.seq,
            recovering: false,
            unlinking: false,
            ..f
        },
        FEvent::Sync { b } => Fl { store: |i: int| if i == b { true } else { (f.store)(i) }, ..f },
        FEvent::Evict { b, covered } => {
            let p = (f.phase)(b);
            Fl {
                phase: |i: int| if i == b { step_spec(p, Event::Evict { covered }) } else { (f.phase)(i) },
                evicted: if p == Phase::Syncing && covered { (f.evicted + 1) as u64 } else { f.evicted },
                ..f
            }
        },
        FEvent::Requeue { b } => {
            let p = (f.phase)(b);
            Fl {
                phase: |i: int| if i == b { step_spec(p, Event::Requeue) } else { (f.phase)(i) },
                av: |i: int| if i == b && p == Phase::Syncing { true } else { (f.av)(i) },
                wrec: |i: int| if i == b { handback_record(f, b, p) } else { (f.wrec)(i) },
                seq: f.seq + 1,
                copied: if p == Phase::Syncing { (f.copied + 1) as u64 } else { f.copied },
                ..f
            }
        },
        FEvent::Snapshot => Fl { snap: f.phase, snap_epoch: f.evicted, snap_seq: f.seq, ad: f.av, synced: f.copied, ..f },
        FEvent::Commit => Fl { meta: f.snap, ckpt: f.snap_epoch, meta_seq: f.snap_seq, ..f },
        FEvent::SyncData => Fl { ad: f.av, wseq: f.wrec, synced: f.copied, ..f },
        FEvent::Unlink { syncing } => Fl { has_f: false, recovering: false, unlinking: true, ..f },
        FEvent::Crash { resurrect } => Fl {
            up: false,
            av: f.ad,
            wrec: f.wseq,
            has_f: f.has_f || resurrect,
            recovering: false,
            unlinking: false,
            ..f
        },
        FEvent::Recover { kept } => Fl {
            up: true,
            phase: |i: int| recovered_spec((f.meta)(i), marked(f, i)),
            av: |i: int| if copies(f, i, kept(i)) { (f.ff)(i) } else { (f.ad)(i) },
            snap: f.meta,
            snap_epoch: 0,
            snap_seq: f.meta_seq,
            evicted: 0,
            ckpt: 0,
            copied: if f.has_f { 1 } else { 0 },
            synced: 0,
            recovering: f.has_f,
            ..f
        },
    }
}

/// A SYNCING block's bytes are in the flushing file, which exists; no block is CLEAN (not modelled).
pub open spec fn inv_a1(f: Fl) -> bool {
    forall|b: int| {
        &&& ((#[trigger] (f.phase)(b) == Phase::Syncing) ==> f.has_f && (f.ff)(b))
        &&& (f.phase)(b) != Phase::Clean
    }
}

/// A DIRTY block's bytes are in the active file, durably or in the flushing file which exists.
pub open spec fn inv_a2(f: Fl) -> bool {
    forall|b: int| #[trigger] (f.phase)(b) == Phase::Dirty ==> (f.av)(b) && ((f.ad)(b) || (f.has_f && (f.ff)(b)))
}

pub open spec fn inv_a(f: Fl) -> bool {
    inv_a1(f) && inv_a2(f)
}

/// The checkpoint counters and sequences: `ckpt <= snap_epoch <= evicted`; a block evicted since the snapshot, or since the commit, is counted;
/// and with no flushing file every eviction is committed.
pub open spec fn inv_b(f: Fl) -> bool {
    &&& f.ckpt <= f.snap_epoch && f.snap_epoch <= f.evicted
    &&& 0 <= f.meta_seq && f.meta_seq <= f.snap_seq && f.snap_seq <= f.seq
    &&& forall|b: int| #[trigger] (f.phase)(b) == Phase::NotPresent && (stale((f.snap)(b)) || (f.wrec)(b) > f.snap_seq) ==> f.evicted > f.snap_epoch
    &&& forall|b: int| #[trigger] (f.phase)(b) == Phase::NotPresent && (stale((f.meta)(b)) || (f.wrec)(b) > f.meta_seq) ==> f.evicted > f.ckpt
    &&& !f.has_f ==> f.ckpt >= f.evicted
}

/// A NOT_PRESENT block reads the store's latest; one the `.meta` (or the WAL past it) still sends to the flush has its bytes in the flushing file.
pub open spec fn inv_c(f: Fl) -> bool {
    forall|b: int| #[trigger] (f.phase)(b) == Phase::NotPresent ==> {
        &&& (f.store)(b)
        &&& ((stale((f.meta)(b)) || (f.wrec)(b) > f.meta_seq) ==> f.has_f && (f.ff)(b))
        &&& ((stale((f.snap)(b)) || (f.wrec)(b) > f.snap_seq) ==> (f.ff)(b))
    }
}

/// The copies counters: every byte copied from the flushing file and not yet synced is counted, and no copy is uncounted while there is no file.
pub open spec fn inv_s(f: Fl) -> bool {
    &&& f.synced <= f.copied
    &&& forall|b: int| #[trigger] (f.av)(b) && !(f.ad)(b) ==> f.copied > f.synced
}

/// A block in flight (DIRTY or SYNCING) is sent to the flush by the `.meta` or the WAL past it, and by the snapshot or the WAL past it.
pub open spec fn inv_w(f: Fl) -> bool {
    forall|b: int| {
        &&& ((#[trigger] (f.phase)(b) == Phase::Dirty || (f.phase)(b) == Phase::Syncing) ==> stale((f.meta)(b)) || (f.wseq)(b) > f.meta_seq)
        &&& ((f.phase)(b) == Phase::Dirty || (f.phase)(b) == Phase::Syncing) ==> stale((f.snap)(b)) || (f.wseq)(b) > f.snap_seq
    }
}

/// No record has a sequence past the newest, a believed one was appended, and the rotation's boundary is a sequence that was handed out.
pub open spec fn inv_q(f: Fl) -> bool {
    &&& f.seq <= u64::MAX && 0 <= f.boundary && f.boundary <= f.seq
    &&& forall|b: int| 0 <= #[trigger] (f.wseq)(b) && (f.wseq)(b) <= (f.wrec)(b) && (f.wrec)(b) <= f.seq
}

/// What holds of every block, on disk and in a running cache alike: what the `.meta` sends to a flush has a record; a record or a `.meta` from
/// after the rotation that sends a block to the active file finds its bytes there, durably.
pub open spec fn inv_r(f: Fl) -> bool {
    forall|b: int| {
        &&& (stale((#[trigger] (f.meta)(b))) ==> (f.wseq)(b) > 0)
        &&& ((f.wseq)(b) > f.boundary ==> (f.ad)(b))
        &&& ((f.meta)(b) == Phase::Dirty && f.meta_seq > f.boundary ==> (f.ad)(b))
    }
}

/// What a running cache keeps besides: a DIRTY or SYNCING block has a record; the snapshot says of the active file only what is durably so; and
/// while a flushing file exists (or may come back) a block whose latest bytes it does not hold has a record after the rotation that recovery
/// will see.
pub open spec fn inv_h(f: Fl) -> bool {
    forall|b: int| {
        &&& ((#[trigger] (f.phase)(b) == Phase::Dirty || (f.phase)(b) == Phase::Syncing) ==> (f.wseq)(b) > 0)
        &&& (stale((f.snap)(b)) ==> (f.wseq)(b) > 0)
        &&& ((f.wrec)(b) > f.boundary ==> (f.av)(b))
        &&& ((f.ad)(b) ==> (f.av)(b))
        &&& ((f.snap)(b) == Phase::Dirty && f.snap_seq > f.boundary ==> (f.ad)(b))
        &&& ((f.has_f || f.unlinking) && ((f.phase)(b) == Phase::Dirty || (f.phase)(b) == Phase::Syncing) && !(f.ff)(b) ==> {
            &&& (f.wseq)(b) > f.boundary
            &&& ((f.meta)(b) == Phase::Syncing ==> (f.wseq)(b) > f.meta_seq)
            &&& ((f.snap)(b) == Phase::Syncing ==> (f.wseq)(b) > f.snap_seq)
        })
    }
}

/// The record rule, while a flushing file exists and writes are served: a DIRTY block's record is after the rotation, so a write that finds it
/// DIRTY and logs nothing is still seen as after it. A block the rotation claimed and nothing wrote has none.
pub open spec fn inv_g(f: Fl) -> bool {
    &&& f.recovering ==> f.has_f
    &&& forall|b: int| {
        &&& (f.has_f && !f.recovering && #[trigger] (f.phase)(b) == Phase::Dirty ==> {
            &&& (f.wrec)(b) > f.boundary
            &&& ((f.meta)(b) == Phase::Syncing ==> (f.wrec)(b) > f.meta_seq)
            &&& ((f.snap)(b) == Phase::Syncing ==> (f.wrec)(b) > f.snap_seq)
        })
        &&& (f.has_f && ((f.phase)(b) == Phase::Syncing || ((f.phase)(b) == Phase::NotPresent && (stale((f.meta)(b)) || stale((f.snap)(b)))))
            ==> (f.wrec)(b) <= f.boundary)
    }
}

pub open spec fn inv_up(f: Fl) -> bool {
    inv_a(f) && inv_b(f) && inv_c(f) && inv_s(f) && inv_w(f) && inv_q(f) && inv_r(f) && inv_h(f) && inv_g(f)
}

/// What a crash leaves, whatever the memory held: every block recovery flushes again is taken from a file that has its latest bytes durably (the
/// active file when the flushing file is gone); every other block is in the store.
pub open spec fn disk_ok(f: Fl) -> bool {
    &&& 0 <= f.meta_seq && f.meta_seq <= f.seq
    &&& !f.unlinking && !f.recovering
    &&& inv_q(f) && inv_r(f)
    &&& forall|b: int| #[trigger] (f.wrec)(b) == (f.wseq)(b)
    &&& forall|b: int| #[trigger] needs(f, b) ==> (if f.has_f { right_source(f, b) } else { (f.ad)(b) })
}

pub open spec fn disk_reads(f: Fl) -> bool {
    forall|b: int| !#[trigger] needs(f, b) ==> (f.store)(b)
}

pub open spec fn inv(f: Fl) -> bool {
    if f.up { inv_up(f) } else { disk_ok(f) && disk_reads(f) }
}

/// A volume nothing has been written to: every block NOT_PRESENT with the store's content, no flushing file, nothing evicted, copied or written.
pub open spec fn fresh(f: Fl) -> bool {
    &&& forall|b: int| #![trigger (f.phase)(b)] #![trigger (f.av)(b)] #![trigger (f.wseq)(b)] #![trigger (f.wrec)(b)] #![trigger (f.store)(b)]
        #![trigger (f.meta)(b)] #![trigger (f.snap)(b)] #![trigger (f.ad)(b)]
        (f.phase)(b) == Phase::NotPresent && !stale((f.meta)(b)) && !stale((f.snap)(b)) && (f.store)(b) && (f.wseq)(b) == 0 && (f.wrec)(b) == 0
        && !(f.av)(b) && !(f.ad)(b) && !(f.ff)(b)
    &&& !f.has_f && f.up && f.evicted == 0 && f.snap_epoch == 0 && f.ckpt == 0 && f.copied == 0 && f.synced == 0
    &&& f.seq == 0 && f.snap_seq == 0 && f.meta_seq == 0 && f.boundary == 0 && !f.recovering && !f.unlinking
}

pub proof fn lemma_f_a_fresh_volume_is_in_the_invariants(f: Fl)
    requires
        fresh(f),
    ensures
        inv(f),
{
}

/// F-DUR3: `inv_a1` holds after every step of a running cache. Unlinking with a block SYNCING (its bytes only in the file) breaks it.
pub proof fn thm_f_the_flushing_file_stays_while_a_block_is_stranded(f: Fl, e: FEvent)
    requires
        f.up,
        inv_up(f),
        enabled(f, e),
        !(e is Crash),
    ensures
        inv_a1(fstep(f, e)),
{
    let w = fstep(f, e);
    match e {
        FEvent::Unlink { syncing } => {
            assert forall|b: int| #[trigger] (w.phase)(b) != Phase::Syncing by {
                assert((f.phase)(b) != Phase::Syncing);
            }
        },
        _ => {},
    }
}

/// F-DUR16: `inv_a2` holds after every step of a running cache. Unlinking with a copy from the flushing file not yet synced (a failed flush's
/// give-back, recovery's copy-back) leaves a DIRTY block whose only bytes are in the page cache.
pub proof fn thm_f_the_flushing_file_stays_until_its_copies_are_synced(f: Fl, e: FEvent)
    requires
        f.up,
        inv_up(f),
        enabled(f, e),
        !(e is Crash),
    ensures
        inv_a2(fstep(f, e)),
{
    let w = fstep(f, e);
    match e {
        FEvent::Unlink { syncing } => {
            assert forall|b: int| #[trigger] (w.phase)(b) == Phase::Dirty implies (w.av)(b) && ((w.ad)(b) || (w.has_f && (w.ff)(b))) by {
                assert(!((f.av)(b) && !(f.ad)(b)));
            }
        },
        _ => {},
    }
}

/// F-DUR2: `inv_b` holds after every step of a running cache. Unlinking with an eviction not yet in the `.meta` breaks `!has_f ==> ckpt >= evicted`.
pub proof fn thm_f_the_flushing_file_stays_until_every_eviction_is_in_the_meta(f: Fl, e: FEvent)
    requires
        f.up,
        inv_up(f),
        enabled(f, e),
        !(e is Crash),
    ensures
        inv_b(fstep(f, e)),
{
    let w = fstep(f, e);
    match e {
        FEvent::Evict { b, covered } => {
            assert forall|i: int| #[trigger] (w.phase)(i) == Phase::NotPresent && (stale((w.snap)(i)) || (w.wrec)(i) > w.snap_seq) implies w.evicted > w.snap_epoch by {
                if i != b {
                    assert((f.phase)(i) == Phase::NotPresent);
                }
            }
            assert forall|i: int| #[trigger] (w.phase)(i) == Phase::NotPresent && (stale((w.meta)(i)) || (w.wrec)(i) > w.meta_seq) implies w.evicted > w.ckpt by {
                if i != b {
                    assert((f.phase)(i) == Phase::NotPresent);
                }
            }
        },
        _ => {},
    }
}

/// `inv_c` holds after every step of a running cache.
pub proof fn lemma_f_every_step_keeps_inv_c(f: Fl, e: FEvent)
    requires
        f.up,
        inv_up(f),
        enabled(f, e),
        !(e is Crash),
    ensures
        inv_c(fstep(f, e)),
{
    let w = fstep(f, e);
    match e {
        FEvent::Evict { b, covered } => {
            assert forall|i: int| #[trigger] (w.phase)(i) == Phase::NotPresent implies {
                &&& (w.store)(i)
                &&& ((stale((w.meta)(i)) || (w.wrec)(i) > w.meta_seq) ==> w.has_f && (w.ff)(i))
                &&& ((stale((w.snap)(i)) || (w.wrec)(i) > w.snap_seq) ==> (w.ff)(i))
            } by {
                if i != b {
                    assert((f.phase)(i) == Phase::NotPresent);
                }
            }
        },
        _ => {},
    }
}

/// `inv_s`, `inv_w` and `inv_q` hold after every step of a running cache.
pub proof fn lemma_f_every_step_keeps_inv_s_and_inv_w(f: Fl, e: FEvent)
    requires
        f.up,
        inv_up(f),
        enabled(f, e),
        !(e is Crash),
    ensures
        inv_s(fstep(f, e)),
        inv_w(fstep(f, e)),
        inv_q(fstep(f, e)),
{
    let w = fstep(f, e);
    assert forall|b: int| 0 <= #[trigger] (w.wseq)(b) && (w.wseq)(b) <= (w.wrec)(b) && (w.wrec)(b) <= w.seq by {
        lemma_f_facts(f, b);
    }
    assert forall|b: int| {
        &&& ((#[trigger] (w.phase)(b) == Phase::Dirty || (w.phase)(b) == Phase::Syncing) ==> stale((w.meta)(b)) || (w.wseq)(b) > w.meta_seq)
        &&& ((w.phase)(b) == Phase::Dirty || (w.phase)(b) == Phase::Syncing) ==> stale((w.snap)(b)) || (w.wseq)(b) > w.snap_seq
    } by {
        lemma_f_facts(f, b);
        assert(((f.phase)(b) == Phase::Dirty || (f.phase)(b) == Phase::Syncing) ==> stale((f.meta)(b)) || (f.wseq)(b) > f.meta_seq);
        assert(((f.phase)(b) == Phase::Dirty || (f.phase)(b) == Phase::Syncing) ==> stale((f.snap)(b)) || (f.wseq)(b) > f.snap_seq);
    }
}

/// `inv_r`, `inv_h` and `inv_g`, the facts recovery's choice rests on, hold after every step of a running cache: a block given back is logged
/// after the rotation, so no later write that logs nothing is read as one made before it.
pub proof fn thm_f_a_block_given_back_is_logged_after_the_rotation(f: Fl, e: FEvent)
    requires
        f.up,
        inv_up(f),
        enabled(f, e),
        !(e is Crash),
    ensures
        inv_r(fstep(f, e)),
        inv_h(fstep(f, e)),
        inv_g(fstep(f, e)),
{
    let w = fstep(f, e);
    assert forall|b: int| {
        &&& (stale((#[trigger] (w.meta)(b))) ==> (w.wseq)(b) > 0)
        &&& ((w.wseq)(b) > w.boundary ==> (w.ad)(b))
        &&& ((w.meta)(b) == Phase::Dirty && w.meta_seq > w.boundary ==> (w.ad)(b))
    } by {
        lemma_f_facts(f, b);
    }
    assert forall|b: int| {
        &&& ((#[trigger] (w.phase)(b) == Phase::Dirty || (w.phase)(b) == Phase::Syncing) ==> (w.wseq)(b) > 0)
        &&& (stale((w.snap)(b)) ==> (w.wseq)(b) > 0)
        &&& ((w.wrec)(b) > w.boundary ==> (w.av)(b))
        &&& ((w.ad)(b) ==> (w.av)(b))
        &&& ((w.snap)(b) == Phase::Dirty && w.snap_seq > w.boundary ==> (w.ad)(b))
        &&& ((w.has_f || w.unlinking) && ((w.phase)(b) == Phase::Dirty || (w.phase)(b) == Phase::Syncing) && !(w.ff)(b) ==> {
            &&& (w.wseq)(b) > w.boundary
            &&& ((w.meta)(b) == Phase::Syncing ==> (w.wseq)(b) > w.meta_seq)
            &&& ((w.snap)(b) == Phase::Syncing ==> (w.wseq)(b) > w.snap_seq)
        })
    } by {
        lemma_f_facts(f, b);
    }
    assert(w.recovering ==> w.has_f);
    assert forall|b: int| {
        &&& (w.has_f && !w.recovering && #[trigger] (w.phase)(b) == Phase::Dirty ==> {
            &&& (w.wrec)(b) > w.boundary
            &&& ((w.meta)(b) == Phase::Syncing ==> (w.wrec)(b) > w.meta_seq)
            &&& ((w.snap)(b) == Phase::Syncing ==> (w.wrec)(b) > w.snap_seq)
        })
        &&& (w.has_f && ((w.phase)(b) == Phase::Syncing || ((w.phase)(b) == Phase::NotPresent && (stale((w.meta)(b)) || stale((w.snap)(b)))))
            ==> (w.wrec)(b) <= w.boundary)
    } by {
        lemma_f_facts(f, b);
    }
}

/// The invariants of a running cache, at one block.
pub proof fn lemma_f_facts(f: Fl, b: int)
    requires
        inv_up(f),
    ensures
        0 <= (f.wseq)(b) <= (f.wrec)(b) <= f.seq,
        0 <= f.boundary <= f.seq <= u64::MAX,
        0 <= f.meta_seq <= f.snap_seq <= f.seq,
        (f.phase)(b) != Phase::Clean,
        (f.phase)(b) == Phase::Syncing ==> f.has_f && (f.ff)(b),
        (f.phase)(b) == Phase::Dirty ==> (f.av)(b) && ((f.ad)(b) || (f.has_f && (f.ff)(b))),
        (f.phase)(b) == Phase::Dirty || (f.phase)(b) == Phase::Syncing ==> (f.wseq)(b) > 0,
        stale((f.meta)(b)) || stale((f.snap)(b)) ==> (f.wseq)(b) > 0,
        (f.wseq)(b) > f.boundary ==> (f.ad)(b),
        (f.wrec)(b) > f.boundary ==> (f.av)(b),
        (f.ad)(b) ==> (f.av)(b),
        (f.meta)(b) == Phase::Dirty && f.meta_seq > f.boundary ==> (f.ad)(b),
        (f.snap)(b) == Phase::Dirty && f.snap_seq > f.boundary ==> (f.ad)(b),
        (f.phase)(b) == Phase::NotPresent && (stale((f.meta)(b)) || (f.wrec)(b) > f.meta_seq) ==> f.has_f && (f.ff)(b),
        (f.has_f || f.unlinking) && ((f.phase)(b) == Phase::Dirty || (f.phase)(b) == Phase::Syncing) && !(f.ff)(b) ==> {
            &&& (f.wseq)(b) > f.boundary
            &&& ((f.meta)(b) == Phase::Syncing ==> (f.wseq)(b) > f.meta_seq)
            &&& ((f.snap)(b) == Phase::Syncing ==> (f.wseq)(b) > f.snap_seq)
        },
        f.has_f && !f.recovering && (f.phase)(b) == Phase::Dirty ==> {
            &&& (f.wrec)(b) > f.boundary
            &&& ((f.meta)(b) == Phase::Syncing ==> (f.wrec)(b) > f.meta_seq)
            &&& ((f.snap)(b) == Phase::Syncing ==> (f.wrec)(b) > f.snap_seq)
        },
        f.has_f && ((f.phase)(b) == Phase::Syncing || ((f.phase)(b) == Phase::NotPresent && (stale((f.meta)(b)) || stale((f.snap)(b)))))
            ==> (f.wrec)(b) <= f.boundary,
        f.recovering ==> f.has_f,
{
    assert(0 <= (f.wseq)(b) && (f.wseq)(b) <= (f.wrec)(b) && (f.wrec)(b) <= f.seq);
    let _ = (f.phase)(b);
    let _ = (f.meta)(b);
}

/// A crash of a running cache leaves a disk recovery can use: every block it flushes again is taken from a file with the latest bytes.
pub proof fn lemma_f_a_crash_leaves_a_recoverable_disk(f: Fl, resurrect: bool)
    requires
        f.up,
        inv_up(f),
        resurrect ==> !f.has_f && f.unlinking,
    ensures
        disk_ok(fstep(f, FEvent::Crash { resurrect })),
        disk_reads(fstep(f, FEvent::Crash { resurrect })),
{
    let w = fstep(f, FEvent::Crash { resurrect });
    assert forall|b: int| 0 <= #[trigger] (w.wseq)(b) && (w.wseq)(b) <= (w.wrec)(b) && (w.wrec)(b) <= w.seq by {
        lemma_f_facts(f, b);
    }
    assert forall|b: int| {
        &&& (stale((#[trigger] (w.meta)(b))) ==> (w.wseq)(b) > 0)
        &&& ((w.wseq)(b) > w.boundary ==> (w.ad)(b))
        &&& ((w.meta)(b) == Phase::Dirty && w.meta_seq > w.boundary ==> (w.ad)(b))
    } by {
        lemma_f_facts(f, b);
    }
    assert forall|b: int| #[trigger] needs(w, b) implies (if w.has_f { right_source(w, b) } else { (w.ad)(b) }) by {
        lemma_f_facts(f, b);
        assert(needs(f, b));
    }
    assert forall|b: int| !#[trigger] needs(w, b) implies (w.store)(b) by {
        lemma_f_facts(f, b);
        assert(!needs(f, b));
    }
}

/// A crash of a crashed cache (before or after a recovery that did not finish) keeps the disk usable.
pub proof fn lemma_f_a_second_crash_keeps_the_disk_recoverable(f: Fl, resurrect: bool)
    requires
        !f.up,
        disk_ok(f),
        disk_reads(f),
        resurrect ==> !f.has_f && f.unlinking,
    ensures
        disk_ok(fstep(f, FEvent::Crash { resurrect })),
        disk_reads(fstep(f, FEvent::Crash { resurrect })),
{
    let w = fstep(f, FEvent::Crash { resurrect });
    assert forall|b: int| #[trigger] (w.wrec)(b) == (w.wseq)(b) by {}
    assert forall|b: int| 0 <= #[trigger] (w.wseq)(b) && (w.wseq)(b) <= (w.wrec)(b) && (w.wrec)(b) <= w.seq by {
        lemma_f_disk_block(f, b);
    }
    assert forall|b: int| {
        &&& (stale((#[trigger] (w.meta)(b))) ==> (w.wseq)(b) > 0)
        &&& ((w.wseq)(b) > w.boundary ==> (w.ad)(b))
        &&& ((w.meta)(b) == Phase::Dirty && w.meta_seq > w.boundary ==> (w.ad)(b))
    } by {
        lemma_f_disk_block(f, b);
    }
    assert forall|b: int| #[trigger] needs(w, b) implies (if w.has_f { right_source(w, b) } else { (w.ad)(b) }) by {
        lemma_f_disk_block(f, b);
        assert(needs(f, b));
    }
    assert forall|b: int| !#[trigger] needs(w, b) implies (w.store)(b) by {
        assert(!needs(f, b));
    }
}

/// Recovery re-establishes every invariant from a usable disk: a block the `.meta` or the WAL sends to the flush is DIRTY with its latest bytes
/// in the active file (copied from the flushing file if `recopy_spec` says so, not yet synced, so the flushing file stays: `copied > synced`),
/// every other block is NOT_PRESENT and in the store.
pub proof fn lemma_f_recovery_re_establishes_the_invariants(f: Fl, kept: spec_fn(int) -> bool)
    requires
        !f.up,
        disk_ok(f),
        disk_reads(f),
    ensures
        inv_up(fstep(f, FEvent::Recover { kept })),
{
    let w = fstep(f, FEvent::Recover { kept });
    // What recovery finds at one block: the source it takes has the bytes.
    assert forall|b: int| #[trigger] needs(f, b) implies (w.av)(b) && ((w.ad)(b) || (w.has_f && (w.ff)(b))) && (f.wseq)(b) > 0
        && (w.has_f && !(w.ff)(b) ==> (f.wseq)(b) > f.boundary && ((f.meta)(b) == Phase::Syncing ==> (f.wseq)(b) > f.meta_seq)) by {
        lemma_f_disk_block(f, b);
    }
    assert forall|b: int| {
        &&& ((#[trigger] (w.phase)(b) == Phase::Syncing) ==> w.has_f && (w.ff)(b))
        &&& (w.phase)(b) != Phase::Clean
    } by {}
    assert forall|b: int| #[trigger] (w.phase)(b) == Phase::Dirty implies (w.av)(b) && ((w.ad)(b) || (w.has_f && (w.ff)(b))) by {
        assert(needs(f, b));
    }
    assert forall|b: int| #[trigger] (w.phase)(b) == Phase::NotPresent implies {
        &&& (w.store)(b)
        &&& ((stale((w.meta)(b)) || (w.wrec)(b) > w.meta_seq) ==> w.has_f && (w.ff)(b))
        &&& ((stale((w.snap)(b)) || (w.wrec)(b) > w.snap_seq) ==> (w.ff)(b))
    } by {
        lemma_f_disk_block(f, b);
        assert(!needs(f, b));
    }
    assert forall|b: int| #[trigger] (w.av)(b) && !(w.ad)(b) implies w.copied > w.synced by {
        assert(copies(f, b, kept(b)));
    }
    assert forall|b: int| {
        &&& ((#[trigger] (w.phase)(b) == Phase::Dirty || (w.phase)(b) == Phase::Syncing) ==> stale((w.meta)(b)) || (w.wseq)(b) > w.meta_seq)
        &&& ((w.phase)(b) == Phase::Dirty || (w.phase)(b) == Phase::Syncing) ==> stale((w.snap)(b)) || (w.wseq)(b) > w.snap_seq
    } by {
        if (w.phase)(b) == Phase::Dirty {
            assert(needs(f, b));
        }
    }
    assert forall|b: int| #[trigger] (w.phase)(b) == Phase::NotPresent && (stale((w.snap)(b)) || (w.wrec)(b) > w.snap_seq) implies w.evicted > w.snap_epoch by {
        lemma_f_disk_block(f, b);
        assert(!needs(f, b));
    }
    assert forall|b: int| #[trigger] (w.phase)(b) == Phase::NotPresent && (stale((w.meta)(b)) || (w.wrec)(b) > w.meta_seq) implies w.evicted > w.ckpt by {
        lemma_f_disk_block(f, b);
        assert(!needs(f, b));
    }
    assert forall|b: int| 0 <= #[trigger] (w.wseq)(b) && (w.wseq)(b) <= (w.wrec)(b) && (w.wrec)(b) <= w.seq by {
        lemma_f_disk_block(f, b);
    }
    assert forall|b: int| {
        &&& (stale((#[trigger] (w.meta)(b))) ==> (w.wseq)(b) > 0)
        &&& ((w.wseq)(b) > w.boundary ==> (w.ad)(b))
        &&& ((w.meta)(b) == Phase::Dirty && w.meta_seq > w.boundary ==> (w.ad)(b))
    } by {
        lemma_f_disk_block(f, b);
    }
    assert forall|b: int| {
        &&& ((#[trigger] (w.phase)(b) == Phase::Dirty || (w.phase)(b) == Phase::Syncing) ==> (w.wseq)(b) > 0)
        &&& (stale((w.snap)(b)) ==> (w.wseq)(b) > 0)
        &&& ((w.wrec)(b) > w.boundary ==> (w.av)(b))
        &&& ((w.ad)(b) ==> (w.av)(b))
        &&& ((w.snap)(b) == Phase::Dirty && w.snap_seq > w.boundary ==> (w.ad)(b))
        &&& ((w.has_f || w.unlinking) && ((w.phase)(b) == Phase::Dirty || (w.phase)(b) == Phase::Syncing) && !(w.ff)(b) ==> {
            &&& (w.wseq)(b) > w.boundary
            &&& ((w.meta)(b) == Phase::Syncing ==> (w.wseq)(b) > w.meta_seq)
            &&& ((w.snap)(b) == Phase::Syncing ==> (w.wseq)(b) > w.snap_seq)
        })
    } by {
        lemma_f_disk_block(f, b);
        if (w.phase)(b) == Phase::Dirty {
            assert(needs(f, b));
        }
    }
    assert forall|b: int| {
        &&& (w.has_f && !w.recovering && #[trigger] (w.phase)(b) == Phase::Dirty ==> {
            &&& (w.wrec)(b) > w.boundary
            &&& ((w.meta)(b) == Phase::Syncing ==> (w.wrec)(b) > w.meta_seq)
            &&& ((w.snap)(b) == Phase::Syncing ==> (w.wrec)(b) > w.snap_seq)
        })
        &&& (w.has_f && ((w.phase)(b) == Phase::Syncing || ((w.phase)(b) == Phase::NotPresent && (stale((w.meta)(b)) || stale((w.snap)(b)))))
            ==> (w.wrec)(b) <= w.boundary)
    } by {
        if (w.phase)(b) == Phase::NotPresent {
            assert(!needs(f, b));
        }
    }
}

/// The disk's facts at one block.
pub proof fn lemma_f_disk_block(f: Fl, b: int)
    requires
        disk_ok(f),
    ensures
        0 <= (f.wseq)(b) <= f.seq,
        (f.wrec)(b) == (f.wseq)(b),
        0 <= f.boundary <= f.seq <= u64::MAX,
        stale((f.meta)(b)) ==> (f.wseq)(b) > 0,
        (f.wseq)(b) > f.boundary ==> (f.ad)(b),
        (f.meta)(b) == Phase::Dirty && f.meta_seq > f.boundary ==> (f.ad)(b),
        needs(f, b) ==> (if f.has_f { right_source(f, b) } else { (f.ad)(b) }),
        needs(f, b) ==> (f.wseq)(b) > 0,
{
    assert((f.wrec)(b) == (f.wseq)(b));
    assert(0 <= (f.wseq)(b) && (f.wseq)(b) <= (f.wrec)(b) && (f.wrec)(b) <= f.seq);
    let _ = (f.meta)(b);
}

/// Every event keeps the invariant `inv`: a running cache's steps keep `inv_up`; a crash leaves a usable disk; recovery gives `inv_up` back.
pub proof fn lemma_every_event_keeps_inv(f: Fl, e: FEvent)
    requires
        inv(f),
        enabled(f, e),
    ensures
        inv(fstep(f, e)),
{
    match e {
        FEvent::Crash { resurrect } => {
            if f.up {
                lemma_f_a_crash_leaves_a_recoverable_disk(f, resurrect);
            } else {
                lemma_f_a_second_crash_keeps_the_disk_recoverable(f, resurrect);
            }
        },
        FEvent::Recover { kept } => {
            lemma_f_recovery_re_establishes_the_invariants(f, kept);
        },
        _ => {
            thm_f_the_flushing_file_stays_while_a_block_is_stranded(f, e);
            thm_f_the_flushing_file_stays_until_its_copies_are_synced(f, e);
            thm_f_the_flushing_file_stays_until_every_eviction_is_in_the_meta(f, e);
            lemma_f_every_step_keeps_inv_c(f, e);
            lemma_f_every_step_keeps_inv_s_and_inv_w(f, e);
            thm_f_a_block_given_back_is_logged_after_the_rotation(f, e);
        },
    }
}

pub open spec fn valid_trace(f: Fl, t: Seq<FEvent>) -> bool
    decreases t.len(),
{
    if t.len() == 0 { true } else { enabled(f, t[0]) && valid_trace(fstep(f, t[0]), t.drop_first()) }
}

pub open spec fn run(f: Fl, t: Seq<FEvent>) -> Fl
    decreases t.len(),
{
    if t.len() == 0 { f } else { run(fstep(f, t[0]), t.drop_first()) }
}

pub proof fn lemma_every_trace_keeps_inv(f: Fl, t: Seq<FEvent>)
    requires
        inv(f),
        valid_trace(f, t),
    ensures
        inv(run(f, t)),
    decreases t.len(),
{
    if t.len() > 0 {
        lemma_every_event_keeps_inv(f, t[0]);
        lemma_every_trace_keeps_inv(fstep(f, t[0]), t.drop_first());
    }
}

/// A crash and then a recovery, `n` times over.
pub open spec fn cycles(f: Fl, n: nat) -> Fl
    decreases n,
{
    if n == 0 { f } else { cycles(fstep(fstep(f, FEvent::Crash { resurrect: false }), FEvent::Recover { kept: |b: int| false }), (n - 1) as nat) }
}

pub proof fn lemma_any_number_of_crashes_and_recoveries_keep_inv(f: Fl, n: nat)
    requires
        inv(f),
    ensures
        inv(cycles(f, n)),
    decreases n,
{
    if n > 0 {
        let c = fstep(f, FEvent::Crash { resurrect: false });
        lemma_every_event_keeps_inv(f, FEvent::Crash { resurrect: false });
        lemma_every_event_keeps_inv(c, FEvent::Recover { kept: |b: int| false });
        lemma_any_number_of_crashes_and_recoveries_keep_inv(fstep(c, FEvent::Recover { kept: |b: int| false }), (n - 1) as nat);
    }
}

/// What recovery finds for block `b` in the state a crash leaves: if it sends the block to the flush, the file it takes it from has the latest
/// bytes durably; otherwise the store holds them.
pub open spec fn recoverable(f: Fl, b: int) -> bool {
    (needs(f, b) ==> (if f.has_f { right_source(f, b) } else { (f.ad)(b) })) && (!needs(f, b) ==> (f.store)(b))
}

/// The theorem (no bound on the blocks, the writes, flushes, checkpoints, crashes or recoveries): from a fresh volume, in the state after any
/// sequence of events (writes, rotations, uploads, evictions, give-backs, checkpoints, syncs, unlinks, power losses with an undone unlink, and
/// recoveries, the last of which may itself be cut short by a crash at any point: `Recover` leaves the flushing file and an unsynced copy, and
/// a `Crash` there is an ordinary crash of a state in `inv`), a crash finds every block's latest bytes, and so does the crash after any number of
/// further recoveries and crashes.
pub proof fn thm_f_every_block_is_recoverable(f0: Fl, t: Seq<FEvent>, b: int)
    requires
        fresh(f0),
        valid_trace(f0, t),
    ensures
        recoverable(fstep(run(f0, t), FEvent::Crash { resurrect: false }), b),
        forall|n: nat| recoverable(fstep(cycles(run(f0, t), n), FEvent::Crash { resurrect: false }), b),
{
    lemma_f_a_fresh_volume_is_in_the_invariants(f0);
    lemma_every_trace_keeps_inv(f0, t);
    let f = run(f0, t);
    lemma_every_event_keeps_inv(f, FEvent::Crash { resurrect: false });
    assert forall|n: nat| recoverable(fstep(cycles(f, n), FEvent::Crash { resurrect: false }), b) by {
        lemma_any_number_of_crashes_and_recoveries_keep_inv(f, n);
        lemma_every_event_keeps_inv(cycles(f, n), FEvent::Crash { resurrect: false });
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// A skipped block
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Absent,
    Present,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Copy {
    NotTried,
    Copied,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Skip {
    /// Copy the block's bytes from the flushing file to the active file, then ask again with the outcome.
    CopyFromFlushing,
    /// Re-dirty: the active file holds the block's bytes.
    MarkDirty,
    /// Leave the block as it is (SYNCING): its bytes are only in the flushing file, or nothing can read them.
    Hold,
}

#[cfg(not(feature = "mut_f11_today"))]
pub open spec fn skipped_spec(p: Phase, ff: Presence, c: Copy) -> Skip {
    if p != Phase::Syncing {
        Skip::MarkDirty
    } else {
        match ff {
            Presence::Absent => Skip::Hold,
            Presence::Present => match c {
                Copy::NotTried => Skip::CopyFromFlushing,
                Copy::Copied => Skip::MarkDirty,
                Copy::Failed => Skip::Hold,
            },
        }
    }
}

/// Today's `flush.rs:1366`: `&& let Some(ff)` falls through to `transition_to_dirty` when the flushing file is `None`.
#[cfg(feature = "mut_f11_today")]
pub open spec fn skipped_spec(p: Phase, ff: Presence, c: Copy) -> Skip {
    if p != Phase::Syncing || ff == Presence::Absent {
        Skip::MarkDirty
    } else {
        match c {
            Copy::NotTried => Skip::CopyFromFlushing,
            Copy::Copied => Skip::MarkDirty,
            Copy::Failed => Skip::Hold,
        }
    }
}

pub fn skipped_block(p: Phase, ff: Presence, c: Copy) -> (r: Skip)
    ensures
        r == skipped_spec(p, ff, c),
{
    match p {
        Phase::Syncing => {},
        _ => return Skip::MarkDirty,
    }
    match ff {
        Presence::Absent => if cfg!(feature = "mut_f11_today") { Skip::MarkDirty } else { Skip::Hold },
        Presence::Present => match c {
            Copy::NotTried => Skip::CopyFromFlushing,
            Copy::Copied => Skip::MarkDirty,
            Copy::Failed => Skip::Hold,
        },
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The blocks a flush left claimed
// ---------------------------------------------------------------------------------------------------------------------------------

/// What the next flush does with the blocks an earlier one left SYNCING in the flushing file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// Upload them from the flushing file, with no rotation and no copy.
    Resume,
    /// Copy them back to the active file: they go with the next rotation.
    GiveBack,
}

/// `baselines`: the flush that claimed them stopped its uploads for an attach and left the CRC baselines of the bytes it rotated. Without them
/// nothing can tell a rotted flushing file from what the guest wrote, so the blocks are not uploaded from it.
pub fn held_claims(baselines: bool) -> (r: Held)
    ensures
        (r is Resume) <==> baselines,
{
    if baselines { Held::Resume } else { Held::GiveBack }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// A block given back
// ---------------------------------------------------------------------------------------------------------------------------------

#[cfg(not(feature = "mut_handback_unlogged"))]
pub open spec fn handback_records_spec(p: Phase) -> bool {
    p == Phase::Syncing
}

/// Mutation (`mut_handback_unlogged`): the block turns DIRTY with no record, so a later write logs nothing and recovery recopies over it.
#[cfg(feature = "mut_handback_unlogged")]
pub open spec fn handback_records_spec(p: Phase) -> bool {
    false
}

/// Whether giving back a block in phase `p` (its bytes copied from the flushing file to the active file) appends a WAL record for it. A block no
/// longer SYNCING was written since the rotation, and that write logged it.
pub fn handback_records(p: Phase) -> (r: bool)
    ensures
        r == handback_records_spec(p),
{
    matches!(p, Phase::Syncing) && !cfg!(feature = "mut_handback_unlogged")
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Rotation
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rotate {
    /// Rename the active file to the flushing path and rewrite the rotation marker: nothing is there to overwrite and no directory change is
    /// unsynced.
    Rotate,
    /// A flushing file exists: the rename would replace it, destroying the only copy of a claimed block's bytes.
    Refuse,
    /// A directory change (an unlink of the last flushing file, a rename) is not yet covered by a directory fsync. A crash can lose it, and the
    /// rotation rewrites the marker the lost state is read against (finding F1: the old flushing file beside the new marker is recopied over
    /// acknowledged writes). Sync the directory first; if that fails the rotation does not run.
    SyncDirFirst,
}

#[cfg(not(feature = "mut_f20_today"))]
pub open spec fn rotate_spec(ff: Presence, dir_epoch: int, dir_synced_epoch: int) -> Rotate {
    match ff {
        Presence::Absent => if (dir_epoch > dir_synced_epoch || (cfg!(feature = "mut_f1_never_rotates") && dir_epoch == dir_synced_epoch)) && !cfg!(feature = "mut_f1_today") { Rotate::SyncDirFirst } else { Rotate::Rotate },
        Presence::Present => Rotate::Refuse,
    }
}

/// Origin's rotation: the guard lives only in the flush that calls it, so the rename itself overwrites a flushing file.
#[cfg(feature = "mut_f20_today")]
pub open spec fn rotate_spec(ff: Presence, dir_epoch: int, dir_synced_epoch: int) -> Rotate {
    Rotate::Rotate
}

/// `ff`: whether a flushing file is held (the handle) or on disk (the path), read under the data-file write lock. Rotation renames the active
/// file over the flushing path, so it runs only with none there. `dir_epoch` counts the directory changes made and `dir_synced_epoch` is the
/// highest count a directory fsync covered: the marker rewrite runs only when every change is covered (`mut_f1_today` is main's behaviour
/// before the fix: the epochs are not read).
pub fn rotate_verdict(ff: Presence, dir_epoch: u64, dir_synced_epoch: u64) -> (r: Rotate)
    ensures
        r == rotate_spec(ff, dir_epoch as int, dir_synced_epoch as int),
        // The design rule, stated apart from the body: the marker is rewritten exactly when no flushing file is held and every directory change
        // is covered by a directory fsync (the forward half is F1's safety, the converse is its liveness).
        (r == Rotate::Rotate) <==> (ff == Presence::Absent && dir_epoch <= dir_synced_epoch),
{
    match ff {
        Presence::Absent => if (dir_epoch > dir_synced_epoch || (cfg!(feature = "mut_f1_never_rotates") && dir_epoch == dir_synced_epoch)) && !cfg!(feature = "mut_f1_today") { Rotate::SyncDirFirst } else { Rotate::Rotate },
        Presence::Present => if cfg!(feature = "mut_f20_today") { Rotate::Rotate } else { Rotate::Refuse },
    }
}

/// A rotation never replaces a flushing file.
pub proof fn thm_f_a_rotation_never_overwrites_a_flushing_file(ff: Presence, dir_epoch: int, dir_synced_epoch: int)
    requires
        rotate_spec(ff, dir_epoch, dir_synced_epoch) == Rotate::Rotate,
    ensures
        ff == Presence::Absent,
{
}

/// F1: a rotation, which rewrites the marker, runs only when every directory change is covered by a directory fsync: a crash then cannot leave
/// an old flushing file (its unlink lost) beside the new marker.
pub proof fn thm_f1_a_rotation_runs_only_with_every_directory_change_synced(ff: Presence, dir_epoch: int, dir_synced_epoch: int)
    requires
        rotate_spec(ff, dir_epoch, dir_synced_epoch) == Rotate::Rotate,
    ensures
        dir_epoch <= dir_synced_epoch,
{
}

/// Liveness (the flush that retires the flushing file, `unlink_verdict`, makes the next rotation possible): with no flushing file the rotation
/// goes, so a refusal lasts only while the file does.
pub proof fn lemma_f_a_rotation_with_no_flushing_file_goes()
    ensures
        rotate_spec(Presence::Absent, 0, 0) == Rotate::Rotate,
{
}

/// The design rule of F1, apart from `rotate_spec`'s body: the rotation (which rewrites the marker) goes if and only if no flushing file is held
/// and no directory change is unsynced (`dir_synced_epoch < dir_epoch`).
pub proof fn thm_f1_a_rotation_goes_exactly_when_the_directory_is_synced_and_no_flushing_file_is_held(ff: Presence, dir_epoch: int, dir_synced_epoch: int)
    ensures
        (rotate_spec(ff, dir_epoch, dir_synced_epoch) == Rotate::Rotate) <==> (ff == Presence::Absent && dir_epoch <= dir_synced_epoch),
        (ff == Presence::Absent && dir_synced_epoch < dir_epoch) ==> rotate_spec(ff, dir_epoch, dir_synced_epoch) == Rotate::SyncDirFirst,
{
}

/// What a successful `sync_cache_dir(epoch)` does to `dir_synced_epoch` (`fetch_max`): it covers every change up to `epoch`.
pub open spec fn synced_after(dir_synced_epoch: int, epoch: int) -> int {
    if epoch > dir_synced_epoch { epoch } else { dir_synced_epoch }
}

/// The wait of `SyncDirFirst`: the unsynced directory changes while no flushing file is held, zero once the rotation may go.
pub open spec fn sync_wait_rank(ff: Presence, dir_epoch: int, dir_synced_epoch: int) -> int {
    if ff == Presence::Absent && dir_epoch > dir_synced_epoch { dir_epoch - dir_synced_epoch } else { 0int }
}

/// Liveness partner of `SyncDirFirst` (`rotate_data_file_inner`, flush.rs:1384-1393). Axiom (environment, named) A-dir-fsync-eventually: a
/// directory fsync of the cache directory, retried by every flush without bound, eventually succeeds. Until it does, the code fails loud each
/// time (not silent): the flush returns `CacheError::Io` to its caller (FLUSH fails), logs a warning and counts
/// `glidefs_rotation_dir_sync_failures_total`; nothing moves (the rank is unchanged and the verdict is still `SyncDirFirst`). The first success
/// at the epoch read covers it: the rank falls to zero and the same call goes on to rotate.
pub proof fn lemma_f1_a_directory_fsync_that_succeeds_lets_the_rotation_go(dir_epoch: int, dir_synced_epoch: int, fsync_ok: bool)
    requires
        rotate_spec(Presence::Absent, dir_epoch, dir_synced_epoch) == Rotate::SyncDirFirst,
    ensures
        fsync_ok ==> {
            let s2 = synced_after(dir_synced_epoch, dir_epoch);
            &&& rotate_spec(Presence::Absent, dir_epoch, s2) == Rotate::Rotate
            &&& sync_wait_rank(Presence::Absent, dir_epoch, s2) == 0
            &&& sync_wait_rank(Presence::Absent, dir_epoch, s2) < sync_wait_rank(Presence::Absent, dir_epoch, dir_synced_epoch)
        },
        !fsync_ok ==> {
            &&& rotate_spec(Presence::Absent, dir_epoch, dir_synced_epoch) == Rotate::SyncDirFirst
            &&& sync_wait_rank(Presence::Absent, dir_epoch, dir_synced_epoch) > 0
        },
{
}

/// F-DUR11: a SYNCING block is re-dirtied only after its bytes were copied from the flushing file to the active file.
pub proof fn thm_f_a_skipped_block_is_re_dirtied_only_with_its_bytes_in_the_active_file(p: Phase, ff: Presence, c: Copy)
    requires
        p == Phase::Syncing,
        skipped_spec(p, ff, c) == Skip::MarkDirty,
    ensures
        ff == Presence::Present,
        c == Copy::Copied,
{
}

/// F-DUR11 liveness, under FA-flushing-file-readable (a flushing file on disk that the device can read is eventually read; each flush cycle
/// reopens it when the handle is gone, so `Absent` is never permanent while the file exists, and retries the copy; the rank is the number of
/// SYNCING blocks, which each successful copy lowers by one): the copy is asked for whenever the file is present and nothing has been tried, a
/// copied block ends in `MarkDirty`, and a held block (`Absent`, or a failed copy) is held only until the next cycle's retry.
pub proof fn lemma_f_a_present_flushing_file_is_copied_from_and_the_copy_completes(p: Phase)
    requires
        p == Phase::Syncing,
    ensures
        skipped_spec(p, Presence::Present, Copy::NotTried) == Skip::CopyFromFlushing,
        skipped_spec(p, Presence::Present, Copy::Copied) == Skip::MarkDirty,
        skipped_spec(p, Presence::Absent, Copy::NotTried) == Skip::Hold,
        skipped_spec(p, Presence::Present, Copy::Failed) == Skip::Hold,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Recovery's copy-back from the flushing file
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recopy {
    /// The block needs no flush (not DIRTY or SYNCING after the `.meta` and the WAL): nothing to copy.
    Skip,
    /// A write after the rotation put the block's newest bytes in the active file: keep them.
    KeepActive,
    /// The block's bytes are only in the flushing file: copy them to the active file.
    CopyFromFlushing,
}

/// `map`: the block's phase after the `.meta` and the WAL replay. `wal_latest`: the sequence of the newest WAL record naming the block (the WAL
/// holds the writes after the `.meta`). `meta`, `meta_seq`: the phase the `.meta` lists for it and the sequence it covers. `boundary`: the
/// sequence of the newest write that was in the active file when it was rotated to the flushing file (the durable rotation marker): a write with
/// a higher sequence went to the new active file.
pub open spec fn latest_before_rotation(wal_latest: Option<u64>, meta: Phase, meta_seq: u64, boundary: u64) -> bool {
    match wal_latest {
        Some(s) => s <= boundary,
        // No write after the `.meta`: the `.meta` says where the bytes are. One taken before the rotation lists every claimed block, whatever
        // its phase; one taken after lists a block still in the flushing file as SYNCING and a block written since as DIRTY.
        None => meta_seq <= boundary || meta == Phase::Syncing,
    }
}

#[cfg(not(any(feature = "mut_f18_today", feature = "mut_f19_today", feature = "mut_copy_back_syncing_only")))]
pub open spec fn recopy_spec(map: Phase, wal_latest: Option<u64>, meta: Phase, meta_seq: u64, boundary: u64) -> Recopy {
    if !(map == Phase::Dirty || map == Phase::Syncing) {
        Recopy::Skip
    } else if latest_before_rotation(wal_latest, meta, meta_seq, boundary) {
        Recopy::CopyFromFlushing
    } else {
        Recopy::KeepActive
    }
}

/// Mutation (`mut_copy_back_syncing_only`): the handoff successor's own pick, only the blocks SYNCING, so a block the `.meta` from before
/// the rotation lists DIRTY stays in the flushing file, which is then unlinked.
#[cfg(feature = "mut_copy_back_syncing_only")]
pub open spec fn recopy_spec(map: Phase, wal_latest: Option<u64>, meta: Phase, meta_seq: u64, boundary: u64) -> Recopy {
    if map != Phase::Syncing {
        Recopy::Skip
    } else if latest_before_rotation(wal_latest, meta, meta_seq, boundary) {
        Recopy::CopyFromFlushing
    } else {
        Recopy::KeepActive
    }
}

/// Mutation (`mut_f18_today`): a block whose newest write is after the rotation is copied over from the flushing file too.
#[cfg(feature = "mut_f18_today")]
pub open spec fn recopy_spec(map: Phase, wal_latest: Option<u64>, meta: Phase, meta_seq: u64, boundary: u64) -> Recopy {
    if !(map == Phase::Dirty || map == Phase::Syncing) { Recopy::Skip } else { Recopy::CopyFromFlushing }
}

/// Today's `init.rs:231-248` (`mut_f19_today`): every block the WAL lists is "post-rotation" and keeps the active file's bytes, so a block written
/// before the rotation and listed by the WAL is read as zeros from the new active file.
#[cfg(feature = "mut_f19_today")]
pub open spec fn recopy_spec(map: Phase, wal_latest: Option<u64>, meta: Phase, meta_seq: u64, boundary: u64) -> Recopy {
    if !(map == Phase::Dirty || map == Phase::Syncing) {
        Recopy::Skip
    } else if wal_latest.is_some() || (boundary > 0 && map == Phase::Dirty) {
        Recopy::KeepActive
    } else {
        Recopy::CopyFromFlushing
    }
}

pub fn recopy_verdict(map: Phase, wal_latest: Option<u64>, meta: Phase, meta_seq: u64, boundary: u64) -> (r: Recopy)
    ensures
        r == recopy_spec(map, wal_latest, meta, meta_seq, boundary),
{
    match map {
        Phase::Dirty | Phase::Syncing => {},
        _ => return Recopy::Skip,
    }
    if cfg!(feature = "mut_copy_back_syncing_only") && !matches!(map, Phase::Syncing) {
        return Recopy::Skip;
    }
    if cfg!(feature = "mut_f18_today") {
        return Recopy::CopyFromFlushing;
    }
    if cfg!(feature = "mut_f19_today") {
        return if wal_latest.is_some() || (boundary > 0 && matches!(map, Phase::Dirty)) { Recopy::KeepActive } else { Recopy::CopyFromFlushing };
    }
    let before = match wal_latest {
        Some(s) => s <= boundary,
        None => meta_seq <= boundary || matches!(meta, Phase::Syncing),
    };
    if before { Recopy::CopyFromFlushing } else { Recopy::KeepActive }
}

/// F-DUR17 (H-1): recovery copies a block from the flushing file exactly when its newest write was before the rotation, and keeps the active
/// file's bytes exactly when it was after: a block the WAL lists with a sequence at or below the boundary is copied, one above it is kept.
pub proof fn thm_f_recovery_copies_exactly_the_blocks_written_before_the_rotation(
    map: Phase,
    wal_latest: Option<u64>,
    meta: Phase,
    meta_seq: u64,
    boundary: u64,
)
    requires
        map == Phase::Dirty || map == Phase::Syncing,
    ensures
        wal_latest is Some ==> (recopy_spec(map, wal_latest, meta, meta_seq, boundary) == Recopy::CopyFromFlushing <==> wal_latest->Some_0 <= boundary),
        wal_latest is Some ==> (recopy_spec(map, wal_latest, meta, meta_seq, boundary) == Recopy::KeepActive <==> wal_latest->Some_0 > boundary),
        wal_latest is None && meta_seq <= boundary ==> recopy_spec(map, wal_latest, meta, meta_seq, boundary) == Recopy::CopyFromFlushing,
        wal_latest is None && meta == Phase::Syncing ==> recopy_spec(map, wal_latest, meta, meta_seq, boundary) == Recopy::CopyFromFlushing,
{
}

/// The unlink: the flushing file is unlinked only after the copy-back has judged every block the `.meta` or the WAL names, over its
/// recovered phase (`init::copy_back_flushing`, the one copy-back of a cold open and of a takeover). A block whose bytes are only in the
/// file (it needs a flush and its newest write is before the rotation) is copied, so none is left behind.
pub proof fn thm_f_no_block_whose_bytes_are_only_in_the_flushing_file_is_left_behind(
    meta: Phase,
    wal_latest: Option<u64>,
    meta_seq: u64,
    boundary: u64,
)
    requires
        recovered_spec(meta, wal_latest is Some) == Phase::Dirty,
        latest_before_rotation(wal_latest, meta, meta_seq, boundary),
    ensures
        recopy_spec(recovered_spec(meta, wal_latest is Some), wal_latest, meta, meta_seq, boundary) == Recopy::CopyFromFlushing,
{
}

/// F-DUR17 liveness (validator completeness): a block in flight is always given a source (copy or keep), never left undecided, and a block that is
/// not in flight needs none.
pub proof fn lemma_f_every_block_in_flight_has_a_source(map: Phase, wal_latest: Option<u64>, meta: Phase, meta_seq: u64, boundary: u64)
    ensures
        (map == Phase::Dirty || map == Phase::Syncing) ==> recopy_spec(map, wal_latest, meta, meta_seq, boundary) != Recopy::Skip,
        !(map == Phase::Dirty || map == Phase::Syncing) ==> recopy_spec(map, wal_latest, meta, meta_seq, boundary) == Recopy::Skip,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// What a missing flushing file means
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Absent {
    /// The eviction is in the `.meta` on disk: the store holds the block.
    ToNotPresent,
    /// The block's bytes are in the active file: flush it again.
    ToDirty,
}

/// `meta`: the phase the `.meta` on disk, read now, lists for a block the map says is SYNCING.
#[cfg(not(feature = "mut_f14_today"))]
pub open spec fn absent_spec(meta: Phase) -> Absent {
    if stale(meta) { Absent::ToDirty } else { Absent::ToNotPresent }
}

/// Today's `flush.rs:496`: absence is read as "the predecessor's flush completed".
#[cfg(feature = "mut_f14_today")]
pub open spec fn absent_spec(meta: Phase) -> Absent {
    Absent::ToNotPresent
}

pub fn absent_flushing(meta: Phase) -> (r: Absent)
    ensures
        r == absent_spec(meta),
{
    if cfg!(feature = "mut_f14_today") {
        return Absent::ToNotPresent;
    }
    match meta {
        Phase::Syncing | Phase::Dirty => Absent::ToDirty,
        Phase::NotPresent | Phase::Clean => Absent::ToNotPresent,
    }
}

/// F-DUR14: an absent flushing file evicts a block only when the `.meta` on disk lists it clear (its eviction was checkpointed, which `unlink_spec`
/// requires before any unlink); and the DIRTY it chooses otherwise is safe: with the flushing file gone, a block the `.meta` lists as needing a
/// flush has its bytes in the active file (`inv_a`, `inv_c`: a failed flush's copy-back, or a rotation whose rename was lost). So a block a failed
/// flush gave back is never evicted, and an evicted one is never re-flushed from zeros. (The WAL's own marks are `durability::recover_plan`'s.)
pub proof fn thm_f_an_absent_flushing_file_never_means_done(f: Fl, b: int)
    requires
        disk_ok(f),
        disk_reads(f),
        !f.has_f,
    ensures
        absent_spec((f.meta)(b)) == Absent::ToNotPresent ==> !stale((f.meta)(b)),
        absent_spec((f.meta)(b)) == Absent::ToDirty ==> (f.ad)(b),
{
    if stale((f.meta)(b)) {
        assert(needs(f, b));
    }
}

/// F-DUR14 liveness: neither outcome refuses; both are progress (a DIRTY block is flushed by the scheduler, a NOT_PRESENT one is read from the
/// store). There is no third case.
pub proof fn lemma_f_an_absent_flushing_file_always_resolves(meta: Phase)
    ensures
        absent_spec(meta) == Absent::ToDirty || absent_spec(meta) == Absent::ToNotPresent,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The WAL and a fresh cache: recovery fails closed
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalOpenResult {
    Opened,
    /// Another process holds the WAL's lock.
    WouldBlock,
    /// Any other error.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalOpen {
    Proceed,
    /// Refuse with `CacheError::Locked`.
    RefuseLocked,
    /// Refuse with a typed I/O error; the file stays on disk (it holds the dirty marks of writes the guest was told are durable).
    RefuseKeepFile,
}

#[cfg(not(feature = "mut_f6_today"))]
pub open spec fn wal_open_spec(r: WalOpenResult) -> WalOpen {
    match r {
        WalOpenResult::Opened => WalOpen::Proceed,
        WalOpenResult::WouldBlock => WalOpen::RefuseLocked,
        WalOpenResult::Failed => WalOpen::RefuseKeepFile,
    }
}

/// Today's `init.rs:168-171`: any other error removes the WAL, recreates it and proceeds.
#[cfg(feature = "mut_f6_today")]
pub open spec fn wal_open_spec(r: WalOpenResult) -> WalOpen {
    match r {
        WalOpenResult::WouldBlock => WalOpen::RefuseLocked,
        _ => WalOpen::Proceed,
    }
}

pub fn wal_open_verdict(r: WalOpenResult) -> (v: WalOpen)
    ensures
        v == wal_open_spec(r),
{
    match r {
        WalOpenResult::Opened => WalOpen::Proceed,
        WalOpenResult::WouldBlock => WalOpen::RefuseLocked,
        WalOpenResult::Failed => if cfg!(feature = "mut_f6_today") { WalOpen::Proceed } else { WalOpen::RefuseKeepFile },
    }
}

/// F-DUR6: the cache proceeds past a WAL that failed to open only never: `Proceed` only when it opened, so the failure never ends in a removed
/// and recreated (emptied) WAL.
pub proof fn thm_f_a_wal_that_fails_to_open_is_never_replaced(r: WalOpenResult)
    ensures
        wal_open_spec(r) == WalOpen::Proceed ==> r == WalOpenResult::Opened,
{
}

/// F-DUR6 liveness (validator completeness): a WAL that opened is never refused.
pub proof fn lemma_f_a_wal_that_opens_is_admitted()
    ensures
        wal_open_spec(WalOpenResult::Opened) == WalOpen::Proceed,
{
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadFailure {
    /// `UnexpectedEof`: the last record is short (a crash tore it).
    ShortRecord,
    /// Any other read error (EIO, ...).
    Io,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replay {
    /// Keep the entries read so far; the file ends here.
    StopAtTornTail,
    /// Fail the replay with the error: the cache refuses to open.
    FailRead,
}

#[cfg(not(feature = "mut_f10_today"))]
pub open spec fn replay_read_spec(e: ReadFailure) -> Replay {
    match e {
        ReadFailure::ShortRecord => Replay::StopAtTornTail,
        ReadFailure::Io => Replay::FailRead,
    }
}

/// Today's `wal.rs:397`: every error that is not a bad CRC is a torn tail.
#[cfg(feature = "mut_f10_today")]
pub open spec fn replay_read_spec(e: ReadFailure) -> Replay {
    Replay::StopAtTornTail
}

pub fn replay_read_verdict(e: ReadFailure) -> (r: Replay)
    ensures
        r == replay_read_spec(e),
{
    match e {
        ReadFailure::ShortRecord => Replay::StopAtTornTail,
        ReadFailure::Io => if cfg!(feature = "mut_f10_today") { Replay::StopAtTornTail } else { Replay::FailRead },
    }
}

/// F-DUR10: a replay stops at a read failure only at a short record, and an I/O error always fails the replay (it never silently drops later entries).
pub proof fn thm_f_an_io_error_is_never_a_torn_tail(e: ReadFailure)
    ensures
        replay_read_spec(e) == Replay::StopAtTornTail ==> e == ReadFailure::ShortRecord,
        e == ReadFailure::Io ==> replay_read_spec(e) == Replay::FailRead,
{
}

/// F-DUR10 liveness (validator completeness): a short record is always a torn tail, so a crash's torn WAL replays.
pub proof fn lemma_f_a_short_record_is_always_a_torn_tail()
    ensures
        replay_read_spec(ReadFailure::ShortRecord) == Replay::StopAtTornTail,
{
}

/// What an earlier export of the same name left in the cache directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaFact {
    Absent,
    /// Readable, and lists no block as SYNCING or DIRTY.
    Clear,
    /// Readable, and lists a block as SYNCING or DIRTY.
    Lists,
    Unreadable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fresh {
    Proceed,
    RefuseWal,
    RefuseMeta,
    RefuseFlushing,
}

#[cfg(not(feature = "mut_f12_today"))]
pub open spec fn fresh_open_spec(wal_entries: u64, meta: MetaFact, flushing: Presence) -> Fresh {
    if flushing == Presence::Present {
        Fresh::RefuseFlushing
    } else if wal_entries > 0 {
        Fresh::RefuseWal
    } else if meta == MetaFact::Lists || meta == MetaFact::Unreadable {
        Fresh::RefuseMeta
    } else {
        Fresh::Proceed
    }
}

/// Today's `init.rs:413`: nothing is looked at.
#[cfg(feature = "mut_f12_today")]
pub open spec fn fresh_open_spec(wal_entries: u64, meta: MetaFact, flushing: Presence) -> Fresh {
    Fresh::Proceed
}

pub fn fresh_open_verdict(wal_entries: u64, meta: MetaFact, flushing: Presence) -> (r: Fresh)
    ensures
        r == fresh_open_spec(wal_entries, meta, flushing),
{
    if cfg!(feature = "mut_f12_today") {
        return Fresh::Proceed;
    }
    match flushing {
        Presence::Present => return Fresh::RefuseFlushing,
        Presence::Absent => {},
    }
    if wal_entries > 0 {
        return Fresh::RefuseWal;
    }
    match meta {
        MetaFact::Lists | MetaFact::Unreadable => Fresh::RefuseMeta,
        MetaFact::Absent | MetaFact::Clear => Fresh::Proceed,
    }
}

/// F-DUR12: a fresh cache is opened only over a directory with no flushing file, a WAL with no entries and no `.meta` that lists unflushed blocks (or
/// that cannot be read): the next `open()` can never replay an earlier export's stale entries over stale cache bytes.
pub proof fn thm_f_a_fresh_cache_never_opens_over_unflushed_state(wal_entries: u64, meta: MetaFact, flushing: Presence)
    ensures
        fresh_open_spec(wal_entries, meta, flushing) == Fresh::Proceed ==> {
            &&& wal_entries == 0
            &&& flushing == Presence::Absent
            &&& meta != MetaFact::Lists
            &&& meta != MetaFact::Unreadable
        },
{
}

/// F-DUR12 liveness (validator completeness): a directory holding nothing unflushed is admitted.
pub proof fn lemma_f_a_clean_directory_is_admitted(meta: MetaFact)
    requires
        meta == MetaFact::Absent || meta == MetaFact::Clear,
    ensures
        fresh_open_spec(0, meta, Presence::Absent) == Fresh::Proceed,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Clean-cache integrity
// ---------------------------------------------------------------------------------------------------------------------------------

/// A 128-bit content hash (`Blake3Hash`) as two words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Digest {
    pub lo: u64,
    pub hi: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanRead {
    /// The bytes hash to the key: serve them.
    Serve,
    /// They do not: the entry is corrupt; read the block from the store as a miss.
    Discard,
}

#[cfg(not(feature = "mut_f15_today"))]
pub open spec fn clean_read_spec(key: Digest, computed: Digest) -> CleanRead {
    if key.lo == computed.lo && key.hi == computed.hi { CleanRead::Serve } else { CleanRead::Discard }
}

/// Today's `read.rs:784`: a hit is returned as found.
#[cfg(feature = "mut_f15_today")]
pub open spec fn clean_read_spec(key: Digest, computed: Digest) -> CleanRead {
    CleanRead::Serve
}

/// `key`: the hash the pack index names for the block (the clean cache's key). `computed`: the hash of the bytes the cache returned.
pub fn clean_read_verdict(key: Digest, computed: Digest) -> (r: CleanRead)
    ensures
        r == clean_read_spec(key, computed),
{
    if cfg!(feature = "mut_f15_today") {
        return CleanRead::Serve;
    }
    if key.lo == computed.lo && key.hi == computed.hi { CleanRead::Serve } else { CleanRead::Discard }
}

/// F-DUR15: bytes from the clean cache are served only when they hash to the key the pack index names for the block.
pub proof fn thm_f_a_clean_cache_hit_serves_only_bytes_that_hash_to_its_key(key: Digest, computed: Digest)
    ensures
        clean_read_spec(key, computed) == CleanRead::Serve ==> computed == key,
{
}

/// F-DUR15 liveness: a discarded hit is a miss (`read_locate::cold_location` with `cached == false` is a fetch from the store for a block the
/// index names with data), and bytes that match are served.
pub proof fn lemma_f_a_discarded_hit_is_fetched_from_the_store(key: Digest, computed: Digest, comp_length: u32)
    requires
        comp_length != 0,
        clean_read_spec(key, computed) == CleanRead::Discard,
    ensures
        crate::read_locate::cold_location_spec(true, comp_length, false) == crate::read_locate::Cold::Fetch,
        clean_read_spec(key, key) == CleanRead::Serve,
{
}

} // verus!
