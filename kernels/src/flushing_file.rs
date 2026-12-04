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
//! * [`absent_flushing`]: what a missing flushing file means for a block the map says is SYNCING: evicted only if the `.meta` on disk shows the
//!   eviction checkpointed; otherwise DIRTY. Absence alone never means "done".
//! * [`wal_open_verdict`], [`replay_read_verdict`], [`fresh_open_verdict`]: recovery fails closed. A WAL that cannot be opened or read is a typed
//!   refusal and stays on disk; a fresh cache refuses a directory holding an earlier export's unflushed state.
//! * [`clean_read_verdict`]: bytes from the clean cache are served only when they hash to the key they were stored under.
//!
//! The model ([`Fl`], [`fstep`]) composes the flush's steps over every block (no bound): Write, Rotate, Sync, Evict, Requeue, Snapshot and Commit
//! of a checkpoint, and Unlink. [`inv_a`], [`inv_b`], [`inv_c`] are its inductive invariants; [`thm_f_every_block_is_recoverable`] is the theorem.
//! Not modelled: CLEAN blocks (a claimed `NOT_PRESENT` block mid-materialization; the write buffer carries none across a rotation), and the
//! WAL's own replay ordering (`durability::recover_plan`).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): the behaviour of origin/main for each suspect.
//! `mut_f2_today` (the file is unlinked with evictions not yet in the `.meta`), `mut_f3_today` (unlinked with blocks stranded SYNCING),
//! `mut_f6_today` (an unreadable WAL is removed and recreated), `mut_f10_today` (an I/O error mid-WAL is a torn tail), `mut_f11_today` (a skipped
//! block with no flushing file is re-dirtied), `mut_f12_today` (a fresh cache ignores an earlier export's unflushed state), `mut_f14_today`
//! (an absent flushing file evicts every SYNCING block), `mut_f15_today` (clean-cache bytes are served without a hash check).

#[cfg(verus_only)]
use crate::flush_kernel::{step_spec, Event};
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
}

/// `syncing`: blocks in SYNCING (`syncing_block_count`). `evicted`: evictions so far (`evicted_epoch`). `checkpointed`: the evictions the last
/// durable `.meta` covers (`checkpointed_epoch`: the eviction count read before that checkpoint's snapshot).
#[cfg(not(any(feature = "mut_f2_today", feature = "mut_f3_today")))]
pub open spec fn unlink_spec(syncing: u64, evicted: u64, checkpointed: u64) -> Unlink {
    if syncing > 0 {
        Unlink::KeepStranded
    } else if checkpointed < evicted {
        Unlink::KeepUncheckpointed
    } else {
        Unlink::Unlink
    }
}

/// Today's `flush.rs:1048-1073` (a file no rotation owns is unlinked) and `:1719-1735` (the flags are cleared whether or not the checkpoint
/// succeeded): the checkpoint is never asked.
#[cfg(feature = "mut_f2_today")]
pub open spec fn unlink_spec(syncing: u64, evicted: u64, checkpointed: u64) -> Unlink {
    if syncing > 0 { Unlink::KeepStranded } else { Unlink::Unlink }
}

/// Today's `flush.rs:1814-1823` (`sync_manifest` unlinks after its own checkpoint): stranded blocks are never asked.
#[cfg(feature = "mut_f3_today")]
pub open spec fn unlink_spec(syncing: u64, evicted: u64, checkpointed: u64) -> Unlink {
    if checkpointed < evicted { Unlink::KeepUncheckpointed } else { Unlink::Unlink }
}

pub fn unlink_verdict(syncing: u64, evicted: u64, checkpointed: u64) -> (r: Unlink)
    ensures
        r == unlink_spec(syncing, evicted, checkpointed),
{
    if cfg!(feature = "mut_f2_today") {
        return if syncing > 0 { Unlink::KeepStranded } else { Unlink::Unlink };
    }
    if cfg!(feature = "mut_f3_today") {
        return if checkpointed < evicted { Unlink::KeepUncheckpointed } else { Unlink::Unlink };
    }
    if syncing > 0 {
        Unlink::KeepStranded
    } else if checkpointed < evicted {
        Unlink::KeepUncheckpointed
    } else {
        Unlink::Unlink
    }
}

/// F-liveness (stranded): once the stranded blocks are given back (the copy to the active file succeeds: the fairness axiom is that a
/// readable device is eventually read, each flush cycle retrying the copy) and every eviction is checkpointed, the file is unlinked.
pub proof fn lemma_f_stranded_blocks_given_back_release_the_file(evicted: u64, checkpointed: u64)
    requires
        checkpointed >= evicted,
    ensures
        unlink_spec(0, evicted, checkpointed) == Unlink::Unlink,
{
}

/// F-liveness (uncheckpointed): a checkpoint whose snapshot began after the last eviction (`started >= evicted`; the flush retries the
/// checkpoint before it refuses a cycle) sets `checkpointed = started`, and then no block stranded means the file is unlinked.
pub proof fn lemma_f_a_checkpoint_after_the_last_eviction_releases_the_file(evicted: u64, started: u64)
    requires
        started >= evicted,
    ensures
        unlink_spec(0, evicted, started) == Unlink::Unlink,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The model
// ---------------------------------------------------------------------------------------------------------------------------------

/// A phase `.meta` lists as needing a flush: recovery flushes such a block again.
pub open spec fn stale(p: Phase) -> bool {
    p == Phase::Syncing || p == Phase::Dirty
}

/// The write cache of one volume, blocks indexed by any integer. A block's "latest bytes" are what the guest last wrote.
pub struct Fl {
    /// The in-memory phase.
    pub phase: spec_fn(int) -> Phase,
    /// The phase the `.meta` on disk lists.
    pub meta: spec_fn(int) -> Phase,
    /// The phases the checkpoint in progress snapshotted (it commits them to `meta`).
    pub snap: spec_fn(int) -> Phase,
    /// The active file holds the block's latest bytes.
    pub active: spec_fn(int) -> bool,
    /// The flushing file holds the block's latest bytes.
    pub ff: spec_fn(int) -> bool,
    /// The manifest in the store names the block's latest content.
    pub store: spec_fn(int) -> bool,
    /// The flushing file exists on disk.
    pub has_f: bool,
    /// Evictions so far (SYNCING to NOT_PRESENT).
    pub evicted: u64,
    /// `evicted` when the checkpoint in progress took its snapshot.
    pub snap_epoch: u64,
    /// The evictions the `.meta` on disk covers.
    pub ckpt: u64,
}

pub enum FEvent {
    /// The guest's write to block `b` is acknowledged.
    Write { b: int },
    /// A flush rotates: the active file becomes the flushing file, every DIRTY block is claimed.
    Rotate,
    /// The manifest naming the claimed block's content is in the store.
    Sync { b: int },
    Evict { b: int, covered: bool },
    /// A failed flush copies the block's bytes from the flushing file to the active file and gives it back.
    Requeue { b: int },
    /// A checkpoint takes its snapshot of the block states.
    Snapshot,
    /// The checkpoint's `.meta` is durable.
    Commit,
    /// The flushing file is unlinked; `syncing` is the block counter.
    Unlink { syncing: u64 },
}

pub open spec fn none_syncing(f: Fl) -> bool {
    forall|b: int| #[trigger] (f.phase)(b) != Phase::Syncing
}

/// `syncing_block_count == 0` exactly when no block is SYNCING (`block_counters`, proven there; the same link `flush_kernel::counts_match` states).
pub open spec fn counts_match(f: Fl, syncing: u64) -> bool {
    syncing == 0 <==> none_syncing(f)
}

pub open spec fn enabled(f: Fl, e: FEvent) -> bool {
    match e {
        FEvent::Rotate => !f.has_f,
        FEvent::Sync { b } => (f.phase)(b) == Phase::Syncing,
        // An eviction names `covered` only when the store holds the claimed content. (2^64 evictions are unreachable.)
        FEvent::Evict { b, covered } => (covered ==> (f.store)(b)) && f.evicted < u64::MAX,
        // The copy can only read what the flushing file holds.
        FEvent::Requeue { b } => (f.phase)(b) == Phase::Syncing ==> (f.has_f && (f.ff)(b)),
        FEvent::Unlink { syncing } => f.has_f && counts_match(f, syncing) && unlink_spec(syncing, f.evicted, f.ckpt) == Unlink::Unlink,
        _ => true,
    }
}

pub open spec fn fstep(f: Fl, e: FEvent) -> Fl {
    match e {
        FEvent::Write { b } => Fl {
            phase: |i: int| if i == b { step_spec((f.phase)(i), Event::Write) } else { (f.phase)(i) },
            active: |i: int| if i == b { true } else { (f.active)(i) },
            ff: |i: int| if i == b { false } else { (f.ff)(i) },
            store: |i: int| if i == b { false } else { (f.store)(i) },
            ..f
        },
        FEvent::Rotate => Fl {
            phase: |i: int| step_spec((f.phase)(i), Event::Claim),
            ff: |i: int| (f.active)(i),
            active: |i: int| false,
            has_f: true,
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
                active: |i: int| if i == b && p == Phase::Syncing { true } else { (f.active)(i) },
                ..f
            }
        },
        FEvent::Snapshot => Fl { snap: f.phase, snap_epoch: f.evicted, ..f },
        FEvent::Commit => Fl { meta: f.snap, ckpt: f.snap_epoch, ..f },
        FEvent::Unlink { syncing } => Fl { has_f: false, ..f },
    }
}

/// A DIRTY block's bytes are in the active file; a SYNCING block's are in the flushing file, which exists; no block is CLEAN (not modelled).
pub open spec fn inv_a(f: Fl) -> bool {
    forall|b: int| {
        &&& (#[trigger] (f.phase)(b) == Phase::Dirty ==> (f.active)(b))
        &&& ((f.phase)(b) == Phase::Syncing ==> f.has_f && (f.ff)(b))
        &&& (f.phase)(b) != Phase::Clean
    }
}

/// The checkpoint counters: `ckpt <= snap_epoch <= evicted`; a block evicted since the snapshot, or since the commit, is counted; and with no
/// flushing file every eviction is committed.
pub open spec fn inv_b(f: Fl) -> bool {
    &&& f.ckpt <= f.snap_epoch && f.snap_epoch <= f.evicted
    &&& forall|b: int| #[trigger] (f.phase)(b) == Phase::NotPresent && stale((f.snap)(b)) ==> f.evicted > f.snap_epoch
    &&& forall|b: int| #[trigger] (f.phase)(b) == Phase::NotPresent && stale((f.meta)(b)) ==> f.evicted > f.ckpt
    &&& !f.has_f ==> f.ckpt >= f.evicted
}

/// A NOT_PRESENT block reads the store's latest; one the `.meta` still lists as needing a flush has its bytes in the flushing file.
pub open spec fn inv_c(f: Fl) -> bool {
    forall|b: int| #[trigger] (f.phase)(b) == Phase::NotPresent ==> {
        &&& (f.store)(b)
        &&& (stale((f.meta)(b)) ==> f.has_f && (f.ff)(b))
        &&& (stale((f.snap)(b)) ==> (f.ff)(b))
    }
}

/// After a crash, recovery finds the block's latest bytes: in the active file, in the flushing file (which exists), or in the store with a
/// `.meta` that does not send the block back to the flush.
pub open spec fn recoverable(f: Fl, b: int) -> bool {
    (f.active)(b) || (f.has_f && (f.ff)(b)) || ((f.store)(b) && !stale((f.meta)(b)))
}

/// A volume nothing has been written to: every block NOT_PRESENT with the store's content, no flushing file, nothing evicted.
pub open spec fn fresh(f: Fl) -> bool {
    &&& forall|b: int| #[trigger] (f.phase)(b) == Phase::NotPresent && !stale((f.meta)(b)) && !stale((f.snap)(b)) && (f.store)(b)
    &&& !f.has_f && f.evicted == 0 && f.snap_epoch == 0 && f.ckpt == 0
}

pub proof fn lemma_f_a_fresh_volume_is_in_the_invariants(f: Fl)
    requires
        fresh(f),
    ensures
        inv_a(f),
        inv_b(f),
        inv_c(f),
{
}

/// F-DUR3: `inv_a` holds after every step. Unlinking with a block SYNCING (its bytes only in the file) breaks it.
pub proof fn thm_f_the_flushing_file_stays_while_a_block_is_stranded(f: Fl, e: FEvent)
    requires
        inv_a(f),
        enabled(f, e),
    ensures
        inv_a(fstep(f, e)),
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

/// F-DUR2: `inv_b` holds after every step. Unlinking with an eviction not yet in the `.meta` breaks `!has_f ==> ckpt >= evicted`.
pub proof fn thm_f_the_flushing_file_stays_until_every_eviction_is_in_the_meta(f: Fl, e: FEvent)
    requires
        inv_a(f),
        inv_b(f),
        enabled(f, e),
    ensures
        inv_b(fstep(f, e)),
{
    let w = fstep(f, e);
    match e {
        FEvent::Evict { b, covered } => {
            assert forall|i: int| #[trigger] (w.phase)(i) == Phase::NotPresent && stale((w.snap)(i)) implies w.evicted > w.snap_epoch by {
                if i != b {
                    assert((f.phase)(i) == Phase::NotPresent);
                }
            }
            assert forall|i: int| #[trigger] (w.phase)(i) == Phase::NotPresent && stale((w.meta)(i)) implies w.evicted > w.ckpt by {
                if i != b {
                    assert((f.phase)(i) == Phase::NotPresent);
                }
            }
        },
        _ => {},
    }
}

/// `inv_c` holds after every step.
pub proof fn lemma_f_every_step_keeps_inv_c(f: Fl, e: FEvent)
    requires
        inv_a(f),
        inv_b(f),
        inv_c(f),
        enabled(f, e),
    ensures
        inv_c(fstep(f, e)),
{
    let w = fstep(f, e);
    match e {
        FEvent::Evict { b, covered } => {
            assert forall|i: int| #[trigger] (w.phase)(i) == Phase::NotPresent implies (w.store)(i) && (stale((w.meta)(i)) ==> w.has_f && (w.ff)(i)) && (stale((w.snap)(i)) ==> (w.ff)(i)) by {
                if i != b {
                    assert((f.phase)(i) == Phase::NotPresent);
                }
            }
        },
        FEvent::Commit => {
            assert forall|i: int| #[trigger] (w.phase)(i) == Phase::NotPresent implies (w.store)(i) && (stale((w.meta)(i)) ==> w.has_f && (w.ff)(i)) && (stale((w.snap)(i)) ==> (w.ff)(i)) by {
                assert((f.phase)(i) == Phase::NotPresent ==> (f.store)(i) && (stale((f.snap)(i)) ==> (f.ff)(i)));
                if stale((w.meta)(i)) {
                    assert(stale((f.snap)(i)));
                    assert(f.evicted > f.snap_epoch);
                }
            }
        },
        FEvent::Unlink { syncing } => {
            assert forall|i: int| #[trigger] (w.phase)(i) == Phase::NotPresent implies (w.store)(i) && (stale((w.meta)(i)) ==> w.has_f && (w.ff)(i)) && (stale((w.snap)(i)) ==> (w.ff)(i)) by {
                assert((f.phase)(i) == Phase::NotPresent ==> (f.store)(i));
                if stale((f.meta)(i)) {
                    assert(f.evicted > f.ckpt);
                }
                if stale((f.snap)(i)) {
                    assert(f.evicted > f.snap_epoch);
                }
            }
        },
        _ => {},
    }
}

/// The theorem (no bound on the blocks): in every reachable state a crash and recovery finds every block's latest bytes.
pub proof fn thm_f_every_block_is_recoverable(f: Fl, b: int)
    requires
        inv_a(f),
        inv_c(f),
    ensures
        recoverable(f, b),
{
    let p = (f.phase)(b);
    assert(p != Phase::Clean);
    assert(p == Phase::Dirty || p == Phase::Syncing || p == Phase::NotPresent);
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

/// F-DUR11 liveness: the copy is asked for whenever the flushing file is there and nothing has been tried, and a re-dirtied block is
/// never held: an outcome `Copied` ends in `MarkDirty`. (A `Hold` ends when the next flush cycle retries the copy: `unlink_spec` keeps the file.)
pub proof fn lemma_f_a_present_flushing_file_is_copied_from_and_the_copy_completes(p: Phase)
    requires
        p == Phase::Syncing,
    ensures
        skipped_spec(p, Presence::Present, Copy::NotTried) == Skip::CopyFromFlushing,
        skipped_spec(p, Presence::Present, Copy::Copied) == Skip::MarkDirty,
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
        inv_a(f),
        inv_c(f),
        !f.has_f,
    ensures
        absent_spec((f.meta)(b)) == Absent::ToNotPresent ==> !stale((f.meta)(b)),
        absent_spec((f.meta)(b)) == Absent::ToDirty ==> (f.active)(b),
{
    thm_f_every_block_is_recoverable(f, b);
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

/// F-DUR10: a replay drops the rest of the file only at a short record; an I/O error never silently drops later entries.
pub proof fn thm_f_an_io_error_is_never_a_torn_tail(e: ReadFailure)
    ensures
        replay_read_spec(e) == Replay::StopAtTornTail ==> e == ReadFailure::ShortRecord,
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
pub open spec fn fresh_open_spec(wal_len: u64, meta: MetaFact, flushing: Presence) -> Fresh {
    if flushing == Presence::Present {
        Fresh::RefuseFlushing
    } else if wal_len > 0 {
        Fresh::RefuseWal
    } else if meta == MetaFact::Lists || meta == MetaFact::Unreadable {
        Fresh::RefuseMeta
    } else {
        Fresh::Proceed
    }
}

/// Today's `init.rs:413`: nothing is looked at.
#[cfg(feature = "mut_f12_today")]
pub open spec fn fresh_open_spec(wal_len: u64, meta: MetaFact, flushing: Presence) -> Fresh {
    Fresh::Proceed
}

pub fn fresh_open_verdict(wal_len: u64, meta: MetaFact, flushing: Presence) -> (r: Fresh)
    ensures
        r == fresh_open_spec(wal_len, meta, flushing),
{
    if cfg!(feature = "mut_f12_today") {
        return Fresh::Proceed;
    }
    match flushing {
        Presence::Present => return Fresh::RefuseFlushing,
        Presence::Absent => {},
    }
    if wal_len > 0 {
        return Fresh::RefuseWal;
    }
    match meta {
        MetaFact::Lists | MetaFact::Unreadable => Fresh::RefuseMeta,
        MetaFact::Absent | MetaFact::Clear => Fresh::Proceed,
    }
}

/// F-DUR12: a fresh cache is opened only over a directory with no flushing file, an empty WAL and no `.meta` that lists unflushed blocks (or
/// that cannot be read): the next `open()` can never replay an earlier export's stale entries over stale cache bytes.
pub proof fn thm_f_a_fresh_cache_never_opens_over_unflushed_state(wal_len: u64, meta: MetaFact, flushing: Presence)
    ensures
        fresh_open_spec(wal_len, meta, flushing) == Fresh::Proceed ==> {
            &&& wal_len == 0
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
