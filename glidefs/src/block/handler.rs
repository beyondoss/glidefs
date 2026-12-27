// Truncating casts here are block-index → `usize` and byte-offset deltas
// (`write_start - offset`) → `usize`, all lossless on the 64-bit targets GlideFS
// runs on. Scoped to this one lint so `cast_possible_wrap` / `cast_sign_loss`
// stay active and catch genuinely new sign/wrap mistakes.
#![allow(clippy::cast_possible_truncation)]
//! Transport-agnostic block I/O handler.
//!
//! This module provides:
//! - `BlockHandler`: Thin handler that uses WriteCache for all I/O
//! - `BlockDevice`: Device descriptor used during transmission phase

use super::block_map::phase_of_raw;
use super::cache::BlockCache;
use super::content_store::{ContentStore, ContentStoreError};
use super::error::{CommandError, CommandResult};
use crate::task;
use super::write_cache::CacheError;
use super::metrics::ExportMetrics;
use super::pack_index_cache::PackIndexCache;
use super::readahead::SequentialDetector;
use super::state::Active;
use super::volume_manifest::VolumeManifest;
use super::write_cache::WriteCache;
use super::write_trace::WriteTracer;
use super::write_cache::ClaimSet;
use bytes::{Bytes, BytesMut};
use glidefs_kernels::durability::Brings;
use glidefs_kernels::{backfill_kernel, chunk_delta, trim_kernel};
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;
use tokio::sync::Notify;

// ============================================================================
// Test-only: deterministic interleaving infrastructure
// ============================================================================

/// Steps in the backfill_and_write path where concurrent writers can interleave.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillStep {
    /// After initial block state check (knows if NOT_PRESENT/CLEAN/DIRTY/SYNCING).
    StateChecked,
    /// After resolve_block_for_backfill returns (has `prior` data from S3 or SSD).
    S3FetchDone,
    /// After post-fetch state re-check.
    PostFetchRecheck,
    /// Before try_claim_block CAS.
    BeforeCas,
    /// After CAS result (winner or loser decided).
    AfterCas,
    /// Before cache.write (full-block merge for winner, sub-block for loser/fast-path).
    BeforeWrite,
}

/// Event sent by a writer at each sync point.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone)]
pub struct BackfillEvent {
    pub writer_id: u64,
    pub step: BackfillStep,
    pub block_idx: usize,
    /// Block state at the time of the event.
    pub block_state: u8,
}

/// Sync point controller for deterministic interleaving tests.
///
/// Each writer sends events at critical points and waits for the test to
/// release it. The test receives events, decides ordering, and sends
/// proceed signals to advance specific writers.
#[cfg(feature = "test-utils")]
pub struct BackfillSyncPoints {
    /// Writer → test: "I'm at step X".
    event_tx: tokio::sync::mpsc::UnboundedSender<BackfillEvent>,
    /// Per-writer proceed channels. Test sends () to release a specific writer.
    /// Keyed by writer_id. Writers register on first use.
    proceed_channels: parking_lot::Mutex<
        std::collections::HashMap<u64, tokio::sync::mpsc::UnboundedSender<()>>,
    >,
    /// Counter for assigning writer IDs.
    next_writer_id: AtomicU64,
}

#[cfg(feature = "test-utils")]
impl BackfillSyncPoints {
    /// Create a new sync point controller. Returns (controller, event_receiver).
    pub fn new() -> (
        Arc<Self>,
        tokio::sync::mpsc::UnboundedReceiver<BackfillEvent>,
    ) {
        let (event_tx, event_rx) = tokio::sync::mpsc::unbounded_channel();
        let sp = Arc::new(Self {
            event_tx,
            proceed_channels: parking_lot::Mutex::new(std::collections::HashMap::new()),
            next_writer_id: AtomicU64::new(0),
        });
        (sp, event_rx)
    }

    /// Allocate a writer ID and return its proceed receiver.
    fn register_writer(&self) -> (u64, tokio::sync::mpsc::UnboundedReceiver<()>) {
        let id = self.next_writer_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        self.proceed_channels.lock().insert(id, tx);
        (id, rx)
    }

    /// Release a specific writer to proceed past its current gate.
    pub fn release(&self, writer_id: u64) {
        let channels = self.proceed_channels.lock();
        if let Some(tx) = channels.get(&writer_id) {
            let _ = tx.send(());
        }
    }
}

/// Block device descriptor used during transmission phase.
#[derive(Clone)]
pub struct BlockDevice {
    pub name: Vec<u8>,
    pub size: u64,
}

/// Handler for block I/O operations using write-behind cache.
///
/// This is a thin layer that delegates all I/O to the WriteCache.
/// The key performance benefit: `flush()` only syncs to local SSD,
/// not to S3 (which happens asynchronously in the background).
///
/// Reads use read-through caching: if a block isn't present locally,
/// it's fetched from S3 on demand.
///
/// Reject writes to new blocks when SSD utilization exceeds this ratio.
/// Overwrites to already-present blocks are allowed (no new SSD space).
const WRITE_REJECT_THRESHOLD: f64 = 0.95;

/// What a ZC write holds from `pre_write` to the end of its I/O: its claims, then the rotation gate (the
/// claims are given back first, under the gate). It rides in the inflight slot's keepalive and drops at
/// `finalize` on success, failure and abort alike.
#[cfg(all(target_os = "linux", feature = "ublk"))]
pub struct ZcWriteHold {
    claims: ClaimSet,
    gate: parking_lot::lock_api::ArcRwLockReadGuard<parking_lot::RawRwLock, crate::block::write_cache::SyncFile>,
    /// The promote the write did under the gate (`write_order`): taken once, by the commit after the kernel's data write.
    promoted: std::cell::Cell<Option<crate::block::write_cache::Promoted>>,
}

#[cfg(all(target_os = "linux", feature = "ublk"))]
impl ZcWriteHold {
    pub fn new(
        claims: ClaimSet,
        gate: parking_lot::lock_api::ArcRwLockReadGuard<parking_lot::RawRwLock, crate::block::write_cache::SyncFile>,
        promoted: crate::block::write_cache::Promoted,
    ) -> Self {
        Self { claims, gate, promoted: std::cell::Cell::new(Some(promoted)) }
    }

    /// The data write completed: the token the commit needs. None if already taken.
    pub fn landed(&self) -> Option<crate::block::write_cache::Landed> {
        self.promoted.take().map(crate::block::write_cache::Promoted::kernel_landed)
    }

    pub fn gate(&self) -> &crate::block::write_cache::SyncFile {
        &self.gate
    }

    pub fn claims(&self) -> &ClaimSet {
        &self.claims
    }
}

/// What [`BlockHandler::blocks_differing_from`] found.
pub struct Differing {
    block_size: u64,
    blocks_per_chunk: u64,
    all: bool,
    chunks: HashSet<u32>,
    blocks: HashSet<u64>,
}

impl Differing {
    /// Whether the block holding device byte `offset` is the same in both volumes. `false`: not known.
    pub fn same(&self, offset: u64) -> bool {
        let block = offset / self.block_size;
        !self.all && !self.blocks.contains(&block) && !self.chunks.contains(&((block / self.blocks_per_chunk) as u32))
    }
}

/// Transport-agnostic: used by both NBD and ublk frontends.
pub struct BlockHandler {
    /// The write-behind cache (must be in Active state)
    cache: Arc<WriteCache<Active>>,

    /// Content-addressed S3 store for v2 pack reads
    content_store: Arc<ContentStore>,

    /// v2 clean block cache (decompressed blocks from S3 packs)
    clean_cache: Arc<dyn BlockCache>,

    /// Pack index cache for v4 block resolution
    pack_index_cache: Arc<PackIndexCache>,

    /// Volume manifest mapping chunk indices to pack lists (v4)
    volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,

    /// Device size in bytes (atomic for live resize)
    device_size: AtomicU64,

    /// Whether this export is readonly (rejects writes)
    /// Uses AtomicBool so promote_export can change it safely
    readonly: AtomicBool,

    /// Cancelled when the export is torn down: every session that holds this handler (an NBD connection) stops reading requests and drops it,
    /// so the teardown's last reference to the cache can drop (`Router::teardown_export`).
    closed: tokio_util::sync::CancellationToken,

    /// Set when a mutating handler (write/trim/write_zeroes/flush) panicked
    /// while holding `WriteCache` state mid-mutation. The mutation order is
    /// `set_present → pwrite → capture_page_crcs → transition_to_dirty →
    /// wal_append`; a panic anywhere in that sequence leaves shared state
    /// poisoned (e.g. blocks marked PRESENT with stale data, no WAL entry).
    /// While set, all subsequent read/write/trim/write_zeroes/cache/flush
    /// ops on this handler return `IoError` immediately so neither the
    /// panicking client nor any peer connection on the same export can
    /// observe the poisoned state.
    ///
    /// Intentionally has no clear-path: an operator restart of the daemon
    /// triggers WAL replay + flush recovery from S3, which is the only
    /// safe way back to a known-good state.
    degraded: AtomicBool,

    /// Tests: the next mutating entry panics once it is inside (`entered`).
    #[cfg(test)]
    panic_next: AtomicBool,

    /// The write gate through a graceful daemon handoff (`handoff::gate`, the proven `handoff_phase` kernel): `freeze_all` freezes it, drains the
    /// writes in flight and cuts it; a frozen or cut gate admits no write (`write`, `trim`, `write_zeroes` and the zero-copy entries wait at it);
    /// reads still work. Reopened by `unfreeze` when the handoff fails.
    /// A teardown closes it for good ([`Self::write_gate`]); shared so a retried teardown still holds it once the handler is gone.
    gate: Arc<crate::handoff::gate::WriteGate>,

    /// I/O metrics for this export
    metrics: Arc<ExportMetrics>,

    /// Sequential read-ahead detector
    readahead: Mutex<SequentialDetector>,

    /// SSD utilization ratio shared from ExportRouter.
    /// Used to reject writes to new blocks when SSD > 95%.
    ssd_utilization: Arc<AtomicU64>,

    /// Notifies the flush scheduler when dirty blocks reach the threshold.
    flush_notify: Arc<Notify>,

    /// Dirty blocks that start a background upload; 0 = manual. Shared with the flush scheduler, and changed while the export runs
    /// ([`Self::set_flush_threshold`]).
    flush_threshold: Arc<AtomicUsize>,

    /// Optional write trace recorder. Zero cost when None.
    write_tracer: Option<Arc<WriteTracer>>,

    /// Optional read-fault recorder. Set ONLY by the disposable boot-fault
    /// profiler (Phase 0) to capture the boot working set in first-touch order;
    /// always `None` on the production read path (one branch-predicted
    /// `Option::is_some` per read when unset). Records `TraceOp::Read`.
    read_tracer: Option<Arc<WriteTracer>>,

    /// Per-block write serialization (sharded async locks).
    ///
    /// ublk runs multiple I/O queues, so a single guest's sub-block (4 KiB)
    /// writes to ONE 128 KiB block are dispatched CONCURRENTLY across queues —
    /// i.e. multiple `backfill_and_write` calls run on the same block at once.
    /// Without serialization, two backfill→merge→write sequences to the same
    /// block race: each reads/reconstructs the full block and writes it, and the
    /// later pwrite clobbers the other's pages (a data-loss class). Holding the
    /// block's shard lock across the whole read-modify-write serializes
    /// same-block writes (`write_guard::thm_x_two_writers_inside_a_block_are_one`)
    /// without a wait cycle (`thm_x_no_wait_cycle`: shards are taken lowest first,
    /// `write_guard::next_shard`) while leaving DIFFERENT-block writes fully parallel
    /// (sharded by block index). The shard count >> queue count, so collisions
    /// between unrelated blocks are rare.
    block_write_locks: Box<[tokio::sync::Mutex<()>]>,

    /// How long `zc_prepare_write` waits for a sibling's promote slot before it fails the write (`backfill_kernel::ZC_SLOT_WAIT_DEADLINE_MS`).
    zc_slot_wait_deadline_ms: u64,

    /// How long a guest request waits for a store that is not answering ([`STORE_WAIT_MS`]).
    store_wait_ms: u64,

    /// The device is being removed: no request waits for the store any more ([`Self::end_store_waits`]).
    store_waits_ended: AtomicBool,

    /// Test-only: runs once, when a trim has read its first chunk from the manifest (what a flush that completes there does).
    #[cfg(test)]
    pub(super) trim_gap_hook: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,

    /// Test-only: sync points for deterministic interleaving tests.
    #[cfg(feature = "test-utils")]
    backfill_sync: Option<Arc<BackfillSyncPoints>>,

    /// Test-only: runs in `zc_prepare_write`'s gap between the backfill and the rotation gate (what a flush that completes there does).
    #[cfg(all(feature = "test-utils", target_os = "linux", feature = "ublk"))]
    zc_gap_hook: Option<ZcGapHook>,
}

/// Test-only: the attempt number (0 for the first), awaited in `zc_prepare_write`'s backfill-to-gate gap.
#[cfg(all(feature = "test-utils", target_os = "linux", feature = "ublk"))]
pub type ZcGapHook = Arc<dyn Fn(u32) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

/// Number of shards for per-block write serialization. Power of two so the
/// shard index is a cheap mask. Far larger than any realistic ublk queue count,
/// so two distinct blocks rarely contend.
const WRITE_LOCK_SHARDS: usize = 2048;

/// How many blocks a trim or a write-zeroes locks at a time. A block's lock is held across a store read by a write that fills it, and whoever waits
/// for that block keeps the locks it already has: over a whole range that is up to half of the volume's, over this many it is one in 128.
const ZERO_PIECE_BLOCKS: u64 = 16;

/// How long a guest request waits for a store that is not answering before it fails with EIO: what a single unanswered store request is given
/// (`request_bound::CAP_SECS`), so a store that refuses connections and one that is silent look the same to the guest. An EIO kills the program
/// that touched the page, or turns the guest's filesystem read-only, over an outage it would have outlived.
const STORE_WAIT_MS: u64 = 300_000;

/// The longest pause between two attempts of a request that waits for the store.
const STORE_WAIT_PAUSE_MS: u64 = 500;

impl BlockHandler {
    /// Create a new block handler.
    ///
    /// # Arguments
    /// * `cache` - Write-behind cache in Active state
    /// * `device_size` - Size of the block device in bytes
    /// * `readonly` - Whether this export rejects writes
    /// * `metrics` - Shared metrics for tracking I/O statistics
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cache: Arc<WriteCache<Active>>,
        content_store: Arc<ContentStore>,
        clean_cache: Arc<dyn BlockCache>,
        pack_index_cache: Arc<PackIndexCache>,
        volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
        device_size: u64,
        readonly: bool,
        metrics: Arc<ExportMetrics>,
        ssd_utilization: Arc<AtomicU64>,
        flush_notify: Arc<Notify>,
        flush_threshold: usize,
        write_tracer: Option<Arc<WriteTracer>>,
    ) -> Self {
        Self {
            cache,
            content_store,
            clean_cache,
            pack_index_cache,
            volume_manifest,
            device_size: AtomicU64::new(device_size),
            readonly: AtomicBool::new(readonly),
            degraded: AtomicBool::new(false),
            #[cfg(test)]
            panic_next: AtomicBool::new(false),
            gate: Arc::default(),
            closed: tokio_util::sync::CancellationToken::new(),
            metrics,
            readahead: Mutex::new(SequentialDetector::new()),
            ssd_utilization,
            flush_notify,
            flush_threshold: Arc::new(AtomicUsize::new(flush_threshold)),
            write_tracer,
            read_tracer: None,
            block_write_locks: (0..WRITE_LOCK_SHARDS)
                .map(|_| tokio::sync::Mutex::new(()))
                .collect(),
            zc_slot_wait_deadline_ms: glidefs_kernels::backfill_kernel::ZC_SLOT_WAIT_DEADLINE_MS,
            store_wait_ms: STORE_WAIT_MS,
            store_waits_ended: AtomicBool::new(false),
            #[cfg(test)]
            trim_gap_hook: parking_lot::Mutex::new(None),
            #[cfg(feature = "test-utils")]
            backfill_sync: None,
            #[cfg(all(feature = "test-utils", target_os = "linux", feature = "ublk"))]
            zc_gap_hook: None,
        }
    }

    /// Test-only: a shorter wait for the store.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_store_wait_ms(mut self, ms: u64) -> Self {
        self.store_wait_ms = ms;
        self
    }

    /// Test-only: a shorter slot-wait deadline, for a request that runs once.
    #[cfg(feature = "test-utils")]
    pub fn with_zc_slot_wait_deadline_ms(mut self, ms: u64) -> Self {
        self.zc_slot_wait_deadline_ms = ms;
        self.store_wait_ms = ms;
        self
    }

    /// Test-only: run `hook` in `zc_prepare_write`'s backfill-to-gate gap, each attempt.
    #[cfg(all(feature = "test-utils", target_os = "linux", feature = "ublk"))]
    pub fn with_zc_gap_hook(mut self, hook: ZcGapHook) -> Self {
        self.zc_gap_hook = Some(hook);
        self
    }

    /// Attach a read-fault recorder. Used ONLY by the disposable boot-fault
    /// profiler to capture the boot working set; never set in production.
    /// Fires when the export is torn down; sessions holding this handler end.
    pub fn closed(&self) -> &tokio_util::sync::CancellationToken {
        &self.closed
    }

    /// Tell every session holding this handler that the export is gone.
    pub fn close(&self) {
        self.closed.cancel();
    }

    /// `true`: the device is being removed, so a request that waits for the store fails now. `false`: the removal failed and the export stays.
    pub fn end_store_waits(&self, end: bool) {
        self.store_waits_ended.store(end, Ordering::Release);
    }

    /// Run a guest request, and run it again while the store does not supply the bytes it needs (`CommandError::Unfilled`) or the local disk has
    /// no room for them (`CommandError::NoSpace`; the capacity monitor's pressure flush makes room), until
    /// [`STORE_WAIT_MS`] after `started`, the device's removal or the handler's close. `attempt` gets the time its own deadlines count from. An
    /// attempt that failed holds nothing (no claim, block lock, pin or gate admission), so a request that waits here holds up no flush, handoff,
    /// teardown or other request. Running a write again is safe: it was not acknowledged, and it writes the same bytes.
    async fn ride_out<T, F: std::future::Future<Output = CommandResult<T>>>(
        &self,
        op: &'static str,
        offset: u64,
        started: Instant,
        mut attempt: impl FnMut(Instant) -> F,
    ) -> CommandResult<T> {
        use glidefs_kernels::attempts::{zc_refused_next, Next};
        let mut result = attempt(started).await;
        let mut pauses = 0u64;
        while let Err(refused @ (CommandError::Unfilled | CommandError::NoSpace)) = result {
            let disk_full = matches!(refused, CommandError::NoSpace);
            if disk_full && cfg!(feature = "mut_full_disk_fails_writes") {
                break;
            }
            let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let ended = self.store_waits_ended.load(Ordering::Acquire) || self.closed.is_cancelled();
            if ended || zc_refused_next(waited_ms, self.store_wait_ms) == Next::GiveUp {
                self.metrics.record_store_wait_failed();
                tracing::error!(op, offset, waited_ms, ended, disk_full, "a guest request got no bytes in time (from the store, or through the local disk) or no room on the local disk: failing it");
                return Err(if disk_full { CommandError::NoSpace } else { CommandError::IoError });
            }
            if pauses == 0 {
                self.metrics.record_store_wait();
                tracing::warn!(op, offset, disk_full, "a guest request cannot go on yet (the store has not answered, or the local disk is slow or full): it waits");
            }
            pauses += 1;
            let pause = (pauses * 50).min(STORE_WAIT_PAUSE_MS).min(self.store_wait_ms.saturating_sub(waited_ms));
            tokio::select! {
                () = self.closed.cancelled() => continue,
                () = tokio::time::sleep(std::time::Duration::from_millis(pause)) => {}
            }
            self.check_not_degraded()?;
            if !self.store_waits_ended.load(Ordering::Acquire) {
                result = attempt(Instant::now()).await;
            }
        }
        if pauses > 0 && result.is_ok() {
            tracing::info!(op, offset, waited_ms = started.elapsed().as_millis() as u64, "the wait is over: the guest request was served");
        }
        result
    }

    pub fn with_read_tracer(mut self, tracer: Option<Arc<WriteTracer>>) -> Self {
        self.read_tracer = tracer;
        self
    }

    /// Attach sync points for deterministic interleaving tests.
    #[cfg(feature = "test-utils")]
    pub fn with_backfill_sync(mut self, sync: Arc<BackfillSyncPoints>) -> Self {
        self.backfill_sync = Some(sync);
        self
    }

    /// The blocks of this volume that may hold other bytes than `base`'s, read off the two manifests (`chunk_delta`): a delta push skips
    /// the rest without reading it. A writable handler, another store or another layout answers "any block".
    pub async fn blocks_differing_from(&self, base: &BlockHandler) -> Result<Differing, ContentStoreError> {
        let (old, new) = (base.volume_manifest.read().clone(), self.volume_manifest.read().clone());
        let block_size = u64::from(new.block_size);
        let mut differing = Differing { block_size, blocks_per_chunk: u64::from(new.blocks_per_chunk()), all: false, chunks: HashSet::new(), blocks: HashSet::new() };
        // A local write is in neither manifest.
        let settled = |h: &BlockHandler| h.is_readonly() && h.cache.dirty_block_count() == 0 && h.cache.syncing_block_count() == 0;
        if !settled(self) || !settled(base) || !Arc::ptr_eq(&self.content_store, &base.content_store)
            || (old.block_size, old.chunk_size) != (new.block_size, new.chunk_size)
        {
            differing.all = true;
            return Ok(differing);
        }
        for chunk in old.chunks.keys().chain(new.chunks.keys()).copied().collect::<std::collections::BTreeSet<u32>>() {
            let (was, is) = (old.chunk_pack_ids(chunk).unwrap_or_default(), new.chunk_pack_ids(chunk).unwrap_or_default());
            let common = was.iter().zip(is).take_while(|(a, b)| a == b).count();
            let Some(from) = chunk_delta::appended_from(was.len(), is.len(), common) else {
                differing.chunks.insert(chunk);
                continue;
            };
            for &pack in &is[from..] {
                let first = u64::from(chunk) * differing.blocks_per_chunk;
                differing.blocks.extend(self.content_store.get_pack_index(chunk, pack).await?.iter().map(|e| first + u64::from(e.chunk_offset)));
            }
        }
        Ok(differing)
    }

    /// Check if this handler is readonly.
    pub fn is_readonly(&self) -> bool {
        self.readonly.load(Ordering::Acquire)
    }

    /// Set the readonly flag.
    /// Used by promote_export to allow writes after migration.
    pub fn set_readonly(&self, readonly: bool) {
        // Release-paired with the Acquire loads in the op gates so the flag
        // transition is promptly visible to other threads (e.g. weakly-ordered
        // aarch64 cloud instances), not just on x86's strong ordering.
        self.readonly.store(readonly, Ordering::Release);
    }

    /// Every mutating entry holds this for as long as it runs: a panic that unwinds through it marks the export degraded, whichever
    /// transport called, and none has to remember to. It runs during the unwind of a plain call and of a future's poll alike.
    #[inline]
    fn entered(&self, op: &'static str) -> PanicDegrades<'_> {
        let guard = PanicDegrades(self, op);
        #[cfg(test)]
        if self.panic_next.swap(false, Ordering::AcqRel) {
            panic!("injected panic in {op}");
        }
        guard
    }

    /// Tests: the next mutating entry panics once it is inside.
    #[cfg(test)]
    pub(crate) fn panic_in_next_entry(&self) {
        self.panic_next.store(true, Ordering::Release);
    }

    /// True iff a mutating handler previously panicked. While set, every
    /// op short-circuits to `CommandError::IoError`. See the field doc on
    /// `degraded` for the safety rationale.
    #[inline]
    pub fn is_degraded(&self) -> bool {
        self.degraded.load(Ordering::Acquire)
    }

    /// Mark this export as degraded after a panic in a mutating handler.
    /// Idempotent. Logs + bumps the per-export metric on the first transition.
    pub fn mark_degraded(&self, source: &str) {
        if !self.degraded.swap(true, Ordering::AcqRel) {
            // First-to-set wins the log + metric increment. This avoids
            // log storms if many concurrent in-flight mutating ops panic
            // in quick succession against the same handler.
            self.metrics
                .write_cache_degraded
                .store(1, Ordering::Relaxed);
            tracing::error!(
                source,
                "export marked degraded after mutating-handler panic; \
                 all subsequent operations will return EIO until daemon restart",
            );
        }
    }

    /// Helper for the public ops: short-circuit to `IoError` if degraded.
    /// Inlined so the happy path is a single atomic load.
    #[inline]
    fn check_not_degraded(&self) -> CommandResult<()> {
        if self.degraded.load(Ordering::Acquire) {
            Err(CommandError::IoError)
        } else {
            Ok(())
        }
    }

    /// The admission of a write of `length` bytes at `offset`: `glidefs_kernels::durability::write_admit` over the facts read now. Every write
    /// path calls it (async, NBD, trim, write-zeroes, and the zero-copy pre-write and commit), so no path admits a write the others refuse.
    /// `Ok(None)` is an empty write (acknowledged, nothing to do); `Ok(Some(sync_after))` is whether a FLUSH must complete before the ack.
    /// `fenced` is the latch the fence kernel sets (`WriteCache::is_fenced`); the token comparison is not repeated here.
    fn admit_write(&self, offset: u64, length: u64, fua: bool, brings: Brings) -> CommandResult<Option<bool>> {
        use glidefs_kernels::durability::{Admit, Refusal, WriteFacts, write_admit};
        let in_bounds = offset.checked_add(length).is_some_and(|end| end <= self.device_size());
        let over = f64::from_bits(self.ssd_utilization.load(Ordering::Relaxed)) > WRITE_REJECT_THRESHOLD;
        // Asked of the blocks only when it matters: an operation that takes no new room on the SSD is never refused for lack of it.
        let has_new_blocks = over && in_bounds && length > 0 && self.cache.needs_room(offset, length, brings);
        let facts = WriteFacts {
            readonly: self.is_readonly(),
            in_bounds,
            empty: length == 0,
            fenced: self.cache.is_fenced(),
            degraded: self.degraded.load(Ordering::Acquire),
            ssd_over_threshold: over,
            has_new_blocks,
            fua,
        };
        match write_admit(facts) {
            Admit::Refuse(Refusal::Degraded | Refusal::Fenced) => Err(CommandError::IoError),
            Admit::Refuse(Refusal::ReadOnly) => Err(CommandError::ReadOnly),
            Admit::Refuse(Refusal::OutOfBounds) => Err(CommandError::InvalidArgument),
            Admit::Refuse(Refusal::NoSpace) => Err(CommandError::NoSpace),
            Admit::Empty => Ok(None),
            Admit::Write { sync_after } => Ok(Some(sync_after)),
        }
    }

    /// True iff this handler's gate no longer admits writes (frozen or cut for a handoff).
    #[inline]
    pub fn is_frozen(&self) -> bool {
        !matches!(self.gate.phase(), glidefs_kernels::handoff_phase::Phase::Serving)
    }

    /// The gate every write of this handler enters.
    pub(crate) fn write_gate(&self) -> Arc<crate::handoff::gate::WriteGate> {
        Arc::clone(&self.gate)
    }

    /// `freeze_all` step 1: stop admitting writes. Idempotent.
    pub fn freeze(&self) {
        if !self.is_frozen() {
            self.gate.freeze();
            tracing::info!("BlockHandler frozen for handoff");
        }
    }

    /// `freeze_all` step 2: `true` once every write admitted before the freeze has completed and the gate is cut, so the WAL gets no more
    /// appends from this handler. A zero-copy write in flight holds the data file's rotation gate (`zc_inflight_enter`), so a busy gate counts as one
    /// more in flight.
    pub fn cut_for_handoff(&self) -> bool {
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        let zc_busy = self.cache.inner().zc_busy();
        #[cfg(not(all(target_os = "linux", feature = "ublk")))]
        let zc_busy = false;
        self.gate.cut(zc_busy)
    }

    /// The successor's recovered device: hold the gate until the predecessor's COMMIT (`handoff_phase::succ_hold`).
    pub fn hold_for_commit(&self) {
        self.gate.hold();
    }

    /// The successor's wait for COMMIT ended: open the gate with the go-ahead its verdict minted, if any (`handoff_phase::succ_open`).
    pub fn release_after_commit(&self, go: Option<&glidefs_kernels::handoff_phase::CommitGoAhead>) {
        self.gate.release(go);
        if go.is_some() {
            tracing::info!("BlockHandler released (COMMIT received)");
        }
    }

    /// Reopen the gate after a handoff that failed. `successor_quiet`: `PREDS_DEAD` was not sent, or the successor was killed and reaped.
    pub fn unfreeze(&self, successor_quiet: bool) {
        let was = self.is_frozen();
        self.gate.unfreeze(successor_quiet);
        if was && !self.is_frozen() {
            tracing::info!("BlockHandler unfrozen (handoff aborted)");
        }
    }

    /// Get the device size.
    #[inline]
    pub fn device_size(&self) -> u64 {
        self.device_size.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn block_size(&self) -> usize {
        self.cache.block_size()
    }

    /// Set the device size (for resize).
    /// Only safe to call after draining dirty blocks.
    #[allow(dead_code)]
    pub fn set_device_size(&self, new_size: u64) {
        self.device_size.store(new_size, Ordering::Relaxed);
    }

    /// Notify the flush scheduler if dirty blocks have reached the threshold.
    /// No-op when flush_threshold == 0 (manual flush mode).
    ///
    /// The load is `SeqCst`, as is the store in [`Self::set_flush_threshold`], so a write that races a switch to auto is seen by one of
    /// the two.
    #[inline]
    fn check_flush_threshold(&self) {
        let threshold = self.flush_threshold.load(Ordering::SeqCst);
        if threshold > 0 && self.cache.dirty_block_count() >= threshold as u64 {
            self.flush_notify.notify_one();
        }
    }

    /// The live threshold, for the export's flush scheduler.
    pub(crate) fn flush_threshold_cell(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.flush_threshold)
    }

    /// Change the threshold of a served export. An upload starts at once when the dirty blocks have already reached it.
    pub(crate) fn set_flush_threshold(&self, threshold: usize) {
        self.flush_threshold.store(threshold, Ordering::SeqCst);
        self.check_flush_threshold();
    }

    /// Whether the store may hold a prior image of `block`: the one decision every backfill path takes
    /// (`backfill_kernel::needs_backfill`), over one observation of each pack index of the block's chunk,
    /// the same walk `locate_block` makes (the pack's entries once, scanned linearly). A pack whose index is
    /// not cached is assumed to name the block.
    async fn block_needs_backfill(&self, block: u64) -> bool {
        use backfill_kernel::{needs_backfill, Probe};
        let (bo, pids) = {
            let vm = self.volume_manifest.read();
            let ci = vm.chunk_idx_for_block(block);
            let bo = vm.block_offset_in_chunk(block);
            let pids = vm.chunk_pack_ids(ci).map(|ids| ids.to_vec()).unwrap_or_default();
            (bo, pids)
        };
        let mut probes: Vec<Probe> = Vec::with_capacity(pids.len());
        for &pid in pids.iter().rev() {
            probes.push(match self.pack_index_cache.get_entries(pid).await {
                Some(entries) if entries.iter().any(|e| e.chunk_offset == bo) => Probe::Names,
                Some(_) => Probe::Lacks,
                None => Probe::Uncached,
            });
        }
        needs_backfill(&probes)
    }

    /// Wait for block `idx` to stop being `CLEAN` (its claimant commits or releases it), or fail the write with EIO at the deadline
    /// (`backfill_kernel::clean_wait`, the same deadline as the slot wait). The deadline is the WRITE's: `started` is when the write began, so
    /// every wait, retry and block of one write shares one budget. Never returns `Ok` over a block still `CLEAN`.
    async fn wait_out_clean_block(&self, idx: usize, started: Instant) -> CommandResult<()> {
        use glidefs_kernels::backfill_kernel::{clean_wait, SlotWait};
        loop {
            let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let clean = self.cache.block_state(idx).is_clean();
            match clean_wait(clean, waited_ms, self.zc_slot_wait_deadline_ms) {
                // The kernel's verdict is `!clean` (`clean_wait`'s ensures); a verdict that says otherwise is a bug, and the write fails loud.
                SlotWait::Go if clean => {
                    tracing::error!(block = idx, "write: the CLEAN wait released a write over a CLEAN block; failing the write");
                    return Err(CommandError::IoError);
                }
                SlotWait::Go => return Ok(()),
                SlotWait::Again => tokio::time::sleep(std::time::Duration::from_micros(50)).await,
                SlotWait::TimedOut => {
                    self.metrics.record_clean_wait_timeout();
                    tracing::error!(block = idx, waited_ms, "write: another write of the same block was still running at this write's deadline (it waits for the store or for the local disk); this write lets go");
                    return Err(CommandError::Unfilled);
                }
            }
        }
    }

    /// Run a backfill fetch that holds a block's claim for what is left of the write's deadline. Past it the fetch is dropped and the caller
    /// releases the claim (`unclaim`), so no claim outlives the write's deadline and a sibling's CLEAN wait ends by the claim's release; the
    /// object store's 300 s request timeout no longer bounds how long a hung fetch holds a block CLEAN. Counted and logged.
    async fn fetch_within<T>(&self, started: Instant, idx: usize, fut: impl std::future::Future<Output = T>) -> CommandResult<T> {
        let left = std::time::Duration::from_millis(self.zc_slot_wait_deadline_ms).saturating_sub(started.elapsed());
        match tokio::time::timeout(left, fut).await {
            Ok(v) => Ok(v),
            Err(_) => {
                self.metrics.record_backfill_fetch_timeout();
                tracing::error!(block = idx, deadline_ms = self.zc_slot_wait_deadline_ms, "write: a backfill fetch was still running at the write's deadline; releasing its claim");
                Err(CommandError::Unfilled)
            }
        }
    }

    /// Another writer holds the slot of a `NOT_PRESENT` block this write needs (a fetch whose block was taken from it, or a promoter): pause
    /// before observing the block again, up to the write's one deadline (`backfill_kernel::slot_wait`).
    async fn pause_on_lost_claim(&self, idx: usize, started: Instant) -> CommandResult<()> {
        use glidefs_kernels::backfill_kernel::{slot_wait, SlotWait};
        let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match slot_wait(true, waited_ms, self.zc_slot_wait_deadline_ms) {
            SlotWait::TimedOut => {
                self.metrics.record_zc_slot_wait_timeout();
                tracing::error!(block = idx, waited_ms, "write: a sibling's claim slot was still held at the write's deadline; the write lets go");
                Err(CommandError::Unfilled)
            }
            SlotWait::Go | SlotWait::Again => {
                tokio::time::sleep(std::time::Duration::from_micros(50)).await;
                Ok(())
            }
        }
    }

    /// Bring every block of a range to where the range's write may land, without writing guest data. Used by trim, write_zeroes and the
    /// zero-copy preparation. On return each block is DIRTY or SYNCING, or CLEAN and held by `claims` (`backfill_kernel::fill_verdict` is the
    /// only way past a block): one the range covers in part holds its other bytes, filled from foyer/S3 or zeros because the store has none.
    ///
    /// A CLEAN block of another writer is waited out to the write's deadline (`backfill_kernel::clean_wait`), and a claim lost on a
    /// NOT_PRESENT block is never a reason to go on: the block is observed again.
    async fn backfill_blocks_in_range(&self, offset: u64, len: u64, claims: &mut ClaimSet, started: Instant) -> CommandResult<()> {
        use glidefs_kernels::backfill_kernel::{fill_verdict, Fill};
        let block_size_u64 = self.cache.block_size() as u64;
        let start_block = offset / block_size_u64;
        let end_block = (offset + len - 1) / block_size_u64;

        'block_loop: for block in start_block..=end_block {
            let idx = block as usize;
            let block_start = block * block_size_u64;
            let whole = backfill_kernel::covers_whole(offset, len, block_start, block_size_u64);
            loop {
                let state = self.cache.block_state(idx);
                match fill_verdict(phase_of_raw(state.raw()), state.is_clean() && claims.owns(idx)) {
                    Fill::Ready => continue 'block_loop,
                    Fill::Wait => {
                        self.wait_out_clean_block(idx, started).await?;
                        continue;
                    }
                    Fill::Claim => {}
                }
                // A block the write covers whole needs no fill, only the CLEAN: it parks a sibling's sub-block backfill, which would otherwise
                // land the store's older image over this write's data (`preimage::thm_x_a_stale_preimage_never_lands`).
                if whole {
                    if claims.claim(idx) {
                        continue 'block_loop;
                    }
                    self.pause_on_lost_claim(idx, started).await?;
                    continue;
                }
                // CLAIM FIRST, then ask the store: the state claim (CLEAN) pins the block across the awaits (flush never touches CLEAN and
                // sibling writers wait on it), and the held promote claim marks the materialization as in flight, so a guest-write promote
                // that observes CLEAN refuses instead of landing on unfilled bytes. A lost claim observes the block again.
                let Some(claim) = self.cache.claim_block_for_materialization(idx, claims) else {
                    self.pause_on_lost_claim(idx, started).await?;
                    continue;
                };
                // No data in the store: the block's bytes are the zeros the cache file holds. It stays CLEAN, held by `claims`.
                match self.fetch_within(started, idx, self.block_needs_backfill(block)).await {
                    Ok(true) => {}
                    Ok(false) => continue 'block_loop,
                    Err(e) => {
                        claim.unclaim();
                        return Err(e);
                    }
                }
                let fetched = self.fetch_within(started, idx, self.cache.resolve_block_for_backfill(
                    &claim,
                    &self.clean_cache,
                    &self.pack_index_cache,
                    &self.volume_manifest,
                    &self.content_store,
                    Some(&self.metrics),
                )).await;
                let block_data = match fetched {
                    Ok(Ok(data)) => data,
                    Err(e) => {
                        claim.unclaim();
                        return Err(e);
                    }
                    Ok(Err(e)) => {
                        // Revert the state claim — a dangling CLEAN block parks
                        // every sibling writer on the CLEAN-wait. Claim-checked:
                        // if the block was re-claimed underneath us, the CLEAN is
                        // a later writer's and must not be knocked back to
                        // NOT_PRESENT. (The promote claim releases when `claim`
                        // drops.)
                        claim.unclaim();
                        return Err(e.into());
                    }
                };
                // Skip the pwrite if the resolved data is all zeros — the data
                // file already has zeros (sparse or set_len). Writing zeros
                // would create unnecessary dirty blocks and WAL entries, and on
                // ublk could trigger a flush rotation that invalidates the
                // io_uring registered fd. The block stays CLEAN, held by
                // `claims`, which gives it back if the caller's write fails.
                // Dropping `claim` frees the promote claim: CLEAN + free claim
                // = zeros are the block's legitimate content.
                if block_data.iter().all(|&b| b == 0) {
                    continue 'block_loop;
                }
                // Materialized write: under the data_file WRITE lock with a
                // CLEAN re-check — it lands nothing if the claim was taken while
                // we fetched, and the block is observed again.
                match self.cache.write_materialized(block_start, &block_data, &claim) {
                    // The data write is complete (block DIRTY): only now is the promote claim released (`claim` drops).
                    Ok(true) => continue 'block_loop,
                    Ok(false) => {
                        tracing::debug!(
                            block = idx,
                            "backfill: claim stolen or re-claimed by a concurrent guest write; observing the block again"
                        );
                    }
                    Err(e) => {
                        claim.unclaim();
                        return Err(e.into());
                    }
                }
            }
        }

        Ok(())
    }

    /// The body of trim and write_zeroes: the range in pieces of [`ZERO_PIECE_BLOCKS`], first to last, each locked, emptied and let go on its own.
    /// Neither command is atomic over its range: one that fails leaves each block emptied or as it was, and a write beside it lands before or
    /// after it block by block.
    async fn zero_filled(&self, offset: u64, length: u64, started: Instant) -> CommandResult<()> {
        let piece = ZERO_PIECE_BLOCKS * self.cache.block_size() as u64;
        let end = offset + length;
        let mut at = offset;
        while at < end {
            let next = end.min((at / piece + 1) * piece);
            self.zero_piece(at, next - at, started).await?;
            at = next;
        }
        Ok(())
    }

    /// Fill one piece's blocks, then zero it. A flush can upload and evict a block this write filled while
    /// it still waits on a later one; the cache then refuses the zero (`BlockEvicted`) and the range is filled again, within the write's
    /// one deadline.
    async fn zero_piece(&self, offset: u64, length: u64, started: Instant) -> CommandResult<()> {
        // The lock of every write of these blocks: a write beside this lands whole before it or whole after it.
        let block_size = self.cache.block_size() as u64;
        #[cfg(not(feature = "mut_zeroes_take_no_block_lock"))]
        let _write_guards = self.lock_write_range(offset / block_size, (offset + length - 1) / block_size).await;
        let mut evicted = 0u32;
        loop {
            let mut claims = self.cache.claim_set();
            self.backfill_blocks_in_range(offset, length, &mut claims, started).await?;
            match self.cache.zero_range(offset, length) {
                Ok(()) => {
                    claims.settle(0);
                    return Ok(());
                }
                Err(CacheError::BlockEvicted) => {
                    drop(claims);
                    let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    if glidefs_kernels::attempts::zc_refused_next(waited_ms, self.zc_slot_wait_deadline_ms) == glidefs_kernels::attempts::Next::GiveUp {
                        tracing::error!(offset, length, waited_ms, "zero: a block was still evicted under the write at its deadline; it lets go");
                        return Err(CommandError::Unfilled);
                    }
                    // Nothing to wake on: a bounded, ramped pause, never past the deadline, as the zero-copy path's.
                    evicted += 1;
                    let pause = glidefs_kernels::attempts::zc_evict_pause_ms(evicted, waited_ms, self.zc_slot_wait_deadline_ms);
                    tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Backfill NOT_PRESENT blocks and write guest data in one operation.
    ///
    /// For each block in the write range:
    /// - If the block is already present, just pwrite the guest data.
    /// - If the block is NOT_PRESENT and the write covers the full block,
    ///   just pwrite (no prior data to preserve).
    /// - If the block is NOT_PRESENT and the write is a sub-block, fetch
    ///   the full block from foyer/S3, overlay the guest's sub-block in
    ///   memory, and pwrite the merged full block.
    ///
    /// # Concurrency
    ///
    /// The kernel can split a single pwrite() into multiple NBD requests
    /// at arbitrary sector boundaries (NBD doesn't advertise our block
    /// size as physical_block_size). Two concurrent requests can target
    /// different sub-ranges of the same block. Without synchronization,
    /// both would fetch the same prior data from S3, merge their
    /// respective sub-ranges, and write the full block — the second
    /// pwrite clobbers the first's data.
    ///
    /// Fix: use `try_claim_block` (CAS NOT_PRESENT→CLEAN) as a gate.
    /// Only the "winner" does the merge+write. "Losers" yield until the
    /// block transitions to DIRTY (winner's `cache.write` completed),
    /// then write their sub-range on top.
    async fn backfill_and_write(&self, offset: u64, data: &[u8], started: Instant) -> CommandResult<()> {
        use glidefs_kernels::backfill_kernel::{fill_verdict, Fill};
        let block_size = self.cache.block_size();
        let block_size_u64 = block_size as u64;
        let start_block = offset / block_size_u64;
        let end_block = (offset + data.len() as u64 - 1) / block_size_u64;

        // Test-only: register this writer and get a proceed channel.
        #[cfg(feature = "test-utils")]
        let (mut _sync_writer_id, mut _sync_proceed_rx): (Option<u64>, Option<tokio::sync::mpsc::UnboundedReceiver<()>>) =
            match &self.backfill_sync {
                Some(sp) => {
                    let (id, rx) = sp.register_writer();
                    (Some(id), Some(rx))
                }
                None => (None, None),
            };

        // Test-only gate macro: send event, wait for proceed signal.
        macro_rules! _backfill_gate {
            ($step:expr, $block_idx:expr, $state:expr) => {
                #[cfg(feature = "test-utils")]
                {
                    if let Some(sp) = &self.backfill_sync {
                        if let (Some(id), Some(rx)) = (_sync_writer_id, &mut _sync_proceed_rx) {
                            let _ = sp.event_tx.send(BackfillEvent {
                                writer_id: id,
                                step: $step,
                                block_idx: $block_idx,
                                block_state: $state,
                            });
                            let _ = rx.recv().await;
                        }
                    }
                }
            };
        }

        // Fast path: all blocks already present AND fully written.
        // DIRTY/SYNCING = data is on local SSD (or promotable from flushing file).
        // CLEAN = claimed but not yet written — must NOT write sub-range yet.
        // NOT_PRESENT = needs backfill.
        {
            let all_ready = (start_block..=end_block).all(|b| {
                self.cache.block_state(b as usize).has_local_data()
            });
            if all_ready {
                match self.cache.write_with_eviction_check(offset, data) {
                    Ok(()) => return Ok(()),
                    Err(super::write_cache::CacheError::BlockEvicted) => {
                        // Flush evicted a block between state check and pwrite.
                        // Fall through to slow path which retries per-block.
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }

        // Slow path: at least one block needs backfill.
        for block in start_block..=end_block {
            #[allow(clippy::cast_possible_truncation)]
            let idx = block as usize; // usize >= u64 on 64-bit systems
            let block_start = block * block_size_u64;

            // Slice of guest data that falls within this block.
            let write_start = offset.max(block_start);
            let write_end = (offset + data.len() as u64).min(block_start + block_size_u64);
            let data_offset = (write_start - offset) as usize;
            let block_local_start = (write_start - block_start) as usize;
            #[allow(clippy::cast_possible_truncation)]
            let write_len = (write_end - write_start) as usize; // usize >= u64 on 64-bit systems

            // Resolve the block state. DIRTY/SYNCING blocks have data on
            // local SSD (or promotable from the flushing file via
            // promote_syncing_blocks inside cache.write). Safe to pwrite
            // our sub-range directly. CLEAN means another writer claimed
            // the block but hasn't written yet — we must wait. NOT_PRESENT
            // means the block needs backfill from S3.
            //
            // After any wait or backfill, re-check state: flush rotation
            // can transition the block through DIRTY→SYNCING→NOT_PRESENT
            // at any time. If that happens, we must restart the backfill
            // for this block rather than writing into an empty file.
            'block_retry: loop {
                let state = self.cache.block_state(idx);

                _backfill_gate!(BackfillStep::StateChecked, idx, state.raw());

                match fill_verdict(phase_of_raw(state.raw()), false) {
                    Fill::Ready => {
                        // Block has data locally. cache.write handles SYNCING
                        // via promote_syncing_blocks (copies from flushing file).
                        // Use eviction check: if flush evicted the block between
                        // our state check and the pwrite, BlockEvicted retries.
                        match self.cache.write_with_eviction_check(write_start, &data[data_offset..data_offset + write_len]) {
                            Ok(()) => break 'block_retry,
                            Err(super::write_cache::CacheError::BlockEvicted) => continue 'block_retry,
                            Err(e) => return Err(e.into()),
                        }
                    }
                    Fill::Wait => {
                        // Another writer claimed this block but hasn't written
                        // the merged data yet. Wait for completion.
                        self.wait_out_clean_block(idx, started).await?;
                        // State changed — re-enter the outer match to handle
                        // whatever it became (DIRTY, SYNCING, or NOT_PRESENT
                        // if flush evicted it).
                        continue 'block_retry;
                    }
                    Fill::Claim => {
                        // NOT_PRESENT — needs backfill. Fall through.
                    }
                }

                // === NOT_PRESENT: backfill from S3 ===

                if backfill_kernel::covers_whole(offset, data.len() as u64, block_start, block_size_u64) {
                    // Full block overwrite — no prior data to preserve, but
                    // the block claim must be WON first: a concurrent
                    // sub-block backfill holding the claim is about to
                    // pwrite the stale S3 pre-image as a full block, and
                    // nothing else orders that pwrite against ours (stale
                    // image clobbers our committed data). Losing the CAS
                    // re-enters the retry loop, whose CLEAN-wait parks until
                    // the claim holder commits. (`preimage::thm_x_a_stale_preimage_never_lands`.)
                    // The set gives the block back on an error return or a dropped future; after the write
                    // it is DIRTY and the release is a no-op.
                    let mut claims = self.cache.claim_set();
                    if !claims.claim(idx) {
                        self.pause_on_lost_claim(idx, started).await?;
                        continue 'block_retry;
                    }
                    self.cache.write(write_start, &data[data_offset..data_offset + write_len])?;
                    claims.settle(0);
                    break 'block_retry;
                }

                // Check if this block has S3 data.
                let has_s3_data = self.block_needs_backfill(block).await;

                if !has_s3_data {
                    // No prior data in S3 — just write the sub-block directly.
                    self.cache.write(write_start, &data[data_offset..data_offset + write_len])?;
                    break 'block_retry;
                }

                _backfill_gate!(BackfillStep::BeforeCas, idx, crate::block::block_map::SparseBlockState::NOT_PRESENT);

                // CLAIM FIRST (materialization claim: CAS NOT_PRESENT→CLEAN
                // + held promote claim), THEN fetch. The state claim pins
                // the block for the duration of the async S3 fetch: flush
                // never touches CLEAN (only DIRTY is snapshotted, only
                // SYNCING is evicted) and sibling writers park on the
                // CLEAN-wait. Fetch-before-claim had an ABA hole: during the
                // fetch a sibling could commit NEW data and a full flush
                // cycle could upload it and evict the block back to
                // NOT_PRESENT — the old `is_not_present()` re-check then
                // passed, the claim succeeded, and the merged write
                // resurrected the STALE prior, silently rolling back the
                // acknowledged newer write. The held promote claim
                // additionally marks the materialization in-flight so
                // guest-write promotes park on CLEAN instead of racing our
                // merged pwrite (`preimage::thm_x_a_stale_preimage_never_lands`).
                let mut claims = self.cache.claim_set();
                let Some(claim) = self.cache.claim_block_for_materialization(idx, &mut claims) else {
                    // Another writer/materializer owns it. Re-enter outer
                    // match to wait for their write to complete.
                    self.pause_on_lost_claim(idx, started).await?;
                    continue 'block_retry;
                };

                _backfill_gate!(BackfillStep::AfterCas, idx, self.cache.block_state(idx).raw());

                // Fetch prior data from S3 while holding the claim.
                let fetched = self.fetch_within(started, idx, self.cache.resolve_block_for_backfill(
                    &claim,
                    &self.clean_cache,
                    &self.pack_index_cache,
                    &self.volume_manifest,
                    &self.content_store,
                    Some(&self.metrics),
                )).await;
                let prior = match fetched {
                    Ok(Ok(prior)) => prior,
                    Err(e) => {
                        claim.unclaim();
                        return Err(e);
                    }
                    Ok(Err(e)) => {
                        // Revert the state claim — a dangling CLEAN block
                        // parks every sibling writer on the CLEAN-wait.
                        // Claim-checked: a CLEAN that is no longer ours
                        // belongs to a later writer. (The promote claim
                        // releases when `claim` drops.)
                        claim.unclaim();
                        tracing::warn!(
                            block = idx,
                            error = %e,
                            "S3 backfill failed for sub-block write — nothing written, so the block is not corrupted"
                        );
                        return Err(e.into());
                    }
                };

                _backfill_gate!(BackfillStep::S3FetchDone, idx, self.cache.block_state(idx).raw());

                // If prior data is all zeros, just write the sub-block. The
                // block is CLEAN (claimed); cache.write transitions it DIRTY
                // and the rest of the block stays sparse zeros — consistent
                // with the all-zero prior.
                //
                // Only while the claim is still ours: if the block was
                // stolen, flushed out and re-claimed while we fetched, "the
                // remainder is legitimately zeros" no longer holds (the S3
                // image moved on), so re-enter the state machine instead.
                if prior.is_empty() || prior.iter().all(|&b| b == 0) {
                    // Committed through the claim (write lock + CLEAN + claim
                    // identity, one critical section), NOT a plain `write`: a
                    // plain write promotes, and promote would wait on this
                    // very claim if the block was stolen and rotated to
                    // SYNCING meanwhile.
                    if !self.cache.write_materialized(
                        write_start,
                        &data[data_offset..data_offset + write_len],
                        &claim,
                    )? {
                        drop(claim);
                        continue 'block_retry;
                    }
                    drop(claim);
                    break 'block_retry;
                }

                // We hold the claim. Merge guest data onto prior block.
                let mut block_buf = prior.to_vec();
                if block_buf.len() != block_size {
                    claim.unclaim();
                    tracing::error!(
                        block = idx,
                        expected = block_size,
                        actual = block_buf.len(),
                        "backfill returned truncated block"
                    );
                    return Err(CommandError::IoError);
                }
                let end = (block_local_start + write_len).min(block_buf.len());
                block_buf[block_local_start..end]
                    .copy_from_slice(&data[data_offset..data_offset + write_len]);

                _backfill_gate!(BackfillStep::BeforeWrite, idx, self.cache.block_state(idx).raw());

                // Materialized write (write lock + CLEAN + claim-identity
                // re-check). A steal means a concurrent guest write committed
                // newer data while we fetched — our merged block embeds the
                // STALE pre-image, so discard it and re-enter the state
                // machine: the block is now DIRTY (or re-claimed by a later
                // writer), and the retry writes only our own guest sub-range
                // on top of whatever materialized it.
                match self.cache.write_materialized(block_start, &block_buf, &claim) {
                    Ok(true) => {
                        drop(claim);
                        break 'block_retry;
                    }
                    Ok(false) => {
                        tracing::debug!(
                            block = idx,
                            "backfill_and_write: claim stolen or re-claimed by a concurrent guest write; rewriting sub-range only"
                        );
                        drop(claim);
                        continue 'block_retry;
                    }
                    Err(e) => {
                        claim.unclaim();
                        return Err(e.into());
                    }
                }
            }
        }

        Ok(())
    }

    // ========================================================================
    // Block I/O Operations
    // ========================================================================

    /// Read data from the cache, fetching from S3 if not present locally.
    ///
    /// Uses read-through caching: blocks not present locally are fetched from S3.
    /// A store that is not answering is waited for ([`Self::ride_out`]).
    pub async fn read(&self, offset: u64, length: u32) -> CommandResult<Bytes> {
        self.read_waiting(offset, length, true).await
    }

    /// [`Self::read`] for a caller that is not the guest and has something better to do than wait for the store.
    pub async fn read_without_waiting(&self, offset: u64, length: u32) -> CommandResult<Bytes> {
        self.read_waiting(offset, length, false).await
    }

    async fn read_waiting(&self, offset: u64, length: u32, wait: bool) -> CommandResult<Bytes> {
        let start = Instant::now();
        self.check_not_degraded()?;

        if offset >= self.device_size() {
            // Entirely beyond the device — return zeros. The kernel NBD
            // driver doesn't clamp requests to the device size for partition
            // table probing, so we must handle this gracefully.
            return Ok(Bytes::from(vec![0u8; length as usize]));
        }

        if length == 0 {
            return Ok(Bytes::new());
        }

        // Clamp reads that partially extend past the device boundary:
        // return real data for the on-device portion, zeros for the rest.
        let clamped_len = std::cmp::min(
            u64::from(length),
            self.device_size() - offset,
        ) as u32;

        self.metrics.record_guest_read(u64::from(clamped_len));

        // Boot-fault profiler hook (None in production): record the faulted block
        // range in first-touch order so the profiler can derive the boot set.
        if let Some(t) = &self.read_tracer {
            t.record(offset, u64::from(clamped_len), crate::block::write_trace::TraceOp::Read);
        }

        let data = if wait {
            self.ride_out("read", offset, start, |_| self.read_cached(offset, clamped_len)).await?
        } else {
            self.read_cached(offset, clamped_len).await?
        };

        self.trigger_readahead(offset);

        self.metrics.record_read_latency(start.elapsed());

        // Zero-pad if we clamped the read at the device boundary.
        if clamped_len < length {
            let mut padded = BytesMut::with_capacity(length as usize);
            padded.extend_from_slice(&data);
            padded.resize(length as usize, 0);
            Ok(padded.freeze())
        } else {
            Ok(data)
        }
    }

    /// One read of the cache and, for what it lacks, the store.
    async fn read_cached(&self, offset: u64, length: u32) -> CommandResult<Bytes> {
        let (clean, index, vm, store) = (&self.clean_cache, &self.pack_index_cache, &self.volume_manifest, &self.content_store);
        Ok(self.cache.read(offset, length as usize, clean, index, vm, store, &self.metrics).await?)
    }

    /// Read data directly into a caller-provided buffer.
    ///
    /// Same as `read()` but writes directly into `buf` instead of returning `Bytes`,
    /// eliminating the intermediate allocation in the multi-chunk path.
    /// Used by the ublk transport where the kernel provides the destination buffer.
    #[cfg_attr(not(all(target_os = "linux", feature = "ublk")), allow(dead_code))]
    pub async fn read_into(
        &self,
        offset: u64,
        length: u32,
        buf: &mut [u8],
    ) -> CommandResult<usize> {
        let start = Instant::now();
        self.check_not_degraded()?;

        // Match read() behavior: OOB reads return zeros instead of errors.
        // The kernel sends reads past the device boundary during partition
        // table probing on both NBD and ublk transports.
        if offset >= self.device_size() {
            buf[..length as usize].fill(0);
            return Ok(length as usize);
        }

        if length == 0 {
            return Ok(0);
        }

        // Clamp reads that partially extend past the device boundary.
        let clamped_len = std::cmp::min(
            u64::from(length),
            self.device_size() - offset,
        ) as u32;

        self.metrics.record_guest_read(u64::from(clamped_len));

        // Boot-fault profiler hook (None in production).
        if let Some(t) = &self.read_tracer {
            t.record(offset, u64::from(clamped_len), crate::block::write_trace::TraceOp::Read);
        }

        // Fast path: all blocks present on local SSD → pread directly into
        // caller buffer. Zero allocation, zero memcpy.
        if let Some(result) = self.cache.try_pread_local(offset, clamped_len as usize, buf) {
            let n = result?;
            whole_read(clamped_len, n)?;
            // Zero-pad if we clamped.
            if clamped_len < length {
                buf[n..length as usize].fill(0);
            }
            self.trigger_readahead(offset);
            self.metrics.record_read_latency(start.elapsed());
            return Ok(length as usize);
        }

        let data = self.ride_out("read", offset, start, |_| self.read_cached(offset, clamped_len)).await?;
        whole_read(clamped_len, data.len())?;
        let n = data.len();
        buf[..n].copy_from_slice(&data);

        // Zero-pad if we clamped.
        if clamped_len < length {
            buf[n..length as usize].fill(0);
        }

        self.trigger_readahead(offset);

        self.metrics.record_read_latency(start.elapsed());
        Ok(length as usize)
    }

    /// Acquire the per-block write locks covering `[start_block, end_block]`.
    ///
    /// Shards are acquired in ascending order (`write_guard::next_shard`) so two writers whose ranges share
    /// a block serialize on that block's shard without any lock-ordering
    /// deadlock (`thm_x_no_wait_cycle`). Single-block writes (the ublk common case) take exactly one
    /// lock. The guards must be held across the entire read-modify-write.
    async fn lock_write_range(
        &self,
        start_block: u64,
        end_block: u64,
    ) -> Vec<tokio::sync::MutexGuard<'_, ()>> {
        // Bypassed under `backfill_sync`: those tests deliberately pause a writer
        // *inside* the RMW via gates to exercise the fine-grained cache/promote
        // interleaving. The coarse lock (held across the whole RMW) would block a
        // second writer at entry — before it can reach its gate — deadlocking the
        // harness. The lock itself is covered by `write_guard`
        // (`thm_x_two_writers_inside_a_block_are_one`) + the fio_verify suite, so bypassing it for those inner-machinery tests is safe.
        #[cfg(feature = "test-utils")]
        if self.backfill_sync.is_some() {
            return Vec::new();
        }
        // The proven order (`write_guard::next_shard`): the range's shards, lowest first, each once, with no allocation or sort. Every writer
        // takes shards in ascending order, so no wait cycle exists (`thm_x_no_wait_cycle`).
        let blocks = end_block - start_block + 1;
        let mut guards = Vec::with_capacity(blocks.min(WRITE_LOCK_SHARDS as u64) as usize);
        let mut from = 0;
        while let Some(shard) = glidefs_kernels::write_guard::next_shard(start_block, end_block, WRITE_LOCK_SHARDS, from) {
            guards.push(self.block_write_locks[shard].lock().await);
            from = shard + 1;
        }
        guards
    }

    /// Write data to the cache.
    ///
    /// Writes go to local SSD immediately. S3 sync happens in background.
    /// A write that needs room on a near-full SSD waits for it (`ride_out`).
    /// Returns error if the export is readonly.
    pub async fn write(&self, offset: u64, data: &[u8], fua: bool) -> CommandResult<()> {
        let _panics = self.entered("write");
        let start = Instant::now();
        if self.ride_out("write", offset, start, |started| self.write_once(offset, data, fua, started)).await? {
            self.metrics.record_guest_write(data.len() as u64);
            self.metrics.record_write_latency(start.elapsed());
        }
        Ok(())
    }

    /// One attempt of [`Self::write`]; `false`: there was nothing to write.
    async fn write_once(&self, offset: u64, data: &[u8], fua: bool, started: Instant) -> CommandResult<bool> {
        // The handoff gate (`handoff::gate`, the proven `handoff_phase` kernel): a frozen or cut handler admits no write (this one waits, held
        // not failed, until the gate reopens or the device is handed over and the kernel requeues it), and the freeze's cut waits for
        // this one (`_in_flight`) to complete before the successor may replay the WAL. Then the admission (`durability::write_admit`).
        let _in_flight = self.gate.admit().await;
        let Some(sync_after) = self.admit_write(offset, data.len() as u64, fua, Brings::Data)? else {
            return Ok(false);
        };

        // Serialize concurrent writes to the same block(s) for the whole
        // read-modify-write. ublk dispatches one guest's sub-block writes to a
        // single block across multiple queues concurrently; without this lock
        // two backfill→merge→write sequences race and clobber each other's pages
        // (`write_guard::thm_x_two_writers_inside_a_block_are_one`). Different
        // blocks hash to different shards and stay parallel. Held to end of write.
        let block_size = self.cache.block_size() as u64;
        let start_block = offset / block_size;
        let end_block = (offset + data.len() as u64 - 1) / block_size;
        let _write_guards = self.lock_write_range(start_block, end_block).await;

        // Backfill NOT_PRESENT blocks that receive sub-block writes.
        //
        // When a forked export receives its first write to a block, the local
        // file has no data (it lives in S3 via parent packs). If the write
        // doesn't cover the full block, fetch the complete block from
        // foyer/S3, overlay the guest's sub-block data in memory, and write
        // the merged block. The local file always has complete data —
        // no sparse holes, no merge needed at flush or read time.
        //
        // Cost: one backfill per block per eviction cycle. Hot blocks pay
        // once after each flush; cold blocks pay once ever.
        //
        self.backfill_and_write(offset, data, started).await?;

        if let Some(ref tracer) = self.write_tracer {
            tracer.record(
                offset,
                data.len() as u64,
                super::write_trace::TraceOp::Write,
            );
        }
        self.check_flush_threshold();

        if sync_after {
            self.flush_off_runtime().await?;
        }

        Ok(true)
    }

    /// The guest says a range is free (discard): every whole block inside it becomes empty and reads zeros. A block the range covers only in part
    /// keeps every byte. The store is asked for nothing.
    pub async fn trim(&self, offset: u64, length: u32, fua: bool) -> CommandResult<()> {
        let _panics = self.entered("trim");
        self.ride_out("trim", offset, Instant::now(), |started| self.trim_once(offset, u64::from(length), fua, started)).await
    }

    /// One attempt of [`Self::trim`]. Which blocks are emptied is `trim_kernel`'s decision.
    async fn trim_once(&self, offset: u64, length: u64, fua: bool, started: Instant) -> CommandResult<()> {
        // The gate and the admission of every write (see `write_once`): a trim changes what the volume holds.
        let _in_flight = self.gate.admit().await;
        let Some(sync_after) = self.admit_write(offset, length, fua, Brings::Nothing)? else {
            return Ok(());
        };
        let block_size = self.cache.block_size() as u64;
        let (first, end) = trim_kernel::whole_blocks(offset, length, block_size);
        for run in trim_kernel::trim_runs(first, &self.known_of(first..end).await) {
            // The one write of a trim that takes room is the copy out of the file being uploaded (`Promoted::promote`); the end of that upload
            // gives the room back, and the trim waits for it.
            self.zero_filled(run.from * block_size, (run.to - run.from) * block_size, started).await?;
        }
        if let Some(ref tracer) = self.write_tracer {
            tracer.record(offset, length, super::write_trace::TraceOp::Trim);
        }
        self.check_flush_threshold();
        if sync_after {
            self.flush_off_runtime().await?;
        }
        Ok(())
    }

    /// What this node knows of each of `blocks` without asking the store. The local states are read BEFORE the manifest: a flush names a block in
    /// the manifest before it evicts it, so a block seen evicted is named in the manifest read after.
    async fn known_of(&self, blocks: std::ops::Range<u64>) -> Vec<trim_kernel::Known> {
        use trim_kernel::{Known, Stored};
        #[allow(clippy::cast_possible_truncation)] // a block's index
        let mut known: Vec<Known> =
            blocks.clone().map(|b| Known { local: phase_of_raw(self.cache.block_state(b as usize).raw()), stored: Stored::Empty }).collect();
        let mut chunk: Option<(u32, Option<super::pack_index_cache::ExistingBlocks>)> = None;
        for (known, block) in known.iter_mut().zip(blocks) {
            let (at, place, packs) = {
                let vm = self.volume_manifest.read();
                let at = vm.chunk_idx_for_block(block);
                let packs = (chunk.as_ref().map(|(c, _)| *c) != Some(at)).then(|| vm.chunk_pack_ids(at).unwrap_or_default().to_vec());
                (at, vm.block_offset_in_chunk(block), packs)
            };
            if let Some(packs) = packs {
                chunk = Some((at, self.pack_index_cache.existing_blocks(&packs).await));
                #[cfg(test)]
                {
                    let hook = self.trim_gap_hook.lock().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
            }
            known.stored = match chunk.as_ref().and_then(|(_, stored)| stored.as_ref()) {
                None => Stored::Unknown,
                Some(stored) if stored.get(&place).is_some_and(|&(_, comp_length)| comp_length > 0) => Stored::Data,
                Some(_) => Stored::Empty,
            };
        }
        known
    }

    /// Write zeros to a range.
    ///
    /// The range is punched out of the data file (`WriteCache::zero_range`): only a block it covers in part takes room, for its other bytes.
    ///
    /// Returns error if the export is readonly.
    pub async fn write_zeroes(&self, offset: u64, length: u32, fua: bool) -> CommandResult<()> {
        let _panics = self.entered("write-zeroes");
        self.ride_out("write-zeroes", offset, Instant::now(), |started| {
            self.zero_once(offset, u64::from(length), fua, started)
        })
        .await
    }

    /// One attempt of [`Self::write_zeroes`].
    async fn zero_once(&self, offset: u64, length: u64, fua: bool, started: Instant) -> CommandResult<()> {
        // The handoff gate (`handoff::gate`, the proven `handoff_phase` kernel): a frozen or cut handler admits no write (this one waits, held
        // not failed, until the gate reopens or the device is handed over and the kernel requeues it), and the freeze's cut waits for
        // this one (`_in_flight`) to complete before the successor may replay the WAL. Then the admission (`durability::write_admit`).
        let _in_flight = self.gate.admit().await;
        let Some(sync_after) = self.admit_write(offset, length, fua, Brings::Zeros)? else {
            return Ok(());
        };

        self.zero_filled(offset, length, started).await?;

        if let Some(ref tracer) = self.write_tracer {
            tracer.record(offset, length, super::write_trace::TraceOp::WriteZeroes);
        }
        self.check_flush_threshold();

        if sync_after {
            self.flush_off_runtime().await?;
        }

        Ok(())
    }

    /// Cache hint - no-op for our implementation.
    pub fn cache(&self, offset: u64, length: u32) -> CommandResult<()> {
        self.check_not_degraded()?;
        if offset.checked_add(u64::from(length)).is_none_or(|end| end > self.device_size()) {
            return Err(CommandError::InvalidArgument);
        }
        Ok(())
    }

    /// Flush data to durable storage.
    ///
    /// **CRITICAL**: This only flushes to local SSD, not to S3!
    /// This is the key performance optimization - ZFS snapshots/clones
    /// return in <100ms instead of 8-15 seconds.
    ///
    /// S3 sync happens asynchronously in the background via the sync worker.
    pub fn flush(&self) -> CommandResult<()> {
        let _panics = self.entered("flush");
        // Not a write: it syncs what the gate already admitted, so a frozen handler still flushes (`freeze_all` flushes after its cut).
        self.check_not_degraded()?;
        self.cache.flush().map_err(CommandError::from)
    }

    /// [`flush`](Self::flush) on the blocking pool, for a write that carried FUA: its FLUSH shares fsyncs with every other one in flight
    /// (`WriteCache::flush`), and waiting for them must not hold a runtime thread (which also serves reads and other writes).
    async fn flush_off_runtime(&self) -> CommandResult<()> {
        self.check_not_degraded()?;
        let cache = Arc::clone(&self.cache);
        #[cfg(test)]
        let panic = self.panic_next.swap(false, Ordering::AcqRel);
        match tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            assert!(!panic, "injected panic in the FUA sync");
            cache.flush()
        })
        .await
        {
            Ok(r) => r.map_err(CommandError::from),
            // The sync panicked on the blocking pool: no unwind reaches this task's own guard.
            Err(e) => {
                if e.is_panic() && !cfg!(feature = "mut_panic_keeps_serving") {
                    self.mark_degraded("fua-sync");
                }
                Err(CommandError::IoError)
            }
        }
    }

    // ========================================================================
    // ublk zero-copy bridge methods
    // ========================================================================

    /// Under-gate check: is every block in `[start_block, end_block]`
    /// currently DIRTY, with no flush rotation in progress? Used by the
    /// ZC read hot path to confirm a `LocalSsd` plan is safe to submit
    /// without going through the async cold path. Caller must hold the
    /// rotation gate from [`zc_inflight_enter`](Self::zc_inflight_enter)
    /// — otherwise the all-DIRTY observation can be invalidated by a
    /// concurrent flush rotation before the I/O reaches the kernel.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn zc_all_dirty_under_gate(&self, start_block: u64, end_block: u64) -> bool {
        // A degraded export has no hot path: the read goes to `resolve_read`, which refuses it.
        if self.is_degraded() {
            return false;
        }
        self.cache.zc_all_dirty(start_block, end_block)
    }

    /// Acquire an owned rotation-gate guard for a ublk ZC I/O.
    ///
    /// Hold across the entire kernel I/O lifetime (SQE submit → kernel data
    /// plane → after_* metadata commit). Rotation blocks until every
    /// inflight guard drops; the state-machine update in
    /// `commit_after_zc_write` always observes the same active file the
    /// kernel wrote to.
    ///
    /// `Send + 'static` — the guard can be moved into a tokio task,
    /// then forwarded through the ZC channel into the worker's inflight
    /// slot.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn zc_inflight_enter(
        &self,
    ) -> parking_lot::lock_api::ArcRwLockReadGuard<
        parking_lot::RawRwLock,
        crate::block::write_cache::SyncFile,
    > {
        self.cache.inner().zc_inflight_enter()
    }

    /// Non-blocking variant of [`zc_inflight_enter`]: returns `None` if a
    /// rotation writer is queued (task-fair `parking_lot` would otherwise
    /// queue this read behind the writer).
    ///
    /// Used by the ZC dispatch's inline fast path — the loop thread calls
    /// this from the FETCH-CQE handler. If the gate is uncontended we do
    /// the entire write dispatch inline (no `runtime.spawn`, no mpsc, no
    /// eventfd round-trip). If contended, we fall back to the async
    /// deferred path which can park on the gate without blocking the
    /// loop.
    ///
    /// Critical: this is `try_*`, so it CAN'T deadlock the loop thread
    /// against a queued rotation writer (the rotation-vs-flush deadlock
    /// is fixed via deferred FLUSH; this preserves the same loop-thread
    /// non-blocking invariant for WRITE).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn try_zc_inflight_enter(
        &self,
    ) -> Option<parking_lot::lock_api::ArcRwLockReadGuard<
        parking_lot::RawRwLock,
        crate::block::write_cache::SyncFile,
    >> {
        self.cache.inner().try_zc_inflight_enter()
    }

    /// Synchronous fast-path equivalent of [`pre_write`].
    ///
    /// Returns `Some(Ok(()))` if `pre_write` would have completed without
    /// awaiting anything (warm cache, full-block writes, all blocks
    /// PRESENT — the steady-state for sustained workloads). Returns
    /// `Some(Err(..))` if validation rejects the request synchronously
    /// (readonly, bounds). Returns `None` if any block in the
    /// range needs S3 backfill, or the local disk has no room — caller must
    /// fall back to the async `pre_write`, which can wait.
    ///
    /// Used by the ZC inline fast path to keep the loop thread out of
    /// the async runtime entirely when no S3 traffic is needed.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn pre_write_sync(&self, offset: u64, length: u64, fua: bool) -> Option<CommandResult<ClaimSet>> {
        let _panics = self.entered("pre-write");
        // Under the caller's rotation-gate guard (see `cut_for_handoff`): the handoff gate's answer: `None` (take the async path, which waits at the gate) when it admits no write.
        if !self.gate.admits() {
            return None;
        }
        match self.admit_write(offset, length, fua, Brings::Data) {
            Ok(Some(_)) => {}
            Ok(None) => return Some(Ok(self.cache.claim_set())),
            Err(CommandError::NoSpace) => return None,
            Err(e) => return Some(Err(e)),
        }

        // Walk the block range. If any block is NOT_PRESENT *and* the
        // write doesn't cover the whole block, async backfill from S3 is
        // required — bail. Otherwise everything pre_write does is
        // synchronous.
        let block_size = self.cache.block_size() as u64;
        let start_block = offset / block_size;
        let end_block = (offset + length - 1) / block_size;
        // Claims taken during the scan. Every exit but a successful `pre_write` releases them (the
        // set's Drop): a later block that forces the deferred fallback, and a `pre_write` that
        // fails, must not leave a block CLEAN, or siblings park on our abandoned claim. On success
        // the set goes to the caller, which keeps it until the write's I/O ends.
        let mut claimed = self.cache.claim_set();
        for block in start_block..=end_block {
            #[allow(clippy::cast_possible_truncation)]
            let idx = block as usize;
            // CLEAN means another writer claimed the block (CAS
            // NOT_PRESENT/SYNCING→CLEAN) but its pwrite of OLD block data
            // hasn't landed yet. Returning `Some(Ok)` here would let the
            // inline path race that pwrite with our caller's WRITE_FIXED:
            // either ordering yields data corruption (sibling-bio race
            // for blktests block/042). Fall back to the deferred path
            // whose `backfill_blocks_in_range` has the bounded
            // CLEAN-wait that correctly serializes this.
            if self.cache.block_state(idx).is_clean() {
                return None;
            }
            if self.cache.is_block_present(idx) {
                continue;
            }
            let block_start = block * block_size;
            if !backfill_kernel::covers_whole(offset, length, block_start, block_size) {
                // Partial write to NOT_PRESENT block — needs backfill.
                return None;
            }
            // Full-block write to NOT_PRESENT block — no backfill data
            // needed, but the block claim must be WON before proceeding
            // inline: a concurrent sub-block backfill holding the claim is
            // about to pwrite the stale S3 pre-image as a full block, and
            // our inline WRITE_FIXED would otherwise race it unordered
            // (stale image clobbers committed guest data). Losing the CAS
            // means someone else owns the block right now — fall back to
            // the deferred path, whose backfill CLEAN-wait parks until
            // their commit (`preimage::thm_x_a_committed_write_is_never_lost`).
            if !claimed.claim(idx) {
                return None;
            }
        }
        // On failure the set drops here and releases every claim; on success it is handed on.
        match self.cache.pre_write(offset, length, &mut claimed).map_err(CommandError::from) {
            Ok(()) => Some(Ok(claimed)),
            Err(CommandError::NoSpace) => None,
            Err(e) => Some(Err(e)),
        }
    }

    /// Pwrite data into the cache file at a chunk's actual device offset
    /// (for the ublk ZC cold-read path: decompressed S3 data lands in the
    /// cache, then a subsequent `READ_FIXED` against the cache fd fills the
    /// kernel bio without going through userspace).
    ///
    /// Holds `data_file.read()` briefly — does NOT enter the rotation gate,
    /// callers must already be inside [`zc_inflight_enter`].
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn zc_backfill_pwrite(
        &self,
        offset: u64,
        data: &[u8],
    ) -> std::io::Result<()> {
        let _panics = self.entered("backfill-pwrite");
        self.cache.inner().pwrite_data_file(data, offset)
    }

    /// Phase 1 of ublk zero-copy write: prepare metadata before data write.
    ///
    /// Validates the request (readonly, SSD-full, bounds), then marks blocks
    /// present and clears CRC32. Call BEFORE the data write.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn pre_write(&self, offset: u64, length: u64, fua: bool, started: Instant) -> CommandResult<ClaimSet> {
        let _panics = self.entered("pre-write");
        let mut claims = self.cache.claim_set();
        if self.admit_write(offset, length, fua, Brings::Data)?.is_none() {
            return Ok(claims);
        }

        // One fill, over the write's own range. A flush that evicts a filled block after it is not re-checked here: nothing below makes a
        // part-covered block present again (`WriteCache::pre_write`), so the promote under the rotation gate refuses it (`BlockEvicted`) and
        // `zc_prepare_write` fills the range again.
        self.backfill_blocks_in_range(offset, length, &mut claims, started).await?;
        self.cache.pre_write(offset, length, &mut claims)?;

        Ok(claims)
    }

    /// A zero-copy write that failed: see `WriteCache::discard_failed_write`.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn discard_failed_write(&self, df: &crate::block::write_cache::SyncFile, offset: u64, length: u64) {
        let _panics = self.entered("discard");
        self.cache.discard_failed_write(df, offset, length);
    }

    /// Step 1 of the ublk zero-copy write phase order — promote any
    /// SYNCING blocks in the range from the flushing file into the
    /// active cache file BEFORE the kernel's `IORING_OP_WRITE_FIXED`
    /// lands. See `write_cache::WriteCache::zc_promote_for_write_with`
    /// for the rationale and `write_order` for the phase order.
    ///
    /// Caller must already hold the rotation gate from
    /// [`zc_inflight_enter`](Self::zc_inflight_enter); pass the
    /// `&SyncFile` from its deref.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn zc_promote_for_write_with(
        &self,
        df: &crate::block::write_cache::SyncFile,
        offset: u64,
        length: u64,
    ) -> CommandResult<crate::block::write_cache::Promoted> {
        let _panics = self.entered("promote");
        self.cache
            .zc_promote_for_write_with(df, offset, length)
            .map_err(|e| match e {
                CacheError::BlockEvicted => CommandError::BlockEvicted,
                other => {
                    tracing::warn!(error = %other, "zc_promote_for_write failed");
                    CommandError::IoError
                }
            })
    }

    /// Prepare a ublk zero-copy write: backfill NOT_PRESENT blocks, acquire the
    /// rotation gate, and promote SYNCING blocks — re-backfilling if a flush
    /// evicts a block in the unguarded window between `pre_write` and gate
    /// acquisition. Returns the held rotation gate; the caller submits the
    /// kernel `WRITE_FIXED` and `commit_after_zc_write_with` while holding it
    /// (pass it as the ZC keepalive so it outlives the kernel I/O).
    ///
    /// # Why the retry loop exists
    ///
    /// `pre_write` runs WITHOUT the gate — it awaits S3 backfill, and holding
    /// the rotation read-gate across S3 I/O would stall flush rotation. So a
    /// flush can rotate + evict a freshly-backfilled DIRTY block
    /// (DIRTY→SYNCING→NOT_PRESENT, flushing file deleted) after `pre_write`
    /// returns but before we take the gate. For a SUB-BLOCK write the kernel
    /// `WRITE_FIXED` only overwrites part of the block, so the evicted
    /// remainder must be re-fetched — otherwise the block is left with sparse
    /// zeros, marked DIRTY by the commit, and uploaded corrupt (read back as
    /// zeros after a cold restart — the `fio_verify_random_cold_wake`
    /// failure). `zc_promote_for_write_with` detects this for sub-block writes
    /// (`require_promotion=true`) and returns `BlockEvicted`; we drop the gate
    /// and re-backfill. This mirrors the USER_COPY `backfill_and_write` retry
    /// on the same error.
    ///
    /// The inline fast path ([`GlidefsZcTarget::dispatch`]'s WRITE arm) holds
    /// the gate across `pre_write_sync`, so it only races eviction for already-
    /// present (SYNCING) blocks; on `BlockEvicted` it falls through to this
    /// deferred path, which re-backfills.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn zc_prepare_write(
        &self,
        offset: u64,
        length: u64,
        fua: bool,
    ) -> CommandResult<ZcWriteHold> {
        let _panics = self.entered("prepare-write");
        self.ride_out("write", offset, Instant::now(), |started| self.zc_prepare_once(offset, length, fua, started)).await
    }

    /// One attempt of [`Self::zc_prepare_write`], within the one deadline that counts from `started`.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn zc_prepare_once(&self, offset: u64, length: u64, fua: bool, started: Instant) -> CommandResult<ZcWriteHold> {
        use glidefs_kernels::attempts::{bound, next_try, zc_evict_pause_ms, zc_refused_next, Next, Site};
        use glidefs_kernels::backfill_kernel::{slot_wait, SlotWait};
        // The blocks the write covers pin against eviction from before the first state read to the return (the gate held by the returned hold
        // keeps the flusher out after that). A refusal after that is a sibling's (its materialization's held slot, its claim met on a re-read),
        // and how many siblings a block meets is not bounded by its range (m19: `held=1 evicted=1 blocks=1`, EIO for a write that lost nothing),
        // so the refusal loop is bounded by the write's one deadline (`attempts::zc_refused_next`, the budget every wait below spends), the slot
        // wait by the same deadline (`backfill_kernel::slot_wait`), and the handoff retry by `Site::ZcBackfill`. Each bound ends in a loud EIO
        // that drops the pin.
        let _pin = self.cache.zc_pin(offset, length);
        let block_size = self.cache.block_size() as u64;
        let blocks = u32::try_from(if length == 0 { 1 } else { (offset + length - 1) / block_size - offset / block_size + 1 }).unwrap_or(u32::MAX);
        let mut cut = 0u32;
        let (mut held, mut evicted) = (0u32, 0u32);
        // One deadline (`started`) for the whole prepare: every slot wait, CLEAN wait and fetch of every attempt and block spends the same budget.
        loop {
            let attempt = cut + held + evicted;
            // Held (not failed) while the handoff gate is frozen or cut; see `cut_for_handoff` for the re-check under the rotation gate below.
            // Order: handoff gate first, then claims, so a frozen volume never takes a claim.
            self.gate.wait_admits().await;
            let claims = self.pre_write(offset, length, fua, started).await?;
            #[cfg(all(feature = "test-utils", target_os = "linux", feature = "ublk"))]
            if let Some(hook) = &self.zc_gap_hook {
                hook(attempt).await;
            }
            let gate = self.zc_inflight_enter();
            // Under the rotation gate just taken (see `cut_for_handoff`): a write the handoff gate refuses never reaches the kernel.
            if !self.gate.admits() {
                drop(gate);
                cut += 1;
                if next_try(Site::ZcBackfill, cut, true) == Next::GiveUp {
                    tracing::error!(offset, length, retries = bound(Site::ZcBackfill), "ZC write: gave up after repeated handoff cuts");
                    return Err(CommandError::IoError);
                }
                continue;
            }
            match self.zc_promote_for_write_with(&gate, offset, length) {
                Ok(promoted) => return Ok(ZcWriteHold::new(claims, gate, promoted)),
                Err(CommandError::BlockEvicted) => {
                    // Drop the gate (so rotation can proceed) and our CLEANs (they invalidate a sibling's materialization token, but its slot
                    // stays held), then classify the refusal: a held slot is a sibling's fetch in flight, anything else a flush eviction before
                    // the pin was seen (or a stranded block).
                    drop(gate);
                    drop(claims);
                    let was_held = self.cache.zc_range_slot_held(offset, length);
                    self.metrics.record_zc_refused(was_held);
                    if was_held { held += 1 } else { evicted += 1 }
                    tracing::debug!(offset, length, attempt, was_held, held, evicted, "ZC write: promote refused in backfill→gate gap; re-backfilling");
                    let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    if zc_refused_next(waited_ms, self.zc_slot_wait_deadline_ms) == Next::GiveUp {
                        self.metrics.record_zc_prepare_gave_up();
                        tracing::error!(offset, length, blocks, held, evicted, waited_ms, "ZC write: still refused at the write's deadline; it lets go");
                        return Err(CommandError::Unfilled);
                    }
                    // No slot held (an eviction): nothing to wake on, so pause a bounded, ramped time (never past the deadline) instead of
                    // re-backfilling in a hot loop until it.
                    if !was_held {
                        let pause = zc_evict_pause_ms(evicted, waited_ms, self.zc_slot_wait_deadline_ms);
                        tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
                    }
                    // Wait the held slot out before retrying (a retry before it ends is refused again), or fail at the deadline.
                    loop {
                        // Registered before the check, so a release between the check and the wait is not lost.
                        let released = self.cache.zc_slot_released().notified();
                        tokio::pin!(released);
                        released.as_mut().enable();
                        let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                        match slot_wait(self.cache.zc_range_slot_held(offset, length), waited_ms, self.zc_slot_wait_deadline_ms) {
                            SlotWait::Go => break,
                            SlotWait::TimedOut => {
                                self.metrics.record_zc_slot_wait_timeout();
                                tracing::error!(offset, length, waited_ms, "ZC write: a sibling's promote slot was still held at the wait's deadline; the write lets go");
                                return Err(CommandError::Unfilled);
                            }
                            SlotWait::Again => {
                                let left = std::time::Duration::from_millis(self.zc_slot_wait_deadline_ms.saturating_sub(waited_ms));
                                // A release or the rest of the deadline: either way look again (the verdict above ends the wait).
                                match tokio::time::timeout(left, released).await {
                                    Ok(()) | Err(_) => {}
                                }
                            }
                        }
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Phase 2 of ublk zero-copy write: metadata commit for kernel-completed
    /// data write.
    ///
    /// The kernel has already drained the bio into the data file via
    /// `IORING_OP_WRITE_FIXED` by the time this is called. We promote any
    /// SYNCING blocks back to the active file and append + mark dirty under
    /// the data_file read lock — same invariants as `WriteCache::write`,
    /// minus the pwrite (kernel did it) and the per-page CRC capture (no
    /// userspace data to hash).
    ///
    /// # Integrity contract (ZC writes vs USER_COPY)
    ///
    /// `write` (the USER_COPY path) records a per-page CRC32C
    /// from the guest's write buffer at the moment of pwrite, via
    /// `write_cache/inner.rs::capture_page_crcs`. The flush path
    /// (`write_cache/flush.rs::flush_block`, the `stored_crc == 0` branch
    /// onward) re-reads each page from the cache file and compares the
    /// recomputed CRC against the captured one. A mismatch flags the
    /// block as corrupt and skips it from the S3 upload — closing the
    /// loop on "what the guest wrote → what's on the cache SSD at flush
    /// time."
    ///
    /// **For ZC writes the bio never enters userspace.** We can't compute
    /// the source CRC, so the commit invalidates any older baseline for the touched pages (entry 0) and flush skips
    /// verification for those pages. This loses one specific check: cache
    /// file corruption between WRITE_FIXED completion and the flush read.
    /// On modern hardware (ECC RAM + mainline kernel + NVMe with internal
    /// ECC) the failure rate that this would catch is in the
    /// decade-MTBF-at-scale range; the integrity-loss window is bounded
    /// by flush latency (~seconds in steady state).
    ///
    /// **What is still protected end-to-end:**
    /// - Cache file → S3 upload → S3 read-back is verified by BLAKE3 at
    ///   the pack-content layer. Any corruption from the flush-read point
    ///   onward is caught on subsequent reads.
    /// - Guest filesystems on top of the ublk device run their own
    ///   integrity (ext4 metadata CRC, xfs CRC, btrfs full data checksum,
    ///   application-level page checksums in databases). The block layer
    ///   is treated as best-effort by convention.
    ///
    /// **What is *not* protected:** silent corruption of the cache file
    /// in the window between WRITE_FIXED returning success and the next
    /// flush of the same block. This is the same gap accepted by every
    /// zero-copy block-storage stack in the Linux ecosystem (SPDK,
    /// NVMe-oF target, vhost-user-blk, kublk reference, etc.). Closing
    /// it requires either hardware T10 PI (not available on commodity
    /// NVMe yet) or a software read-back-after-write that halves the ZC
    /// perf benefit without fully closing the gap (kernel-write-bugs
    /// remain invisible since the read-back observes the same corruption
    /// the kernel produced).
    ///
    /// **Path to detection if the rare-but-real failure occurs:** the
    /// uploaded BLAKE3 will not match what the guest later reads back
    /// from S3 against its own checksums (filesystem or application). The
    /// failure surfaces as a guest-level read error, not a silent
    /// corruption swallowed by the storage layer.
    ///
    /// Returns whether the write owes a sync (`durability::write_admit`'s `sync_after`: it carried FUA). The caller makes it durable with
    /// [`flush`](Self::flush) before acknowledging, so a batch of such writes can share one.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn commit_after_zc_write_with(
        &self,
        df: &crate::block::write_cache::SyncFile,
        landed: crate::block::write_cache::Landed,
        offset: u64,
        length: u64,
        fua: bool,
    ) -> CommandResult<bool> {
        let _panics = self.entered("commit");
        // The admission again, now that the kernel's write has landed: the export may have been fenced or degraded since `pre_write`.
        // The blocks are present by now, so the SSD-space refusal cannot apply.
        let Some(sync_after) = self.admit_write(offset, length, fua, Brings::Nothing)? else {
            return Ok(false);
        };
        let start = Instant::now();
        self.metrics.record_guest_write(length);
        self.cache
            .commit_after_zc_write_with(df, landed, offset, length)
            .map_err(|e| match e {
                CacheError::BlockEvicted => CommandError::BlockEvicted,
                other => {
                    tracing::warn!(error = %other, "commit_after_zc_write failed");
                    CommandError::IoError
                }
            })?;
        if let Some(ref tracer) = self.write_tracer {
            tracer.record(offset, length, super::write_trace::TraceOp::Write);
        }
        self.check_flush_threshold();
        self.metrics.record_write_latency(start.elapsed());
        Ok(sync_after)
    }

    /// Build a read plan for the ublk zero-copy path.
    ///
    /// Returns a `ReadPlan` describing where each chunk's data lives,
    /// so the caller can issue io_uring reads for local chunks and memcpy
    /// for in-memory chunks directly into bio pages.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn resolve_read(
        &self,
        offset: u64,
        length: u32,
    ) -> CommandResult<super::write_cache::ReadPlan> {
        self.check_not_degraded()?;
        if offset.checked_add(u64::from(length)).is_none_or(|end| end > self.device_size()) {
            return Err(CommandError::InvalidArgument);
        }

        if length == 0 {
            return Ok(super::write_cache::ReadPlan {
                entries: Vec::new(),
            });
        }

        self.metrics.record_guest_read(u64::from(length));

        self.ride_out("read", offset, Instant::now(), |_| async {
            let (clean, index, vm, store) = (&self.clean_cache, &self.pack_index_cache, &self.volume_manifest, &self.content_store);
            Ok(self.cache.resolve_read_plan(offset, length as usize, clean, index, vm, store, &self.metrics).await?)
        })
        .await
    }

    /// Read-only access to this export's metrics (cache hits/misses, S3 ops).
    pub fn metrics(&self) -> &ExportMetrics {
        &self.metrics
    }

    /// Trigger sequential readahead detection and prefetch.
    ///
    /// Detects sequential access patterns and spawns a background prefetch
    /// for the next chunk. Used by the NBD read path and ublk zero-copy path.
    pub fn trigger_readahead(&self, offset: u64) {
        let block_size = self.cache.block_size() as u64;
        let block_idx = offset / block_size;
        if let Some(readahead_block) = self.readahead.lock().record(block_idx) {
            // Compute the v4 chunk_idx for the readahead block
            let chunk_idx = self
                .volume_manifest
                .read()
                .chunk_idx_for_block(readahead_block);
            let pack_index_cache = Arc::clone(&self.pack_index_cache);
            let volume_manifest = Arc::clone(&self.volume_manifest);
            let content_store = Arc::clone(&self.content_store);
            // Supervised: fire-and-forget readahead. A panic during
            // prefetch (e.g. corrupt pack index) must not propagate;
            // we just log + count and continue.
            let _handle = task::spawn_supervised("readahead-prefetch", async move {
                let _ = WriteCache::<Active>::prefetch_chunk(chunk_idx, &pack_index_cache, &volume_manifest, &content_store).await;
            });
        }
    }
}

/// See [`BlockHandler::entered`].
struct PanicDegrades<'a>(&'a BlockHandler, &'static str);

impl Drop for PanicDegrades<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() && !cfg!(feature = "mut_panic_keeps_serving") {
            self.0.mark_degraded(self.1);
        }
    }
}

/// A read answers every byte asked for or fails, on this path as on NBD's (`completion_kernel::read_reply`): the ublk buffers are
/// pooled across devices, so a short one would show another volume's bytes.
fn whole_read(asked: u32, got: usize) -> CommandResult<()> {
    let got = u32::try_from(got).unwrap_or(u32::MAX);
    if glidefs_kernels::completion_kernel::read_reply(0, asked, got).error != 0 {
        tracing::error!(asked, got, "read: the cache answered a different length; failing the read");
        return Err(CommandError::IoError);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::block::cache::SimpleBlockCache;
    use crate::block::pack::DEFAULT_FLUSH_THRESHOLD;
    use crate::block::pack_index_cache::PackIndexCache;
    use crate::block::volume_manifest::VolumeManifest;
    use crate::block::write_cache::WriteCacheConfig;
    use object_store::memory::InMemory;
    use tempfile::TempDir;

    pub(crate) async fn test_handler() -> (BlockHandler, TempDir) {
        test_handler_with_readonly(false).await
    }

    async fn test_handler_with_readonly(readonly: bool) -> (BlockHandler, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let config = WriteCacheConfig {
            cache_dir: temp_dir.path().to_path_buf(),
            device_name: "test".to_string(),
            device_size: 1024 * 1024, // 1MB
            block_size: 4096,
        };

        // Create in-memory S3 store for tests
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());

        let content_store = Arc::new(ContentStore::new_for_test(Arc::clone(&object_store), "test"));
        let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(
            VolumeManifest::new(1024 * 1024, 4096),
        ));

        // Create metrics for this handler
        let metrics = Arc::new(ExportMetrics::new());

        // open() returns WriteCache<Recovering>
        let cache = WriteCache::open(config).unwrap();
        // Skip recovery for test - go straight to active
        let cache = cache.skip_recovery_for_test();
        let handler = BlockHandler::new(
            Arc::new(cache),
            content_store,
            clean_cache,
            pack_index_cache,
            volume_manifest,
            1024 * 1024,
            readonly,
            metrics,
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        );

        (handler, temp_dir)
    }

    /// A delta push may skip a block only when both manifests read it from the same pack, or neither has it.
    #[tokio::test]
    async fn a_delta_skips_only_what_both_manifests_hold() {
        let (writer, _temp) = test_handler().await;
        writer.cache.hold_blank_head(&writer.content_store, &writer.volume_manifest).await;
        let block = |i: u64| i * 4096;
        let flush = || writer.cache.flush_to_s3(&writer.content_store, &writer.pack_index_cache, &writer.volume_manifest);
        writer.write(block(0), &[1u8; 4096], false).await.unwrap();
        writer.write(block(1), &[2u8; 4096], false).await.unwrap();
        flush().await.unwrap();
        let first = writer.volume_manifest.read().chunks[&0].packs.clone();
        writer.write(block(1), &[3u8; 4096], false).await.unwrap();
        flush().await.unwrap();
        let both = writer.volume_manifest.read().chunks[&0].packs.clone();
        assert!(both.len() == first.len() + 1 && both.starts_with(&first), "{first:?} {both:?}");

        // Read-only handlers over one store, as a push opens them, with these packs for chunk 0.
        let mut temps = Vec::new();
        let mut open = async |packs: &[crate::block::pack_ref::PackRef]| {
            let temp = TempDir::new().unwrap();
            let config = WriteCacheConfig { cache_dir: temp.path().to_path_buf(), device_name: "push".into(), device_size: 1024 * 1024, block_size: 4096 };
            let cache = WriteCache::open(config).unwrap().skip_recovery_for_test();
            let mut manifest = writer.volume_manifest.read().clone();
            manifest.chunks.get_mut(&0).unwrap().packs = packs.to_vec();
            let handler = BlockHandler::new(
                Arc::new(cache),
                Arc::clone(&writer.content_store),
                Arc::new(SimpleBlockCache::new(1024 * 1024)),
                Arc::new(PackIndexCache::open(temp.path()).await.unwrap()),
                Arc::new(parking_lot::RwLock::new(manifest)),
                1024 * 1024,
                true,
                Arc::new(ExportMetrics::new()),
                Arc::new(AtomicU64::new(0f64.to_bits())),
                Arc::new(Notify::const_new()),
                DEFAULT_FLUSH_THRESHOLD,
                None,
            );
            temps.push(temp);
            handler
        };
        let (base, target) = (open(&first).await, open(&both).await);
        let differing = target.blocks_differing_from(&base).await.unwrap();
        assert!(differing.same(block(0)) && differing.same(block(2)), "only the appended pack's block can differ");
        assert!(!differing.same(block(1)));
        // A compaction put other packs in the base's place: nothing is known.
        let compacted = open(&both[first.len()..]).await;
        assert!(!compacted.blocks_differing_from(&base).await.unwrap().same(block(0)));
        // A writable handler may hold writes its manifest does not have.
        assert!(!writer.blocks_differing_from(&base).await.unwrap().same(block(0)));
    }

    #[tokio::test]
    async fn test_read_write() {
        let (handler, _temp) = test_handler().await;

        let data = vec![42u8; 4096];
        handler.write(0, &data, false).await.unwrap();

        let read_data = handler.read(0, 4096).await.unwrap();
        assert_eq!(read_data.as_ref(), &data[..]);
    }

    #[tokio::test]
    async fn test_read_unwritten_returns_zeros() {
        let (handler, _temp) = test_handler().await;

        // Unwritten blocks should fetch from S3 (empty) and return zeros
        let data = handler.read(0, 1024).await.unwrap();
        assert!(data.iter().all(|&b| b == 0));
    }

    #[tokio::test]
    async fn test_write_beyond_device_size() {
        let (handler, _temp) = test_handler().await;

        let data = vec![42u8; 4096];
        let result = handler.write(1024 * 1024, &data, false).await;
        assert!(matches!(result, Err(CommandError::InvalidArgument)));
    }

    #[tokio::test]
    async fn test_readonly_rejects_write() {
        let (handler, _temp) = test_handler_with_readonly(true).await;

        let data = vec![42u8; 4096];
        let result = handler.write(0, &data, false).await;
        assert!(matches!(result, Err(CommandError::ReadOnly)));
    }

    /// Red under `mut_w1_today`: the zero-copy path (pre-write and commit) acknowledged writes on a fenced or degraded export.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test]
    async fn test_zero_copy_writes_are_refused_when_fenced_or_degraded() {
        let (handler, _temp) = test_handler().await;
        assert!(matches!(handler.pre_write_sync(0, 4096, false), Some(Ok(_))));
        handler.cache.inner().fenced.store(true, Ordering::Release);
        assert!(matches!(handler.pre_write_sync(0, 4096, false), Some(Err(CommandError::IoError))));
        assert!(matches!(handler.pre_write(0, 4096, false, Instant::now()).await, Err(CommandError::IoError)));
        let gate = handler.zc_inflight_enter();
        let landed = handler.zc_promote_for_write_with(&gate, 0, 4096).unwrap().kernel_landed();
        assert!(matches!(
            handler.commit_after_zc_write_with(&gate, landed, 0, 4096, false),
            Err(CommandError::IoError)
        ));
        drop(gate);
        assert!(matches!(handler.write(0, &[1u8; 4096], false).await, Err(CommandError::IoError)));

        let (handler, _temp) = test_handler().await;
        handler.mark_degraded("test");
        assert!(matches!(handler.pre_write_sync(0, 4096, false), Some(Err(CommandError::IoError))));
        let gate = handler.zc_inflight_enter();
        let landed = handler.zc_promote_for_write_with(&gate, 0, 4096).unwrap().kernel_landed();
        assert!(matches!(
            handler.commit_after_zc_write_with(&gate, landed, 0, 4096, true),
            Err(CommandError::IoError)
        ));
    }

    /// A zero-copy write the guest issued lands: a flush that runs a whole cycle (rotate, upload, manifest, eviction) in EVERY backfill-to-gate
    /// gap does not take the block the write is preparing. Before the pin, each attempt's backfill left the block DIRTY and the flush evicted it
    /// before the gate: `BlockEvicted` 16 times, then EIO ("gave up after repeated flush-eviction races").
    /// Red under `mut_zc1_evict_ignores_pin` (the flusher evicts the pinned block: EIO). This test stays green under `mut_zc2_refusal_gives_up_at_once` (its refusals never reach the give-up decision); `a_zc_write_refused_by_two_siblings_in_turn_still_lands` is the test red under it.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn zc_prepare_write_never_loses_to_the_flusher() {
        let temp_dir = TempDir::new().unwrap();
        let config = WriteCacheConfig { cache_dir: temp_dir.path().to_path_buf(), device_name: "test".to_string(), device_size: 1024 * 1024, block_size: 4096 };
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = Arc::new(ContentStore::new_for_test(Arc::clone(&object_store), "test"));
        let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
        let cache = Arc::new(WriteCache::open(config).unwrap().skip_recovery_for_test());
        cache.hold_blank_head(&content_store, &volume_manifest).await;

        let flushes = Arc::new(AtomicU64::new(0));
        let hook: ZcGapHook = {
            let (cache, cs, pic, vm, flushes) = (Arc::clone(&cache), Arc::clone(&content_store), Arc::clone(&pack_index_cache), Arc::clone(&volume_manifest), Arc::clone(&flushes));
            Arc::new(move |_attempt| {
                let (cache, cs, pic, vm, flushes) = (Arc::clone(&cache), Arc::clone(&cs), Arc::clone(&pic), Arc::clone(&vm), Arc::clone(&flushes));
                Box::pin(async move {
                    cache.flush_to_s3(&cs, &pic, &vm).await.expect("the gap flush");
                    flushes.fetch_add(1, Ordering::Relaxed);
                })
            })
        };
        let handler = BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            clean_cache,
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            1024 * 1024,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        )
        .with_zc_gap_hook(hook);

        // Block 0 lives only in the store: written, flushed, evicted.
        handler.write(0, &[0xAAu8; 4096], false).await.unwrap();
        cache.flush_to_s3(&content_store, &pack_index_cache, &volume_manifest).await.unwrap();
        assert_eq!(cache.block_state(0), crate::block::block_map::SparseBlockState::NOT_PRESENT);

        // A sub-block zero-copy write: its backfill must fetch the rest of the block, and a flush runs in the gap after it.
        let hold = tokio::time::timeout(std::time::Duration::from_secs(60), handler.zc_prepare_write(512, 512, false))
            .await
            .expect("zc_prepare_write hung")
            .expect("the guest's write failed against our own flusher");
        assert!(flushes.load(Ordering::Relaxed) >= 1, "the gap flush never ran: the test did not exercise the race");
        // The kernel's WRITE_FIXED, then the commit.
        hold.gate().write_all_at(&[0xBBu8; 512], 512).unwrap();
        let landed = hold.landed().unwrap();
        handler.commit_after_zc_write_with(hold.gate(), landed, 512, 512, false).unwrap();
        drop(hold);

        let got = handler.read(0, 4096).await.unwrap();
        assert!(got[..512].iter().all(|&b| b == 0xAA), "the block's head was lost");
        assert!(got[512..1024].iter().all(|&b| b == 0xBB), "the write did not land");
        assert!(got[1024..].iter().all(|&b| b == 0xAA), "the block's tail was lost");
        assert_eq!(handler.metrics.zc_prepare_gave_up.load(Ordering::Relaxed), 0);
    }

    /// The pin is released when the write's future is dropped mid-prepare (a cancelled or timed-out request): the blocks it pinned evict at the next
    /// flush. `ZcPin` is a drop guard held by `zc_prepare_write`'s frame, so every exit (return, `?`, drop, unwind) releases it.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_zc_prepare_releases_its_pin() {
        let temp_dir = TempDir::new().unwrap();
        let config = WriteCacheConfig { cache_dir: temp_dir.path().to_path_buf(), device_name: "test".to_string(), device_size: 1024 * 1024, block_size: 4096 };
        let content_store = Arc::new(ContentStore::new_for_test(Arc::new(InMemory::new()), "test"));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
        let cache = Arc::new(WriteCache::open(config).unwrap().skip_recovery_for_test());
        cache.hold_blank_head(&content_store, &volume_manifest).await;
        // The gap never ends: the write is parked there, pinned, until its future is dropped.
        let hook: ZcGapHook = Arc::new(|_| Box::pin(std::future::pending()));
        let handler = BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)) as Arc<dyn BlockCache>,
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            1024 * 1024,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        )
        .with_zc_gap_hook(hook);
        handler.write(0, &[0xAAu8; 4096], false).await.unwrap();

        let parked = tokio::time::timeout(std::time::Duration::from_millis(200), handler.zc_prepare_write(512, 512, false)).await;
        assert!(parked.is_err(), "the write was meant to stay parked in the gap");
        // Dropped: a flush now evicts block 0 (it would stay SYNCING if the pin leaked).
        cache.flush_to_s3(&content_store, &pack_index_cache, &volume_manifest).await.unwrap();
        assert_eq!(cache.block_state(0), crate::block::block_map::SparseBlockState::NOT_PRESENT, "the pin outlived its dropped write");
    }

    /// A handler whose gap hook parks `guard` (a sibling's promote slot on block 1) on the first attempt.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn slot_held_handler(deadline_ms: u64) -> (BlockHandler, Arc<WriteCache<crate::block::state::Active>>, Arc<parking_lot::Mutex<Option<crate::block::write_cache::ZcSlotHold>>>, TempDir) {
        slot_held_handler_waves(deadline_ms, 1).await
    }

    /// As `slot_held_handler`, with `waves` siblings in turn: each holds block 1's slot from the gap of one attempt until `release_after_ms` later
    /// (the next sibling takes it in the next attempt's gap).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn slot_held_handler_waves(deadline_ms: u64, waves: u64) -> (BlockHandler, Arc<WriteCache<crate::block::state::Active>>, Arc<parking_lot::Mutex<Option<crate::block::write_cache::ZcSlotHold>>>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let config = WriteCacheConfig { cache_dir: temp_dir.path().to_path_buf(), device_name: "test".to_string(), device_size: 1024 * 1024, block_size: 4096 };
        let content_store = Arc::new(ContentStore::new_for_test(Arc::new(InMemory::new()), "test"));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
        let cache = Arc::new(WriteCache::open(config).unwrap().skip_recovery_for_test());
        let slot: Arc<parking_lot::Mutex<Option<crate::block::write_cache::ZcSlotHold>>> = Arc::new(parking_lot::Mutex::new(None));
        let hook: ZcGapHook = {
            let (cache, slot) = (Arc::clone(&cache), Arc::clone(&slot));
            let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
            Arc::new(move |attempt| {
                if waves > 1 {
                    // A sibling per attempt, each released 100 ms after its refusal; none holds the slot when the last attempt runs.
                    if u64::from(attempt) < waves {
                        let held = cache.hold_promote_slot_for_test(1);
                        let release = Arc::clone(&slot);
                        *release.lock() = held;
                        tokio::spawn(async move {
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                            drop(release.lock().take());
                        });
                    }
                } else if attempt == 0 && armed.swap(false, Ordering::SeqCst) {
                    *slot.lock() = cache.hold_promote_slot_for_test(1);
                }
                Box::pin(async {})
            })
        };
        let handler = BlockHandler::new(
            Arc::clone(&cache),
            content_store,
            Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)) as Arc<dyn BlockCache>,
            pack_index_cache,
            volume_manifest,
            1024 * 1024,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        )
        .with_zc_gap_hook(hook)
        .with_zc_slot_wait_deadline_ms(deadline_ms);
        (handler, cache, slot, temp_dir)
    }

    /// A sibling's promote slot held over the write's block refuses its promote; the write waits the slot out (woken by the release, not a spin) and
    /// then proceeds. Red under `mut_zc3_slot_wait_proceeds` (the retries are spent against the held slot: EIO).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zc_write_waits_out_a_sibling_slot_then_proceeds() {
        let (handler, _cache, slot, _t) = slot_held_handler(10_000).await;
        let release = Arc::clone(&slot);
        let start = std::time::Instant::now();
        let dropper = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            drop(release.lock().take());
        });
        let hold = tokio::time::timeout(std::time::Duration::from_secs(20), handler.zc_prepare_write(4096 + 512, 512, false))
            .await
            .expect("hung")
            .expect("the write must proceed once the sibling's slot is released");
        assert!(start.elapsed() >= std::time::Duration::from_millis(250), "the write did not wait for the slot");
        drop(hold);
        dropper.await.unwrap();
        let m = handler.metrics.snapshot();
        assert_eq!((m.zc_refused_held, m.zc_refused_evicted, m.zc_prepare_gave_up, m.zc_slot_wait_timeouts), (1, 0, 0, 0));
    }

    /// A write refused by one sibling after another is not given up on while its deadline lasts: block 1 meets a sibling's held slot, waits it out,
    /// meets the next sibling's, waits that out, and lands. Before, the second refusal of a one-block write was over its range's bound (`held=2
    /// blocks=1`, or `held=1 evicted=1` when the slot was released between the refusal and its classification): EIO for a write that lost nothing
    /// (m19: 26 per 240,000 sandboxes). Red under `mut_zc2_refusal_gives_up_at_once`.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zc_write_refused_by_two_siblings_in_turn_still_lands() {
        let (handler, _cache, _slot, _t) = slot_held_handler_waves(10_000, 2).await;
        let hold = tokio::time::timeout(std::time::Duration::from_secs(20), handler.zc_prepare_write(4096 + 512, 512, false))
            .await
            .expect("hung")
            .expect("a sibling's refusal after a sibling's refusal must not fail a write whose deadline is unspent");
        drop(hold);
        let m = handler.metrics.snapshot();
        assert_eq!((m.zc_refused_held, m.zc_prepare_gave_up, m.zc_slot_wait_timeouts), (2, 0, 0));
    }

    /// A zero-copy write refused with NO slot held (an eviction before its promote, every attempt) pauses between refusals instead of spinning:
    /// over a 600 ms deadline it makes tens of attempts, not thousands, and still fails loud at the deadline. Red under `mut_zc7_evict_refusal_spins`.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_evicted_zc_write_pauses_between_refusals() {
        let temp_dir = TempDir::new().unwrap();
        let config = WriteCacheConfig { cache_dir: temp_dir.path().to_path_buf(), device_name: "test".to_string(), device_size: 1024 * 1024, block_size: 4096 };
        let content_store = Arc::new(ContentStore::new_for_test(Arc::new(InMemory::new()), "test"));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
        let cache = Arc::new(WriteCache::open(config).unwrap().skip_recovery_for_test());
        let attempts = Arc::new(AtomicU64::new(0));
        let hook: ZcGapHook = {
            let (cache, attempts) = (Arc::clone(&cache), Arc::clone(&attempts));
            Arc::new(move |_attempt| {
                attempts.fetch_add(1, Ordering::Relaxed);
                // The block is evicted again in every gap, so every promote is refused with no slot held.
                cache.evict_for_test(1);
                Box::pin(async {})
            })
        };
        let handler = BlockHandler::new(
            Arc::clone(&cache),
            content_store,
            Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)) as Arc<dyn BlockCache>,
            pack_index_cache,
            volume_manifest,
            1024 * 1024,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        )
        .with_zc_gap_hook(hook)
        .with_zc_slot_wait_deadline_ms(600);
        let r = tokio::time::timeout(std::time::Duration::from_secs(20), handler.zc_prepare_write(4096 + 512, 512, false)).await.expect("hung");
        assert!(matches!(r, Err(CommandError::IoError)), "expected EIO at the deadline");
        let n = attempts.load(Ordering::Relaxed);
        assert!((2..=100).contains(&n), "{n} attempts in 600 ms: the refusal spins");
        let m = handler.metrics.snapshot();
        assert_eq!((m.zc_refused_held, m.zc_prepare_gave_up), (0, 1));
    }

    /// A slot held past the deadline fails the write with EIO, counted and logged, and the pin is released (the next write proceeds once the slot is
    /// gone). Red under `mut_zc4_slot_wait_ignores_deadline` (the write hangs: the outer timeout fails the test).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zc_write_held_past_the_slot_deadline_fails_eio() {
        let (handler, cache, slot, _t) = slot_held_handler(300).await;
        let r = tokio::time::timeout(std::time::Duration::from_secs(20), handler.zc_prepare_write(4096 + 512, 512, false)).await.expect("the wait ignored its deadline");
        assert!(matches!(r, Err(CommandError::IoError)), "expected EIO at the deadline");
        assert_eq!(handler.metrics.snapshot().zc_slot_wait_timeouts, 1);
        // The failed write released its pin; with the slot gone the next write goes through.
        drop(slot.lock().take());
        let hold = tokio::time::timeout(std::time::Duration::from_secs(20), handler.zc_prepare_write(4096 + 512, 512, false)).await.expect("hung").expect("the next write must proceed");
        drop(hold);
        assert!(!cache.zc_range_slot_held(4096, 4096));
    }

    /// A handler over `FailingObjectStore` whose block 0 lives only in the store, with its GETs hung and a sibling write parked inside its fetch
    /// holding block 0 `CLEAN`. The handler's wait deadline is `deadline_ms`. With `Claimant::Leaked` the claimant is instead a claim that is never settled,
    /// taken without the sibling's per-block write lock (a plain write queues on that lock before it reaches the CLEAN wait).
    #[cfg(feature = "test-utils")]
    #[derive(Clone, Copy, PartialEq)]
    enum Claimant {
        /// A write parked in its hung fetch.
        Sibling,
        /// A claim never settled.
        Leaked,
        /// None: block 0 is NOT_PRESENT with GETs hung.
        Nobody,
    }

    #[cfg(feature = "test-utils")]
    async fn hung_clean_claim(deadline_ms: u64, claimant: Claimant) -> (Arc<BlockHandler>, Arc<WriteCache<crate::block::state::Active>>, tokio::task::JoinHandle<()>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let s3 = Arc::new(FailingObjectStore::new());
        let config = WriteCacheConfig { cache_dir: temp_dir.path().to_path_buf(), device_name: "test".to_string(), device_size: 1024 * 1024, block_size: 4096 };
        let content_store = Arc::new(ContentStore::new_for_test(Arc::clone(&s3) as Arc<dyn object_store::ObjectStore>, "test"));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
        let cache = Arc::new(WriteCache::open(config).unwrap().skip_recovery_for_test());
        cache.hold_blank_head(&content_store, &volume_manifest).await;
        let handler = Arc::new(
            BlockHandler::new(
                Arc::clone(&cache),
                Arc::clone(&content_store),
                Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)) as Arc<dyn BlockCache>,
                Arc::clone(&pack_index_cache),
                Arc::clone(&volume_manifest),
                1024 * 1024,
                false,
                Arc::new(ExportMetrics::new()),
                Arc::new(AtomicU64::new(0f64.to_bits())),
                Arc::new(Notify::const_new()),
                DEFAULT_FLUSH_THRESHOLD,
                None,
            )
            .with_zc_slot_wait_deadline_ms(deadline_ms),
        );
        handler.write(0, &[0xAAu8; 4096], false).await.unwrap();
        cache.flush_to_s3(&content_store, &pack_index_cache, &volume_manifest).await.unwrap();
        assert!(!cache.is_block_present(0), "block 0 must live only in the store");
        s3.hang_gets.store(true, std::sync::atomic::Ordering::SeqCst);
        // The sibling: a sub-block write whose backfill claims block 0 and then hangs in the store's GET.
        let sibling = {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                if claimant == Claimant::Sibling {
                    let _ = handler.write(0, &[0xBBu8; 512], false).await;
                }
            })
        };
        if claimant == Claimant::Leaked {
            std::mem::forget(cache.claim_block_for_materialization_leaked(0).expect("block 0 is claimable"));
        }
        let start = std::time::Instant::now();
        while claimant != Claimant::Nobody && !cache.block_state(0).is_clean() {
            assert!(start.elapsed() < std::time::Duration::from_secs(20), "the sibling never claimed block 0");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        (handler, cache, sibling, temp_dir)
    }

    /// A node whose blocks 0..4 hold `0xAA` in the store and nowhere else (4 KiB blocks).
    async fn cold_blocks() -> (Arc<BlockHandler>, Arc<WriteCache<crate::block::state::Active>>, Arc<ContentStore>, Arc<PackIndexCache>, Arc<parking_lot::RwLock<VolumeManifest>>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let config = WriteCacheConfig { cache_dir: temp_dir.path().to_path_buf(), device_name: "test".to_string(), device_size: 1024 * 1024, block_size: 4096 };
        let content_store = Arc::new(ContentStore::new_for_test(s3, "test"));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
        let cache = Arc::new(WriteCache::open(config).unwrap().skip_recovery_for_test());
        cache.hold_blank_head(&content_store, &volume_manifest).await;
        let handler = Arc::new(BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)) as Arc<dyn BlockCache>,
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            1024 * 1024,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        ));
        handler.write(0, &[0xAAu8; 4 * 4096], false).await.unwrap();
        cache.flush_to_s3(&content_store, &pack_index_cache, &volume_manifest).await.unwrap();
        assert!((0..4).all(|b| !cache.is_block_present(b)), "the blocks must live only in the store");
        (handler, cache, content_store, pack_index_cache, volume_manifest, temp_dir)
    }

    /// The simulator's story: a 512-byte write and a 512-byte WRITE_ZEROES (or TRIM) sent together to one block, on a node that holds nothing
    /// of the volume yet. The rest of the block still holds the uploaded bytes; a trim of part of a block changes nothing at all.
    #[tokio::test]
    async fn a_zero_beside_a_cold_write_keeps_the_rest_of_the_block() {
        for (trim, zero_first) in [(false, false), (false, true), (true, false), (true, true)] {
            let (_, _, content_store, _, volume_manifest, _t) = cold_blocks().await;
            let node = TempDir::new().unwrap();
            let config = WriteCacheConfig { cache_dir: node.path().to_path_buf(), device_name: "test".to_string(), device_size: 1024 * 1024, block_size: 4096 };
            let handler = BlockHandler::new(
                Arc::new(WriteCache::open(config).unwrap().skip_recovery_for_test()),
                content_store,
                Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)) as Arc<dyn BlockCache>,
                Arc::new(PackIndexCache::open(node.path()).await.unwrap()),
                volume_manifest,
                1024 * 1024,
                false,
                Arc::new(ExportMetrics::new()),
                Arc::new(AtomicU64::new(0f64.to_bits())),
                Arc::new(Notify::const_new()),
                DEFAULT_FLUSH_THRESHOLD,
                None,
            );
            let zero = async {
                if trim { handler.trim(2048, 512, false).await } else { handler.write_zeroes(2048, 512, false).await }
            };
            let write = handler.write(0, &[0xBBu8; 512], false);
            let (w, z) = if zero_first {
                let (z, w) = tokio::join!(biased; zero, write);
                (w, z)
            } else {
                tokio::join!(biased; write, zero)
            };
            w.unwrap();
            z.unwrap();
            let got = handler.read(0, 4096).await.unwrap();
            let mut want = [0xAAu8; 4096];
            want[..512].fill(0xBB);
            if !trim {
                want[2048..2560].fill(0);
            }
            assert!(got.as_ref() == want, "trim={trim} zero_first={zero_first}: {} bytes differ, first at {:?}", got.iter().zip(want).filter(|(a, b)| *a != b).count(), got.iter().zip(want).position(|(a, b)| *a != b));
        }
    }

    /// A zero that loses the block's claim to a sibling does not land until the block holds its other bytes.
    #[tokio::test]
    async fn a_zero_that_loses_the_claim_waits_for_the_block() {
        let (handler, cache, .., _t) = cold_blocks().await;
        let slot = cache.hold_promote_slot_for_test(0).expect("block 0's slot is free");
        let zero = tokio::spawn({
            let handler = Arc::clone(&handler);
            async move { handler.write_zeroes(2048, 512, false).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!zero.is_finished(), "the zero landed on a block it could not claim");
        drop(slot);
        zero.await.unwrap().unwrap();
        let got = handler.read(0, 4096).await.unwrap();
        assert!(got[..2048].iter().chain(&got[2560..]).all(|&b| b == 0xAA), "the rest of the block is lost");
        assert!(got[2048..2560].iter().all(|&b| b == 0));
    }

    /// A sibling's CLEAN is a block whose other bytes are not there yet: a zero over part of it waits for the sibling to commit or give it back.
    #[tokio::test]
    async fn a_zero_waits_for_a_siblings_unfilled_block() {
        let (handler, cache, .., _t) = cold_blocks().await;
        let mut sibling = cache.claim_set();
        assert!(sibling.claim(0), "block 0 is claimable");
        let zero = tokio::spawn({
            let handler = Arc::clone(&handler);
            async move { handler.write_zeroes(2048, 512, false).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!zero.is_finished(), "the zero landed on a sibling's unfilled block");
        drop(sibling);
        zero.await.unwrap().unwrap();
        let got = handler.read(0, 4096).await.unwrap();
        assert!(got[..2048].iter().chain(&got[2560..]).all(|&b| b == 0xAA), "the rest of the block is lost");
        assert!(got[2048..2560].iter().all(|&b| b == 0));
    }

    /// A flush evicts the zero-copy write's first block between the fill and the commit: the write is refused and filled again, and its
    /// commit keeps the rest of the block. (`zc_prepare_write` pins its range; this is the eviction that beats the pin.)
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test]
    async fn a_zero_copy_write_over_a_block_evicted_under_it_refills_it() {
        let (handler, cache, content_store, pack_index_cache, volume_manifest, _t) = cold_blocks().await;
        let mut sibling = cache.claim_set();
        assert!(sibling.claim(1), "block 1 is claimable");
        let mut first = tokio::spawn({
            let handler = Arc::clone(&handler);
            async move { handler.pre_write(2048, 4096, false, Instant::now()).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!first.is_finished(), "block 1 is held");
        cache.flush_to_s3(&content_store, &pack_index_cache, &volume_manifest).await.unwrap();
        assert!(!cache.is_block_present(0), "the flush evicted block 0, which the fill had landed");
        drop(sibling);
        let mut claims = (&mut first).await.unwrap().unwrap();
        // The rest of `zc_prepare_write` and the kernel's `WRITE_FIXED`, by hand: promote under the gate, land, commit.
        for attempt in 0.. {
            assert!(attempt < 3, "still refused");
            let gate = handler.zc_inflight_enter();
            match handler.zc_promote_for_write_with(&gate, 2048, 4096) {
                Ok(promoted) => {
                    cache.inner().pwrite_data_file(&[0xEE; 4096], 2048).unwrap();
                    handler.commit_after_zc_write_with(&gate, promoted.kernel_landed(), 2048, 4096, false).unwrap();
                    break;
                }
                Err(CommandError::BlockEvicted) => {
                    drop(gate);
                    drop(claims);
                    claims = handler.pre_write(2048, 4096, false, Instant::now()).await.unwrap();
                }
                Err(e) => panic!("{e:?}"),
            }
        }
        claims.settle(0);
        let got = handler.read(0, 2 * 4096).await.unwrap();
        let mut want = [0xAAu8; 2 * 4096];
        want[2048..2048 + 4096].fill(0xEE);
        assert!(got.as_ref() == want, "{} bytes differ, first at {:?}", got.iter().zip(want).filter(|(a, b)| *a != b).count(), got.iter().zip(want).position(|(a, b)| *a != b));
    }

    /// A flush evicts the zero's first block while it waits on its second: the zero refills the first before it lands.
    #[tokio::test]
    async fn a_zero_over_a_block_evicted_under_it_refills_it() {
        let (handler, cache, content_store, pack_index_cache, volume_manifest, _t) = cold_blocks().await;
        handler.write(0, &[0xCCu8; 512], false).await.unwrap(); // block 0 is local and DIRTY
        let mut sibling = cache.claim_set();
        assert!(sibling.claim(1), "block 1 is claimable");
        let zero = tokio::spawn({
            let handler = Arc::clone(&handler);
            async move { handler.write_zeroes(2048, 4096, false).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!zero.is_finished(), "block 1 is held");
        cache.flush_to_s3(&content_store, &pack_index_cache, &volume_manifest).await.unwrap();
        assert!(!cache.is_block_present(0), "the flush evicted block 0");
        drop(sibling);
        zero.await.unwrap().unwrap();
        let got = handler.read(0, 2 * 4096).await.unwrap();
        let mut want = [0xAAu8; 2 * 4096];
        want[..512].fill(0xCC);
        want[2048..2048 + 4096].fill(0);
        assert!(got.as_ref() == want, "{} bytes differ, first at {:?}", got.iter().zip(want).filter(|(a, b)| *a != b).count(), got.iter().zip(want).position(|(a, b)| *a != b));
    }

    /// A zero-copy write on a block whose claimant is hung in a store fetch fails with EIO within the write's one deadline (well before the store's
    /// 300 s request timeout), never completing over the half-filled block; the hung fetch is abandoned at the same deadline, counted, and its
    /// claim released, so the block is not left CLEAN. A missing fetch bound makes the write hang (the outer timeout fails the test). This path waits on a sibling's claim and stays green under `mut_zc5_clean_wait_ignores_deadline`; the plain-write twin below is the test pinned to it.
    #[cfg(all(feature = "test-utils", target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zc_write_behind_a_hung_clean_claim_fails_eio() {
        let (handler, cache, sibling, _t) = hung_clean_claim(300, Claimant::Sibling).await;
        let start = std::time::Instant::now();
        let r = tokio::time::timeout(std::time::Duration::from_secs(20), handler.zc_prepare_write(512, 512, false)).await.expect("the write ignored its deadline");
        assert!(matches!(r, Err(CommandError::IoError)), "expected EIO at the deadline");
        assert!(start.elapsed() < std::time::Duration::from_secs(5), "one deadline bounds the whole write");
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), sibling).await;
        let m = handler.metrics.snapshot();
        assert!(m.backfill_fetch_timeouts >= 1, "the hung fetch must be abandoned and counted");
        assert!(!cache.block_state(0).is_clean(), "no claim outlives the deadline");
    }

    /// The same for a plain write (`backfill_and_write`'s CLEAN wait) behind a claim that is never settled.
    /// Red under `mut_zc5_clean_wait_ignores_deadline`.
    #[cfg(feature = "test-utils")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_behind_a_hung_clean_claim_fails_eio() {
        let (handler, cache, sibling, _t) = hung_clean_claim(300, Claimant::Leaked).await;
        eprintln!("DBG before write: raw state {}", cache.block_state(0).raw());
        let r = tokio::time::timeout(std::time::Duration::from_secs(5), handler.write(512, &[0xCCu8; 512], false)).await;
        eprintln!("DBG after: raw state {} r={:?} metrics={}", cache.block_state(0).raw(), r.is_ok(), handler.metrics.snapshot().clean_wait_timeouts);
        let r = r.expect("the CLEAN wait ignored its deadline");
        assert!(matches!(r, Err(CommandError::IoError)), "expected EIO at the deadline");
        assert_eq!(handler.metrics.snapshot().clean_wait_timeouts, 1);
        assert!(cache.block_state(0).is_clean());
        sibling.abort();
    }

    /// A plain sub-block write whose own backfill fetch hangs fails EIO at the deadline, counted, and gives its claim back (the block is not left
    /// CLEAN for the next writer to wait on).
    #[cfg(feature = "test-utils")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hung_backfill_fetch_is_abandoned_at_the_deadline_and_its_claim_released() {
        let (handler, cache, sibling, _t) = hung_clean_claim(300, Claimant::Nobody).await;
        let r = tokio::time::timeout(std::time::Duration::from_secs(20), handler.write(512, &[0xDDu8; 512], false)).await.expect("the fetch ignored the deadline");
        assert!(matches!(r, Err(CommandError::IoError)));
        assert_eq!(handler.metrics.snapshot().backfill_fetch_timeouts, 1);
        assert!(!cache.block_state(0).is_clean(), "the abandoned fetch's claim must be released");
        sibling.abort();
    }

    /// Red under `mut_x6_shard_out_of_range`: a block past the lock array's length locks a shard of the array (and a range locks each of its shards once).
    #[tokio::test]
    async fn a_range_past_the_lock_array_locks_shards_of_the_array() {
        let (handler, _temp) = test_handler().await;
        // Bounded: a lock order that retakes a shard it holds would wait on itself; that fails the test instead of hanging it.
        let deadline = std::time::Duration::from_secs(5);
        let guards = tokio::time::timeout(deadline, handler.lock_write_range(5000, 5002)).await.expect("lock_write_range deadlocked on itself");
        assert_eq!(guards.len(), 3);
        drop(guards);
        // A range that wraps the array locks both of its shards, in ascending order, and one block locks one shard.
        let guards = tokio::time::timeout(deadline, handler.lock_write_range(WRITE_LOCK_SHARDS as u64 - 1, WRITE_LOCK_SHARDS as u64))
            .await
            .expect("lock_write_range deadlocked on itself");
        assert_eq!(guards.len(), 2);
        drop(guards);
        assert_eq!(handler.lock_write_range(7, 7).await.len(), 1);
    }

    /// Red under `mut_zeroes_take_no_block_lock`: a trim or a zeroing of a block waits for the write that is inside it.
    #[tokio::test]
    async fn a_zeroing_waits_for_the_write_inside_its_block() {
        let (handler, _temp) = test_handler().await;
        let handler = Arc::new(handler);
        let block = handler.cache.block_size() as u32;
        handler.write(0, &vec![0xAA; block as usize], false).await.unwrap();
        for trim in [true, false] {
            let inside = handler.lock_write_range(0, 0).await;
            let h = Arc::clone(&handler);
            let zeroing = tokio::spawn(async move { if trim { h.trim(0, block, false).await } else { h.write_zeroes(512, 512, false).await } });
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            assert!(!zeroing.is_finished(), "trim={trim}: it went in beside the write");
            drop(inside);
            tokio::time::timeout(std::time::Duration::from_secs(5), zeroing).await.expect("it never got the block").unwrap().unwrap();
        }
    }

    /// Red under `mut_x8_block_order`: a writer takes its shards lowest first, so one waiting on its lowest shard holds none of the higher ones (a
    /// writer whose range wraps the array and one that covers it cannot each hold what the other waits for).
    #[tokio::test]
    async fn a_writer_waiting_on_its_lowest_shard_holds_no_higher_one() {
        let (handler, _temp) = test_handler().await;
        let handler = Arc::new(handler);
        let top = WRITE_LOCK_SHARDS as u64 - 1;
        // Another writer holds shard 0; this one's range (the last block, then the first block of the next lap) needs shards 0 and `top`.
        let held = handler.block_write_locks[0].lock().await;
        let h = handler.clone();
        let waiter = tokio::spawn(async move { h.lock_write_range(top, top + 1).await.len() });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!waiter.is_finished(), "the waiter needs shard 0");
        let free = handler.block_write_locks[top as usize].try_lock().is_ok();
        assert!(free, "a writer waiting on shard 0 must not hold shard {top}");
        drop(held);
        assert_eq!(tokio::time::timeout(std::time::Duration::from_secs(5), waiter).await.expect("the waiter never got its shards").unwrap(), 2);
    }

    #[tokio::test]
    async fn test_readonly_rejects_trim() {
        let (handler, _temp) = test_handler_with_readonly(true).await;

        let result = handler.trim(0, 4096, false).await;
        assert!(matches!(result, Err(CommandError::ReadOnly)));
    }

    #[tokio::test]
    async fn test_readonly_rejects_write_zeroes() {
        let (handler, _temp) = test_handler_with_readonly(true).await;

        let result = handler.write_zeroes(0, 4096, false).await;
        assert!(matches!(result, Err(CommandError::ReadOnly)));
    }

    #[tokio::test]
    async fn test_readonly_allows_read() {
        let (handler, _temp) = test_handler_with_readonly(true).await;

        // Reads should still work on readonly exports
        let result = handler.read(0, 1024).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_promote_readonly_to_readwrite() {
        let (handler, _temp) = test_handler_with_readonly(true).await;

        // Initially readonly - writes fail
        let data = vec![42u8; 4096];
        assert!(matches!(
            handler.write(0, &data, false).await,
            Err(CommandError::ReadOnly)
        ));

        // Promote to read-write
        handler.set_readonly(false);
        assert!(!handler.is_readonly());

        // Now writes work
        assert!(handler.write(0, &data, false).await.is_ok());
    }

    // -- degraded-after-mutating-panic tests --------------------------------

    #[tokio::test]
    async fn degraded_short_circuits_all_ops_with_io_error() {
        let (handler, _temp) = test_handler().await;
        // Sanity: a read works pre-degradation.
        handler.read(0, 1024).await.expect("baseline read should succeed");
        let data = vec![1u8; 4096];
        handler.write(0, &data, false).await.expect("baseline write should succeed");

        // Simulate the panic-catcher's mark_degraded call.
        handler.mark_degraded("test");
        assert!(handler.is_degraded());

        // Every op now returns IoError.
        assert!(matches!(handler.read(0, 1024).await, Err(CommandError::IoError)));
        assert!(matches!(handler.write(0, &data, false).await, Err(CommandError::IoError)));
        assert!(matches!(handler.trim(0, 4096, false).await, Err(CommandError::IoError)));
        assert!(matches!(handler.write_zeroes(0, 4096, false).await, Err(CommandError::IoError)));
        assert!(matches!(handler.cache(0, 4096), Err(CommandError::IoError)));
        assert!(matches!(handler.flush(), Err(CommandError::IoError)));
    }

    /// DV-9/DV-14: a claim a write took is given back unless the write committed.
    #[tokio::test]
    async fn dv9_claimed_blocks_are_released_unless_the_write_commits() {
        let (handler, _temp) = test_handler().await;
        {
            let mut claims = handler.cache.claim_set();
            assert!(claims.claim(3));
            assert!(handler.cache.block_state(3).is_clean());
            // dropped: a failed `pre_write`, a failed ZC write, or a later block forcing the deferred path
        }
        assert!(!handler.cache.block_state(3).is_clean(), "a dropped set leaves no block CLEAN");
        let mut claims = handler.cache.claim_set();
        assert!(claims.claim(4));
        claims.settle(4096);
        drop(claims);
        assert!(handler.cache.block_state(4).is_clean(), "a committed write's claim is not released");
        let mut claims = handler.cache.claim_set();
        assert!(claims.claim(5));
        claims.settle(-5);
        drop(claims);
        assert!(!handler.cache.block_state(5).is_clean(), "a failed write's claim is released");
    }

    /// Every entry that mutates, called as a transport calls it: a panic inside marks the export degraded. Red under
    /// `mut_panic_keeps_serving`.
    #[tokio::test]
    async fn a_panic_in_any_mutating_entry_degrades_the_export() {
        use futures::FutureExt;
        use std::panic::AssertUnwindSafe;
        macro_rules! panics {
            ($name:literal, |$h:ident| $call:expr) => {{
                let ($h, _temp) = test_handler().await;
                $h.panic_in_next_entry();
                let out = AssertUnwindSafe(async { let _ = $call; }).catch_unwind().await;
                assert!(out.is_err(), "{}: the injected panic did not fire", $name);
                assert!($h.is_degraded(), "{}: the export keeps serving after the panic", $name);
            }};
        }
        panics!("write", |h| h.write(0, &[1; 4096], false).await);
        panics!("trim", |h| h.trim(0, 4096, false).await);
        panics!("write_zeroes", |h| h.write_zeroes(0, 4096, false).await);
        panics!("flush", |h| h.flush());
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        {
            panics!("pre_write_sync", |h| h.pre_write_sync(0, 4096, false));
            panics!("pre_write", |h| h.pre_write(0, 4096, false, Instant::now()).await);
            panics!("zc_prepare_write", |h| h.zc_prepare_write(0, 4096, false).await);
            panics!("zc_backfill_pwrite", |h| h.zc_backfill_pwrite(0, &[1; 4096]));
            panics!("zc_promote", |h| h.zc_promote_for_write_with(&h.zc_inflight_enter(), 0, 4096));
            panics!("discard_failed_write", |h| h.discard_failed_write(&h.zc_inflight_enter(), 0, 4096));
        }
        // The FUA sync runs on the blocking pool: its panic is an error here, not an unwind.
        let (h, _temp) = test_handler().await;
        h.panic_in_next_entry();
        assert!(h.flush_off_runtime().await.is_err());
        assert!(h.is_degraded(), "the FUA sync: the export keeps serving after the panic");
    }

    /// The ublk read entries, as NBD's `read`: a degraded export answers none of them.
    #[tokio::test]
    async fn a_degraded_export_answers_no_ublk_read() {
        let (handler, _temp) = test_handler().await;
        handler.write(0, &[7; 4096], false).await.unwrap();
        handler.mark_degraded("test");
        let mut buf = vec![0u8; 4096];
        assert!(handler.read_into(0, 4096, &mut buf).await.is_err(), "read_into");
        assert!(handler.read_into(1 << 40, 4096, &mut buf).await.is_err(), "read_into past the device");
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        {
            assert!(handler.resolve_read(0, 4096).await.is_err(), "resolve_read");
            let gate = handler.zc_inflight_enter();
            assert!(!handler.zc_all_dirty_under_gate(0, 0), "the zero-copy hot path");
            drop(gate);
        }
    }

    #[tokio::test]
    async fn mark_degraded_is_idempotent_and_logs_once() {
        let (handler, _temp) = test_handler().await;
        let metrics = Arc::clone(&handler.metrics);
        assert_eq!(metrics.write_cache_degraded.load(Ordering::Relaxed), 0);

        handler.mark_degraded("first");
        assert_eq!(metrics.write_cache_degraded.load(Ordering::Relaxed), 1);
        assert!(handler.is_degraded());

        // Second call is a no-op for the metric (still 1, not 2 — it's a
        // gauge, not a counter, and the AcqRel swap returns the prior value).
        handler.mark_degraded("second");
        assert_eq!(metrics.write_cache_degraded.load(Ordering::Relaxed), 1);
        assert!(handler.is_degraded());
    }

    #[tokio::test]
    async fn fresh_handler_is_not_degraded() {
        let (handler, _temp) = test_handler().await;
        assert!(!handler.is_degraded());
    }

    #[tokio::test]
    async fn test_read_beyond_device_size_returns_zeros() {
        let (handler, _temp) = test_handler().await;

        // Reads beyond device boundary return zeros (not an error).
        // The kernel NBD driver sends partition-probe reads past the
        // device size, so we must handle this gracefully.
        let data = handler.read(1024 * 1024, 4096).await.unwrap();
        assert_eq!(data.len(), 4096);
        assert!(data.iter().all(|&b| b == 0));
    }

    #[tokio::test]
    async fn test_flush() {
        let (handler, _temp) = test_handler().await;

        let data = vec![42u8; 4096];
        handler.write(0, &data, false).await.unwrap();
        handler.flush().unwrap();

        // Verify data persists
        let read_data = handler.read(0, 4096).await.unwrap();
        assert_eq!(read_data.as_ref(), &data[..]);
    }

    #[tokio::test]
    async fn test_write_with_fua() {
        let (handler, _temp) = test_handler().await;

        let data = vec![42u8; 4096];
        // FUA flag should trigger flush
        handler.write(0, &data, true).await.unwrap();

        let read_data = handler.read(0, 4096).await.unwrap();
        assert_eq!(read_data.as_ref(), &data[..]);
    }

    #[tokio::test]
    async fn test_write_zeroes() {
        let (handler, _temp) = test_handler().await;

        // Write some data
        let data = vec![42u8; 4096];
        handler.write(0, &data, false).await.unwrap();

        // Write zeros over it
        handler.write_zeroes(0, 4096, false).await.unwrap();

        // Verify zeros
        let read_data = handler.read(0, 4096).await.unwrap();
        assert!(read_data.iter().all(|&b| b == 0));
    }

    #[tokio::test]
    async fn test_trim() {
        let (handler, _temp) = test_handler().await;

        // Write some data
        let data = vec![42u8; 4096];
        handler.write(0, &data, false).await.unwrap();

        // Trim the region
        handler.trim(0, 4096, false).await.unwrap();

        // Verify zeros
        let read_data = handler.read(0, 4096).await.unwrap();
        assert!(read_data.iter().all(|&b| b == 0));
    }

    #[tokio::test]
    async fn test_write_zeroes_with_fua() {
        let (handler, _temp) = test_handler().await;

        // Write non-zero data
        let data = vec![0xABu8; 4096];
        handler.write(0, &data, false).await.unwrap();

        // Write zeros with FUA — should trigger flush and persist zeros
        handler.write_zeroes(0, 4096, true).await.unwrap();

        // Verify zeros survived the FUA flush
        let read_data = handler.read(0, 4096).await.unwrap();
        assert!(
            read_data.iter().all(|&b| b == 0),
            "write_zeroes with FUA should produce durable zeros"
        );
    }

    #[tokio::test]
    async fn test_write_zeroes_sub_block() {
        let (handler, _temp) = test_handler().await;

        // Write a full block of non-zero data
        let data = vec![0xCDu8; 4096];
        handler.write(0, &data, false).await.unwrap();

        // Write zeros to only the first 512 bytes
        handler.write_zeroes(0, 512, false).await.unwrap();

        // Read back the full block
        let read_data = handler.read(0, 4096).await.unwrap();

        // First 512 bytes must be zeros
        assert!(
            read_data[..512].iter().all(|&b| b == 0),
            "first 512 bytes should be zeroed"
        );
        // Remaining bytes must be unchanged
        assert!(
            read_data[512..].iter().all(|&b| b == 0xCD),
            "bytes after the zeroed region should be unchanged"
        );
    }

    #[tokio::test]
    async fn test_readonly_flush_succeeds() {
        let (handler, _temp) = test_handler_with_readonly(true).await;

        // FLUSH on a readonly export should succeed (local SSD sync is harmless)
        assert!(handler.flush().is_ok(), "flush on readonly export must succeed");
    }

    #[tokio::test]
    async fn test_zero_length_read() {
        let (handler, _temp) = test_handler().await;

        // Zero-length READ should succeed with empty response
        let result = handler.read(0, 0).await.unwrap();
        assert!(result.is_empty(), "zero-length read should return empty bytes");
    }

    #[tokio::test]
    async fn test_zero_length_write() {
        let (handler, _temp) = test_handler().await;

        // Zero-length WRITE should succeed as a no-op
        handler.write(0, &[], false).await.unwrap();

        // Verify nothing was written (still zeros)
        let read_data = handler.read(0, 4096).await.unwrap();
        assert!(read_data.iter().all(|&b| b == 0));
    }

    #[tokio::test]
    async fn test_max_payload_write() {
        // Create a handler with a 1MB device and write the entire device in one call.
        // This exercises the handler's ability to accept a large write spanning all blocks.
        let (handler, _temp) = test_handler().await;

        let device_size = 1024 * 1024usize; // 1MB = 256 blocks × 4096
        let data: Vec<u8> = (0..device_size).map(|i| (i % 251) as u8).collect();
        handler.write(0, &data, false).await.unwrap();

        // Read back in full and verify
        let read_data = handler.read(0, device_size as u32).await.unwrap();
        assert_eq!(read_data.as_ref(), &data[..]);
    }

    // =========================================================================
    // Per-export flush threshold tests
    // =========================================================================

    /// Helper: create a handler with a specific flush_threshold and a shared
    /// Notify so we can observe whether auto-flush was triggered.
    async fn test_handler_with_flush_config(
        flush_threshold: usize,
    ) -> (BlockHandler, Arc<Notify>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        // 256 blocks × 4096 = 1MB device, enough for threshold tests
        let config = WriteCacheConfig {
            cache_dir: temp_dir.path().to_path_buf(),
            device_name: "flush-test".to_string(),
            device_size: 1024 * 1024,
            block_size: 4096,
        };

        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = Arc::new(ContentStore::new_for_test(Arc::clone(&object_store), "test"));
        let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(
            VolumeManifest::new(1024 * 1024, 4096),
        ));
        let metrics = Arc::new(ExportMetrics::new());
        let flush_notify = Arc::new(Notify::new());

        let cache = WriteCache::open(config).unwrap();
        let cache = cache.skip_recovery_for_test();
        let handler = BlockHandler::new(
            Arc::new(cache),
            content_store,
            clean_cache,
            pack_index_cache,
            volume_manifest,
            1024 * 1024,
            false,
            metrics,
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::clone(&flush_notify),
            flush_threshold,
            None,
        );

        (handler, flush_notify, temp_dir)
    }

    #[tokio::test]
    async fn test_manual_mode_never_notifies() {
        // flush_threshold = 0 → manual mode, no auto-flush
        let (handler, flush_notify, _temp) = test_handler_with_flush_config(0).await;

        // Write 200 blocks — well above any reasonable threshold
        for i in 0..200u64 {
            handler.write(i * 4096, &[0xAA; 4096], false).await.unwrap();
        }

        // flush_notify should NOT have been triggered.
        // Notify doesn't have try_recv, so we check via a zero-timeout wait.
        let was_notified = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            flush_notify.notified(),
        )
        .await
        .is_ok();
        assert!(
            !was_notified,
            "manual mode (flush_threshold=0) should never notify flush scheduler"
        );
    }

    #[tokio::test]
    async fn test_custom_threshold_triggers_at_configured_value() {
        // flush_threshold = 5 → auto-flush after 5 dirty blocks
        let (handler, flush_notify, _temp) = test_handler_with_flush_config(5).await;

        // Write 4 blocks — below threshold, should NOT notify
        for i in 0..4u64 {
            handler.write(i * 4096, &[0xBB; 4096], false).await.unwrap();
        }

        let notified_early = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            flush_notify.notified(),
        )
        .await
        .is_ok();
        assert!(!notified_early, "should not notify below threshold (4 < 5)");

        // Write the 5th block — reaches threshold, SHOULD notify
        handler.write(4 * 4096, &[0xCC; 4096], false).await.unwrap();

        let notified_at_threshold = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            flush_notify.notified(),
        )
        .await
        .is_ok();
        assert!(
            notified_at_threshold,
            "should notify when dirty blocks reach threshold (5 >= 5)"
        );
    }

    #[tokio::test]
    async fn test_default_threshold_matches_default_flush_threshold() {
        // Verify the default handler uses DEFAULT_FLUSH_THRESHOLD
        let (handler, _temp) = test_handler().await;
        assert_eq!(
            handler.flush_threshold.load(Ordering::SeqCst), DEFAULT_FLUSH_THRESHOLD,
            "default handler should use DEFAULT_FLUSH_THRESHOLD"
        );
    }

    // =========================================================================
    // SSD pressure / ENOSPC tests
    // =========================================================================

    /// Helper: create a handler and return the shared SSD utilization atomic
    /// so tests can simulate disk pressure.
    async fn test_handler_with_ssd_util() -> (BlockHandler, Arc<AtomicU64>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let config = WriteCacheConfig {
            cache_dir: temp_dir.path().to_path_buf(),
            device_name: "enospc-test".to_string(),
            device_size: 1024 * 1024,
            block_size: 4096,
        };

        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = Arc::new(ContentStore::new_for_test(Arc::clone(&object_store), "test"));
        let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(
            VolumeManifest::new(1024 * 1024, 4096),
        ));
        let metrics = Arc::new(ExportMetrics::new());
        let ssd_util = Arc::new(AtomicU64::new(0f64.to_bits()));

        let cache = WriteCache::open(config).unwrap();
        let cache = cache.skip_recovery_for_test();
        let handler = BlockHandler::new(
            Arc::new(cache),
            content_store,
            clean_cache,
            pack_index_cache,
            volume_manifest,
            1024 * 1024,
            false,
            metrics,
            Arc::clone(&ssd_util),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        );

        (handler, ssd_util, temp_dir)
    }

    // =========================================================================
    // Backfill data corruption test
    // =========================================================================

    /// Object store wrapper that can selectively fail GETs to simulate S3 outages.
    #[derive(Debug)]
    struct FailingObjectStore {
        inner: InMemory,
        fail_gets: std::sync::atomic::AtomicBool,
        /// GETs never answer (a hung connection: the request timeout is 300 s).
        hang_gets: std::sync::atomic::AtomicBool,
    }

    impl FailingObjectStore {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                fail_gets: std::sync::atomic::AtomicBool::new(false),
                hang_gets: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn set_fail_gets(&self, fail: bool) {
            self.fail_gets
                .store(fail, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl std::fmt::Display for FailingObjectStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailingObjectStore")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for FailingObjectStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if self.hang_gets.load(std::sync::atomic::Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            if self.fail_gets.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "FailingObjectStore",
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "Simulated S3 GET failure",
                    )),
                });
            }
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// A handler with the router's circuit breaker whose blocks 0..8 hold `0xAA` in the store and nowhere else (4 KiB blocks).
    async fn over_a_store_that_can_stop() -> (Arc<BlockHandler>, Arc<FailingObjectStore>, TempDir) {
        use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
        let dir = TempDir::new().unwrap();
        let s3 = Arc::new(FailingObjectStore::new());
        let config = WriteCacheConfig { cache_dir: dir.path().to_path_buf(), device_name: "test".to_string(), device_size: 1024 * 1024, block_size: 4096 };
        let breaker = CircuitBreaker::new(CircuitBreakerConfig::consecutive(5).reset_timeout(std::time::Duration::from_secs(1)));
        let store = Arc::new(ContentStore::new_for_test(Arc::clone(&s3) as Arc<dyn object_store::ObjectStore>, "test").with_circuit_breaker(Arc::new(breaker)));
        let index = Arc::new(PackIndexCache::open(dir.path()).await.unwrap());
        let vm = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(1024 * 1024, 4096)));
        let cache = Arc::new(WriteCache::open(config).unwrap().skip_recovery_for_test());
        cache.hold_blank_head(&store, &vm).await;
        let handler = Arc::new(BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&store),
            Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)) as Arc<dyn BlockCache>,
            Arc::clone(&index),
            Arc::clone(&vm),
            1024 * 1024,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        ));
        handler.write(0, &[0xAA; 8 * 4096], false).await.unwrap();
        cache.flush_to_s3(&store, &index, &vm).await.unwrap();
        assert!(!cache.is_block_present(0), "the blocks must live only in the store");
        (handler, s3, dir)
    }

    /// The store refuses connections for two seconds. Every guest request that needs it waits and is served, none with an error, and the bytes are
    /// right: an EIO here killed programs in a VM (SIGBUS on a mapped page) over an outage of seconds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_guest_request_outlives_a_short_store_outage() {
        let (handler, s3, _dir) = over_a_store_that_can_stop().await;
        s3.set_fail_gets(true);
        let start = std::time::Instant::now();
        let run = |n: u64| {
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let at = n * 4096;
                match n {
                    0 => assert_eq!(h.read(at, 4096).await.unwrap()[..], [0xAA; 4096]),
                    1 => {
                        let mut buf = vec![0; 4096];
                        h.read_into(at, 4096, &mut buf).await.unwrap();
                        assert_eq!(buf, [0xAA; 4096]);
                    }
                    2 => h.write(at + 512, &[0xBB; 512], false).await.unwrap(),
                    3 => h.write_zeroes(at + 512, 512, false).await.unwrap(),
                    // The store is not asked: this one does not wait.
                    4 => h.trim(at + 512, 512, false).await.unwrap(),
                    #[cfg(all(target_os = "linux", feature = "ublk"))]
                    5 => drop(h.resolve_read(at, 4096).await.unwrap()),
                    #[cfg(all(target_os = "linux", feature = "ublk"))]
                    6 => drop(h.zc_prepare_write(at + 512, 512, false).await.unwrap()),
                    _ => {}
                }
            })
        };
        let requests: Vec<_> = (0..7).map(run).collect();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert!(requests[..4].iter().all(|r| !r.is_finished()), "nothing can be served, and nothing may fail, while the store is away");
        assert!(requests[4].is_finished(), "a trim asks the store for nothing");
        s3.set_fail_gets(false);
        for r in requests {
            tokio::time::timeout(std::time::Duration::from_secs(5), r).await.expect("served soon after the store is back").unwrap();
        }
        assert!(start.elapsed() < std::time::Duration::from_secs(7));
        for (n, byte) in [(2, 0xBB), (3, 0), (4, 0xAA)] {
            let got = handler.read(n * 4096, 4096).await.unwrap();
            assert!(got[512..1024].iter().all(|b| *b == byte), "request {n}: its own bytes");
            assert!(got[..512].iter().chain(&got[1024..]).all(|b| *b == 0xAA), "request {n}: the rest of the block");
        }
        let m = handler.metrics.snapshot();
        assert!(m.store_waits >= 4 && m.store_waits_failed == 0, "{} waits, {} failed", m.store_waits, m.store_waits_failed);
    }

    /// Nobody waits for the store on behalf of a device that is going away, or of a caller that is not the guest.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wait_for_the_store_ends_with_its_device() {
        let (handler, s3, _dir) = over_a_store_that_can_stop().await;
        s3.set_fail_gets(true);
        let soon = |what: &'static str, r: tokio::task::JoinHandle<CommandResult<Bytes>>| async move {
            let r = tokio::time::timeout(std::time::Duration::from_secs(2), r).await.unwrap_or_else(|_| panic!("{what}: still waiting")).unwrap();
            assert!(r.is_err(), "{what}");
        };
        let read = |wait| {
            let h = Arc::clone(&handler);
            tokio::spawn(async move { if wait { h.read(0, 4096).await } else { h.read_without_waiting(0, 4096).await } })
        };
        soon("a caller that is not the guest", read(false)).await;
        for end in ["the device's removal", "the handler's close"] {
            let waiting = read(true);
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert!(!waiting.is_finished(), "{end}: the guest's read waits");
            if end == "the handler's close" { handler.close() } else { handler.end_store_waits(true) }
            soon(end, waiting).await;
            handler.end_store_waits(false);
        }
    }

    /// A sub-block write to an evicted block with S3 data must fail (not
    /// silently corrupt) when S3 is unreachable. Without the fix, the
    /// backfill error was swallowed and zeros were substituted for the
    /// non-written portion of the block.
    #[tokio::test]
    async fn test_subblock_write_fails_when_s3_backfill_unavailable() {
        let temp_dir = TempDir::new().unwrap();
        let s3 = Arc::new(FailingObjectStore::new());
        let config = WriteCacheConfig {
            cache_dir: temp_dir.path().to_path_buf(),
            device_name: "backfill-test".to_string(),
            device_size: 1024 * 1024, // 1MB
            block_size: 4096,
        };

        let content_store = Arc::new(ContentStore::new_for_test(
            Arc::clone(&s3) as Arc<dyn object_store::ObjectStore>,
            "test",
        ));
        let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            1024 * 1024,
            4096,
        )));
        let metrics = Arc::new(ExportMetrics::new());

        let cache = WriteCache::open(config).unwrap();
        let cache = cache.skip_recovery_for_test();
        let cache = Arc::new(cache);
        cache.hold_blank_head(&content_store, &volume_manifest).await;

        let handler = BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::clone(&clean_cache),
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            1024 * 1024,
            false,
            metrics,
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        )
        .with_store_wait_ms(200);

        // Step 1: Write a full block of 0xAA.
        let original_data = vec![0xAAu8; 4096];
        handler.write(0, &original_data, false).await.unwrap();

        // Step 2: Flush + drain to S3 (evicts block from local SSD).
        cache
            .flush_to_s3(&content_store, &pack_index_cache, &volume_manifest)
            .await
            .unwrap();
        assert!(
            !cache.is_block_present(0),
            "block should be evicted after drain"
        );

        // Step 3: Fail all S3 GETs.
        s3.set_fail_gets(true);

        // Step 4: Sub-block write must return an error — not silently corrupt.
        let sub_block = vec![0xBBu8; 512];
        let result = handler.write(0, &sub_block, false).await;
        assert!(
            result.is_err(),
            "sub-block write must fail when S3 backfill is unavailable"
        );

        // Step 5: Re-enable S3 and verify original data is intact.
        s3.set_fail_gets(false);
        let read_back = handler.read(0, 4096).await.unwrap();
        assert_eq!(
            &read_back[..],
            &original_data[..],
            "original S3 data must be preserved after failed write"
        );
    }

    /// Sub-block write succeeds and preserves surrounding data when S3 is
    /// reachable — the backfill correctly merges guest data with prior S3 data.
    #[tokio::test]
    async fn test_subblock_write_preserves_data_with_working_s3() {
        let temp_dir = TempDir::new().unwrap();
        let s3 = Arc::new(FailingObjectStore::new());
        let config = WriteCacheConfig {
            cache_dir: temp_dir.path().to_path_buf(),
            device_name: "backfill-ok-test".to_string(),
            device_size: 1024 * 1024,
            block_size: 4096,
        };

        let content_store = Arc::new(ContentStore::new_for_test(
            Arc::clone(&s3) as Arc<dyn object_store::ObjectStore>,
            "test",
        ));
        let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            1024 * 1024,
            4096,
        )));
        let metrics = Arc::new(ExportMetrics::new());

        let cache = WriteCache::open(config).unwrap();
        let cache = cache.skip_recovery_for_test();
        let cache = Arc::new(cache);
        cache.hold_blank_head(&content_store, &volume_manifest).await;

        let handler = BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::clone(&clean_cache),
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            1024 * 1024,
            false,
            metrics,
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        );

        // Write full block, flush+drain to S3, evict locally.
        let original_data = vec![0xAAu8; 4096];
        handler.write(0, &original_data, false).await.unwrap();
        cache
            .flush_to_s3(&content_store, &pack_index_cache, &volume_manifest)
            .await
            .unwrap();
        assert!(!cache.is_block_present(0));

        // Sub-block write with S3 working — should succeed and merge.
        let sub_block = vec![0xBBu8; 512];
        handler.write(0, &sub_block, false).await.unwrap();

        let result = handler.read(0, 4096).await.unwrap();
        assert_eq!(
            &result[..512],
            &[0xBBu8; 512][..],
            "sub-block write data should be present"
        );
        assert_eq!(
            &result[512..],
            &vec![0xAAu8; 4096 - 512][..],
            "remaining bytes must be original S3 data, not zeros"
        );
    }

    /// At >95% SSD utilization, writes to NEW blocks wait, and end in ENOSPC only when no room comes, while
    /// overwrites to existing blocks are still allowed (they don't grow the
    /// data file). Lowering utilization re-enables new-block writes.
    #[tokio::test]
    async fn test_enospc_rejects_new_blocks_allows_overwrites() {
        let (handler, ssd_util, _temp) = test_handler_with_ssd_util().await;
        let handler = handler.with_store_wait_ms(200);

        // Write block 0 at normal pressure — establishes it as "present" on SSD
        handler.write(0, &[0xAA; 4096], false).await.unwrap();

        // Simulate 96% SSD utilization (above WRITE_REJECT_THRESHOLD of 0.95)
        ssd_util.store(0.96f64.to_bits(), Ordering::Relaxed);

        // Overwrite block 0 — should succeed (existing block, no new SSD allocation)
        assert!(
            handler.write(0, &[0xBB; 4096], false).await.is_ok(),
            "overwrite of existing block should succeed even at 96% utilization"
        );

        // Write to block 1 — should fail (new block requires SSD allocation)
        assert!(
            matches!(handler.write(4096, &[0xCC; 4096], false).await, Err(CommandError::NoSpace)),
            "write to new block should return ENOSPC at 96% utilization"
        );

        // Lower utilization back to normal
        ssd_util.store(0.50f64.to_bits(), Ordering::Relaxed);

        // Write to block 1 again — should succeed now
        assert!(
            handler.write(4096, &[0xDD; 4096], false).await.is_ok(),
            "write to new block should succeed after pressure drops"
        );
    }

    /// `mut_full_disk_fails_writes`: a write that finds the disk full is served once there is room, with no error to the guest, and holds up
    /// neither a write that needs no room nor a handoff's cut while it waits.
    #[tokio::test(start_paused = true)]
    async fn a_write_that_finds_the_disk_full_waits_for_room() {
        let (handler, ssd_util, _temp) = test_handler_with_ssd_util().await;
        let handler = Arc::new(handler);
        handler.write(0, &[0xAA; 4096], false).await.unwrap();
        ssd_util.store(0.96f64.to_bits(), Ordering::Relaxed);

        let h = Arc::clone(&handler);
        let waiting = tokio::spawn(async move { h.write(4096, &[0xCC; 4096], false).await });
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        assert!(!waiting.is_finished(), "the write waits for room, it does not fail");
        assert_eq!(handler.metrics.store_waits.load(Ordering::Relaxed), 1);
        handler.write(0, &[0xBB; 4096], false).await.expect("an overwrite needs no room and goes on");
        handler.freeze();
        assert!(handler.cut_for_handoff(), "a waiting write is not in flight");
        handler.unfreeze(true);

        ssd_util.store(0.50f64.to_bits(), Ordering::Relaxed);
        waiting.await.unwrap().expect("the write is served once there is room");
        assert_eq!(&handler.read(4096, 4096).await.unwrap()[..], &[0xCC; 4096][..]);
    }

    /// The inline zero-copy path hands a write that finds the disk full to the path that can wait.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(start_paused = true)]
    async fn a_zero_copy_write_that_finds_the_disk_full_waits_for_room() {
        let (handler, ssd_util, _temp) = test_handler_with_ssd_util().await;
        let handler = Arc::new(handler);
        ssd_util.store(0.96f64.to_bits(), Ordering::Relaxed);
        assert!(handler.pre_write_sync(0, 4096, false).is_none(), "not failed inline");

        let h = Arc::clone(&handler);
        let waiting = tokio::spawn(async move { h.zc_prepare_write(0, 4096, false).await.map(drop) });
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        assert!(!waiting.is_finished(), "the write waits for room, it does not fail");
        ssd_util.store(0.50f64.to_bits(), Ordering::Relaxed);
        waiting.await.unwrap().expect("the write goes on once there is room");
    }

}
