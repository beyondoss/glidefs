#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
use crate::block::local_sync::SyncOf;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use tracing::{debug, error, info, instrument, warn};

use crate::block::block_map::{Blake3Hash, SparseBlockState, blake3_128, compress_block};
use crate::block::cache::BlockCache;
use crate::block::content_store::ContentStore;
use crate::block::state::{Active, Draining};

use super::inner::{Baselines, CacheInner, is_zero_block};
use super::{CacheError, FlushStats, SnapshotResult, WriteCache};

/// Result of CPU-heavy flush computation (pread + crc32 + blake3 + lz4).
///
/// Produced by `compute_flush_batch` on a blocking thread, consumed by
/// the async portion of `flush_dirty_inner` for S3 uploads.
struct FlushBatch {
    /// Compressed blocks ready for S3 upload: (hash, compressed_bytes).
    to_upload: Vec<(Blake3Hash, Bytes)>,
    /// Computed hashes for post-upload CAS clearing: (chunk_index, hash).
    computed: Vec<(usize, Blake3Hash)>,
    /// Blocks skipped due to CRC mismatch or concurrent write.
    /// These need to be transitioned back SYNCING→DIRTY.
    skipped: Vec<usize>,
    /// Partial statistics from the computation phase.
    stats: FlushStats,
}

/// Per-block result from the parallel compute phase.
enum BlockResult {
    /// Successfully computed hash; may include compressed data for upload.
    Computed {
        chunk_index: usize,
        hash: Blake3Hash,
        /// `Some(compressed)` if block is new (not zero).
        /// `None` if deduped (zero block).
        compressed: Option<Bytes>,
    },
    /// Block skipped due to CRC mismatch or concurrent write.
    Skipped {
        chunk_index: usize,
        cas_failed: bool,
        crc_mismatched: bool,
    },
}

/// CPU-heavy flush computation: read blocks from SSD, verify CRC32, hash, compress, dedup.
///
/// Runs on a blocking thread via `spawn_blocking` to avoid starving the async runtime.
/// Phase 1 (rayon parallel): pread + crc32 + blake3 + lz4 per block.
/// Phase 2 (sequential): within-batch dedup via seen_hashes (cheap hash-set insertions).
///
/// All blocks in `snapshot` have already been claimed (CAS DIRTY→SYNCING).
/// `crcs` are the baselines of the bytes in the flushing file, taken in the rotation's own critical section, so no write makes one stale: a
/// mismatch means the file no longer holds what was written.
/// - state == SYNCING → SSD corruption; the block stays dirty and a cut fails
/// - state != SYNCING → a later write re-dirtied the block; the next pass takes what it left
fn compute_flush_batch(
    inner: &CacheInner,
    snapshot: &[usize],
    zero_hash: Blake3Hash,
    clean_cache: Option<Arc<dyn BlockCache>>,
    crcs: &HashMap<usize, Box<[u32]>>,
) -> Result<FlushBatch, CacheError> {
    use rayon::prelude::*;

    let block_size = inner.config.block_size;
    let device_size = inner.config.device_size;
    // Codec/level for new packs (read once; the rayon closure captures the Copy
    // i32 rather than reaching into `inner`). LZ4 by default; production sets zstd.
    let compression_level = inner.compression_level.load(Ordering::Relaxed);

    // Snap the flushing file Arc before entering rayon so workers share it
    // lock-free. Without this, every rayon thread serializes on the Mutex
    // for each pread, defeating parallelism.
    //
    // flush_dirty_inner always rotates before calling us, so flushing_file
    // is always Some here. Unwrap is safe.
    let flushing_file: Arc<super::inner::SyncFile> = inner
        .flushing_file
        .lock()
        .as_ref()
        .ok_or_else(|| CacheError::Io(std::io::Error::other(
            "compute_flush_batch: no flushing file (rotation not performed)",
        )))?
        .clone();

    // Phase 1: parallel per-block compute (pread + crc32 + blake3 + dedup + lz4).
    // Each rayon task allocates its own read buffer; peak memory = num_threads × block_size.
    let per_block: Vec<Result<BlockResult, CacheError>> = snapshot
        .par_iter()
        .map(|&chunk_index| {
                let mut chunk_buf = vec![0u8; block_size];

                let offset = chunk_index as u64 * block_size as u64;
                let valid_bytes =
                    std::cmp::min(block_size as u64, device_size.saturating_sub(offset)) as usize;
                if valid_bytes > 0 {
                    flushing_file.read_exact_at(&mut chunk_buf[..valid_bytes], offset)?;
                }
                if valid_bytes < block_size {
                    chunk_buf[valid_bytes..].fill(0);
                }

                // Verify per-page CRC32C against write-time baselines.
                if let Some(page_crcs) = crcs.get(&chunk_index) {
                    const PAGE_SIZE: usize = 4096;
                    let mut any_mismatch = false;
                    for (page, &stored_crc) in page_crcs.iter().enumerate() {
                        if stored_crc == 0 {
                            continue;
                        }
                        let page_start = page * PAGE_SIZE;
                        let page_end = (page_start + PAGE_SIZE).min(chunk_buf.len());
                        let computed_crc = crc_fast::crc32_iscsi(&chunk_buf[page_start..page_end]);
                        if computed_crc != stored_crc {
                            any_mismatch = true;
                            break;
                        }
                    }
                    if any_mismatch {
                        let current_state = inner.state_map.get(chunk_index);
                        if current_state != SparseBlockState::SYNCING {
                            return Ok(BlockResult::Skipped {
                                chunk_index,
                                cas_failed: true,
                                crc_mismatched: true,
                            });
                        }
                        // A write after the rotation is already on its way to
                        // this block (it recorded a baseline of its own).
                        let raced = inner.page_crcs.contains_key(&(chunk_index as u32));
                        debug!(
                            chunk_index,
                            raced,
                            "page CRC mismatch — block will retry next flush cycle"
                        );
                        return Ok(BlockResult::Skipped {
                            chunk_index,
                            cas_failed: raced,
                            crc_mismatched: true,
                        });
                    }
                }

                // Fast zero-block detection (AVX2 on x86_64) before BLAKE3.
                if is_zero_block(&chunk_buf) {
                    return Ok(BlockResult::Computed {
                        chunk_index,
                        hash: zero_hash,
                        compressed: None,
                    });
                }

                let hash = blake3_128(&chunk_buf);

                let compressed = Some(Bytes::from(compress_block(&chunk_buf[..], compression_level)));

                // Warm clean_cache
                if let Some(ref cache) = clean_cache {
                    cache.insert(hash, Bytes::from(chunk_buf));
                }

                Ok(BlockResult::Computed {
                    chunk_index,
                    hash,
                    compressed,
                })
        })
        .collect();

    // Phase 2: sequential aggregation — within-batch dedup + stats.
    let mut stats = FlushStats::default();
    let mut to_upload: Vec<(Blake3Hash, Bytes)> = Vec::new();
    let mut seen_hashes = HashSet::new();
    let mut computed: Vec<(usize, Blake3Hash)> = Vec::new();
    let mut skipped: Vec<usize> = Vec::new();

    for result in per_block {
        let result = result?;
        match result {
            BlockResult::Skipped {
                chunk_index,
                cas_failed,
                crc_mismatched,
            } => {
                stats.blocks_claimed += 1;
                skipped.push(chunk_index);
                if cas_failed {
                    stats.blocks_cas_failed += 1;
                }
                if crc_mismatched {
                    stats.blocks_crc_mismatched += 1;
                    if cas_failed {
                        stats.blocks_crc_raced += 1;
                    }
                }
            }
            BlockResult::Computed {
                chunk_index,
                hash,
                compressed,
            } => {
                stats.blocks_claimed += 1;
                computed.push((chunk_index, hash));

                match compressed {
                    None => {
                        // Zero block.
                        stats.blocks_deduped += 1;
                    }
                    Some(data) => {
                        // Within-batch dedup: skip if we've already seen this hash.
                        if !seen_hashes.insert(hash) {
                            stats.blocks_deduped += 1;
                        } else {
                            to_upload.push((hash, data));
                        }
                    }
                }
            }
        }
    }

    Ok(FlushBatch {
        to_upload,
        computed,
        skipped,
        stats,
    })
}

/// Take the per-page CRC32C baselines captured at pwrite time, leaving the map empty.
///
/// The caller holds the data-file write lock and swaps the file before it lets go. Every writer lands its bytes and records (or, zero-copy,
/// clears) their baseline under one hold of the read lock, so what is taken here is of exactly the bytes in the file being swapped out. Taken
/// before the lock, a write in between made a good block look corrupt, and one that only cleared a baseline left nothing to tell the race by.
fn drain_page_crcs(inner: &CacheInner) -> HashMap<usize, Box<[u32]>> {
    let mut map = HashMap::with_capacity(inner.page_crcs.len());
    // retain() with always-false predicate: removes every entry, giving
    // us ownership of the values. Locks each shard once.
    inner.page_crcs.retain(|key, value| {
        map.insert(*key as usize, std::mem::take(value));
        false // remove
    });
    map
}

/// The largest pass whose blocks are also kept in the clean cache. A pass starts at `DEFAULT_FLUSH_THRESHOLD` dirty blocks, so one twice that
/// size says that a pass's worth came in while the one before ran: the disk or the store is behind the guest. The copy is a second write of
/// every byte to the disk the guest waits for, and holds nothing the store does not; a later read of the block fetches it.
pub(super) const COPIED_PASS_BLOCKS: usize = 2 * crate::block::pack::DEFAULT_FLUSH_THRESHOLD;

/// Flush passes a snapshot / drain flush may take to get a skip-free cut, and the times either may start over after a [`CacheError::SlotLost`]: a
/// compaction names its pack at the head's next slot and swaps it in without the flush lock, so a commit in between leaves a name no later commit
/// may carry. That commit wrote nothing and the manifest is the head's again, so the whole of it is run again rather than answered as an error.
const PUBLISH_FLUSH_PASSES: usize = 3;


/// Mutant `mut_hop_snapshot_before_head`: set while a cut flushes, so the flush commits no head.
static DEFER_HEAD_COMMIT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Restamps in flight at once on a node.
static RESTAMP_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(16);

/// Those of `blocks` (ascending) for which `file` holds any bytes.
fn holding(file: &super::inner::SyncFile, blocks: impl Iterator<Item = usize>, block_size: u64) -> std::io::Result<Vec<u64>> {
    let mut held = Vec::new();
    // The stretch of data at or after the last place looked; `None` once the rest of the file is a hole.
    let mut data = Some((0, 0));
    for block in blocks {
        let (from, to) = (block as u64 * block_size, (block as u64 + 1) * block_size);
        while data.is_some_and(|(_, end)| end <= from) {
            data = file.next_data(from)?;
        }
        match data {
            None => break,
            Some((start, _)) if start < to => held.push(block as u64),
            Some(_) => {}
        }
    }
    Ok(held)
}

impl WriteCache<Active> {
    /// Set the block compression level/codec used by the flush path.
    /// `block_map::COMPRESSION_LZ4` selects legacy LZ4; any other value selects
    /// zstd at that level. Set once after open, before any flush (runtime
    /// exports use a low zstd level, bless uses a high one). The read path
    /// always auto-detects, so this only affects newly written packs.
    pub fn set_compression_level(&self, level: i32) {
        self.inner
            .compression_level
            .store(level, std::sync::atomic::Ordering::Relaxed);
    }

    /// Set the pack-window readahead size (bytes) for the cold-miss fetch path.
    /// `0` disables the window (pure demand fetch — the cold-floor arm of the
    /// boot-set replay experiment); the production default is
    /// [`crate::block::write_cache::inner::DEFAULT_READAHEAD_WINDOW_BYTES`]
    /// (32 MiB). Used by the boot-set replay harness to sweep the
    /// accuracy↔coverage tradeoff; not for production tuning.
    pub fn set_readahead_window_bytes(&self, bytes: u32) {
        self.inner
            .readahead_window_bytes
            .store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// Flush the local cache file and WAL to durable storage.
    ///
    /// Syncs both the data file and the WAL so that all dirty block metadata
    /// survives a crash. Without the WAL sync, blocks written since the last
    /// checkpoint would have data on SSD but no state entry — recovery would
    /// see them as NOT_PRESENT and lose data.
    ///
    /// It takes what the local disk needs for the bytes not yet written back: milliseconds, or tens of seconds after a burst on a slow disk.
    /// Guest reads and writes go on beside it (`CacheInner::for_sync`). It does NOT wait for S3 sync — that happens in the background.
    ///
    /// Concurrent callers share flushes (group commit, `durability::group_verdict`): a caller is acknowledged by a flush that began after it
    /// arrived, so the flush running when it arrives never answers it; the callers that arrive while one runs share the next. A FUA write,
    /// which appends its WAL entry first and then calls this, is covered like any FLUSH by the flush that began after its append.
    #[instrument(skip(self))]
    pub fn flush(&self) -> Result<(), CacheError> {
        use glidefs_kernels::durability::Group;
        let g = &self.inner.flush_group;
        let mut st = g.lock();
        let need = st.arrive();
        loop {
            match st.verdict(need) {
                Group::Done => return Ok(()),
                Group::Failed => {
                    return Err(CacheError::Io(std::io::Error::other("the flush that covered this write failed")));
                }
                Group::Wait => self.inner.flush_group_cv.wait(&mut st),
                Group::Lead => {
                    // `Lead` means none runs, so the kernel starts one.
                    if st.start().is_none() {
                        continue;
                    }
                    drop(st);
                    // A panic must not leave a flush running: every waiter would wait for one that never ends.
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.flush_once()));
                    g.lock().end(matches!(r, Ok(Ok(()))));
                    self.inner.flush_group_cv.notify_all();
                    // The leader's need is at most its flush's number, and flushes run one at a time: its answer is this flush's.
                    return r.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
                }
            }
        }
    }

    /// One flush: the data files, the marker and the WAL, the directory, as the plan says.
    fn flush_once(&self) -> Result<(), CacheError> {
        use glidefs_kernels::durability::{FlushStep, flush_next, flush_plan};
        // The plan and its syncs run under the rotation gate: a rotation (the data-file write lock) cannot move acknowledged writes
        // from the active file to the rotated file between the two.
        let df = self.inner.for_sync();
        let rotated = self.inner.flushing_file.lock().clone();
        let dir_epoch = self.inner.dir_epoch.load(Ordering::Acquire);
        let mut left = flush_plan(
            rotated.is_some(),
            self.inner.rotated_synced.load(Ordering::Acquire),
            dir_epoch,
            self.inner.dir_synced_epoch.load(Ordering::Acquire),
        );
        // The sequence counter, read BEFORE the data syncs begin: every record with a sequence up to it had its data written already (a
        // write takes its sequence number after its data landed), so the syncs below make that data durable. The WAL sync below makes
        // durable every entry appended by then, including a write's that landed after these syncs began and whose data is not durable (H-2):
        // the marker tells recovery which records it may trust (`durability::replay_action`).
        let next_seq = self.inner.sequence.current() + 1;
        loop {
            match flush_next(left) {
                FlushStep::Active => {
                    df.sync_all(&self.inner.local_sync, SyncOf::Data)?;
                    left.sync_active = false;
                }
                FlushStep::Rotated => {
                    if let Some(rotated) = &rotated {
                        rotated.sync_all(&self.inner.local_sync, SyncOf::Rotated)?;
                        self.inner.rotated_synced.store(true, Ordering::Release);
                    }
                    left.sync_rotated = false;
                }
                FlushStep::Dir => {
                    self.inner.sync_cache_dir(dir_epoch)?;
                    left.sync_dir = false;
                }
                FlushStep::Wal => {
                    self.inner.wal.append_marker(next_seq)?;
                    self.inner.wal.sync(&self.inner.local_sync)?;
                    left.sync_wal = false;
                }
                FlushStep::Done => break,
            }
        }
        debug!("local flush complete");
        Ok(())
    }

    /// Test seam: every directory fsync fails while set (a checkpoint's metadata rename is then not durable).
    #[cfg(test)]
    pub(crate) fn fail_directory_fsync(&self, on: bool) {
        self.inner.dir_sync_fails.store(on, Ordering::Release);
    }

    /// Whether a sync of the data files or the WAL has failed since the machine started (`LocalSync`): no FLUSH or FUA write succeeds and no
    /// checkpoint truncates the WAL from then on.
    pub fn local_sync_failed(&self) -> bool {
        self.inner.local_sync.failed()
    }

    /// Whether a flushing file is on disk that no pass of this cache can retire (`flushing_file::rotation_stuck`).
    pub(crate) fn rotation_stuck(&self) -> bool {
        self.inner.config.flushing_path().exists()
            && glidefs_kernels::flushing_file::rotation_stuck(self.local_sync_failed(), self.flushing_file_verdict())
    }

    /// Test seam: the next sync of `of` fails with EIO.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn fail_next_sync(&self, of: SyncOf) {
        self.inner.local_sync.fail_next(of);
    }

    /// Remove the files recovery would read, once the store holds every block of a cache whose local sync failed
    /// ([`WriteCacheConfig::discard_replayable`](super::WriteCacheConfig::discard_replayable)).
    pub(crate) fn discard_unsynced_state(&self, go: glidefs_kernels::cache_loss::DiscardGo) -> std::io::Result<()> {
        self.inner.config.discard_replayable(go)
    }

    /// This cache's directory was emptied of what the store had passed before it was opened.
    pub(crate) fn set_renewed(&self) {
        self.inner.renewed.store(true, std::sync::atomic::Ordering::Release);
    }

    /// Get the number of dirty blocks pending sync.
    ///
    /// `Acquire` pairs with the `Release` RMWs on `dirty_block_count`: the flush
    /// scheduler gates on this value cross-thread, so observing the bumped count
    /// must also observe the block-state transition that produced it.
    pub fn dirty_block_count(&self) -> u64 {
        self.inner.dirty_block_count.load(Ordering::Acquire)
    }

    /// Get the number of blocks currently being synced.
    pub fn syncing_block_count(&self) -> u64 {
        self.inner.syncing_block_count.load(Ordering::Acquire)
    }

    /// The blocks whose bytes only this node has: changed or being uploaded, and not a hole (a trimmed block is dirty and holds nothing). In
    /// ascending order. The caller reads the manifest AFTER this: a flush names a block there before it gives the block up, so a block that
    /// lands meanwhile is in one of the two, or in both, never in neither.
    pub(crate) fn held_blocks(&self) -> std::io::Result<Vec<u64>> {
        use crate::block::block_map::SparseBlockState;
        if self.dirty_block_count() == 0 && self.syncing_block_count() == 0 {
            return Ok(Vec::new());
        }
        // No rotation runs while this is held: a dirty block's bytes are in the active file, an uploading one's in the rotated file.
        let active = self.inner.data_file.read();
        let rotated = self.inner.flushing_file.lock().clone();
        let mut held = holding(&active, self.inner.state_map.iter_with_state(SparseBlockState::DIRTY), self.block_size() as u64)?;
        let uploading = self.inner.state_map.iter_with_state(SparseBlockState::SYNCING);
        held.extend(holding(rotated.as_deref().unwrap_or(&active), uploading, self.block_size() as u64)?);
        held.sort_unstable();
        held.dedup();
        Ok(held)
    }

    /// Number of CRC entries pending drain. Indicates queue memory pressure —
    /// grows with write throughput between flush cycles, drains to zero on flush.
    pub fn pending_crc_count(&self) -> usize {
        self.inner.page_crcs.len()
    }

    /// Number of recovery issues encountered during cache open.
    pub fn recovery_warning_count(&self) -> u64 {
        self.inner.recovery_warnings.load(Ordering::Relaxed)
    }

    /// Current WAL sequence number. Read by the handoff predecessor to
    /// populate the `last_wal_seq` field of `ExportSnapshot`; the
    /// successor uses it to sanity-check that its WAL replay reached at
    /// least this point.
    pub fn last_persisted_seq(&self) -> u64 {
        self.inner.sequence.current()
    }

    /// Set the per-cache handoff phase. While non-Idle,
    /// [`Self::flush_packs`] returns early and [`Self::checkpoint`]
    /// skips the WAL truncate step (the metadata save still runs).
    /// Used by the handoff coordinator to gate predecessor- and
    /// successor-side flushes through the freeze + cutover window.
    ///
    /// Takes `ckpt_lock`, so it waits for a checkpoint already running to finish
    /// (which may have read the old phase and be about to truncate) and every later
    /// checkpoint reads the new phase. When this returns, no checkpoint that began
    /// under the old phase is still in flight. The wait is up to one metadata
    /// fsync, so it runs on the blocking pool, not a runtime thread.
    pub async fn set_handoff_phase(&self, phase: super::inner::HandoffPhase) {
        let inner = Arc::clone(&self.inner);
        // A join error means the closure panicked; the phase store cannot.
        let _ = crate::task::spawn_blocking_named("set-handoff-phase", move || {
            let _ck = inner.ckpt_lock.lock();
            inner
                .handoff_phase
                .store(phase as u8, std::sync::atomic::Ordering::Release);
            // A successor's cache is born with its flush gate frozen (`init.rs`, passive); the takeover that makes it
            // Idle thaws it. A gate already cut stays cut: only the handoff coordinator reopens that.
            if phase != super::inner::HandoffPhase::Idle {
                inner.local_sync.share();
            } else {
                // The other process is gone or stopped (a takeover, or an aborted handoff): a sync it failed latches this cache before any
                // FLUSH here is answered, and the record is not written over it.
                inner.local_sync.take_over();
                inner.flush_gate.unfreeze(false);
                // A successor's takeover (its open recorded nothing). A failure leaves the record of an earlier open: the next one trusts less.
                if let Err(e) = inner.local_sync.record_open() {
                    warn!(error = %e, "could not record the boot this cache is open in");
                }
            }
        })
        .await;
    }

    /// The fencing token this writer holds: `(generation, lease_revision)`, `0/0` until an attach or a handoff snapshot gives it one.
    pub fn held_token(&self) -> (u64, u64) {
        (*self.inner.current_generation.lock(), *self.inner.current_lease_revision.lock())
    }

    /// Hold `handle` as this writer's head: V_own and V_a (DESIGN-v5.1 s2.3). The flush names its packs at the slot after the head's `published`
    /// (s3.1), under the token the head holds. The owner of V_own calls this (the attach, the create, the handoff successor's adopt); every
    /// publish through this cache then commits through the handle and advances the slot.
    pub async fn set_head(&self, handle: Arc<crate::head::HeadHandle>) {
        let (h, _) = handle.current().await;
        *self.inner.pack_slot.lock() = Some(crate::block::pack_ref::PackSlot { inc: h.inc, published: h.published, tok: h.tok });
        *self.inner.head_rollbacks.lock() = Some(h.rollbacks);
        *self.inner.head.lock() = Some(handle);
    }

    /// The `rollbacks` of the head this writer attached to; `None` while it holds no head (an open that was fenced).
    pub fn head_rollbacks(&self) -> Option<u64> {
        *self.inner.head_rollbacks.lock()
    }

    /// Settle a commit that may have landed unanswered, and name the next packs after it (`HeadHandle::resolve`). Called under `flush_lock` before
    /// any pack is named: a pack is named at the slot after the head's `published`, and that is only known once the question is closed.
    pub(crate) async fn resolve_head(&self) -> Result<(), CacheError> {
        let Some(handle) = self.head_handle() else { return Ok(()) };
        let held = crate::block::fence::compose_token(*self.inner.current_generation.lock(), *self.inner.current_lease_revision.lock());
        let h = handle.resolve(held).await.map_err(|e| CacheError::ContentStore(e.into()))?;
        *self.inner.pack_slot.lock() = Some(crate::block::pack_ref::PackSlot { inc: h.inc, published: h.published, tok: h.tok });
        Ok(())
    }

    /// A test fixture's attach at the token this cache holds, holding the head ([`Self::set_head`]), with no verdict: it keeps the head's mark
    /// (`Verdict::Replay`). A token below the stored one means a newer holder owns the volume: the cache latches fenced (reads still serve, every guest
    /// write is refused) and holds no head. Production attaches through `attach_head_marked` or `seize_marked`, which decide the verdict.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn attach_head(&self, heads: &crate::head::HeadRegister, read: Option<crate::head::Read>) -> Result<(), crate::head::Error> {
        let (g, l) = self.held_token();
        // Test-only: `attach_go_keeping_the_mark` exists only with the kernels' `test-utils` feature, so a production build cannot mint by literal.
        let decide = |_: &crate::head::KernelHead| Ok::<_, std::convert::Infallible>(glidefs_kernels::cache_loss::attach_go_keeping_the_mark());
        self.attach_head_with(heads, read, crate::block::fence::compose_token(g, l), decide).await.map_err(crate::head::Decided::head)
    }

    /// The go-ahead to seize over `head` (`cache_loss::attach_go`, which decides `attach_verdict` over the head's mark and this directory's own id: the
    /// verdict is never handed in). A mark this directory does not own is a cache lost with acknowledged writes unpublished: counted (`failloud`
    /// `cache_lost`, paged) and refused with the typed `CacheError::CacheLost`. The id is minted for every call (`cache_loss::attach_id`: never `0`, which means "no mark")
    /// and used only by a `Proceed`.
    pub fn attach_go_on(name: &str, config: &super::WriteCacheConfig, head: &crate::head::KernelHead) -> Result<glidefs_kernels::cache_loss::AttachGo, CacheError> {
        use glidefs_kernels::cache_loss::{Local, attach_go};
        let local = config.read_attach_id()?;
        let id = glidefs_kernels::cache_loss::attach_id(rand::random::<u128>());
        // `mut_attach_dir_ahead_refused`: a directory holding an id the head's clear mark never held (the persist ran, the seize's CAS did not) is a lost cache.
        let go = if cfg!(feature = "mut_attach_dir_ahead_refused") && head.mark == 0 && matches!(local, Local::Attached(_)) { None } else { attach_go(head.mark, local, id) };
        go.ok_or_else(|| {
            let err = CacheError::CacheLost { attach_id: head.mark, since_version: head.mark_since, holder: head.holder, inc: head.inc };
            crate::failloud::record(crate::failloud::Leak::CacheLost, name, &err);
            err
        })
    }

    /// The attach id this cache's directory holds (`{name}.attach`).
    pub(crate) fn local_attach_id(&self) -> Result<glidefs_kernels::cache_loss::Local, CacheError> {
        self.inner.config.read_attach_id()
    }

    /// The mark this attach's seize carries (`go.mark()`, `cache_loss::mark_to_set`: the id for a `Proceed`, `0` otherwise), persisted in the directory, durably (a temp
    /// file, synced, renamed over the old one, the directory synced, as the held token is) BEFORE the seize's CAS sets it in the head: a head that holds
    /// the mark always has a directory that can own it; a crash between the two leaves an id the head never held, which no verdict reads. A failure
    /// persists nothing and the attach fails visibly.
    ///
    /// The order is the write-ahead order, not a choice: persisted AFTER the CAS, a crash between the two leaves a head holding a mark its directory does
    /// not own, and every later attach is refused `CacheLost` over writes that never existed. Persisted before, the worst a lost CAS or a crash leaves is a
    /// directory id the head never held, which no verdict reads against a clear head (`mut_attach_dir_ahead_refused`) and a foreign mark refuses either way.
    /// An attach that re-reads after a lost CAS decides again (`HeadRegister::attach_marked`), so it persists again over the id the lost attempt left.
    fn persist_attach_id(&self, go: glidefs_kernels::cache_loss::AttachGo) -> Result<glidefs_kernels::cache_loss::AttachGo, CacheError> {
        let mark = go.mark();
        // `mut_attach_mark_not_persisted`: the seize sets the mark but the directory keeps the id it held, so a later attach finds a mark it does not own.
        if mark != 0 && !cfg!(feature = "mut_attach_mark_not_persisted") {
            let path = self.inner.config.attach_path();
            let tmp = path.with_extension("attach.tmp");
            crate::block::local_record::write_tmp(&tmp, &mark.to_le_bytes())?;
            std::fs::rename(&tmp, &path)?;
            std::fs::File::open(&self.inner.config.cache_dir)?.sync_all()?;
        }
        Ok(go)
    }

    /// The writer mark a create is BORN with (bug 23): a head with no mark would let a cache lost in the volume's first session attach unrefused. The
    /// id is the directory's own when it already holds one (a create retried after its first CAS landed unanswered finds the head holding the very id
    /// this directory owns: `Replay`, not `CacheLost`), else a minted one, persisted durably BEFORE the create's CAS names it (`persist_attach_id`).
    pub fn birth_mark(&self) -> Result<u128, CacheError> {
        use glidefs_kernels::cache_loss::{Local, attach_go};
        match self.inner.config.read_attach_id()? {
            Local::Attached(id) => Ok(id),
            // A head that does not exist yet holds no mark: the go-ahead is decided over mark `0` and an absent directory (a `Proceed`).
            Local::Absent => {
                let go = attach_go(0, Local::Absent, glidefs_kernels::cache_loss::attach_id(rand::random::<u128>())).ok_or(CacheError::CacheLost { attach_id: 0, since_version: 0, holder: 0, inc: 0 })?;
                Ok(self.persist_attach_id(go)?.mark())
            }
        }
    }

    /// [`Self::decide_attach`] for a seize whose map was read from `basis`: a `head` written since is refused [`CacheError::HeadMoved`], after the
    /// verdict (a lost cache stays `CacheLost`) and before anything is persisted.
    fn decide_over(&self, basis: &crate::head::KernelHead, head: &crate::head::KernelHead) -> Result<glidefs_kernels::cache_loss::AttachGo, CacheError> {
        let go = Self::attach_go_on(&self.inner.export_name, &self.inner.config, head)?;
        if !glidefs_kernels::cache_loss::map_still_current(basis, head) {
            return Err(CacheError::HeadMoved);
        }
        self.persist_attach_id(self.renewed_go(head, go)?)
    }

    fn renewed_go(&self, head: &crate::head::KernelHead, go: glidefs_kernels::cache_loss::AttachGo) -> Result<glidefs_kernels::cache_loss::AttachGo, CacheError> {
        if !self.inner.renewed.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(go);
        }
        Ok(go.renewed(head.mark, self.local_attach_id()?))
    }

    /// The verdict on an attach over `head` and the mark its seize carries, persisted (`persist_attach_id`): what every writer attach decides before its CAS,
    /// on every read the seize is conditioned on (`HeadRegister::attach_marked` calls it again after a lost CAS). A `CacheLost` is refused here (counted,
    /// typed) and persists nothing.
    pub fn decide_attach(&self, head: &crate::head::KernelHead) -> Result<glidefs_kernels::cache_loss::AttachGo, CacheError> {
        let go = Self::attach_go_on(&self.inner.export_name, &self.inner.config, head)?;
        self.persist_attach_id(self.renewed_go(head, go)?)
    }

    /// The composite fence token this cache holds.
    pub fn held_composite(&self) -> u128 {
        let (g, l) = self.held_token();
        crate::block::fence::compose_token(g, l)
    }

    /// Decide an attach over `read` (`Self::attach_go_on`) and seize the head at the token this cache holds with the mark `cache_loss::mark_to_set`
    /// decides (`id` when the verdict is `Proceed`, `0`: leave the head's), returning the handle WITHOUT holding it: the caller that must tell a fence
    /// from a failure (a create retry, an in-place fork, a handoff successor) sets it. Every writer attach that is not the router's open goes through
    /// here, so none seizes a head over a mark its directory does not own.
    pub async fn seize_marked(&self, heads: &crate::head::HeadRegister, read: crate::head::Read, at: Option<u128>, who: Option<crate::head::Holder>) -> Result<crate::head::HeadHandle, CacheError> {
        // `at`: the token of an attempt that stamps its own (a create retry); `None`: the one this cache holds. `who`: the holder an API attach stamps (a create retry); `None` keeps the stored one.
        let held = at.unwrap_or_else(|| self.held_composite());
        let basis = *read.head();
        heads.attach_marked(&self.inner.export_name, held, Some(read), who, |h| self.decide_over(&basis, h)).await.map_err(|e| match e {
            crate::head::Decided::Head(e) => CacheError::ContentStore(e.into()),
            crate::head::Decided::Refused(e) => e,
        })
    }

    /// [`Self::attach_head`] that sets this attach's writer mark, as `cache_loss::mark_to_set` decides (`id` when the verdict is `Proceed`, `0`: leave the
    /// head's). A fenced seize latches the cache (reads serve, writes are refused) instead of failing.
    pub async fn attach_head_marked(&self, heads: &crate::head::HeadRegister, read: crate::head::Read) -> Result<(), CacheError> {
        // The verdict is decided on every read the seize is conditioned on, under the token the cache holds (the fence). `read` is the one the
        // map was loaded from: a read made after a lost CAS is seized over only while it still carries that volume.
        let basis = *read.head();
        self.attach_head_with(heads, Some(read), self.held_composite(), |h| self.decide_over(&basis, h)).await.map_err(|e| match e {
            crate::head::Decided::Head(e) => CacheError::ContentStore(e.into()),
            crate::head::Decided::Refused(e) => e,
        })
    }

    async fn attach_head_with<E>(
        &self,
        heads: &crate::head::HeadRegister,
        read: Option<crate::head::Read>,
        held: u128,
        decide: impl FnMut(&crate::head::KernelHead) -> Result<glidefs_kernels::cache_loss::AttachGo, E>,
    ) -> Result<(), crate::head::Decided<E>> {
        match heads.attach_marked(&self.inner.export_name, held, read, None, decide).await {
            Ok(handle) => {
                self.set_head(Arc::new(handle)).await;
                Ok(())
            }
            Err(crate::head::Decided::Head(crate::head::Error::Fenced { stored })) => {
                if held == 0 {
                    // The first open here of a volume another writer has attached: the attach that asked for it brings its token next.
                    info!(export = %self.inner.export_name, stored, "this node holds no token for the volume: no guest write until an attach brings one");
                } else {
                    warn!(export = %self.inner.export_name, held, stored, "the head is held by a newer token: this writer is fenced");
                }
                self.latch_fenced_by_newer_owner();
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// The drain published every dirty block and the export is quiesced: the head's writer mark goes (`HeadHandle::clear_mark`), so a later fresh attach
    /// proceeds. A writer with no head handle, or refused by a newer token, sends none and says so
    /// (`ClearAnswer::Unsent`): the mark that stands may be this directory's own, so its id stays (`local_debt::id_cleared`).
    /// The [`ClearGo`](glidefs_kernels::cache_loss::ClearGo) is the kernel's decision to clear (`cache_loss::clear_go`, or `clear_go_failed_create` for a failed
    /// create's unwind): no caller clears without one.
    pub async fn clear_writer_mark(&self, _go: glidefs_kernels::cache_loss::ClearGo) -> Result<glidefs_kernels::local_debt::ClearAnswer, CacheError> {
        use glidefs_kernels::local_debt::ClearAnswer;
        let Some(handle) = self.head_handle() else { return Ok(ClearAnswer::Unsent) };
        let (g, l) = self.held_token();
        let held = crate::block::fence::compose_token(g, l);
        match handle.clear_mark(held).await {
            Ok(()) => Ok(ClearAnswer::Acked),
            Err(crate::head::Error::Refused(crate::head::Refusal::Fenced)) => Ok(ClearAnswer::Unsent),
            Err(e) => Err(CacheError::ContentStore(e.into())),
        }
    }

    /// Remove the directory's attach id (`{name}.attach`), once its mark is cleared. A file already gone is done.
    pub(crate) fn forget_attach_id(&self, _gone: glidefs_kernels::local_debt::IdGone) -> std::io::Result<()> {
        match std::fs::remove_file(self.inner.config.attach_path()) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    /// Test fixture: create the volume's head blank and Live at this cache's held token, and hold it (what a router's first attach of a new
    /// volume does). Idempotent: a head that exists is attached instead.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn hold_blank_head(&self, content_store: &crate::block::content_store::ContentStore, vm: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>) {
        let heads = content_store.heads().expect("test content store has a conditional DELETE");
        let (g, l) = self.held_token();
        let held = crate::block::fence::compose_token(g, l);
        let blank = vm.read().serialize().expect("blank manifest serializes");
        match heads.create_unheld(&self.inner.export_name, held, crate::head::HeadLife::Live, Bytes::from_static(b"{}"), blank.into()).await.expect("create the test head") {
            crate::head::Created::Created(handle, _) => self.set_head(Arc::new(handle)).await,
            _ => self.attach_head(&heads, None).await.expect("attach the test head"),
        }
    }

    /// The head this writer holds, if any.
    /// This open found the head naming its own writer `(mark, since)` and wrote nothing: the name is owed a replacement ([`Self::restamp`]).
    pub(crate) fn owe_restamp(&self, mark: u128, since: u64) {
        self.inner.restamp.send_replace(Some((mark, since)));
    }

    /// Whether a restamp is still owed: while it is, a rollback that names this writer as it was before the open is accepted.
    pub fn restamp_owed(&self) -> bool {
        self.inner.restamp.borrow().is_some()
    }

    /// Resolves once nothing is owed.
    pub(crate) async fn restamp_settled(&self) {
        let mut owed = self.inner.restamp.subscribe();
        owed.wait_for(Option::is_none).await.expect("the sender lives in this cache, so the channel is open");
    }

    /// One attempt at the owed restamp (`HeadHandle::restamp`). `Ok`: nothing is owed any more (it landed, or the head says there is nothing to
    /// replace). `Err`: the store did not answer, and it stays owed. At most [`RESTAMP_SLOTS`] attempts run at once, so a node's restart does not
    /// send every volume's write together. Under `flush_lock`, so no commit of this writer and no attach's handle swap interleaves.
    pub(crate) async fn restamp(&self) -> Result<(), CacheError> {
        let _slot = RESTAMP_SLOTS.acquire().await;
        let _flush = self.flush_lock().lock().await;
        let owed = *self.inner.restamp.borrow();
        let Some((mark, since)) = owed else { return Ok(()) };
        if let Some(handle) = self.head_handle() {
            handle.restamp(self.held_composite(), mark, since).await.map_err(|e| CacheError::ContentStore(e.into()))?;
        }
        self.inner.restamp.send_replace(None);
        Ok(())
    }

    pub fn head_handle(&self) -> Option<Arc<crate::head::HeadHandle>> {
        self.inner.head.lock().clone()
    }

    /// This cache writes a base image: every pack it uploads is a `chunks/` pack (a bless or OCI import; layout v5.1 s1).
    pub fn write_base_packs(&self) {
        self.inner.chunk_packs.store(true, std::sync::atomic::Ordering::Release);
    }

    /// The ref a pack of these blocks is named by, or `NoPackSlot`.
    pub(crate) fn name_pack(&self, cid: crate::block::pack::PackId) -> Result<crate::block::pack_ref::PackRef, CacheError> {
        if self.inner.chunk_packs.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(crate::block::pack_ref::PackRef::Chunk(cid));
        }
        let (gen_, lease) = self.held_token();
        let held = crate::block::fence::compose_token(gen_, lease);
        let slot = self.pack_slot()?;
        slot.name(&self.inner.export_name, held, cid).ok_or(CacheError::NoPackSlot)
    }

    /// The slot this writer names its packs and keys its snapshots by. The one place its absence is answered.
    fn pack_slot(&self) -> Result<crate::block::pack_ref::PackSlot, CacheError> {
        (*self.inner.pack_slot.lock()).ok_or_else(|| self.unheld(CacheError::NoPackSlot))
    }

    /// The refusal of a writer that holds no head (`manifest_publish::unheld_is_fenced`): a latched one is refused as fenced, else `absent`.
    fn unheld(&self, absent: CacheError) -> CacheError {
        if !glidefs_kernels::manifest_publish::unheld_is_fenced(self.inner.fenced.load(std::sync::atomic::Ordering::Acquire)) {
            return absent;
        }
        CacheError::Fenced { held: *self.inner.current_generation.lock(), held_lease: *self.inner.current_lease_revision.lock(), superseded_by: 0, superseded_by_lease: 0, newer_owner: self.newer_owner_seen() }
    }

    /// A handoff successor adopts the token the predecessor held (carried by `ExportSnapshot`).
    pub fn seed_held_token(&self, generation: u64, lease_revision: u64) -> Result<(), CacheError> {
        self.install_held_token(generation, lease_revision)
    }

    /// Hold `(generation, lease_revision)`: durable first (`WriteCacheConfig::token_path`, written whole to a temp file, synced, renamed over
    /// the old one, the directory synced), then in memory. A grant is reported only after this returns, so a process that dies right after
    /// still recovers the token the store carries; a failure holds nothing and the attach fails visibly.
    pub fn install_held_token(&self, generation: u64, lease_revision: u64) -> Result<(), CacheError> {
        let path = self.inner.config.token_path();
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&generation.to_le_bytes());
        bytes[8..].copy_from_slice(&lease_revision.to_le_bytes());
        let tmp = path.with_extension("token.tmp");
        crate::block::local_record::write_tmp(&tmp, &bytes)?;
        std::fs::rename(&tmp, &path)?;
        std::fs::File::open(&self.inner.config.cache_dir)?.sync_all()?;
        *self.inner.current_generation.lock() = generation;
        *self.inner.current_lease_revision.lock() = lease_revision;
        Ok(())
    }

    /// Read the current handoff phase.
    pub fn handoff_phase(&self) -> super::inner::HandoffPhase {
        super::inner::HandoffPhase::from_u8(
            self.inner
                .handoff_phase
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    /// A handoff began: nothing PUTs to the store from here (a flush already running finishes; see [`Self::cut_flushes`]).
    pub fn freeze_flushes(&self) {
        self.inner.flush_gate.freeze();
    }

    /// `freeze_all`'s drain of the flush gate: `true` once every flush, snapshot, drain, manifest sync and attach stamp admitted before the
    /// freeze has finished and the gate is cut, so this process issues no PUT after PREDS_DEAD.
    pub fn cut_flushes(&self) -> bool {
        self.inner.flush_gate.cut(false)
    }

    /// The handoff ended (aborted, or the successor took over): the flush gate reopens, unless it is cut and the successor may be replaying.
    pub fn unfreeze_flushes(&self, successor_quiet: bool) {
        self.inner.flush_gate.unfreeze(successor_quiet);
    }

    /// Wait for any in-flight atomic flush cycle (Upload→ManifestSync
    /// →Evict→Checkpoint) to finish. Bounded by atomic flush latency
    /// (no longer the 8s freeze fence). Caller may still wrap in
    /// `tokio::time::timeout` if a hard upper bound is required.
    pub async fn wait_for_inflight_flush(&self) {
        let _g = self.inner.flush_lock.lock().await;
    }

    /// Publish the live manifest as the volume's head commit (`HeadHandle::commit`, `W-commit`): the head's CAS is conditioned on this writer's own
    /// version (V_own) and no other, and the kernel decides the token the head then holds. The writer's composite fence token rides along so a
    /// strictly newer owner is told apart from a plain conflict. The manifest is serialized and its `pack_epoch` read under one read guard, and
    /// that epoch is what the store holds once the commit lands. The new pack keys the manifest names (this writer's, at slots after the head's
    /// `published`) go to the kernel's slot rule with the commit. Callers hold `flush_lock`: V_own is advanced under it.
    pub(crate) async fn publish_live(
        &self,
        content_store: &ContentStore,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
    ) -> Result<bool, CacheError> {
        match self.commit_head(content_store, volume_manifest, false).await {
            Err(CacheError::ContentStore(e)) => Err(self.publish_error(e)),
            other => other.map(|done| done.is_some_and(|d| d.written)),
        }
    }

    /// [`Self::publish_live`] outside a flush, with `change` made to the manifest first. A compaction may have left a name no commit may carry
    /// ([`PUBLISH_FLUSH_PASSES`]): the refused commit wrote nothing and the manifest is the head's again, without `change`, so both are made again.
    /// Not when blocks were given back to the flush: only a flush publishes those. Callers hold `flush_lock`.
    pub(crate) async fn publish_change(
        &self,
        content_store: &ContentStore,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        change: impl Fn(&mut crate::block::volume_manifest::VolumeManifest),
    ) -> Result<bool, CacheError> {
        let mut starts = 1;
        loop {
            change(&mut volume_manifest.write());
            match self.publish_live(content_store, volume_manifest).await {
                Err(CacheError::SlotLost { restage }) if restage.is_empty() && starts < PUBLISH_FLUSH_PASSES => starts += 1,
                published => return published,
            }
        }
    }

    /// The question of a pass that wrote no commit (`manifest_cover::must_ask_owner`): one read of the head. Another owner's token latches this
    /// writer fenced, exactly as a refused commit does; a head that cannot be read fails the pass, which is retried. A base image's cache has no
    /// head to own.
    async fn confirm_owner(&self) -> Result<(), CacheError> {
        let Some(handle) = self.head_handle() else {
            return if self.inner.chunk_packs.load(std::sync::atomic::Ordering::Acquire) { Ok(()) } else { Err(self.unheld(CacheError::NoHead)) };
        };
        let (generation, lease_revision) = self.held_token();
        let held = crate::block::fence::compose_token(generation, lease_revision);
        handle.holds(held).await.map_err(|e| self.publish_error(e.into()))
    }

    /// The cut's final commit (`W-cut`, DESIGN-v5.1 s7.1): a commit of the live manifest that sets `cut_hw`, made even when no block is dirty
    /// (CE-11). Returns the head's `published` and `cut_hw` after it; `cut_plan` names the cut by the slot it licenses
    /// (`head_kernel::cut_slot`) and refuses a commit whose `cut_hw` is below it. Callers hold `flush_lock`.
    async fn commit_cut(
        &self,
        _hold: &crate::block::cut_hold::CutHold<'_>,
        content_store: &ContentStore,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
    ) -> Result<(u64, u64), CacheError> {
        // Mutant `mut_hop_snapshot_before_head`: the cut commits nothing here; it names the slot its late commit will take.
        if cfg!(feature = "mut_hop_snapshot_before_head") {
            let slot = self.inner.pack_slot.lock().as_ref().map_or(0, |s| s.published) + 1;
            return Ok((slot, slot));
        }
        match self.commit_head(content_store, volume_manifest, true).await {
            Ok(Some(done)) => Ok((done.published, done.cut_hw)),
            Ok(None) => Err(CacheError::NoHead),
            Err(CacheError::ContentStore(e)) => Err(self.publish_error(e)),
            Err(e) => Err(e),
        }
    }

    /// `Ok(None)`: nothing was committed (a cache that holds no head and writes a base image).
    async fn commit_head(
        &self,
        content_store: &ContentStore,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        cut: bool,
    ) -> Result<Option<crate::head::Committed>, CacheError> {
        let Some(handle) = self.head_handle() else {
            // A cache that writes a base image (bless, OCI import) holds no head: its packs are `chunks/` packs and its manifest is published once,
            // by the caller, as the base (create-only). Nothing to commit; the in-memory manifest is the truth the caller reads.
            if self.inner.chunk_packs.load(std::sync::atomic::Ordering::Acquire) {
                let epoch = volume_manifest.read().pack_epoch.0;
                self.inner.manifest_published_epoch.fetch_max(epoch, Ordering::AcqRel);
                return Ok(None);
            }
            return Err(self.unheld(CacheError::NoHead));
        };
        // Mutant `mut_hop_snapshot_before_head`: a cut's flush commits nothing; the cut commits after its snapshot lands.
        if cfg!(feature = "mut_hop_snapshot_before_head") && DEFER_HEAD_COMMIT.load(Ordering::SeqCst) {
            return Ok(None);
        }
        // A commit of this writer that landed unanswered named its packs: they are committed, not to be named again at a slot it passed.
        let held = crate::block::fence::compose_token(
            *self.inner.current_generation.lock(),
            *self.inner.current_lease_revision.lock(),
        );
        let (head, body) = handle.settled(held).await.map_err(|e| CacheError::ContentStore(e.into()))?;
        let passed = volume_manifest.read().unnamed().iter().any(|r| matches!(r, crate::block::pack_ref::PackRef::Vol { seq, .. } if *seq <= head.published));
        if passed && let Ok(stored) = crate::block::volume_manifest::VolumeManifest::deserialize(&body.manifest) {
            let committed: Vec<_> = stored.all_pack_ids().into_iter().map(|(_, r)| r).collect();
            volume_manifest.write().named(&committed);
        }
        // The collector's publish ticket: taken before the manifest is serialized (it takes the markers of every pack uploaded so far), ended once
        // the manifest is in the store, which removes the markers of the packs it names; a publish that fails drops the ticket and the markers
        // stay (`ContentStore::begin_publish`, theorem G).
        let ticket = content_store.begin_publish();
        let (bytes, epoch, named, unnamed) = {
            let vm = volume_manifest.read();
            (vm.serialize()?, vm.pack_epoch.0, vm.all_pack_ids(), vm.unnamed().to_vec())
        };
        let ahead_of_disk = self.inner.published_ahead.load(Ordering::Acquire);
        let keys = crate::head::new_pack_keys(&self.inner.export_name, &head, unnamed.iter());
        match handle.commit(crate::head::Commit { manifest: bytes.into(), held, cut, keys, ahead_of_disk }).await {
            Ok(done) => {
                self.inner.staged_keys.lock().clear();
                volume_manifest.write().named(&unnamed);
                self.inner.manifest_published_epoch.fetch_max(epoch, Ordering::AcqRel);
                // Every commit is one slot (`published' = published + 1`): the next pack is named after it, under the token the head holds.
                *self.inner.pack_slot.lock() = Some(crate::block::pack_ref::PackSlot { inc: head.inc, published: done.published, tok: done.tok });
                content_store.end_publish(ticket, &named).await;
                Ok(Some(done))
            }
            // The packs cannot be named over the head the writer holds (`Error::SlotLost`: one foreign commit on the attach version, or the token or
            // the slot moved since they were named): rebuild from that head and re-stage (s4.3).
            Err(crate::head::Error::SlotLost(stored)) => Err(self.restage_after_slot_lost(volume_manifest, &stored)),
            Err(e) => Err(CacheError::ContentStore(e.into())),
        }
    }

    /// `SlotLost` (s4.3): rebuild the in-memory manifest from the head the writer holds (after a foreign commit it carries the dead predecessor's
    /// last flush, whose acknowledged writes are kept), name the next pack at the slot after it, and re-stage exactly the blocks
    /// `manifest_publish::restage_plan` returns: the failed pass gives those back to the flush (`flush_dirty_inner` requeues the plan, nothing
    /// else) and the next pass uploads them at the new slot. Every block this writer holds that is not Clean is on the SSD (`manifest_cover`:
    /// eviction needs the stored head to name the block), so none is lost. A block's key is the pack its data was last uploaded in and no commit
    /// has named (`staged_keys`); one the stored head names is durable and is not re-staged.
    ///
    /// Returns the error the failed commit ends in: [`CacheError::SlotLost`] with the plan, or, when the stored head cannot be read as a
    /// manifest, [`CacheError::SlotLostUnreadable`] with the writer fenced (the head handle has adopted it and the manifest is not rebuilt).
    fn restage_after_slot_lost(
        &self,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        stored: &crate::head::Read,
    ) -> CacheError {
        use crate::block::block_map::SparseBlockState;
        use glidefs_kernels::manifest_publish::{BlockState, LocalBlock, restage_plan};
        // The rebuilt manifest drops this writer's staged packs, so it no longer names what they held; a head already marked stays marked.
        self.inner.published_ahead.store(false, std::sync::atomic::Ordering::Release);
        let stored_vm = match crate::block::volume_manifest::VolumeManifest::deserialize(&stored.body.manifest) {
            Ok(vm) => vm,
            Err(e) => {
                self.inner.fenced.store(true, std::sync::atomic::Ordering::Release);
                crate::block::content_store::count_slot_lost_unreadable();
                tracing::error!(export = %self.inner.export_name, error = %e, "SlotLost: the stored head's manifest is unreadable; the writer is fenced");
                return CacheError::SlotLostUnreadable(e.to_string());
            }
        };
        let mut stored_keys: Vec<u128> = stored_vm.all_pack_ids().iter().map(|(_, r)| r.cache_key()).collect();
        stored_keys.sort_unstable();
        stored_keys.dedup();
        let local: Vec<LocalBlock> = {
            let staged = self.inner.staged_keys.lock();
            let mk = |b: usize, state| LocalBlock { block: b as u64, state, key: staged.get(&b).copied() };
            self.inner
                .state_map
                .iter_with_state(SparseBlockState::DIRTY)
                .map(|b| mk(b, BlockState::Dirty))
                .chain(self.inner.state_map.iter_with_state(SparseBlockState::SYNCING).map(|b| mk(b, BlockState::Syncing)))
                .collect()
        };
        let restage = restage_plan(&stored_keys, &local);
        let head = stored.head();
        *volume_manifest.write() = stored_vm;
        *self.inner.pack_slot.lock() = Some(crate::block::pack_ref::PackSlot { inc: head.inc, published: head.published, tok: head.tok });
        warn!(
            export = %self.inner.export_name,
            published = head.published,
            restaged = restage.len(),
            tok = head.tok,
            "packs named before the head or the token moved cannot be named: rebuilt the manifest from the head, their blocks are re-staged"
        );
        CacheError::SlotLost { restage }
    }

    /// Whether the in-memory manifest names packs the stored one does not (a flush appended them and its PUT failed, or a compaction replaced
    /// packs and its sync has not landed).
    pub(crate) fn manifest_ahead(
        &self,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
    ) -> bool {
        volume_manifest.read().pack_epoch.0 > self.inner.manifest_published_epoch.load(Ordering::Acquire)
    }

    /// A manifest publish that was fenced is the terminal [`CacheError::Fenced`] (latching `fenced`: the write path rejects further guest
    /// writes); any other error passes through.
    pub(super) fn publish_error(&self, e: crate::block::content_store::ContentStoreError) -> CacheError {
        match e {
            crate::block::content_store::ContentStoreError::ManifestFenced { generation, lease_revision } => {
                let held = *self.inner.current_generation.lock();
                let held_lease = *self.inner.current_lease_revision.lock();
                self.latch_fenced_by_newer_owner();
                warn!(
                    export = %self.inner.export_name,
                    held,
                    held_lease,
                    superseded_by = generation,
                    superseded_by_lease = lease_revision,
                    "manifest sync FENCED: volume taken by a newer token"
                );
                CacheError::Fenced { held, held_lease, superseded_by: generation, superseded_by_lease: lease_revision, newer_owner: true }
            }
            // Another writer's version stands, the manifest was purged, the backend names no version, or every rebase was refused: this writer's
            // writes can never commit (`manifest_publish::on_conflict`: Conflict, Gone; `publish_mode`: Refuse; `Failure::Raced`). Each ends the
            // scheduler, so the kernel (`latches_fence`) latches `fenced` and the write path stops acking them (NEW-5: they were acked and never
            // flushed while the scheduler had stopped); re-attaching reads the current version.
            e if e.publish_failure().is_some_and(glidefs_kernels::manifest_publish::latches_fence) => {
                self.inner.fenced.store(true, std::sync::atomic::Ordering::Release);
                warn!(export = %self.inner.export_name, error = %e, "manifest publish refused: writes fenced");
                e.into()
            }
            e => e.into(),
        }
    }

    /// Replay any WAL entries newer than the current sequence number and
    /// apply them to the in-memory state map.
    ///
    /// **Critical for graceful handoff correctness.** The successor's
    /// `WriteCache::open` runs during WARMING, before the predecessor's
    /// `freeze_all()`. Writes that arrive at the predecessor between
    /// WARMING and FREEZE get fsync'd to the WAL on disk but the
    /// successor's already-open state map doesn't know about them. After
    /// the predecessor's PREDS_DEAD message, the successor must call
    /// this to pick up the tail of new WAL entries.
    ///
    /// Returns the number of entries replayed.
    pub fn replay_wal_tail(&self) -> Result<usize, super::CacheError> {
        use crate::block::block_map::SparseBlockState;
        use crate::block::wal::Wal;

        let min_seq = self.inner.sequence.current();
        let wal_path = self.inner.config.wal_path();
        let entries = Wal::replay_settled(&wal_path, min_seq).map_err(|e| {
            super::CacheError::Io(std::io::Error::other(format!(
                "WAL tail replay failed: {e}"
            )))
        })?;

        if entries.is_empty() {
            return Ok(0);
        }

        let num_blocks = self.inner.num_blocks;
        let mut max_seq = min_seq;
        for entry in &entries {
            let idx = entry.block_index as usize;
            max_seq = max_seq.max(entry.sequence);
            if idx >= num_blocks {
                continue;
            }
            let old = self.inner.state_map.get(idx);
            if old != SparseBlockState::DIRTY {
                // To DIRTY from whatever the block is (a restart-time replay: no CLEAN is made on the way).
                let current = self.inner.state_map.get(idx);
                if current != SparseBlockState::DIRTY
                    && self
                        .inner
                        .state_map
                        .cas(idx, current, SparseBlockState::DIRTY)
                        .is_ok()
                    {
                        // From the phase the CAS saw: a SYNCING block the replay makes DIRTY leaves the syncing counter too.
                        self.inner.count_move(current, SparseBlockState::DIRTY);
                    }
            }
        }

        // Bump the sequence counter past the new max so future writes
        // get monotonically-increasing sequence numbers.
        if max_seq > self.inner.sequence.current() {
            self.inner.sequence.advance_to(max_seq);
        }

        tracing::info!(
            replayed = entries.len(),
            min_seq,
            max_seq,
            "WriteCache: tail-replayed WAL entries after handoff"
        );

        Ok(entries.len())
    }

    /// Post-takeover recovery for a flushing file the predecessor was
    /// using when handoff started.
    ///
    /// In passive mode (handoff successor WARMING), `WriteCache::open`
    /// detects the flushing file but defers recovery — it can't safely
    /// touch the file or the active data file while the predecessor is
    /// still uploading. After PREDS_DEAD, the predecessor is gone and
    /// we can finish the work safely:
    ///
    /// - **Flushing file still present**: the same copy-back a cold open runs
    ///   (`init::copy_back_flushing`), over the `.meta` and WAL on disk, and
    ///   the state map is replaced by what it settles. A failure (no
    ///   rotation boundary, an unreadable file) fails the takeover.
    /// - **Flushing file gone**: predecessor finished its flush before
    ///   exiting. Blocks are CLEAN in S3 and registered in the manifest.
    ///   Our state_map (loaded at WARMING-time open) still says SYNCING.
    ///   Transition SYNCING→NOT_PRESENT so subsequent reads fall back
    ///   to S3 — the predecessor's foyer entries are gone with its
    ///   process, but S3 is durable.
    ///
    /// Returns the number of blocks acted on (recovered + invalidated).
    pub fn recover_pending_flush_file(&self) -> Result<usize, super::CacheError> {
        use crate::block::block_map::SparseBlockState;
        use std::os::unix::fs::FileExt;

        let flushing_path = self.inner.config.flushing_path();
        let block_size = self.inner.config.block_size;
        let device_size = self.inner.config.device_size;

        let syncing_blocks: Vec<usize> = self
            .inner
            .state_map
            .iter_present()
            .filter(|&(_, state)| state == SparseBlockState::SYNCING)
            .map(|(idx, _)| idx)
            .collect();

        // A stat that fails is an error (the takeover fails), never "the predecessor finished".
        let flushing_exists = flushing_path.try_exists()?;
        if syncing_blocks.is_empty() && !flushing_exists {
            return Ok(0);
        }

        if !flushing_exists {
            // The file's absence says nothing by itself: the predecessor either finished its flush (it evicted these blocks and checkpointed
            // the eviction before unlinking: `flushing_file::unlink_verdict`) or gave them back after a failed one (their bytes are in the
            // active file and the `.meta` still lists them). The `.meta` on disk, read now, tells which (`flushing_file::absent_flushing`).
            let (on_disk, _, _) = super::inner::CacheInner::load_metadata(&self.inner.config)?;
            let mut evicted = 0usize;
            let drained = self.inner.drain();
            for idx in &syncing_blocks {
                use glidefs_kernels::flushing_file::{Absent, absent_flushing};
                let verdict = absent_flushing(crate::block::block_map::phase_of_raw(on_disk.get(*idx)));
                // `covered`: the eviction is in the `.meta`, so the manifest in the store names the block (`flush_kernel::step`).
                if self.inner.evict_synced(&drained, *idx, matches!(verdict, Absent::ToNotPresent)) {
                    evicted += 1;
                } else if matches!(verdict, Absent::ToDirty) {
                    self.inner.hand_back(&drained, [*idx]);
                }
            }
            tracing::info!(
                evicted,
                requeued = syncing_blocks.len() - evicted,
                "post-takeover recovery: flushing file gone; SYNCING blocks the .meta shows evicted → NOT_PRESENT, the rest → DIRTY"
            );
            return Ok(syncing_blocks.len());
        }

        // Predecessor left the flushing file. The successor's map was loaded at WARMING and may predate the rotation or an eviction, so
        // nothing is decided from it: the same copy-back as a cold open, over the `.meta` and the WAL as they are now.
        let (on_disk, meta_seq, rotation_seq) = super::inner::CacheInner::load_metadata(&self.inner.config)?;
        let meta_phases: std::collections::HashMap<usize, u8> = on_disk.iter_present().collect();
        let floor = glidefs_kernels::durability::replay_floor(meta_seq, rotation_seq);
        // Refuses a WAL with a corrupt record, as a cold open does.
        let wal = crate::block::wal::Wal::replay_settled(&self.inner.config.wal_path(), floor)?;
        if meta_seq > self.inner.sequence.current() {
            self.inner.sequence.advance_to(meta_seq);
        }
        let plan = super::inner::copy_back_plan(self.inner.sequence.current())?;
        let (settled, recovered) = super::init::copy_back_flushing(
            &self.inner.config,
            &meta_phases,
            meta_seq,
            rotation_seq,
            &wal,
            &self.inner.for_sync(),
            &plan,
            &self.inner.local_sync,
        )?;
        self.inner.copied_epoch.fetch_add(recovered as u64, Ordering::AcqRel);
        // The map becomes what a cold open would hold: a block left DIRTY by the WARMING load but evicted since would otherwise be flushed
        // from an empty slot.
        let live: Vec<usize> = self.inner.state_map.iter_present().map(|(idx, _)| idx).collect();
        for idx in live.into_iter().chain(settled.keys().copied()) {
            let current = self.inner.state_map.get(idx);
            let target = settled.get(&idx).copied().unwrap_or(SparseBlockState::NOT_PRESENT);
            if current != target && self.inner.state_map.cas(idx, current, target).is_ok() {
                self.inner.count_move(current, target);
            }
        }
        tracing::info!(
            recovered,
            "post-takeover recovery: predecessor exited mid-flush; copied flushing→active"
        );
        Ok(recovered)
    }

    /// Get the device size.
    #[allow(dead_code)]
    pub fn device_size(&self) -> u64 {
        self.inner.config.device_size
    }

    /// Get the block size.
    pub fn block_size(&self) -> usize {
        self.inner.config.block_size
    }

    /// Check if a block is present on local SSD.
    #[inline]
    pub fn is_block_present(&self, block_idx: usize) -> bool {
        self.inner.is_present(block_idx)
    }

    /// Claim a NOT_PRESENT block for MATERIALIZATION (S3 backfill), holding
    /// the block's promote claim until the returned guard drops.
    ///
    /// Returns `None` if the block is already present (or another promoter/
    /// materializer holds the promote claim — caller re-checks/waits, same
    /// as a lost [`try_claim_block`]). On `Some`, the block is CLEAN and the
    /// promote claim is HELD: `promote_syncing_blocks` treats CLEAN with a
    /// held claim as "materialization in flight" and parks instead of
    /// breaking — so a concurrent sub-block writer can neither slice-write
    /// an unmaterialized block nor have the materializer's full-block
    /// pwrite land over its committed data. CLEAN with a FREE claim is safe
    /// to proceed past: it is either a zero-prior block (remainder is
    /// legitimately sparse zeros) or a full-block writer's claim (its own
    /// guest write covers every byte).
    ///
    /// Drop order: finish the data write (`cache.write` → DIRTY) BEFORE
    /// dropping the guard, so waiters re-check and observe DIRTY.
    ///
    /// The claim carries a [`ClaimToken`](super::inner::ClaimToken) identity:
    /// `CLEAN` alone does not prove the block is still the one that was
    /// claimed (see [`MaterializationClaim::is_valid`]), so the commit
    /// ([`WriteCache::write_materialized`]) takes the guard, not a bare index.
    pub fn claim_block_for_materialization(
        &self,
        block_idx: usize,
        claims: &mut super::claim::ClaimSet,
    ) -> Option<MaterializationClaim<'_>> {
        // The CLEAN goes into `claims`, which gives it back (owner-checked) if the write that holds it ends
        // without committing, whatever happens to this guard.
        let token = claims.claim_materialization(block_idx)?;
        let claim = MaterializationClaim {
            cache_inner: &self.inner,
            block_idx,
            token,
            phase: std::sync::atomic::AtomicU8::new(MaterializationClaim::phase_u8(glidefs_kernels::preimage::Aph::Idle)),
        };
        // The claim is the first step of a materialization (`preimage::mat_step`).
        claim.advance(glidefs_kernels::preimage::MEv::Claim).ok()?;
        Some(claim)
    }

    /// Test helper: a materialization claim whose CLEAN is never given back.
    #[cfg(test)]
    pub(crate) fn claim_block_for_materialization_leaked(&self, block_idx: usize) -> Option<MaterializationClaim<'_>> {
        let mut claims = self.claim_set();
        let claim = self.claim_block_for_materialization(block_idx, &mut claims);
        std::mem::forget(claims);
        claim
    }
}

/// RAII guard for a block claimed for S3 materialization — holds the block's
/// promote claim from [`WriteCache::claim_block_for_materialization`] until
/// drop. See that method for the protocol.
pub struct MaterializationClaim<'a> {
    pub(super) cache_inner: &'a super::inner::CacheInner,
    pub(super) block_idx: usize,
    pub(super) token: super::inner::ClaimToken,
    /// Where the materialization is (`glidefs_kernels::preimage::Aph`); every transition is `preimage::mat_step`.
    phase: std::sync::atomic::AtomicU8,
}

impl MaterializationClaim<'_> {
    fn phase_u8(p: glidefs_kernels::preimage::Aph) -> u8 {
        use glidefs_kernels::preimage::Aph;
        match p {
            Aph::Idle => 0,
            Aph::Claimed => 1,
            Aph::Fetched => 2,
            Aph::Ready => 3,
            _ => 4,
        }
    }

    fn phase_of(v: u8) -> glidefs_kernels::preimage::Aph {
        use glidefs_kernels::preimage::Aph;
        match v {
            0 => Aph::Idle,
            1 => Aph::Claimed,
            2 => Aph::Fetched,
            3 => Aph::Ready,
            _ => Aph::Landed,
        }
    }

    /// Take step `e` of the materialization: the kernel's table says whether it is next (`preimage::mat_step`: claim, then fetch under the
    /// claim, then land); an out-of-order step is refused and changes nothing.
    pub(super) fn advance(&self, e: glidefs_kernels::preimage::MEv) -> Result<(), CacheError> {
        use std::sync::atomic::Ordering::AcqRel;
        let cur = self.phase.load(std::sync::atomic::Ordering::Acquire);
        let Some(next) = glidefs_kernels::preimage::mat_step(Self::phase_of(cur), e) else {
            return Err(CacheError::MaterializationOrder);
        };
        self.phase.compare_exchange(cur, Self::phase_u8(next), AcqRel, std::sync::atomic::Ordering::Acquire).map(|_| ()).map_err(|_| CacheError::MaterializationOrder)
    }

    /// Test-only: put the claim in `p`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_phase_for_test(&self, p: glidefs_kernels::preimage::Aph) {
        self.phase.store(Self::phase_u8(p), std::sync::atomic::Ordering::Release);
    }

    /// The block this claim owns.
    #[inline]
    pub fn block_idx(&self) -> usize {
        self.block_idx
    }

    /// Is this still the live claim on the block?
    ///
    /// A materialization claim is held across an S3 fetch, so `CLEAN` on its
    /// own is not proof of ownership: the block can be stolen (CLEAN→DIRTY),
    /// uploaded + evicted by a flush (→SYNCING→NOT_PRESENT) and re-claimed by
    /// a later writer — landing back on CLEAN with someone else's data
    /// pending. Committing the fetched pre-image then rolls that later,
    /// already-durable write back to the S3 image. The token distinguishes
    /// the two: any bypassing `NOT_PRESENT → CLEAN` (the ublk ZC `pre_write`)
    /// invalidates the live claim before flipping the state.
    ///
    /// Must be evaluated in the same critical section as the state check —
    /// `write_materialized` does both under the `data_file` write lock.
    #[inline]
    pub fn is_valid(&self) -> bool {
        self.cache_inner
            .promote_claim
            .is_valid(self.block_idx, self.token)
    }

    /// Revert this claim (CAS CLEAN → NOT_PRESENT) for the backfill error
    /// path: a claimed block whose S3 fetch failed must not stay CLEAN —
    /// sibling writers park on the CLEAN-wait expecting a CLEAN→DIRTY
    /// transition that would never come.
    ///
    /// No-op if the claim is no longer ours: the CLEAN we would revert is
    /// then a *later* writer's claim, and knocking it back to NOT_PRESENT
    /// would strand that writer's in-flight data write on an unclaimed block.
    /// Returns true if this call performed the transition.
    pub fn unclaim(&self) -> bool {
        use crate::block::block_map::SparseBlockState;
        self.cache_inner
            .promote_claim
            .if_valid(self.block_idx, self.token, || {
                self.cache_inner
                    .state_map
                    .cas(self.block_idx, SparseBlockState::CLEAN, SparseBlockState::NOT_PRESENT)
                    .is_ok()
            })
            .unwrap_or(false)
    }
}

impl Drop for MaterializationClaim<'_> {
    fn drop(&mut self) {
        self.cache_inner
            .promote_claim
            .release_token(self.block_idx, self.token);
    }
}

impl WriteCache<Active> {

    /// Get the block state as a typed value.
    #[inline]
    pub fn block_state(&self, block_idx: usize) -> crate::block::block_map::BlockState {
        crate::block::block_map::BlockState::from_raw(self.inner.state_map.get(block_idx))
    }

    /// Save metadata to disk.
    #[allow(dead_code)]
    pub fn save_metadata(&self) -> Result<(), CacheError> {
        self.inner.save_metadata()
    }

    /// Graceful shutdown: save metadata and transition to Draining.
    ///
    /// The flush scheduler is responsible for ensuring dirty blocks are
    /// flushed to S3 before shutdown. This method only persists local metadata
    /// and transitions the cache state.
    #[instrument(skip(self))]
    pub async fn shutdown(self) -> Result<WriteCache<Draining>, CacheError> {
        info!("starting graceful shutdown");

        // Save final metadata. A cache whose local sync failed saves none: what is on the disk is what the next open recovers from.
        if !self.inner.local_sync.failed() {
            self.inner.save_metadata()?;
        }
        info!("shutdown complete");

        Ok(WriteCache {
            inner: self.inner,
            _state: PhantomData,
        })
    }

    /// Persist block states and truncate WAL.
    ///
    /// Runs on a blocking thread via `spawn_blocking` to avoid blocking
    /// the Tokio runtime with `sync_all()` + `rename()` syscalls.
    ///
    /// Independent of S3 — keeps the WAL bounded in demand-driven mode
    /// where S3 flushes may be infrequent. Should run every ~5s when
    /// there are dirty blocks.
    ///
    /// Takes `flush_lock`: a checkpoint never runs while a flush rotates, uploads or evicts, so its snapshot is taken between a flush's
    /// steps and the model's atomic Checkpoint step (`durability::Vol`) is the code's. It may run while the blocks of a flush that stopped for an
    /// attach wait SYNCING in the flushing file: it names them so, as one after a failed copy back does. A flush that checkpoints itself calls
    /// [`checkpoint_locked`](Self::checkpoint_locked).
    pub async fn checkpoint(&self) -> Result<(), CacheError> {
        let _flush_guard = self.inner.flush_lock.lock().await;
        self.checkpoint_locked().await
    }

    /// The checkpoint, for a caller that already holds `flush_lock` (a flush or a manifest sync).
    pub(crate) async fn checkpoint_locked(&self) -> Result<(), CacheError> {
        let inner = Arc::clone(&self.inner);
        crate::task::spawn_blocking_named("checkpoint", move || {
            // One checkpoint at a time, snapshot through truncate (see `ckpt_lock`).
            let _ck = inner.ckpt_lock.lock();
            let handoff_active = || {
                super::inner::HandoffPhase::from_u8(
                    inner.handoff_phase.load(std::sync::atomic::Ordering::Acquire),
                )
                .is_active()
            };
            // Skip the WAL truncate during the handoff freeze window —
            // the successor's `replay_wal_tail` reads the same WAL
            // the predecessor was appending into. If we truncate
            // here while the successor is in WARMING/CUTOVER, any
            // entry the predecessor has acked since the successor's
            // WARMING-time open vanishes from the WAL.
            use glidefs_kernels::durability::{Ckpt, checkpoint_verdict};
            // One verdict for every path: truncate only when the snapshot is durable (its rename covered by a directory fsync), nothing
            // was appended since it, and no handoff is in progress.
            let verdict = |rename_epoch: u64, covered_seq: u64| {
                checkpoint_verdict(
                    true,
                    rename_epoch,
                    inner.dir_synced_epoch.load(std::sync::atomic::Ordering::Acquire),
                    inner.sequence.current() == covered_seq,
                    handoff_active(),
                    inner.local_sync.failed(),
                )
            };
            let not_durable = |rename_epoch: u64| {
                inner.dir_synced_epoch.load(std::sync::atomic::Ordering::Acquire) < rename_epoch
            };
            if handoff_active() {
                // The predecessor saves the block-state metadata file: it is the canonical record of what's PRESENT/DIRTY/SYNCING. A successor
                // writes none until it serves (see `finish_recovery`). The WAL stays (the successor's `replay_wal_tail` reads it).
                if !super::inner::successor_passive() {
                    inner.save_block_states()?;
                }
                debug!("checkpoint: skipping WAL truncate (handoff in progress)");
                return Ok(());
            }

            // After CKPT_MAX_SKIPS skipped checkpoints, hold the WAL guard across the snapshot: appends wait one metadata fsync, and the
            // WAL stays bounded.
            if inner.ckpt_skips.load(std::sync::atomic::Ordering::Relaxed) >= super::inner::CKPT_MAX_SKIPS {
                // Appends are excluded for the whole closure, so the WAL's length is the same before and after the snapshot.
                let state = std::cell::Cell::new((0u64, false));
                // The data file first, then the WAL guard: the order every writer takes them in. The other way round, a rotation or materialization
                // queued for the data file waits on writers that wait on this guard, and this waits behind it.
                let df = inner.for_sync();
                inner.wal.exclusive_then_truncate(
                    || {
                        let before = inner.wal.len()?;
                        let (_, rename_epoch) = inner.save_block_states_with(Some(&df)).map_err(std::io::Error::other)?;
                        state.set((rename_epoch, inner.wal.len()? == before));
                        Ok(())
                    },
                    || {
                        let (rename_epoch, quiet) = state.get();
                        checkpoint_verdict(
                            true,
                            rename_epoch,
                            inner.dir_synced_epoch.load(std::sync::atomic::Ordering::Acquire),
                            quiet,
                            handoff_active(),
                            inner.local_sync.failed(),
                        ) == Ckpt::Truncate
                    },
                )?;
                drop(df);
                if not_durable(state.get().0) {
                    return Err(CacheError::Io(std::io::Error::other(
                        "checkpoint: metadata rename not durable (directory fsync failed); WAL kept",
                    )));
                }
                inner.ckpt_skips.store(0, std::sync::atomic::Ordering::Relaxed);
                debug!("checkpoint complete (exclusive)");
                return Ok(());
            }

            let (covered_seq, rename_epoch) = inner.save_block_states()?;

            #[cfg(feature = "test-utils")]
            inner.sync_gate(super::inner::FlushStep::CheckpointAfterSnapshot);

            let truncated = inner
                .wal
                .truncate_if(|| verdict(rename_epoch, covered_seq) == Ckpt::Truncate)?;
            if truncated {
                inner.ckpt_skips.store(0, std::sync::atomic::Ordering::Relaxed);
                debug!("checkpoint complete");
            } else if not_durable(rename_epoch) {
                return Err(CacheError::Io(std::io::Error::other(
                    "checkpoint: metadata rename not durable (directory fsync failed); WAL kept",
                )));
            } else {
                inner.ckpt_skips.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                debug!(covered_seq, "checkpoint: WAL kept, a block was dirtied during the snapshot");
            }
            Ok(())
        })
        .await
        .map_err(|e| CacheError::Io(std::io::Error::other(e)))?
    }

    /// Reference to the per-export flush serialization lock.
    ///
    /// The flush_scheduler must acquire this lock around the
    /// `flush_packs` + `sync_manifest` sequence to prevent concurrent
    /// manifest uploads from racing with `flush_to_s3` (drain path).
    pub(crate) fn flush_lock(&self) -> &crate::block::cut_hold::CutLock {
        &self.inner.flush_lock
    }

    /// Get a clone of the inner Arc for sharing with the sync worker.
    #[allow(dead_code)]
    pub(crate) fn inner(&self) -> Arc<CacheInner> {
        Arc::clone(&self.inner)
    }

    /// Test-only: fire a flush gate if sync points are attached.
    #[cfg(feature = "test-utils")]
    async fn flush_gate(&self, step: super::inner::FlushStep, count: usize) {
        let sp = self.inner.flush_sync.lock().clone();
        if let Some(sp) = sp {
            sp.gate(step, count).await;
        }
    }

    /// Test-only: rotate without flushing. Leaves a flushing file on disk,
    /// which blocks flush_dirty_inner until checkpoint() deletes it.
    #[cfg(feature = "test-utils")]
    pub fn test_rotate_and_snapshot(&self) -> Result<Vec<usize>, CacheError> {
        self.rotate_and_snapshot()
    }

    /// Test-only: expose inner for direct state manipulation in tests.
    #[cfg(feature = "test-utils")]
    pub fn test_inner(&self) -> Arc<CacheInner> {
        self.inner()
    }

    /// Test-only: try CAS SYNCING→NOT_PRESENT for a specific block.
    #[cfg(feature = "test-utils")]
    pub fn transition_syncing_to_not_present(&self, block_idx: usize) -> bool {
        self.inner.transition_syncing_to_not_present(block_idx)
    }

    /// Test-only: the disk has no room left, or has some again.
    #[cfg(test)]
    pub(crate) fn fill_disk(&self, full: bool) {
        self.inner.disk_full.store(full, std::sync::atomic::Ordering::Release);
    }

    /// Test-only: punching the active file fails, or works again.
    #[cfg(test)]
    pub(crate) fn fail_punches(&self, fail: bool) {
        self.inner.punch_fault.store(fail, std::sync::atomic::Ordering::Release);
    }

    /// Test-only: attach flush sync points.
    #[cfg(feature = "test-utils")]
    pub fn set_flush_sync(&self, sp: std::sync::Arc<super::inner::FlushSyncPoints>) {
        *self.inner.flush_sync.lock() = Some(sp);
    }

    /// Test-only: attach promote sync points.
    #[cfg(feature = "test-utils")]
    pub fn set_promote_sync(&self, sp: std::sync::Arc<super::inner::PromoteSyncPoints>) {
        *self.inner.promote_sync.lock() = Some(sp);
    }

    /// Test-only: attach read sync points.
    #[cfg(feature = "test-utils")]
    pub fn set_read_sync(&self, sp: std::sync::Arc<super::inner::ReadSyncPoints>) {
        *self.inner.read_sync.lock() = Some(sp);
    }

    /// Rotate the data file for flush.
    ///
    /// 1. Rename active file -> flushing file
    /// 2. Create new sparse active file
    /// 3. Swap data_file RwLock (write-locked briefly)
    /// 4. Store old handle in flushing_file Mutex
    #[cfg_attr(feature = "test-utils", allow(dead_code))]
    pub(crate) fn rotate_data_file(&self) -> Result<(), CacheError> {
        self.rotate_data_file_inner(false).map(|_| ())
    }

    /// Snapshot dirty block indices AND rotate the data file atomically.
    ///
    /// Holds the data_file write lock across both operations so no concurrent
    /// writes can land between the snapshot and the file swap. This prevents
    /// a race where a block becomes dirty (with data in the new active file)
    /// after rotation but is picked up by the CAS scan — compute_flush_batch
    /// would read zeros from the flushing file for that block.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn rotate_and_snapshot(&self) -> Result<Vec<usize>, CacheError> {
        self.rotate_data_file_inner(true).map(|(claimed, _)| claimed)
    }

    /// Core rotation logic. If `snapshot` is true, captures dirty block
    /// indices under the write lock before swapping files.
    ///
    /// The critical section under the write lock covers: rename, new file
    /// creation, CAS DIRTY→SYNCING, handle swap, and flushing_file
    /// assignment. Dir fsync runs after the lock is released — it only
    /// makes the rename durable across power loss and does not affect
    /// correctness of concurrent I/O. If a crash occurs before dir fsync,
    /// the rename may be lost, but crash recovery handles the resulting
    /// state (no flushing file → SYNCING blocks converted to DIRTY).
    ///
    /// All DIRTY blocks are claimed (CAS DIRTY→SYNCING), and the CRC baselines of their bytes taken ([`drain_page_crcs`]).
    fn rotate_data_file_inner(&self, snapshot: bool) -> Result<(Vec<usize>, HashMap<usize, Box<[u32]>>), CacheError> {
        let active_path = self.inner.config.data_path();
        let flushing_path = self.inner.config.flushing_path();

        // A pending directory change is synced here, beside guest I/O: a directory fsync waits for the journal, which a busy disk makes slow. A
        // failure is not lost: the change stays pending, and the verdict below tries again and refuses the rotation.
        let pending = self.inner.dir_epoch.load(Ordering::Acquire);
        if pending > self.inner.dir_synced_epoch.load(Ordering::Acquire) {
            let _ = self.inner.sync_cache_dir(pending);
        }

        // === Single write lock: everything below is atomic w.r.t. I/O ===
        let mut data_file_guard = self.inner.drain();

        // The rename below replaces whatever is at the flushing path, and a flushing file is the only copy of a claimed block's bytes until the
        // store has them. Refuse here, before anything is written or flagged, whoever the caller is: the kernel's verdict over the handle and
        // the path, read under the data-file write lock (a flush holds `flush_lock`, and only a rotation makes the file).
        {
            use glidefs_kernels::flushing_file::{Presence, Rotate, rotate_verdict};
            // A stat that fails is an error, never "absent": the rename below would replace a flushing file that is there.
            let held = self.inner.flushing_file.lock().is_some() || flushing_path.try_exists()?;
            // A directory change not yet covered by a directory fsync (the unlink of the last flushing file, a rename) is synced before the
            // marker below is rewritten: a crash that loses the unlink would leave the old flushing file beside the new marker (finding F1).
            // The directory fsync runs under the lock only when the one above failed or a change came since; when it fails the rotation does not run:
            // counted and returned, and the next flush retries it before anything else.
            let dir_epoch = self.inner.dir_epoch.load(Ordering::Acquire);
            match rotate_verdict(
                if held { Presence::Present } else { Presence::Absent },
                dir_epoch,
                self.inner.dir_synced_epoch.load(Ordering::Acquire),
            ) {
                Rotate::Refuse => return Err(CacheError::FlushBlocked),
                Rotate::SyncDirFirst => {
                    if let Err(e) = self.inner.sync_cache_dir(dir_epoch) {
                        self.inner.rotation_dir_sync_failures.fetch_add(1, Ordering::Relaxed);
                        super::ROTATION_DIR_SYNC_FAILURES.fetch_add(1, Ordering::Relaxed);
                        warn!(error = %e, "directory fsync before a rotation failed: the rotation does not run, the next flush retries it");
                        return Err(CacheError::Io(e));
                    }
                }
                Rotate::Rotate => {}
            }
        }

        // Capture rotation_seq under the write lock: all writes with
        // sequence <= this value have completed their pwrite to the current
        // active file (which is about to become the flushing file). Used by
        // crash recovery to distinguish pre- vs post-rotation WAL entries.
        let rotation_seq = self.inner.sequence.current();
        // The boundary is durable BEFORE the rename: a crash after the rename finds it, and one before it finds no flushing file (so the marker is
        // ignored). Without it the boundary lives only in the `.meta`, which the next checkpoint writes, and recovery reads every write the WAL
        // lists as one made after the rotation: the flushing file's blocks come back as zeros (`flushing_file::recopy_verdict`).
        {
            use std::os::unix::fs::FileExt;
            self.inner
                .rotation_file
                .write_all_at(&crate::block::local_record::seal(&rotation_seq.to_le_bytes()), 0)
                .and_then(|()| self.inner.rotation_file.sync_data())?;
        }
        self.inner
            .rotation_seq
            .store(rotation_seq, Ordering::Release);

        // Signal flush rotation in progress. Under the lock so no reader
        // can observe flushing_active=true with stale file state.
        self.inner.flushing_active.store(true, Ordering::Release);

        // Rename active → flushing. The file handle in data_file_guard
        // still refers to the same inode (now at flushing_path).
        if let Err(e) = std::fs::rename(&active_path, &flushing_path) {
            // Nothing moved: the rotation never started. Leaving the flags set would block every later flush (`flushing_active` with no
            // flushing file) and persist a rotation sequence no flushing file belongs to.
            self.inner.flushing_active.store(false, Ordering::Release);
            self.inner.rotation_seq.store(0, Ordering::Release);
            return Err(CacheError::Io(e));
        }

        // Create new sparse active file. If this fails (e.g. inode
        // exhaustion), undo the rename and reset flags so future flush
        // cycles aren't permanently blocked.
        let new_file = match super::inner::SyncFile::create(&active_path, self.inner.config.device_size) {
            Ok(f) => f,
            Err(e) => {
                // Undo: rename flushing back to active. The data_file_guard
                // still holds the old fd (same inode), so I/O continues
                // against whatever path the inode lives at. Restoring the
                // original path keeps the on-disk state consistent.
                if let Err(undo_err) = std::fs::rename(&flushing_path, &active_path) {
                    // Both the new-active creation and the rollback rename failed.
                    // active_path no longer exists on disk; the export is in an
                    // unrecoverable state until it is removed and re-added.
                    error!(
                        original_error = %e,
                        undo_error = %undo_err,
                        "FATAL: rotation rollback rename failed — active cache file is gone, export must be removed and re-added"
                    );
                    self.inner.flushing_active.store(false, Ordering::Release);
                    self.inner.rotation_seq.store(0, Ordering::Release);
                    return Err(CacheError::Io(undo_err));
                }
                self.inner.flushing_active.store(false, Ordering::Release);
                self.inner.rotation_seq.store(0, Ordering::Release);
                return Err(CacheError::Io(e));
            }
        };

        // Snapshot dirty blocks: CAS DIRTY→SYNCING under the lock.
        let (claimed, crcs) = if snapshot {
            let mut claimed = Vec::new();
            for idx in self.inner.state_map.iter_with_state(SparseBlockState::DIRTY) {
                if self.inner.transition_dirty_to_syncing(idx) {
                    claimed.push(idx);
                }
            }
            (claimed, drain_page_crcs(&self.inner))
        } else {
            (Vec::new(), HashMap::new())
        };

        // The rename and the new file are directory changes, complete now: they are durable only once a directory fsync covers this count.
        let rotation_epoch = self.inner.dir_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        self.inner.rotated_synced.store(false, Ordering::Release);

        // Swap file handle: new active file goes into the RwLock.
        let old_file = data_file_guard.swap(new_file);

        // No block data copy needed. The flushing file preserves block data.

        // Set flushing_file before releasing the write lock.
        // Writers acquiring the read lock after rotation will see
        // flushing_active=true AND flushing_file=Some, so
        // promote_syncing_blocks works correctly.
        *self.inner.flushing_file.lock() = Some(Arc::new(old_file));

        drop(data_file_guard);
        // === Write lock released — concurrent I/O resumes ===

        // Best effort, outside the write lock (a dir fsync takes 1-5ms): a failure leaves the change pending, and every FLUSH retries it and
        // fails until it succeeds (`durability::flush_plan`), so no acknowledgement rests on an unsynced rotation.
        if let Err(e) = self.inner.sync_cache_dir(rotation_epoch) {
            warn!(error = %e, "dir fsync after rotation failed: every FLUSH retries it until it succeeds");
        }

        info!("rotated data file for flush");
        Ok((claimed, crcs))
    }

    /// Chunked flush: claim dirty blocks via CAS DIRTY→SYNCING, partition by
    /// chunk (128 MiB), per-chunk dedup/compress/upload as GLPK v3 packs,
    /// append pack_id to VolumeManifest, CAS SYNCING→NOT_PRESENT.
    ///
    /// Returns (stats, seq_cutpoint) on success.
    async fn flush_dirty_inner(
        &self,
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        clean_cache: Option<&Arc<dyn BlockCache>>,
    ) -> Result<(FlushStats, u64), CacheError> {
        // The one gate every flush path takes (the background `flush_packs`, and the snapshot / drain passes `flush_until_no_skips`): while a
        // handoff has the flush gate frozen or cut, no rotation runs and nothing is PUT.
        let _put = self.inner.flush_gate.enter().map_err(|_| CacheError::HandoffInProgress)?;
        self.resolve_head().await?;
        // First what a flush that stopped for an attach left claimed; then the cycle below, which every caller counts on for the blocks dirtied since.
        let resumed = self.resume_kept_claims(content_store, pack_index_cache, volume_manifest, clean_cache).await?;
        let (mut stats, seq_cutpoint) = self.flush_cycle(content_store, pack_index_cache, volume_manifest, clean_cache).await?;
        if let Some(resumed) = resumed {
            stats.add(resumed);
        }
        Ok((stats, seq_cutpoint))
    }

    /// Upload the blocks a flush that stopped for an attach left SYNCING, from the flushing file they are in: no rotation, no copy
    /// (`flushing_file::held_claims`). One written since has gone back to DIRTY and is left to the next rotation. `None`: nothing was kept.
    async fn resume_kept_claims(
        &self,
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        clean_cache: Option<&Arc<dyn BlockCache>>,
    ) -> Result<Option<FlushStats>, CacheError> {
        use glidefs_kernels::flushing_file::{Held, held_claims};
        let kept = self.inner.kept_baselines.lock().take();
        let (Held::Resume, Some(crcs)) = (held_claims(kept.is_some()), kept) else { return Ok(None) };
        let claimed: Vec<usize> = self.inner.state_map.iter_with_state(crate::block::block_map::SparseBlockState::SYNCING).collect();
        if claimed.is_empty() {
            return Ok(None);
        }
        info!(blocks = claimed.len(), "taking up the flush an attach stopped");
        self.upload_claimed(&claimed, content_store, pack_index_cache, volume_manifest, clean_cache, crcs).await.map(Some)
    }

    /// One flush of what is dirty: rotate, upload, publish, evict.
    async fn flush_cycle(
        &self,
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        clean_cache: Option<&Arc<dyn BlockCache>>,
    ) -> Result<(FlushStats, u64), CacheError> {
        let seq_cutpoint = self.inner.sequence.current();
        if glidefs_kernels::durability::nothing_to_flush(self.local_sync_failed(), self.dirty_block_count(), self.syncing_block_count()) {
            return Ok((FlushStats::default(), seq_cutpoint));
        }

        // Guard: if a flushing file exists on disk from a previous flush whose
        // manifest hasn't been synced + checkpointed yet, skip this flush cycle.
        // Rotation would rename active → flushing, overwriting the old flushing
        // file and destroying the crash-safety net for the previous flush's
        // blocks. The scheduler retries manifest sync on the checkpoint timer;
        // once that succeeds and checkpoint deletes the flushing file, the next
        // flush cycle can proceed.
        //
        // Callers receive FlushStats::default() (packs_uploaded=0) — this is
        // indistinguishable from "no dirty blocks existed". The flush scheduler
        // handles this via retry; direct callers of flush_to_s3 must not assume
        // packs_uploaded>0 implies all dirty blocks were flushed.
        if self.inner.config.flushing_path().try_exists()? {
            // A flushing file on disk is the way back for a block a flush claimed (SYNCING: its bytes are only there) and for an eviction
            // the `.meta` on disk does not yet show. It goes only when the kernel says nothing needs it (`flushing_file::unlink_verdict`):
            // no block is SYNCING and every eviction is in the `.meta`. Rotation would rename the active file over it, so a flush that
            // cannot retire it flushes nothing this cycle.
            let mut verdict = self.retire_flushing_file().await.map_err(|e| {
                warn!(error = %e, "flushing file exists but cannot be removed — flush blocked");
                e
            });
            if matches!(verdict, Ok(glidefs_kernels::flushing_file::Unlink::KeepUncheckpointed)) {
                // An eviction is not in the `.meta` yet (the checkpoint after it failed): retry it, then ask again.
                match self.checkpoint_locked().await {
                    Ok(()) => verdict = self.retire_flushing_file().await.map_err(|e| {
                        warn!(error = %e, "flushing file exists but cannot be removed — flush blocked");
                        e
                    }),
                    Err(e) => warn!(error = %e, "checkpoint retry failed; the flushing file stays"),
                }
            }
            match verdict {
                Err(_) => {
                    return Ok((FlushStats { rotation_blocked: true, ..FlushStats::default() }, seq_cutpoint));
                }
                Ok(glidefs_kernels::flushing_file::Unlink::Unlink) => {
                    info!("removed the flushing file nothing needs");
                }
                Ok(glidefs_kernels::flushing_file::Unlink::KeepUncheckpointed | glidefs_kernels::flushing_file::Unlink::KeepUnsynced) => {
                    debug!("flush: flushing file still exists (an eviction is not in the .meta yet, or a copy is not synced), skipping");
                    return Ok((FlushStats { rotation_blocked: true, ..FlushStats::default() }, seq_cutpoint));
                }
                Ok(glidefs_kernels::flushing_file::Unlink::KeepStranded) => {
                    // The caller holds `flush_lock`, so no flush is in flight: SYNCING blocks here are the ones an earlier flush could not give
                    // back (upload and SSD copy both failed). Retry the copy; once nothing is stranded the flushing file goes and this flush
                    // proceeds, otherwise they stay SYNCING in it and this flush fails (never drops them).
                    use crate::block::block_map::SparseBlockState;
                    // The handle can be gone while the file and SYNCING blocks remain: reopen it, so a held block is never held for good.
                    if self.inner.flushing_file.lock().is_none() {
                        match super::inner::SyncFile::open(&self.inner.config.flushing_path(), false, self.inner.config.device_size) {
                            Ok(f) => *self.inner.flushing_file.lock() = Some(Arc::new(f)),
                            Err(e) => warn!(error = %e, "could not reopen the flushing file"),
                        }
                    }
                    let claimed: Vec<usize> = self.inner.state_map.iter_with_state(SparseBlockState::SYNCING).collect();
                    let stranded = self.requeue_claimed(&claimed).await;
                    if !stranded.is_empty() {
                        return Err(CacheError::FlushStranded { blocks: stranded.len() });
                    }
                    if !matches!(self.retire_flushing_file().await, Ok(glidefs_kernels::flushing_file::Unlink::Unlink)) {
                        return Ok((FlushStats { rotation_blocked: true, ..FlushStats::default() }, seq_cutpoint));
                    }
                }
            }
        }

        #[cfg(feature = "mut_crcs_before_the_rotation")]
        let early = drain_page_crcs(&self.inner);
        #[cfg(feature = "test-utils")]
        self.flush_gate(super::inner::FlushStep::BeforeRotation, self.dirty_block_count() as usize).await;

        // Snapshot dirty blocks, claim (CAS DIRTY→SYNCING), AND rotate —
        // all under the data_file write lock.
        //
        // The write lock blocks concurrent pwrite/pread, giving us a clean
        // cut: every block in `snapshot` has its data in the current active
        // file (now the flushing file) AND is already SYNCING.
        //
        // The CAS DIRTY→SYNCING must happen under the write lock to prevent
        // a race where a concurrent write between lock-release and CAS lands
        // data in the new active file while the block is still DIRTY. Without
        // this, the CAS would claim the block, but the flushing file would
        // have stale data (missing the concurrent write). By claiming under
        // the lock, concurrent writes after lock-release see SYNCING and
        // CAS SYNCING→DIRTY in transition_to_dirty, properly re-dirtying
        // the block. promote_syncing_blocks then copies data from
        // flushing→active so the new active file has complete block data.
        let (snapshot, crcs) = self.rotate_data_file_inner(true)?;
        #[cfg(feature = "mut_crcs_before_the_rotation")]
        let crcs = {
            drop(crcs);
            early
        };

        #[cfg(feature = "test-utils")]
        self.flush_gate(super::inner::FlushStep::AfterRotation, snapshot.len()).await;

        if snapshot.is_empty() {
            debug!("flush: no dirty blocks to flush");
            // Clean up the empty flushing file (rotated but no dirty blocks): the kernel's verdict, as everywhere.
            if let Err(e) = self.retire_flushing_file().await {
                warn!(error = %e, "failed to remove empty flushing file");
            }
            return Ok((FlushStats::default(), seq_cutpoint));
        }

        info!(dirty_blocks = snapshot.len(), seq_cutpoint, "starting flush");

        let stats = self.upload_claimed(&snapshot, content_store, pack_index_cache, volume_manifest, clean_cache, Arc::new(crcs)).await?;
        Ok((stats, seq_cutpoint))
    }

    /// Upload and publish the blocks of `snapshot`, which are SYNCING in the flushing file, and settle them when that fails: stopped for an attach
    /// they stay as they are, with their baselines, and the next flush goes on from there ([`Self::resume_kept_claims`]); after any other failure
    /// they are given back.
    async fn upload_claimed(
        &self,
        snapshot: &[usize],
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        clean_cache: Option<&Arc<dyn BlockCache>>,
        crcs: Baselines,
    ) -> Result<FlushStats, CacheError> {
        let result = self
            .flush_dirty_body(snapshot, content_store, pack_index_cache, volume_manifest, clean_cache, Arc::clone(&crcs))
            .await;

        if let Err(CacheError::AttachWaits) = &result {
            // The attach has waited for the uploads to stop, and waits for nothing else: a copy of gigabytes back to the active file held it for
            // minutes.
            *self.inner.kept_baselines.lock() = Some(crcs);
            return result;
        }
        if let Err(flush_err) = &result {
            // A `SlotLost` gives back exactly the blocks `restage_plan` returned; a block the stored head names stays as the pass left it
            // (SYNCING, with the flushing file) and the next pass's flushing-file recovery settles it. Any other failure gives back every claim.
            let give_back: Vec<usize> = match flush_err {
                CacheError::SlotLost { restage } => {
                    let plan: std::collections::HashSet<u64> = restage.iter().copied().collect();
                    snapshot.iter().copied().filter(|b| plan.contains(&(*b as u64))).collect()
                }
                _ => snapshot.to_vec(),
            };
            let stranded = self.requeue_claimed(&give_back).await;
            if !stranded.is_empty() {
                // Both the upload failed and the SSD copy of these blocks failed: their data exists only in the flushing file. They stay
                // SYNCING and the flushing file stays, owned by the cache (`flush_kernel::Event::Stranded`: a stranded block never leaves
                // SYNCING), and every later flush retries giving them back before it rotates. Dropping them would lose what the guest wrote.
                for &idx in &stranded {
                    self.inner.state_map.strand_syncing(idx);
                }
                tracing::error!(
                    stranded_blocks = stranded.len(),
                    flush_error = %flush_err,
                    "flush failed and {} block(s) could not be copied back to the SSD; they stay SYNCING in the flushing file and the next flush retries",
                    stranded.len()
                );
                return Err(CacheError::FlushStranded { blocks: stranded.len() });
            }
            if let Err(e) = self.retire_flushing_file().await {
                warn!(error = %e, "failed to remove the flushing file after a failed flush; the next flush retries");
            }
        }

        result
    }

    /// Give back the blocks a flush claimed and could not store: every still-SYNCING one goes back to the active file as DIRTY, on a blocking
    /// thread and beside guest I/O ([`CacheInner::give_back`](super::inner::CacheInner::give_back)). Returns the blocks whose copy failed: still
    /// SYNCING, their data only in the flushing file. The copies are not synced here: the flushing file stays until they are
    /// (`flushing_file::unlink_verdict`, `retire_flushing_file`).
    async fn requeue_claimed(&self, snapshot: &[usize]) -> Vec<usize> {
        // A flush can be aborted at any await: the thread then stops at the block it is on.
        let stop = tokio_util::sync::CancellationToken::new();
        let _stop_with_the_flush = stop.clone().drop_guard();
        let (inner, blocks) = (Arc::clone(&self.inner), snapshot.to_vec());
        if let Err(e) = crate::task::spawn_blocking_named("give-back", move || inner.give_back(&blocks, &stop)).await {
            error!(error = %e, "giving back the blocks of a failed flush did not finish: the rest stay SYNCING in the flushing file");
        }
        use crate::block::block_map::SparseBlockState;
        snapshot.iter().copied().filter(|&idx| self.inner.state_map.get(idx) == SparseBlockState::SYNCING).collect()
    }

    /// The verdict `flushing_file::unlink_verdict` over the live counters. The caller holds `flush_lock`: nothing claims or evicts while it
    /// runs. `checkpointed` is read before `evicted`, so a checkpoint landing in between cannot make an eviction look covered.
    fn flushing_file_verdict(&self) -> glidefs_kernels::flushing_file::Unlink {
        let syncing = self.inner.syncing_block_count.load(Ordering::Acquire);
        let checkpointed = self.inner.checkpointed_epoch.load(Ordering::Acquire);
        let evicted = self.inner.evicted_epoch.load(Ordering::Acquire);
        let synced = self.inner.synced_epoch.load(Ordering::Acquire);
        let copied = self.inner.copied_epoch.load(Ordering::Acquire);
        glidefs_kernels::flushing_file::unlink_verdict(syncing, evicted, checkpointed, copied, synced)
    }

    /// Retire the flushing file as far as the kernel allows, and report its verdict. `Unlink`: the rotation ends and the file is removed
    /// (`NotFound` is fine). `KeepUncheckpointed`: the rotation ends (no block is SYNCING, reads need nothing from the file) and the file
    /// stays as the way back for evictions the `.meta` does not show yet. `KeepStranded`: nothing changes; the file, its handle and the
    /// rotation stay with the SYNCING blocks. The only place the flushing file is unlinked while the cache runs.
    pub(super) async fn retire_flushing_file(&self) -> Result<glidefs_kernels::flushing_file::Unlink, std::io::Error> {
        use glidefs_kernels::flushing_file::Unlink;
        let mut verdict = self.flushing_file_verdict();
        if matches!(verdict, Unlink::KeepUnsynced) {
            // A copy from the flushing file is in the page cache only: sync the active file, then ask again.
            let inner = Arc::clone(&self.inner);
            match crate::task::spawn_blocking_named("sync-data", move || inner.sync_data()).await {
                Ok(Ok(())) => verdict = self.flushing_file_verdict(),
                Ok(Err(e)) => return Err(e),
                Err(e) => return Err(std::io::Error::other(e)),
            }
        }
        if !matches!(verdict, Unlink::KeepStranded) {
            // Clear flushing_active and rotation_seq BEFORE dropping the handle so resolve_read_plan re-enables LocalSsd only after the
            // cleanup is complete.
            self.inner.flushing_active.store(false, Ordering::Release);
            self.inner.rotation_seq.store(0, Ordering::Release);
        }
        // The handle is how a FLUSH reaches the file (`durability::flush_plan`): a file that stays on disk for recovery keeps it.
        if glidefs_kernels::flushing_file::close_rotated(verdict) {
            drop(self.inner.flushing_file.lock().take());
        }
        if matches!(verdict, Unlink::Unlink) {
            // tokio::fs: an ext4 unlink can wait on a journal commit.
            match tokio::fs::remove_file(self.inner.config.flushing_path()).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            // The unlink is a directory change: durable only after a directory fsync. It counts toward `dir_epoch`, so a sync that fails is not
            // lost: every FLUSH retries it and fails until it succeeds (`durability::flush_plan`), as for a rotation. (The unlink is harmless to
            // lose, a file nothing needs comes back and is retired again, but a failing directory is no longer silent.)
            if !cfg!(feature = "mut_unlink_dir_sync_forgiven") {
                let epoch = self.inner.dir_epoch.fetch_add(1, Ordering::AcqRel) + 1;
                if let Err(e) = self.inner.sync_cache_dir(epoch) {
                    if !cfg!(feature = "mut_unlink_dir_sync_uncounted") {
                        self.inner.unlink_dir_sync_failures.fetch_add(1, Ordering::Relaxed);
                        super::UNLINK_DIR_SYNC_FAILURES.fetch_add(1, Ordering::Relaxed);
                    }
                    warn!(error = %e, "dir fsync after retiring the flushing file failed: every FLUSH retries it until it succeeds");
                }
            }
        }
        Ok(verdict)
    }

    /// Inner body of flush_dirty_inner, factored out for error recovery.
    ///
    /// Per-chunk: warm PackIndexCache, compute_flush_batch (rayon: pread +
    /// CRC32 + BLAKE3 + LZ4), assemble GLPK v3 pack, upload to S3, update
    /// PackIndexCache. Manifest appends are staged and applied atomically
    /// after all chunk uploads succeed. No .meta upload.
    async fn flush_dirty_body(
        &self,
        snapshot: &[usize],
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        clean_cache: Option<&Arc<dyn BlockCache>>,
        crcs: Baselines,
    ) -> Result<FlushStats, CacheError> {
        let clean_cache = clean_cache.filter(|_| snapshot.len() <= COPIED_PASS_BLOCKS);
        // Partition dirty blocks by chunk
        let mut per_chunk: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
        {
            let vm = volume_manifest.read();
            for &block_index in snapshot {
                let chunk_idx = vm.chunk_idx_for_block(block_index as u64);
                per_chunk.entry(chunk_idx).or_default().push(block_index);
            }
        }

        // Warm PackIndexCache for all affected chunks (cold start path).
        // This ensures the read path can resolve blocks after flush without an
        // extra S3 round-trip per pack. Fetches are parallelized to avoid
        // sequential S3 latency on cold start (O(chunks × packs) calls).
        {
            use futures::stream::{self, StreamExt};

            let packs_to_warm: Vec<(u32, crate::block::pack_ref::PackRef)> = {
                let vm = volume_manifest.read();
                per_chunk
                    .keys()
                    .flat_map(|&chunk_idx| {
                        vm.chunk_pack_ids(chunk_idx)
                            .map(|ids| ids.to_vec())
                            .unwrap_or_default()
                            .into_iter()
                            .map(move |pid| (chunk_idx, pid))
                    })
                    .collect()
            };

            stream::iter(packs_to_warm)
                .for_each_concurrent(16, |(chunk_idx, pid)| async move {
                    if pack_index_cache.get_entries(pid).await.is_some() {
                        return;
                    }
                    match content_store.get_pack_index(chunk_idx, pid).await {
                        Ok(entries) => {
                            pack_index_cache.insert_entries(pid, &entries);
                        }
                        Err(e) => {
                            warn!(
                                chunk_idx, pack = %pid,
                                error = %e,
                                "failed to warm pack index cache from S3"
                            );
                        }
                    }
                })
                .await;
        }

        let blocks_per_chunk = {
            let vm = volume_manifest.read();
            vm.blocks_per_chunk()
        };

        let mut total_stats = FlushStats::default();
        let mut flushed_blocks: Vec<usize> = Vec::new();
        let mut staged_appends: Vec<(u32, crate::block::pack_ref::PackRef, Option<u32>)> = Vec::new();

        // Pipelined flush: compute batches sequentially (needs flushing file),
        // upload packs concurrently via FuturesUnordered. Each chunk's upload
        // starts as soon as its compute finishes — overlapping S3 I/O with
        // the next chunk's compute. Memory bounded to in-flight uploads only.
        use futures::stream::{FuturesUnordered, StreamExt};
        use futures::FutureExt;

        type UploadResult = Result<
            (u32, crate::block::pack_ref::PackRef, Option<u32>, Vec<crate::block::pack::PackIndexEntry>),
            CacheError,
        >;
        let mut in_flight: FuturesUnordered<std::pin::Pin<Box<dyn std::future::Future<Output = UploadResult> + Send + '_>>> =
            FuturesUnordered::new();
        let mut uploaded: Vec<UploadResult> = Vec::new();

        for (chunk_idx, chunk_blocks) in per_chunk {
            // Compute batch (pread + CRC32 + BLAKE3 + LZ4)
            let zero_hash = self.inner.zero_block_hash;
            let inner = Arc::clone(&self.inner);
            let clean_cache_clone = clean_cache.map(Arc::clone);
            let crcs = Arc::clone(&crcs);
            let mut compute = crate::task::spawn_blocking_named("flush-compute", move || {
                compute_flush_batch(&inner, &chunk_blocks, zero_hash, clean_cache_clone, &crcs)
            });
            // An upload moves only while it is polled, and a compute can take seconds (a bless compresses at the highest level): one left alone
            // that long fails on the store's connect timeout. A failed upload is looked at once the compute has ended, never beside it: the
            // failure path puts the claimed blocks back, and the compute is still reading them.
            let mut batch = loop {
                tokio::select! {
                    done = &mut compute => break done.map_err(|e| CacheError::Io(std::io::Error::other(e)))??,
                    Some(result) = in_flight.next(), if !in_flight.is_empty() => uploaded.push(result),
                }
            };
            // As below, before the next chunk is read and sent.
            if self.inner.flush_lock.attach_waits().now_or_never().is_some() {
                return Err(CacheError::AttachWaits);
            }

            total_stats.blocks_claimed += batch.stats.blocks_claimed;
            total_stats.blocks_deduped += batch.stats.blocks_deduped;
            total_stats.blocks_cas_failed += batch.stats.blocks_cas_failed;
            total_stats.blocks_crc_mismatched += batch.stats.blocks_crc_mismatched;
            total_stats.blocks_crc_raced += batch.stats.blocks_crc_raced;
            // Every block a batch skips is counted as a CRC mismatch: `cut_publish::pass_verdict` reads "no mismatch" as "no skip".
            debug_assert_eq!(batch.skipped.len(), batch.stats.blocks_crc_mismatched, "a skipped block is always counted");

            // Transition skipped blocks back to DIRTY.
            //
            // Blocks still SYNCING (CRC-mismatched, partial-not-re-dirtied)
            // need data promoted from flushing → active before transition,
            // since no guest write triggered promote-on-write for them.
            // Blocks already DIRTY (re-dirtied by guest write) were promoted
            // by the write path — don't overwrite active with stale data.
            // Nothing skipped (every healthy batch): the write lock is not taken, which would wait for every write in flight.
            if !batch.skipped.is_empty() {
                // Lock ordering: data_file.write() THEN flushing_file.lock()
                // (same order as sync_read_local_block to avoid deadlock).
                let drained = self.inner.drain();
                let df = drained.file();
                let flushing_guard = self.inner.flushing_file.lock();
                let block_size = self.inner.config.block_size;
                for &idx in &batch.skipped {
                    use glidefs_kernels::flushing_file::{Copy, Presence, Skip, skipped_block};
                    let phase = crate::block::block_map::phase_of_raw(self.inner.state_map.get(idx));
                    let presence = if flushing_guard.is_some() { Presence::Present } else { Presence::Absent };
                    // The kernel decides every step: copy the block's bytes from the flushing file to the active file, re-dirty it once they
                    // are there, or leave it SYNCING (its bytes only in the flushing file, or nothing can read them) for the next flush
                    // cycle's retry. Blocks already DIRTY were promoted by the write path: re-dirty without copying.
                    let mut outcome = Copy::NotTried;
                    loop {
                        match skipped_block(phase, presence, outcome) {
                            Skip::CopyFromFlushing => {
                                let offset = idx as u64 * block_size as u64;
                                let valid = std::cmp::min(
                                    block_size as u64,
                                    self.inner.config.device_size.saturating_sub(offset),
                                ) as usize;
                                outcome = Copy::Copied;
                                if valid > 0
                                    && let Some(ref ff) = *flushing_guard
                                {
                                    let mut buf = vec![0u8; valid];
                                    if let Err(e) = ff.read_exact_at(&mut buf, offset) {
                                        warn!(block = idx, error = %e, "pread from flushing file failed during skipped-block recovery — block left SYNCING");
                                        outcome = Copy::Failed;
                                    } else if let Err(e) = df.write_all_at(&buf, offset) {
                                        warn!(block = idx, error = %e, "pwrite to active file failed during skipped-block recovery — block left SYNCING");
                                        outcome = Copy::Failed;
                                    } else {
                                        self.inner.copied_epoch.fetch_add(1, Ordering::AcqRel);
                                    }
                                }
                            }
                            Skip::MarkDirty => {
                                self.inner.hand_back(&drained, [idx]);
                                break;
                            }
                            Skip::Hold => break,
                        }
                    }
                }
            }

            // Build hash → compressed data map from the unique-hash upload set.
            // Within-batch dedup (seen_hashes in compute_flush_batch) ensures one
            // copy of compressed data per unique hash.
            let hash_to_compressed: HashMap<Blake3Hash, Bytes> =
                std::mem::take(&mut batch.to_upload).into_iter().collect();

            // Cross-flush dedup: build merged view of existing blocks for this
            // chunk. Pack indices are already warmed (above), so get_entries
            // hits the in-memory cache (~100ns per pack). Returns None if any
            // pack index is missing — dedup is unsafe without the full picture.
            let existing_blocks = {
                let pack_ids = volume_manifest.read()
                    .chunk_pack_ids(chunk_idx)
                    .map(|ids| ids.to_vec())
                    .unwrap_or_default();
                // Never partial: an index the cache lost since the warm above is
                // fetched here, and a failed fetch fails the flush (it retries
                // like any flush that hits an S3 error) rather than dropping
                // dedup or, worse, a known live-block count.
                Some(
                    crate::block::live_count::load_existing(
                        pack_index_cache, &content_store, chunk_idx, &pack_ids,
                    )
                    .await
                    .map_err(|e| CacheError::Io(std::io::Error::other(format!(
                        "chunk {chunk_idx}: pack index unavailable: {e}"
                    ))))?,
                )
            };

            // Build one pack entry per dirty block, each at its actual
            // chunk_offset. Two blocks with the same hash but different chunk_offsets
            // both get entries (clone of compressed bytes), ensuring both are
            // resolvable by the read path.
            //
            // Zero blocks get a tombstone entry with empty compressed data
            // (comp_length = 0 in the pack index). This ensures the "newest wins"
            // semantic is preserved across forks/migrations: without a tombstone,
            // a block overwritten with zeros would resolve to its previous non-zero
            // pack entry on a fork (where the local SSD is empty).
            //
            // Cross-flush dedup: skip blocks whose (chunk_offset, hash) already
            // exists in a prior pack. The read path will find the existing entry.
            let zero_hash = self.inner.zero_block_hash;
            let mut blocks_for_pack: Vec<(Blake3Hash, u32, Bytes)> = Vec::new();
            let mut packed_indices: Vec<usize> = Vec::new();
            {
                let vm = volume_manifest.read();
                for &(block_index, hash) in &batch.computed {
                    let chunk_offset = vm.block_offset_in_chunk(block_index as u64);

                    // Cross-flush dedup: skip if existing pack has same
                    // content at this offset, OR if the block is zero and
                    // no prior entry exists (reads return zeros by default).
                    // Only safe when ALL pack indices are cached (Some map).
                    if let Some(ref existing) = existing_blocks {
                        let same = existing.get(&chunk_offset).map(|&(existing_hash, _)| existing_hash == hash);
                        if glidefs_kernels::flush_kernel::already_stored(same, hash == zero_hash) {
                            total_stats.blocks_cross_deduped += 1;
                            // Add to packed_indices so the block gets evicted
                            // SYNCING→NP at the same time as uploaded blocks
                            // (after all uploads complete). Same crash-safety
                            // as uploaded blocks: flushing file is the safety
                            // net until checkpoint.
                            packed_indices.push(block_index);
                            continue;
                        }
                    }

                    let compressed = if hash == zero_hash {
                        Bytes::new() // zero block tombstone: comp_length = 0
                    } else {
                        match hash_to_compressed.get(&hash) {
                            Some(data) => data.clone(),
                            None => {
                                // Invariant violation: every non-zero hash in
                                // computed must have its first occurrence in
                                // to_upload (and thus hash_to_compressed).
                                // The flush fails: its failure path copies every claimed block back from the rotated file and logs it
                                // (`requeue_claimed`), so nothing is left DIRTY with its bytes only in that file.
                                return Err(CacheError::Io(std::io::Error::other(format!(
                                    "BUG: block {block_index} has a non-zero hash with no compressed bytes"
                                ))));
                            }
                        }
                    };
                    blocks_for_pack.push((hash, chunk_offset, compressed));
                    packed_indices.push(block_index);
                }
            }

            // All computed blocks (including cross-deduped) need SYNCING→NP.
            flushed_blocks.extend(&packed_indices);

            if blocks_for_pack.is_empty() {
                // All blocks cross-deduped or skipped. No pack needed.
                continue;
            }

            // Chunk live-block count after this pack applies: absolute, from the
            // merged view of the existing packs plus this pack's entries (a
            // zero block is a tombstone, not live). Exact or unknown: a count
            // past u32::MAX (`live_after`) stays unknown for the backfill.
            let live_blocks = existing_blocks.as_ref().and_then(|existing| {
                crate::block::pack_index_cache::live_blocks_after(
                    existing,
                    blocks_for_pack.iter().map(|(h, off, _)| (*off, *h != zero_hash)),
                )
            });

            // The pack's name: the volume's next slot and the content id of its blocks (`PackSlot::name`, `pack_window::may_name`).
            let pack_ref = self.name_pack(crate::block::pack::content_pack_id(&blocks_for_pack))?;
            {
                let key = pack_ref.cache_key();
                let mut staged = self.inner.staged_keys.lock();
                for &b in &packed_indices {
                    staged.insert(b, key);
                }
            }

            // The manifest may name this very pack already: the slot in the name stays while commits fail, so a chunk whose blocks went back to
            // the bytes of an earlier uncommitted pass gets that pass's name. The pack is named again, as the newest: packs of the passes
            // between override the earlier one (else its blocks were deduplicated above), and a skip would lose the write.
            if cfg!(feature = "mut_repeated_pack_not_named")
                && volume_manifest.read().chunk_pack_ids(chunk_idx).is_some_and(|ids| ids.contains(&pack_ref))
            {
                continue;
            }

            // Cross-export dedup: content-addressed pack_id means identical
            // packs from different exports map to the same S3 key. The PUT is
            // idempotent — writing the same bytes to the same key is safe.
            // We always upload rather than HEAD-then-skip to avoid a race with
            // GC (GC could delete the pack between our HEAD and manifest sync).

            // Push upload future — runs concurrently with next chunk's compute.
            let cs = &content_store;
            let owner = self.publish_owner();
            in_flight.push(Box::pin(async move {
                let (pack_ref, entries) = cs.put_pack(pack_ref, chunk_idx, blocks_for_pack, blocks_per_chunk, &owner).await?;
                Ok((chunk_idx, pack_ref, live_blocks, entries))
            }));

            // Drain completed uploads to bound memory (don't block compute).
            while let Some(result) = in_flight.next().now_or_never().flatten() {
                uploaded.push(result);
            }
            for result in uploaded.drain(..) {
                let (ci, pid, live, index_entries): (u32, crate::block::pack_ref::PackRef, Option<u32>, Vec<crate::block::pack::PackIndexEntry>) = result?;
                total_stats.packs_uploaded += 1;
                total_stats.bytes_uploaded += index_entries
                    .iter()
                    .map(|e| u64::from(e.comp_length))
                    .sum::<u64>();
                pack_index_cache.insert_entries(pid, &index_entries);
                staged_appends.push((ci, pid, live));
            }
        }

        // Wait for remaining in-flight uploads, unless an attach waits for the lock this flush holds. Nothing names these packs yet, so they are
        // given up like those of a failed flush: dropped (`BoundedMultipart` aborts what it had begun). Their blocks stay claimed.
        while !in_flight.is_empty() {
            tokio::select! {
                biased;
                () = self.inner.flush_lock.attach_waits() => return Err(CacheError::AttachWaits),
                Some(result) = in_flight.next() => uploaded.push(result),
            }
        }
        for result in uploaded {
            let (chunk_idx, pack_id, live, index_entries) = result?;
            total_stats.packs_uploaded += 1;
            total_stats.bytes_uploaded += index_entries
                .iter()
                .map(|e| u64::from(e.comp_length))
                .sum::<u64>();
            pack_index_cache.insert_entries(pack_id, &index_entries);
            staged_appends.push((chunk_idx, pack_id, live));
        }

        // **Atomic flush ordering**: Upload → ManifestSync → Evict → Checkpoint → Cleanup.
        // `flush_kernel` evicts only a block the manifest covers. Predecessor crash at any point
        // leaves S3 self-consistent: either the manifest references the
        // packs (clients read them), or it doesn't (packs are orphaned
        // and reclaimed by `glidefs gc`). No "packs without manifest
        // reference" window — that was the bug the 8s freeze fence
        // worked around.

        // The store is given these blocks only once the file they came from is durable: until a checkpoint lands, recovery after a power loss
        // puts the local bytes back over the store's. A failed sync latches the cache (and `LocalSync` logs it); the pass goes on, because
        // publishing is how such a cache's data is saved, and no snapshot is reported from it (`durability::cut_reportable`).
        let inner = Arc::clone(&self.inner);
        if let Err(e) = crate::task::spawn_blocking_named("publish-sync", move || inner.sync_rotated_for_publish())
            .await
            .map_err(|e| CacheError::Io(std::io::Error::other(e)))?
        {
            warn!(error = %e, "the rotated file could not be synced before the publish: it is published all the same, to save the data");
        }
        // Asked after the sync, not of its result: a FLUSH beside it may have made the file durable first.
        let ahead_of_disk = !self.inner.rotated_synced.load(Ordering::Acquire);
        if !glidefs_kernels::cache_loss::may_publish_pass(ahead_of_disk, total_stats.blocks_crc_mismatched as u64) {
            return Err(CacheError::FlushSkippedBlocks { crc_mismatched: total_stats.blocks_crc_mismatched as usize });
        }
        if ahead_of_disk {
            self.inner.published_ahead.store(true, Ordering::Release);
        }

        // Apply staged manifest appends to in-memory VolumeManifest.
        // Only reached if every chunk upload succeeded.
        // With nothing to append (every block is already named) the commit still carries `ahead_of_disk`.
        let need_sync = !staged_appends.is_empty() || ahead_of_disk;
        if need_sync {
            let mut vm = volume_manifest.write();
            // The token the head carries after this sync is the kernel's (`head_kernel::step_owned` `W-commit`): the
            // writer's held token when it is at least the stored one, a refusal (the writer latches fenced and nothing is replaced) when the
            // stored one is higher. The manifest names the packs; the token is the head's, never the manifest's.
            for (chunk_idx, pack_id, live) in staged_appends {
                total_stats.touched_chunks.insert(chunk_idx);
                vm.append_pack(chunk_idx, pack_id, live);
            }
        }

        #[cfg(feature = "test-utils")]
        self.flush_gate(super::inner::FlushStep::AfterCompute, flushed_blocks.len()).await;

        // ManifestSync: persist to S3 BEFORE eviction. Until the
        // manifest references the uploaded packs, those blocks are
        // visible only via the in-memory VM in this process. Crash
        // here leaves orphans (idempotent reclaim by `glidefs gc`).
        //
        // Hold no lock across the await (`parking_lot::RwLock` is not
        // async-safe across awaits). Serialize from a brief `.read()`
        // guard, drop, then PUT. Concurrent flushers are serialized by
        // `flush_lock` (held by the caller).
        // Whether the manifest in the store names what this flush uploaded (nothing new to name: every block deduped against packs it
        // already names). The eviction below is the kernel's `Evict { covered }` (`flush_kernel::step`): without it no block leaves SYNCING.
        //
        // The PUT is needed when this flush staged a pack OR the in-memory manifest is ahead of the stored one (an earlier flush appended packs
        // and its PUT failed: this flush's dedup finds them in the manifest and stages nothing, yet no stored manifest names them,
        // `glidefs_kernels::manifest_cover::needs_put`, NEW-4). `covered` is then true only when the PUT landed.
        let needs_put = glidefs_kernels::manifest_cover::needs_put(need_sync, self.manifest_ahead(volume_manifest));
        let mut put_landed = false;
        // Whether the head was written by this pass: the store has then said this writer owns it.
        let mut committed = false;
        if needs_put {
            let mut last_err: Option<CacheError> = None;
            for attempt in 0..3u32 {
                match self.publish_live(content_store, volume_manifest).await {
                    Ok(written) => {
                        put_landed = true;
                        committed = written;
                        last_err = None;
                        break;
                    }
                    // Another writer's version stands (it is never replaced), a strictly newer token owns the volume, the manifest was
                    // purged, or the backend names no version: none retries here. A plain conflict returns Err and the outer
                    // flush_dirty_inner re-dirties the SYNCING blocks via flushing-file recovery. `SlotLost` never retries in place either: the
                    // manifest was rebuilt from the stored head, so a second commit here would land a manifest that does not name this pass's
                    // blocks and the eviction below would drop them from the SSD; the pass fails and the next one uploads them at the new slot.
                    Err(e) if !publish_error_retries_in_place(&e) => return Err(e),
                    Err(
                        e @ (CacheError::Fenced { .. }
                        | CacheError::ContentStore(
                            crate::block::content_store::ContentStoreError::PreconditionFailed(_)
                            | crate::block::content_store::ContentStoreError::ManifestGone(_)
                            | crate::block::content_store::ContentStoreError::ManifestUnversioned(_)
                            | crate::block::content_store::ContentStoreError::ManifestRaced(_),
                        )),
                    ) => return Err(e),
                    Err(e) => {
                        warn!(
                            error = %e, attempt = attempt + 1,
                            "manifest upload failed in atomic flush, retrying"
                        );
                        last_err = Some(e);
                        if attempt < 2 {
                            tokio::time::sleep(std::time::Duration::from_millis(
                                100 * (1 << attempt),
                            ))
                            .await;
                        }
                    }
                }
            }
            if let Some(e) = last_err {
                return Err(e);
            }
        }
        if glidefs_kernels::manifest_cover::must_ask_owner(!flushed_blocks.is_empty(), committed) {
            self.confirm_owner().await?;
        }
        let manifest_covers = glidefs_kernels::manifest_cover::covered(needs_put, put_landed);

        #[cfg(feature = "test-utils")]
        self.flush_gate(super::inner::FlushStep::BeforeEvict, flushed_blocks.len()).await;

        // Evict: SYNCING → NOT_PRESENT. Safe now — S3 has both the
        // packs AND a manifest that references them, so reads after
        // eviction resolve via S3.
        //
        // Always evict from the data file. A pass of ordinary size already
        // inserted every block into foyer (clean_cache) during
        // compute_flush_batch, so reads after eviction hit it; after a larger
        // one (`COPIED_PASS_BLOCKS`) they fetch from the store. This
        // keeps the data file as a pure write buffer — born, filled,
        // consumed, deleted — with no CLEAN blocks to carry forward
        // across rotations.
        //
        // CAS failure means a guest write re-dirtied the block during flush.
        // Promote-on-write already copied the full block from flushing → active
        // before the guest pwrite, so the active file has complete data.
        //
        // **Why the eviction batch holds the data_file WRITE lock:** an
        // eviction landing while a writer is mid-flight (rotation read-gate
        // held, kernel WRITE_FIXED queued or in progress) flips the block to
        // NOT_PRESENT under that writer — a sibling's backfill can then
        // claim the "empty" block and pwrite the (stale) S3 pre-image
        // UNORDERED against the in-flight write, rolling its committed data
        // back (`promote::evict_admitted`; `preimage::thm_x_a_committed_write_is_never_lost` needs the drain; the same eviction-
        // under-writer enabled the `fio_verify_random_cold_wake` zeros
        // corruption). Taking the write lock drains every in-flight gate
        // holder first — same exclusion rotation itself uses — so eviction
        // only ever observes quiescent blocks. Bounded by in-flight I/O
        // latency, once per flush cycle.
        {
            let drained = self.inner.drain();
            for &chunk_index in &flushed_blocks {
                if !self.inner.evict_synced(&drained, chunk_index, manifest_covers) {
                    total_stats.blocks_cas_failed += 1;
                }
            }
        }

        #[cfg(feature = "test-utils")]
        self.flush_gate(super::inner::FlushStep::AfterEvict, flushed_blocks.len()).await;

        // Checkpoint: persist block states (now NP) + truncate the WAL.
        // If this fails, the in-memory state is correct (reads via S3
        // already work) but .meta is stale; on crash, recovery sees the
        // previous .meta with these blocks DIRTY + the flushing file
        // still on disk and re-flushes idempotently (content-addressed
        // pack IDs cross-dedup against the just-uploaded manifest).
        //
        // Don't return Err on checkpoint failure — that would trigger
        // outer error recovery to re-dirty already-evicted blocks, but
        // their data is gone (we're about to delete the flushing file).
        // Instead log + skip cleanup so the flushing file stays as the
        // crash-safety net; the next flush cycle's checkpoint retries.
        if let Err(e) = self.checkpoint_locked().await {
            warn!(error = %e, "checkpoint after atomic flush failed; flushing file preserved");
        }

        // Cleanup: the flushing file is the safety net until nothing needs it. A block this flush could not give back is still SYNCING in
        // it, and an eviction the checkpoint did not persist is still one the `.meta` on disk lists as needing a flush, so recovery would
        // flush it from this file: the kernel decides (`flushing_file::unlink_verdict`). A failed checkpoint therefore leaves the file for
        // the next cycle, which retries the checkpoint before it asks again.
        if let Err(e) = self.retire_flushing_file().await {
            warn!(error = %e, "failed to remove flushing file after atomic flush");
        }

        info!(
            blocks_claimed = total_stats.blocks_claimed,
            blocks_deduped = total_stats.blocks_deduped,
            blocks_cross_deduped = total_stats.blocks_cross_deduped,
            blocks_cas_failed = total_stats.blocks_cas_failed,
            blocks_crc_mismatched = total_stats.blocks_crc_mismatched,
            packs_uploaded = total_stats.packs_uploaded,
            bytes_uploaded = total_stats.bytes_uploaded,
            "flush complete"
        );

        Ok(total_stats)
    }

    /// Flush dirty blocks to S3 as chunk-scoped GLPK v3 packs (no manifest upload).
    ///
    /// Returns (stats, seq_cutpoint). Compaction is the caller's responsibility
    /// and should run outside the flush lock to avoid blocking concurrent flushes.
    #[must_use = "flush errors must be handled to avoid silent data loss"]
    pub async fn flush_packs(
        &self,
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        clean_cache: Option<&Arc<dyn BlockCache>>,
    ) -> Result<(FlushStats, u64), CacheError> {
        // **Skip flush during the handoff freeze window.** Rotation
        // (rename(active_path, flushing_path) + new active file) breaks
        // the cross-process file-handle sharing between predecessor and
        // successor: post-rotation writes go to a new inode, but the
        // successor's `File` handle still points to the old inode (now
        // at flushing_path). The successor would read zeros for any
        // post-rotation block. Suppressing flush during the handoff
        // window keeps the active file's inode stable so both processes
        // share the same backing store.
        //
        // The freeze window is bounded (~hundreds of ms). Dirty data
        // accumulates briefly; the new daemon resumes flushing once
        // takeover completes.
        // After a failed local sync one rotation is left (`durability::nothing_to_flush`): it is kept for the drain, snapshot or detach that
        // saves the volume.
        if self.local_sync_failed() {
            return Ok((FlushStats::default(), 0));
        }
        match self
            .flush_dirty_inner(content_store, pack_index_cache, volume_manifest, clean_cache)
            .await
        {
            Err(CacheError::HandoffInProgress) => {
                debug!("flush_packs: skipping (handoff in progress)");
                Ok((FlushStats::default(), 0))
            }
            other => other,
        }
    }

    /// Who this export's pack uploads are for: its name under the fence token it holds now.
    pub fn publish_owner(&self) -> crate::block::content_store::PublishOwner {
        crate::block::content_store::PublishOwner::new(
            &self.inner.export_name,
            *self.inner.current_generation.lock(),
            *self.inner.current_lease_revision.lock(),
        )
    }

    /// Upload the VolumeManifest (binary GLVM) to S3.
    ///
    /// Uses conditional PUT (`If-Match`) when we have a known ETag, preventing
    /// a concurrent writer (e.g., another host after failover) from having its
    /// manifest silently overwritten.
    #[must_use = "manifest sync errors must be handled to avoid orphaned packs"]
    pub async fn sync_manifest(
        &self,
        content_store: &ContentStore,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
    ) -> Result<(), CacheError> {
        let _flush_guard = self.inner.flush_lock.lock().await;
        self.sync_manifest_locked(content_store, volume_manifest).await
    }

    /// [`sync_manifest`](Self::sync_manifest) for a caller that already holds `flush_lock`.
    #[must_use = "manifest sync errors must be handled to avoid orphaned packs"]
    pub(crate) async fn sync_manifest_locked(
        &self,
        content_store: &ContentStore,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
    ) -> Result<(), CacheError> {
        let _put = self.inner.flush_gate.enter().map_err(|_| CacheError::HandoffInProgress)?;
        // The publish takes its ticket before it serializes and ends it once the manifest is in the store (`publish_change`), before the checkpoint.
        self.publish_change(content_store, volume_manifest, |_| ()).await?;
        // A cache whose local sync failed checkpoints nothing: the store is where the data is saved.
        if !self.local_sync_failed() {
            self.checkpoint_locked().await?;
        }
        // Manifest synced and checkpoint persisted. The flushing file goes only if nothing needs it: a block stranded SYNCING by a failed flush
        // has its bytes only there (`flushing_file::unlink_verdict`).
        if let Err(e) = self.retire_flushing_file().await {
            warn!(error = %e, "failed to remove flushing file after manifest sync");
        }
        Ok(())
    }

    /// Flush until a pass skips no block for CRC mismatch, at most `max_passes`
    /// times. Caller holds `flush_lock`.
    ///
    /// A snapshot / drain manifest is a claim that every block dirty at the cut
    /// is in S3, so it must never follow a pass that skipped one. The benign
    /// cause of a skip is a write landing between the CRC drain and rotation
    /// (stale drained baseline); skipped blocks go back to DIRTY with a fresh
    /// baseline, so the next pass picks them up. If skips persist through the
    /// last pass, or any skip is not explained by a write race (possible
    /// corruption), fail with [`CacheError::FlushSkippedBlocks`] and publish
    /// nothing.
    pub(crate) async fn flush_until_no_skips(
        &self,
        _hold: &crate::block::cut_hold::CutHold<'_>,
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        max_passes: usize,
    ) -> Result<(FlushStats, u64), CacheError> {
        use glidefs_kernels::cut_publish::{pass_verdict, Verdict};
        let mut pass = 1;
        loop {
            let (stats, seq) = match self.flush_dirty_inner(content_store, pack_index_cache, volume_manifest, None).await {
                Err(CacheError::SlotLost { .. }) if pass < max_passes => {
                    pass += 1;
                    continue;
                }
                flushed => flushed?,
            };
            // Unexplained mismatch = possible cache-file corruption: retrying would re-read the same bytes with no baseline and upload
            // them; only write races are retried. A pass that never rotated flushed nothing. The kernel decides
            // (`cut_publish::thm_a_published_cut_holds_every_write_acked_before_it`).
            match pass_verdict(stats.blocks_crc_mismatched, stats.blocks_crc_raced, stats.rotation_blocked, pass, max_passes) {
                Verdict::Publish => return Ok((stats, seq)),
                Verdict::Fail if stats.rotation_blocked => return Err(CacheError::FlushBlocked),
                Verdict::Fail => {
                    return Err(CacheError::FlushSkippedBlocks {
                        crc_mismatched: stats.blocks_crc_mismatched,
                    });
                }
                Verdict::Retry => {
                    warn!(
                        pass,
                        raced = stats.blocks_crc_raced,
                        "flush skipped blocks that raced a write; re-flushing before publishing"
                    );
                    pass += 1;
                }
            }
        }
    }

    /// Flush dirty blocks to S3 + upload manifest (drain/snapshot path).
    ///
    /// `flush_dirty_inner` is now atomic (uploads packs, syncs manifest,
    /// evicts, checkpoints, and cleans up the flushing file in one
    /// sequence under `flush_lock`). For the drain path we additionally
    /// guarantee the S3 manifest exists post-call — even if no packs were
    /// uploaded (empty export, all-zero writes that cross-dedup to nothing).
    /// Cold readers depend on the manifest's presence to bootstrap.
    #[must_use = "flush errors must be handled to avoid silent data loss"]
    #[instrument(skip(self, content_store, pack_index_cache, volume_manifest))]
    pub async fn flush_to_s3(
        &self,
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
    ) -> Result<FlushStats, CacheError> {
        let _put = self.inner.flush_gate.enter().map_err(|_| CacheError::HandoffInProgress)?;
        let _flush_guard = self.inner.flush_lock.lock().await;
        let hold = _flush_guard.hold();
        let mut starts = 1;
        loop {
            let (stats, _seq_cutpoint) = self
                .flush_until_no_skips(&hold, content_store, pack_index_cache, volume_manifest, PUBLISH_FLUSH_PASSES)
                .await
                // A pass the flushing file stopped for good says so: a drain ends on it (`detach_handoff::drain_err`).
                .map_err(|e| match e {
                    // Another node owns the volume, so nothing here can commit, and the collector may delete what only this writer named: a
                    // pass that fails on that (a pack it cannot find) reports its cause, which no retry changes.
                    e if self.newer_owner_seen() && !matches!(e, CacheError::Fenced { .. }) => {
                        warn!(export = %self.inner.export_name, error = %e, "a superseded writer's flush failed");
                        self.unheld(e)
                    }
                    CacheError::FlushBlocked | CacheError::FlushStranded { .. } if self.rotation_stuck() => CacheError::FlushStuck,
                    e => e,
                })?;
            if stats.packs_uploaded > 0 {
                return Ok(stats);
            }
            // No packs uploaded → atomic flush skipped its internal sync.
            // Push the manifest unconditionally so the export is
            // discoverable by cold readers.
            // The idle path (nothing dirty, nothing uploaded) reaches the manifest PUT without the atomic flush's retry loop; a fenced
            // publish still reports `Fenced`, not a raw ETag mismatch.
            match self.publish_live(content_store, volume_manifest).await {
                Err(CacheError::SlotLost { .. }) if starts < PUBLISH_FLUSH_PASSES => starts += 1,
                published => return published.map(|_| stats),
            }
        }
    }

    /// Take a point-in-time snapshot.
    ///
    /// `flush_dirty_inner` is atomic — it uploads packs, syncs the
    /// manifest, evicts, and checkpoints. After it returns, the
    /// in-memory `volume_manifest` matches S3 and `manifest_etag`
    /// holds the fresh ETag. Snapshot re-serializes the manifest for
    /// `put_snapshot` (the versioned/seq-keyed copy).
    #[must_use = "snapshot errors must be handled"]
    #[instrument(skip(self, content_store, pack_index_cache, volume_manifest))]
    pub async fn snapshot(
        &self,
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
    ) -> Result<SnapshotResult, CacheError> {
        self.snapshot_owned(content_store, pack_index_cache, volume_manifest, None, std::time::Instant::now(), None).await
    }

    /// [`Self::snapshot`] for an owner: when `owner` is set, its marker for the cut sequence is written before the
    /// manifest, so the owner can always list what it cut, even after a crash between the two.
    #[must_use = "snapshot errors must be handled"]
    #[instrument(skip(self, content_store, pack_index_cache, volume_manifest))]
    pub async fn snapshot_owned(
        &self,
        content_store: &ContentStore,
        pack_index_cache: &Arc<crate::block::pack_index_cache::PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        owner: Option<&str>,
        started: std::time::Instant,
        index: Option<&super::CutIndex>,
    ) -> Result<SnapshotResult, CacheError> {
        // The cut PUTs a marker, the manifests and the packs of its flush: it holds the flush gate for all of it.
        let _put = self.inner.flush_gate.enter().map_err(|_| CacheError::HandoffInProgress)?;
        // Mutant `mut_hop_cut_unlocked`: the cut reads and lands without the head's flush lock.
        // (The mutant takes a lock of its own that no other cut contends for.)
        let _own_lock = crate::block::cut_hold::CutLock::new();
        let _flush_guard = if cfg!(feature = "mut_hop_cut_unlocked") { _own_lock.lock().await } else { self.inner.flush_lock.lock().await };
        // The cut's one hold of the lock: its owner check, flush, marker and manifest each take it (`glidefs_kernels::cut_hold`: cuts of an
        // export never interleave).
        let hold = _flush_guard.hold();

        // A retry of an owned cut answers the sequence the first one persisted. Decided under the flush lock, so a
        // retry that overlaps its still-running first cut waits for it and then answers it, never cuts a second.
        // (`glidefs_kernels::snapshot_owner`: `a_retried_cut_returns_the_same_sequence`.)
        #[cfg(not(feature = "mut_owner_check_outside_lock"))]
        if let Some(owner) = owner {
            let view = self.owned_cut_view(&hold, content_store, owner).await?;
            let closed = content_store.owner_closed(&self.inner.export_name, self.snap_inc()?, owner).await?;
            match glidefs_kernels::snapshot_owner::owned_cut_plan(&view, closed) {
                glidefs_kernels::snapshot_owner::CutDecision::Answer(sequence) => {
                    // A snapshot with no index entry never passed its recheck (its cut gave up and the PUT landed late, or the cut crashed before the entry):
                    // it is answered only if the recheck commits now, else it is tombed and this retry cuts again above its slot (`cut_plan::retry_plan`).
                    if self.retry_answers(&hold, content_store, index, sequence).await? {
                    return Ok(SnapshotResult {
                        manifest_etag: None,
                        sequence,
                        snapshot_persisted: true,
                        acked_manifest: None,
                        stats: FlushStats::default(),
                        manifest_bytes: Vec::new(),
                        already_cut: true,
                    });
                }
}
                glidefs_kernels::snapshot_owner::CutDecision::Refuse => {
                    return Err(CacheError::OwnerClosed(owner.to_string()));
                }
                glidefs_kernels::snapshot_owner::CutDecision::Cut => {}
            }
        }

        // The cut's writes are decided by `cut_plan` (DESIGN-v5.2-delta T2.2): this loop issues what it says and feeds back what the store said.
        // An owned cut writes only while its request is younger than the bound, checked under the lock before each write: a closed tag's marker is
        // removed once older than the bound plus a store write's slack, so no cut that began before the close can still write
        // (`glidefs_kernels::snapshot_owner::a_removed_closed_marker_has_no_late_cut_to_stop`).
        use glidefs_kernels::cut_plan::{start, step, Fail, Next, Obs, Req};
        use glidefs_kernels::copy_verdict::{cut_recheck, CutCommit, CutHead};
        let mut stats = FlushStats::default();
        let mut manifest_bytes = Vec::new();
        let mut manifest_etag = None;
        let mut acked_manifest = None;
        let mut error: Option<CacheError> = None;
        // What the cut's W-cut left in the head: the recheck judges the fresh head against it.
        let mut commit = CutCommit { inc: 0, published: 0, man: 0, ver: 0 };
        let (mut cut, mut next) = start(Req { owned: owner.is_some() });
        let mut starts = 1;
        loop {
            let obs = match next {
                Next::Flush => {
                    if cfg!(feature = "mut_hop_snapshot_before_head") {
                        DEFER_HEAD_COMMIT.store(true, Ordering::SeqCst);
                    }
                    let flushed = self
                        .flush_until_no_skips(&hold, content_store, pack_index_cache, volume_manifest, PUBLISH_FLUSH_PASSES)
                        .await;
                    DEFER_HEAD_COMMIT.store(false, Ordering::SeqCst);
                    match flushed {
                        Ok(_) if !glidefs_kernels::durability::cut_reportable(self.local_sync_failed()) => {
                            error = Some(CacheError::Io(std::io::Error::other(
                                "a sync of the local cache failed: what the flush could publish is in the store, but no snapshot is reported; \
                                 drain or detach the export",
                            )));
                            Obs::Err
                        }
                        Ok((s, wal)) => {
                            stats = s;
                            Obs::Flushed { wal }
                        }
                        Err(e) => {
                            error = Some(e);
                            Obs::Err
                        }
                    }
                }
                Next::Commit => match self.commit_cut(&hold, content_store, volume_manifest).await {
                    Ok((published, cut_hw)) => match serialized(volume_manifest) {
                        Ok(bytes) => {
                            manifest_bytes = bytes;
                            // What the W-cut left in the head: the recheck compares the fresh head with it (`copy_verdict::cut_recheck`).
                            if let Some(h) = self.head_handle() {
                                manifest_etag = Some(h.etag().await);
                                let (head, _) = h.current().await;
                                commit = CutCommit { inc: head.inc, published, man: crate::head::manifest_id(&head.manifest), ver: head.ver };
                            }
                            Obs::Committed { published, cut_hw }
                        }
                        Err(e) => {
                            error = Some(e.into());
                            Obs::Err
                        }
                    },
                    // The commit wrote nothing, and nor has the cut: it starts over ([`PUBLISH_FLUSH_PASSES`]).
                    Err(CacheError::SlotLost { .. }) if starts < PUBLISH_FLUSH_PASSES => {
                        starts += 1;
                        (cut, next) = start(Req { owned: owner.is_some() });
                        continue;
                    }
                    Err(e) => {
                        error = Some(e);
                        Obs::Err
                    }
                },
                Next::PutMarker { slot } => {
                    // `owner` is set: the plan emits a marker only for an owned cut.
                    let put = match owner {
                        Some(owner) => match glidefs_kernels::purge_plan::markers_swept(cut.hw) {
                            Some(swept) => self.put_cut_marker(&hold, swept, content_store, owner, slot).await,
                            None => Err(CacheError::CutPlanProtocol),
                        },
                        None => Err(CacheError::CutPlanProtocol),
                    };
                    match put {
                        Ok(()) => Obs::Put,
                        Err(e) => {
                            error = Some(e);
                            Obs::Err
                        }
                    }
                }
                Next::PutSnapshot { slot } => {
                    match self.put_cut_manifest(&hold, content_store, slot, manifest_bytes.clone()).await {
                        Ok(put) => {
                            acked_manifest = put.manifest;
                            Obs::Put
                        }
                        Err(e) => {
                            warn!(error = %e, sequence = slot, attempt = cut.failed + 1, "failed to persist versioned snapshot");
                            Obs::Err
                        }
                    }
                }
                Next::Recheck => {
                    // A fresh GET of the head, after the snapshot landed: the cut is acknowledged only if the head still names its commit.
                    let read = match self.head_handle() {
                        Some(h) => h.read_stored().await.map_err(|e| e.to_string()),
                        None => Err("no head handle".to_string()),
                    };
                    match read {
                        // `copy_verdict::cut_recheck` judges the fresh head against the cut's own commit; the plan acts on its verdict.
                        Ok(r) => Obs::Rechecked(cut_recheck(
                            commit,
                            match r {
                                None => CutHead::Absent,
                                Some(r) => CutHead::Present {
                                    inc: r.head().inc,
                                    purging: r.head().life == crate::head::HeadLife::Purging,
                                    published: r.head().published,
                                    man: crate::head::manifest_id(&r.head().manifest),
                                    ver: r.head().ver,
                                },
                            },
                        )),
                        Err(e) => {
                            warn!(error = %e, "the cut's recheck could not read the head: the snapshot is tombed");
                            Obs::Err
                        }
                    }
                }
                Next::PutIx { slot } => {
                    // A cache with no index to write (a test's direct cut) has nothing to put: the router always passes its entry.
                    let put = match index {
                        Some(ix) => self.put_cut_index(&hold, content_store, ix, slot).await,
                        None => Ok(()),
                    };
                    match put {
                        Ok(()) => Obs::Put,
                        Err(e) => {
                            warn!(error = %e, sequence = slot, attempt = cut.failed + 1, "failed to persist the snapshot's index entry");
                            Obs::Err
                        }
                    }
                }
                Next::PutTomb { slot } => {
                    // A take-back is not bound by the request's age; a failed one is sent again after a doubling wait, as the snapshot PUT is.
                    if cut.failed > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(100 * (1 << (cut.failed - 1)))).await;
                    }
                    match content_store.put_snapshot_tomb(&self.inner.export_name, self.snap_inc()?, slot).await {
                        Ok(()) => Obs::Put,
                        Err(e) => {
                            warn!(error = %e, sequence = slot, attempt = cut.failed + 1, "failed to tomb a refused snapshot");
                            Obs::Err
                        }
                    }
                }
                Next::Done { slot, persisted } => {
                    if !persisted {
                        acked_manifest = None;
                    }
                    // Mutant `mut_hop_snapshot_before_head`: the head commits only now, after the snapshot that names its packs has landed.
                    if cfg!(feature = "mut_hop_snapshot_before_head") {
                        self.publish_live(content_store, volume_manifest).await?;
                    }
                    return Ok(SnapshotResult {
                        manifest_etag,
                        sequence: slot,
                        snapshot_persisted: persisted,
                        acked_manifest,
                        stats,
                        manifest_bytes,
                        already_cut: false,
                    });
                }
                Next::Fail(f) => {
                    return Err(error.take().unwrap_or(match f {
                        Fail::Expired => CacheError::OwnedCutExpired,
                        Fail::NotACut => CacheError::CutNotCommitted,
                        Fail::CutRefused => CacheError::CutRefused { sequence: cut.slot },
                        Fail::TombOwed => {
                            crate::block::content_store::note_tombs_owed();
                            tracing::error!(sequence = cut.slot, "a refused cut's snapshot could not be tombed: it stays, unindexed");
                            CacheError::CutTombOwed { sequence: cut.slot }
                        }
                        Fail::Flush | Fail::Commit | Fail::Marker | Fail::Protocol | Fail::Ended => CacheError::CutPlanProtocol,
                    }));
                }
            };
            let may_write = || owner.is_none()
                || glidefs_kernels::snapshot_owner::cut_may_write(
                    started.elapsed().as_secs(),
                    glidefs_kernels::snapshot_owner::OWNED_CUT_REQUEST_BOUND_SECS,
                );
            let plan = step(cut, obs, may_write());
            (cut, next) = if matches!(plan.1, Next::PutSnapshot { .. }) && plan.0.failed > 0 {
                // Charge backoff to the same window. Expiry during this wait
                // follows the kernel's normal tomb path for an ambiguous PUT.
                tokio::time::sleep(std::time::Duration::from_millis(100 * (1 << (plan.0.failed - 1)))).await;
                step(cut, obs, may_write())
            } else {
                plan
            };
        }
    }

    /// The incarnation a snapshot's keys carry (T3.2): the pack slot's, set when the head is read or created.
    pub(crate) fn snap_inc(&self) -> Result<u128, CacheError> {
        self.pack_slot().map(|s| s.inc)
    }

    /// Close an owner tag. Takes the flush lock, so every cut of the tag ahead of it has landed (and is listed) and every one behind it is
    /// refused: once this returns the tag's listing only shrinks (`snapshot_owner::a_closed_tags_listing_is_final`). Idempotent. Also
    /// removes the export's closed markers older than the request bound.
    ///
    /// A volume that was never cut takes one W-cut first: the purge of a head with no cut is one DELETE of the head, which would leave the
    /// marker (`purge_plan::markers_swept`). Once the head has a cut, a close commits nothing.
    pub async fn close_owner(
        &self,
        content_store: &ContentStore,
        volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
        owner: &str,
    ) -> Result<(), CacheError> {
        use glidefs_kernels::purge_plan::markers_swept;
        // The W-cut publishes, so the close holds the flush gate as a cut does.
        let _put = self.inner.flush_gate.enter().map_err(|_| CacheError::HandoffInProgress)?;
        let _flush_guard = self.inner.flush_lock.lock().await;
        let hold = _flush_guard.hold();
        let held_hw = match self.head_handle() {
            Some(handle) => handle.current().await.0.cut_hw,
            None => 0,
        };
        let swept = match markers_swept(held_hw) {
            Some(swept) => swept,
            None => {
                let (_, cut_hw) = self.commit_cut(&hold, content_store, volume_manifest).await?;
                markers_swept(cut_hw).ok_or(CacheError::CutNotCommitted)?
            }
        };
        content_store.put_owner_closed(&hold, swept, &self.inner.export_name, self.snap_inc()?, owner).await?;
        // `mut_closed_gc_outside_lock`: the sweep runs after the lock is gone, under a hold of a lock nobody else takes (a lie the mutation tells).
        let swept = if cfg!(feature = "mut_closed_gc_outside_lock") {
            drop(_flush_guard);
            let other = crate::block::cut_hold::CutLock::new();
            let guard = other.lock().await;
            content_store.gc_closed_owners(&crate::block::cut_hold::CutGuard::hold(&guard), &self.inner.export_name, self.snap_inc()?, glidefs_kernels::snapshot_owner::CLOSED_MARKER_KEEP_SECS).await
        } else {
            content_store.gc_closed_owners(&hold, &self.inner.export_name, self.snap_inc()?, glidefs_kernels::snapshot_owner::CLOSED_MARKER_KEEP_SECS).await
        };
        swept?;
        Ok(())
    }

    /// What `owner` cut of this export: one entry per owner marker, with whether its manifest exists.
    pub(crate) async fn owned_cut_view(
        &self,
        _hold: &crate::block::cut_hold::CutHold<'_>,
        content_store: &ContentStore,
        owner: &str,
    ) -> Result<Vec<(u64, bool)>, CacheError> {
        let name = &self.inner.export_name;
        let mut owned = Vec::new();
        for sequence in content_store.list_snapshots_owned(name, self.snap_inc()?, owner).await? {
            // Existence, not visibility.
            // A tombed snapshot (a cut the recheck refused) is not one the owner cut: the retry cuts again above its slot.
            let there = content_store.head_snapshot_etag(name, self.snap_inc()?, sequence).await? != crate::block::content_store::StoreHead::Absent;
            owned.push((sequence, there && !content_store.snapshot_tombed(name, self.snap_inc()?, sequence).await?));
        }
        Ok(owned)
    }

    /// Whether an owned retry answers the snapshot an earlier cut left at `sequence`: `cut_plan::retry_plan` over its index entry and, with none, the recheck of its
    /// manifest against the fresh head (`copy_verdict::cut_recheck`, as the cut's own). A refused snapshot is tombed (the retry then cuts again); a head or a
    /// manifest that cannot be read fails the retry loudly, nothing answered.
    async fn retry_answers(
        &self,
        _hold: &crate::block::cut_hold::CutHold<'_>,
        content_store: &ContentStore,
        index: Option<&super::CutIndex>,
        sequence: u64,
    ) -> Result<bool, CacheError> {
        use glidefs_kernels::copy_verdict::{cut_recheck, CutCommit, CutHead, Verdict};
        use glidefs_kernels::cut_plan::{retry_plan, Retry2};
        let name = &self.inner.export_name;
        let inc = self.snap_inc()?;
        let indexed = match index {
            Some(ix) => content_store.snapshot_indexed(&ix.db_path, &crate::block::registry::snapshot_id(name, inc, sequence)).await?,
            None => false,
        };
        let verdict = if indexed {
            Verdict::Commit
        } else {
            let bytes = content_store.get_snapshot(name, inc, sequence).await?.ok_or(CacheError::CutPlanProtocol)?;
            let handle = self.head_handle().ok_or_else(|| self.unheld(CacheError::NoHead))?;
            let read = handle.read_stored().await.map_err(|e| {
                tracing::error!(sequence, error = %e, "an owned retry could not read the head to recheck the snapshot it would answer");
                CacheError::Io(std::io::Error::other(e.to_string()))
            })?;
            let head = match read {
                None => CutHead::Absent,
                Some(r) => CutHead::Present {
                    inc: r.head().inc,
                    purging: r.head().life == crate::head::HeadLife::Purging,
                    published: r.head().published,
                    man: crate::head::manifest_id(&r.head().manifest),
                    ver: r.head().ver,
                },
            };
            cut_recheck(CutCommit { inc, published: sequence, man: crate::head::content_id(&bytes), ver: 0 }, head)
        };
        match retry_plan(indexed, verdict) {
            Retry2::Answer => Ok(true),
            Retry2::TombAndCut => {
                content_store.put_snapshot_tomb(name, inc, sequence).await?;
                Ok(false)
            }
        }
    }

    /// A cut's marker write: the only caller of `ContentStore::put_snapshot_owner`, and only with the cut's hold of the flush lock.
    async fn put_cut_marker(
        &self,
        _hold: &crate::block::cut_hold::CutHold<'_>,
        swept: glidefs_kernels::purge_plan::MarkersSwept,
        content_store: &ContentStore,
        owner: &str,
        sequence: u64,
    ) -> Result<(), CacheError> {
        content_store.put_snapshot_owner(_hold, swept, &self.inner.export_name, self.snap_inc()?, owner, sequence).await?;
        Ok(())
    }

    /// A cut's index entry write (`D/ix/{vol}/{inc}/{seq}`): after the snapshot and the recheck that committed it, with the cut's hold of the flush lock.
    async fn put_cut_index(
        &self,
        _hold: &crate::block::cut_hold::CutHold<'_>,
        content_store: &ContentStore,
        index: &super::CutIndex,
        sequence: u64,
    ) -> Result<(), CacheError> {
        let inc = self.snap_inc()?;
        let mut entry = index.entry.clone();
        entry.id = crate::block::registry::snapshot_id(&self.inner.export_name, inc, sequence);
        entry.inc = inc;
        entry.sequence = sequence;
        content_store.put_snapshot_index(&index.db_path, &entry).await?;
        Ok(())
    }

    /// A cut's manifest write: the only caller of `ContentStore::put_snapshot` outside tests and the collector's fixtures, and only with the
    /// cut's hold of the flush lock.
    async fn put_cut_manifest(
        &self,
        _hold: &crate::block::cut_hold::CutHold<'_>,
        content_store: &ContentStore,
        sequence: u64,
        manifest_bytes: Vec<u8>,
    ) -> Result<crate::block::content_store::PutAcked, crate::block::content_store::ContentStoreError> {
        // O5: the snapshot lands under the head's flush lock (`_hold`), after the head committed the packs it names. No epoch follows: the
        // collector scans heads, then snapshots, then manifests (`gc_scan::scan_after`), and holds a pass record that defers snapshot removal.
        let inc = self.snap_inc().map_err(|_| crate::block::content_store::ContentStoreError::PurgeIncomplete("no pack slot: the cut's incarnation is unknown"))?;
        content_store.put_snapshot(_hold, &self.inner.export_name, inc, sequence, manifest_bytes).await
    }

    /// The sequence `owner` already cut of this export, if any: the highest owner marker that has a manifest. Only the
    /// `mut_owner_check_outside_lock` mutation calls it (outside the lock, with a false hold): the proof's red.
    #[cfg(feature = "mut_owner_check_outside_lock")]
    pub(crate) async fn owned_cut_answer(
        &self,
        content_store: &ContentStore,
        owner: &str,
    ) -> Result<Option<u64>, CacheError> {
        let owned = self.owned_cut_view(&crate::block::cut_hold::CutLock::new().lock().await.hold(), content_store, owner).await?;
        Ok(glidefs_kernels::snapshot_owner::retry_answer(&owned))
    }
}


/// The live manifest's bytes. A fn of its own so the read guard is dropped before the cut's next await.
fn serialized(
    volume_manifest: &Arc<parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>>,
) -> Result<Vec<u8>, crate::block::volume_manifest::VolumeManifestError> {
    volume_manifest.read().serialize()
}

/// Whether a failed manifest publish may be retried in place. A `SlotLost` rebuilt the manifest from the stored head, so a second
/// commit would land a manifest that does not name this pass's blocks: it never retries here, whatever arm follows.
pub(super) fn publish_error_retries_in_place(e: &CacheError) -> bool {
    !matches!(e, CacheError::SlotLost { .. } | CacheError::SlotLostUnreadable(_))
}
