//! Write-behind cache for NBD devices.
//!
//! This module implements a local SSD cache that provides fast FLUSH semantics
//! while asynchronously syncing data to S3. The cache uses typestate to enforce
//! proper lifecycle management at compile time.
//!
//! # Lock-Free Design
//!
//! Block states and presence tracking use lock-free atomics to avoid contention
//! under high write concurrency. State transitions use compare-and-swap (CAS)
//! operations, and presence bits use atomic OR.
//!
//! The data file uses positional I/O (pread/pwrite) which is thread-safe per
//! POSIX semantics, eliminating the need for any locking on the hot path.

#[cfg(any(test, feature = "test-utils"))]
pub mod compact;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod compact;
mod claim;
mod config;
mod error;
mod flush;
mod order;
mod init;
pub(crate) mod inner;
mod read;
mod recovery;
mod write;

#[cfg(test)]
mod tests;

use std::marker::PhantomData;
use std::sync::Arc;

/// Directory fsyncs that failed after the flushing file's unlink (`glidefs_unlink_dir_sync_failures_total`): every FLUSH retries the sync and fails
/// until it succeeds, so this counts the failures an operator would otherwise see only as failing flushes.
pub static UNLINK_DIR_SYNC_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Directory fsyncs that failed before a rotation (`glidefs_rotation_dir_sync_failures_total`): the rotation did not run and the flush failed; the
/// next flush retries the sync before anything else.
pub static ROTATION_DIR_SYNC_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Slots of a failed write that could not be emptied (`glidefs_slot_punch_failures_total`, expected 0): that cache refuses writes until a restart.
pub static SLOT_PUNCH_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

use crate::block::state::Draining;

pub use config::WriteCacheConfig;
pub use error::CacheError;
pub use claim::{ClaimCap, ClaimSet, ZcPin};
#[cfg(any(test, feature = "test-utils"))]
pub use claim::ZcSlotHold;
pub use order::{Committed, Landed, Promoted};
pub use flush::MaterializationClaim;
#[cfg(all(target_os = "linux", feature = "ublk"))]
pub use read::{ChunkPlanEntry, ChunkSource, ReadPlan};
#[cfg(all(target_os = "linux", feature = "ublk"))]
pub use inner::SyncFile;
pub use inner::HandoffPhase;
pub use inner::set_successor_passive;
pub(crate) use inner::successor_passive;
use inner::CacheInner;

#[cfg(feature = "test-utils")]
pub use inner::{
    FlushSyncPoints, FlushStep, FlushGateEvent,
    PromoteSyncPoints, PromoteStep, PromoteGateEvent,
    ReadSyncPoints, ReadStep, ReadGateEvent,
};

/// Statistics from a flush operation.
#[derive(Debug, Default)]
pub struct FlushStats {
    /// Total blocks claimed from the dirty set (CAS DIRTY→SYNCING) for this
    /// flush cycle. Includes blocks that were later skipped (CRC mismatch,
    /// concurrent re-dirty). Zero means no dirty blocks existed.
    pub blocks_claimed: usize,
    /// Blocks skipped (already in S3 or zero blocks).
    pub blocks_deduped: usize,
    /// Blocks left dirty because a concurrent write re-dirtied them during
    /// the flush cycle. Detected either by CAS failure on SYNCING→NOT_PRESENT
    /// or by CRC mismatch when the block is no longer SYNCING.
    pub blocks_cas_failed: usize,
    /// Blocks skipped due to CRC32 mismatch. Includes both benign write races
    /// (a concurrent write landed between CRC pre-pass and rotation, producing
    /// a stale baseline CRC — these also increment `blocks_cas_failed`) and
    /// genuine SSD read instability (state still SYNCING, `blocks_cas_failed`
    /// NOT incremented). Occasional spikes under write-heavy workloads are
    /// expected; a persistent non-zero delta of
    /// `blocks_crc_mismatched - blocks_cas_failed` at low write rates warrants
    /// SSD health investigation.
    pub blocks_crc_mismatched: usize,
    /// Subset of `blocks_crc_mismatched` explained by a concurrent write (the
    /// drained baseline was stale because a newer write re-recorded one, or the
    /// block was re-dirtied). Retrying such a block is safe; the remainder
    /// (`blocks_crc_mismatched - blocks_crc_raced`) is unexplained and means the
    /// cache file may be corrupt.
    pub blocks_crc_raced: usize,
    /// CRC queue entries drained this flush cycle. Includes duplicates from
    /// overwrites to the same page between flushes.
    pub crc_entries_drained: usize,
    /// Unique blocks with CRC data after dedup (queue entries collapsed to
    /// one entry per page). Ratio of drained/unique = duplication factor.
    pub crc_unique_blocks: usize,
    /// Blocks skipped by cross-flush dedup: an existing pack for the same
    /// chunk already has an entry at the same chunk_offset with the same hash.
    pub blocks_cross_deduped: usize,
    /// Number of pack objects uploaded.
    pub packs_uploaded: usize,
    /// Number of pack uploads skipped (content-addressed pack already exists).
    pub packs_skipped: usize,
    /// Total bytes uploaded to S3.
    pub bytes_uploaded: u64,
    /// Chunk indices that gained a pack this flush cycle (i.e. were written).
    /// Drives the flush scheduler's per-chunk age map for cooldown compaction.
    /// Empty when no packs were uploaded.
    pub touched_chunks: std::collections::HashSet<u32>,
    /// The flush returned before it rotated, because an earlier flushing file stood in its way: it flushed nothing, though blocks may be
    /// dirty. A cut never publishes after such a pass (`glidefs_kernels::cut_publish::pass_verdict`).
    pub rotation_blocked: bool,
}

impl FlushStats {
    /// Count another pass of the same flush.
    fn add(&mut self, other: FlushStats) {
        let FlushStats {
            blocks_claimed,
            blocks_deduped,
            blocks_cas_failed,
            blocks_crc_mismatched,
            blocks_crc_raced,
            crc_entries_drained,
            crc_unique_blocks,
            blocks_cross_deduped,
            packs_uploaded,
            packs_skipped,
            bytes_uploaded,
            touched_chunks,
            rotation_blocked,
        } = other;
        self.blocks_claimed += blocks_claimed;
        self.blocks_deduped += blocks_deduped;
        self.blocks_cas_failed += blocks_cas_failed;
        self.blocks_crc_mismatched += blocks_crc_mismatched;
        self.blocks_crc_raced += blocks_crc_raced;
        self.crc_entries_drained += crc_entries_drained;
        self.crc_unique_blocks += crc_unique_blocks;
        self.blocks_cross_deduped += blocks_cross_deduped;
        self.packs_uploaded += packs_uploaded;
        self.packs_skipped += packs_skipped;
        self.bytes_uploaded += bytes_uploaded;
        self.touched_chunks.extend(touched_chunks);
        self.rotation_blocked |= rotation_blocked;
    }
}

/// The index entry a cut writes (`cut_plan::Next::PutIx`).
#[derive(Debug, Clone)]
pub struct CutIndex {
    /// The database path the index lives under (`{db}/ix/...`).
    pub db_path: String,
    /// The entry a cut writes at its slot: `id`, `inc` and `sequence` are the cut's own and are filled in when it writes.
    pub entry: crate::block::registry::SnapshotEntry,
}

/// Result of a snapshot operation.
#[derive(Debug)]
pub struct SnapshotResult {
    /// S3 ETag of the uploaded manifest (if the backend provides one).
    pub manifest_etag: Option<String>,
    /// Sequence number at the snapshot cut point.
    pub sequence: u64,
    /// Whether the versioned snapshot was persisted to S3.
    /// `false` means the manifest was saved but the versioned snapshot key wasn't.
    pub snapshot_persisted: bool,
    /// The manifest as the store acknowledged its PUT (`Some` only when `snapshot_persisted`). No reader since DESIGN-v5.2 T5 deleted the snapshot manifest cache; P7 (cut_plan) removes it with the cut path it lives in.
    pub acked_manifest: Option<crate::block::content_store::StoreObject<std::sync::Arc<crate::block::volume_manifest::VolumeManifest>>>,
    /// Flush statistics.
    pub stats: FlushStats,
    /// Serialized manifest bytes captured under the flush lock.
    /// Used for tag publishing to ensure point-in-time consistency.
    pub manifest_bytes: Vec<u8>,
    /// The owner's earlier cut answered (no new cut was made): `sequence` is that cut's, and `manifest_bytes`
    /// and `stats` are empty.
    pub already_cut: bool,
}

/// Write-behind cache with typestate lifecycle management.
///
/// The cache progresses through states:
/// - `Initializing`: Loading local cache
/// - `Recovering`: Syncing dirty blocks from previous session
/// - `Active`: Serving I/O, only state where read/write/flush are allowed
/// - `Draining`: Syncing all blocks before shutdown
pub struct WriteCache<S> {
    pub(super) inner: Arc<CacheInner>,
    pub(super) _state: PhantomData<S>,
}

#[allow(dead_code)]
impl WriteCache<Draining> {
    /// Finish draining and drop the cache.
    pub fn finish(self) {
        tracing::info!("cache drained and closed");
    }
}

// Loom concurrency tests: glidefs/loom-tests/
// Tests the REAL SparseStateMap under exhaustive interleaving exploration.
// The `loom` cargo feature swaps std atomics for loom atomics in block_map.rs.
// Run: cd loom-tests && cargo test --release
