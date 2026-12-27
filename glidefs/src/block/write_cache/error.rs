use thiserror::Error;

use crate::block::content_store::ContentStoreError;

impl CacheError {
    /// A block's bytes were not the ones its index names: the cached index has been dropped.
    pub(super) fn is_damaged_block(&self) -> bool {
        matches!(self, Self::HashMismatch { .. } | Self::DecompressFailed(_))
    }

    /// Whether a read that failed so is made once more, from the manifest on. A damaged block is, and so is a pack that is not in the store: a
    /// compaction replaced it and the collector deleted it after this read took the chunk's pack list. The manifest names the replacement
    /// before the old pack can go, so the second read finds it. A pack the manifest still names fails that read too.
    pub(super) fn read_again(&self) -> bool {
        self.is_damaged_block() || matches!(self, Self::ContentStore(ContentStoreError::ObjectStore(object_store::Error::NotFound { .. })))
    }
}

/// Errors that can occur during cache operations.
#[derive(Error, Debug)]
pub enum CacheError {
    /// The head was written after this writer's map was read (`cache_loss::map_still_current`): nothing was seized. The attach is run again.
    #[error("retry_later: another writer wrote the volume's head during this attach; nothing was seized")]
    HeadMoved,

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[allow(dead_code)]
    #[error("Cache not ready for I/O operations")]
    NotReady,

    /// A handoff froze the flush gate: nothing PUTs to the store until the handoff ends (`handoff_phase::flush_enter`).
    #[error("a handoff is in progress; the store is not written")]
    HandoffInProgress,

    #[allow(dead_code)]
    #[error("Cache is shutting down")]
    ShuttingDown,

    /// An attach of the volume waits for the flush lock, so the flush gave up its uploads (`CutLock::attach_waits`). Its blocks stay
    /// claimed in the flushing file, and the next flush uploads them from there.
    #[error("retry_later: an attach of the volume stopped the upload; its blocks stay on the local disk until the next one")]
    AttachWaits,

    /// The owner tag was closed and the owner cut nothing: the cut is refused (`snapshot_owner::owned_cut_decision`).
    #[error("owner_closed: owner tag '{0}' is closed")]
    OwnerClosed(String),

    /// The owned cut's request outlived the bound before it wrote: nothing was written (`snapshot_owner::cut_may_write`).
    #[error("owned cut expired before it wrote")]
    OwnedCutExpired,

    /// The head answered a W-cut commit that is not the cut's (`cut_hw` below its slot, or slot 0): nothing was written (`cut_plan::Fail::NotACut`).
    #[error("the head's answer to the cut's commit is not a cut: nothing was written")]
    CutNotCommitted,

    /// The head moved, was purged or is gone between the cut's commit and its recheck (or the entry could not be written): the snapshot is tombed and the cut is
    /// not acknowledged; a retry cuts again (`cut_plan::Fail::CutRefused`).
    #[error("cut {sequence} was refused: the head no longer names its commit; the snapshot is tombed")]
    CutRefused { sequence: u64 },

    /// The tomb of a refused cut's snapshot could not be written: the unindexed object stays and is counted (`cut_plan::Fail::TombOwed`).
    #[error("cut {sequence} was refused and its snapshot could not be tombed")]
    CutTombOwed { sequence: u64 },

    /// `cut_plan` met a reply it did not ask for, or a step after the cut ended: a bug, never a store state; nothing further was written.
    #[error("the cut plan met an unexpected reply: nothing further was written")]
    CutPlanProtocol,

    #[error("Invalid cache metadata")]
    InvalidMetadata,

    #[error("Offset {0} exceeds device size {1}")]
    OffsetOutOfBounds(u64, u64),

    #[error("Content store error: {0}")]
    ContentStore(#[from] ContentStoreError),

    #[error("Block hash mismatch: expected {expected}, got {actual}")]
    HashMismatch { expected: String, actual: String },

    #[error("LZ4 decompression failed: {0}")]
    DecompressFailed(String),

    #[allow(dead_code)]
    #[error(
        "Unsupported block size {0}: must not exceed {1} (ZERO_BLOCK_BYTES is compiled for this size)"
    )]
    UnsupportedBlockSize(usize, usize),

    /// A flush skipped dirty blocks because their data failed the write-time
    /// CRC check. The flush is not a complete cut of the volume, so it must not
    /// be published as a snapshot or drain-complete. The skipped blocks stay
    /// dirty and are retried by the next flush.
    #[error("flush skipped {crc_mismatched} block(s) that failed their CRC check; not publishing")]
    FlushSkippedBlocks { crc_mismatched: usize },

    /// A flush failed and its claimed blocks could not be copied back from the flushing file: they stay SYNCING in it and the next flush
    /// retries (`flush_kernel::Event::Stranded`). Nothing was dropped.
    #[error("flush failed; {blocks} claimed block(s) could not be copied back and stay in the flushing file")]
    FlushStranded { blocks: usize },

    /// A flush could not rotate: an earlier flushing file stood in its way and could not be removed. It flushed nothing, so a cut that
    /// ran it must not be published (`cut_publish::pass_verdict`).
    #[error("flush could not rotate (an earlier flushing file is in the way); not publishing")]
    FlushBlocked,

    /// [`Self::FlushBlocked`] or [`Self::FlushStranded`] that no later pass can lift (`flushing_file::rotation_stuck`): a drain ends on it.
    #[error("a sync of the local cache failed earlier and the flushing file cannot be retired: nothing more is uploaded until glidefs is restarted")]
    FlushStuck,

    #[error("a materialization step was taken out of order")]
    MaterializationOrder,

    #[error("Block evicted during flush — retry with backfill")]
    BlockEvicted,

    /// The WAL could not be opened (not because another process holds it). It is left on disk: it holds the dirty marks of writes the guest
    /// was told are durable (`flushing_file::wal_open_verdict`).
    #[error("WAL {path} could not be opened and was left in place: {source}")]
    WalUnreadable { path: std::path::PathBuf, source: std::io::Error },

    /// A flushing file is on disk and the rotation marker that says which writes it holds is missing or unreadable, and the `.meta` has none
    /// either: recovery cannot tell the flushing file's writes from the active file's, so it refuses to open and touches nothing.
    #[error("flushing file {0} has no readable rotation boundary; not opening the cache")]
    RotationBoundaryLost(std::path::PathBuf),

    /// A fresh cache was asked for over a directory holding an earlier export's unflushed state; nothing was touched
    /// (`flushing_file::fresh_open_verdict`).
    #[error("cache directory holds an earlier export's {what} ({path}); not opening a fresh cache over it")]
    StaleCacheState { what: &'static str, path: std::path::PathBuf },

    /// The head carries a writer mark this cache directory does not own: a writer attached, acknowledged writes, and did not drain, and this
    /// directory is not that writer's (a lost or replaced cache, or another node's). Opening it would serve the last published head and drop the
    /// acknowledged writes silently, so nothing is opened. `attach_id` names the writer; `since_version` is the head version it attached at. The
    /// operator accepts the loss with `POST /api/exports/{name}/rollback`, naming both (`HeadRegister::rollback`).
    #[error("cache lost: the head holds writer mark {attach_id:032x} (set at head version {since_version}) and this cache does not own it; acknowledged writes may be unpublished (accept the loss with a rollback)")]
    /// `holder` (`(node_id << 64) | incarnation`, `0`: not recorded) and `inc` are the marked head's.
    CacheLost { attach_id: u128, since_version: u64, holder: u128, inc: u128 },

    /// A file this cache wrote for itself does not check (`local_record`): it is never read as absent, never written, or an older format. The
    /// open decides what becomes of the directory (`local_record::damaged_open`).
    #[error("local_file_damaged: {} does not check ({what}); {}", path.display(), crate::block::local_record::way_out(path))]
    LocalDamaged { path: std::path::PathBuf, what: &'static str },

    /// The writer holds no head to commit through (`WriteCache::set_head` was never called): nothing was published.
    #[error("no head: the writer holds no head register handle, so it commits nothing")]
    NoHead,

    /// The writer holds no head to name its packs under (`WriteCache::set_head` was never called) or the kernel refused the slot
    /// (`pack_window::may_name`). Nothing was uploaded.
    #[error("no pack slot: the writer cannot name a pack (no V_own, or the slot is exhausted)")]
    NoPackSlot,

    /// The head moved by one foreign commit while this writer's pack sat at the slot after it (`manifest_publish::on_conflict` `SlotLost`): the
    /// manifest was rebuilt from the stored head and `restaged` blocks will be uploaded again at the next slot. Not a publish ending: the flush
    /// retries (s4.3).
    #[error("the head moved by one foreign commit: rebuilt from it, {} block(s) re-staged at the next slot", restage.len())]
    SlotLost { restage: Vec<u64> },

    /// A `SlotLost` whose stored head could not be read as a manifest: the head handle adopted it but the in-memory manifest was not rebuilt, so
    /// nothing may commit on it. Never retried in place; the writer is fenced and re-attaching reads the head again.
    #[error("the head moved by one foreign commit and its manifest is unreadable: {0}")]
    SlotLostUnreadable(String),

    #[error("Volume manifest error: {0}")]
    VolumeManifest(#[from] crate::block::volume_manifest::VolumeManifestError),

    /// WAL is held exclusively by another process. During a graceful
    /// handoff, the predecessor must release its WAL before the successor
    /// opens — this error indicates the protocol failed and the daemons
    /// would otherwise both write to the same WAL. The successor must
    /// abort and let the predecessor revive.
    #[error("WAL file is locked by another process (pid in flock owner): {0}")]
    Locked(std::path::PathBuf),

    /// Single-attach fence tripped: a strictly newer generation has taken this
    /// volume, so this writer has been superseded and must not commit. Terminal
    /// — unlike a transient manifest race, retrying cannot succeed. The caller
    /// must stop the flush loop and tear the export down (the guest's writes
    /// since the last successful sync are dropped, which is correct: this node
    /// was partitioned and those writes were never durably committed).
    ///
    /// `newer_owner`: a newer token was seen. A write path latched for another reason refuses with this error too, with it unset: the API
    /// then never says `superseded` (`manifest_publish::says_superseded`).
    #[error("fenced: volume taken by generation {superseded_by} lease {superseded_by_lease} (this writer holds generation {held} lease {held_lease})")]
    Fenced { held: u64, held_lease: u64, superseded_by: u64, superseded_by_lease: u64, newer_owner: bool },
}

impl CacheError {
    /// Create an OffsetOutOfBounds error. Marked cold since bounds checks rarely fail.
    #[cold]
    #[inline(never)]
    pub fn offset_out_of_bounds(offset: u64, device_size: u64) -> Self {
        CacheError::OffsetOutOfBounds(offset, device_size)
    }

    /// Create an InvalidMetadata error. Marked cold since metadata is rarely corrupt.
    #[cold]
    #[inline(never)]
    pub fn invalid_metadata() -> Self {
        CacheError::InvalidMetadata
    }

    /// What a failed manifest publish does to the writer's work (`manifest_publish::ending_of`, the one rule the router's drain and the
    /// flush scheduler share); `None` for an error that is not a refused publish (a transient store error: retry).
    ///
    /// `Abandon`: a strictly newer token owns the volume (`Fenced`) or the manifest was purged. `Halt`: another version stands under a lower
    /// or no token, or the backend names no version (nothing proves this writer superseded: keep its dirty blocks, surface it). A different
    /// version under the writer's own token never gets here: `publish_manifest` rebases onto it.
    pub fn publish_ending(&self) -> Option<glidefs_kernels::manifest_publish::Ending> {
        use glidefs_kernels::manifest_publish::{Failure, ending_of};
        let failure = match self {
            CacheError::Fenced { .. } => Failure::Fenced,
            CacheError::ContentStore(e) => e.publish_failure()?,
            _ => return None,
        };
        Some(ending_of(failure))
    }
}
