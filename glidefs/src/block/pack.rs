#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! Content-addressed pack format (GLPK v4) for S3 block storage.
//!
//! Packs batch multiple compressed blocks into a single S3 object to reduce
//! per-object overhead and improve throughput. The block index is a footer,
//! enabling streaming writes (blocks upload as they're produced via
//! `WriteMultipart`, with the index appended at the end).
//!
//! ## Wire Format
//!
//! ```text
//! Pack Header (16 bytes, fixed):
//!   magic:        [u8; 4]  = b"GLPK"
//!   version:      u16 LE   = 4
//!   block_count:  u16 LE
//!   chunk_size:   u32 LE   (uncompressed block size, e.g. 131072 = 128KB)
//!   _reserved:    [u8; 4]  = [0; 4]
//!
//! Block Data (immediately after header):
//!   [LZ4-compressed blocks, concatenated]
//!   Offsets in the index point into this region (absolute from pack start).
//!
//! Index Checksum (16 bytes, the footer starts here):
//!   sum:            [u8; 16]  (BLAKE3-128 of the block index and the trailer)
//!
//! Block Index (block_count * 28 bytes):
//!   hash:           [u8; 16]  (BLAKE3-128 of uncompressed data)
//!   chunk_offset:   u32 LE    (block offset within chunk, 0–1023)
//!   offset:         u32 LE    (byte offset from start of pack file)
//!   comp_length:    u32 LE    (compressed size in bytes)
//!
//! Trailer (8 bytes):
//!   block_count:  u16 LE      (enables suffix-only reads without header)
//!   version:      u16 LE      = 4
//!   magic:        [u8; 4]     = b"GLIX"
//! ```

use std::io;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use glidefs_kernels::multipart_abort::{Next as AbortNext, Phase as UploadPhase, Reply as AbortReply, abort_next, needs_abort};
use object_store::{MultipartUpload, PutPayload};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{error, warn};

use super::block_map::{Blake3Hash, blake3_128};

use glidefs_kernels::pack_index::{Footer, footer_verdict};
use glidefs_kernels::pack_layout;

pub const PACK_MAGIC: &[u8; 4] = &pack_layout::MAGIC;
pub const PACK_VERSION: u16 = pack_layout::VERSION;
/// Default flush threshold: 1 chunk worth of dirty blocks triggers a flush.
/// 128 MiB chunk / 128 KiB block = 1024 blocks.
pub const DEFAULT_FLUSH_THRESHOLD: usize = 1024;
pub const PACK_HEADER_SIZE: usize = 16;
/// Index entry size (28 bytes with chunk_offset).
pub const PACK_INDEX_ENTRY_SIZE: usize = 28;
/// Trailer magic identifying footer-indexed packs.
pub const TRAILER_MAGIC: &[u8; 4] = &pack_layout::TRAILER_MAGIC;
/// Trailer size: block_count (2) + version (2) + magic (4).
pub const TRAILER_SIZE: usize = 8;
/// The checksum in front of the index.
pub const INDEX_SUM_SIZE: usize = 16;

/// The length of a pack's footer (checksum, index, trailer): what a suffix read must hold.
pub const fn pack_footer_len(block_count: usize) -> usize {
    INDEX_SUM_SIZE + block_count * PACK_INDEX_ENTRY_SIZE + TRAILER_SIZE
}

/// Replies and objects refused because their bytes are not what their writer wrote, rendered by `GET /metrics` as
/// `glidefs_store_damaged_total{object=...}`. A reply healed by the second read counts too.
pub static DAMAGED_PACK_INDEX: AtomicU64 = AtomicU64::new(0);
pub static DAMAGED_BLOCK: AtomicU64 = AtomicU64::new(0);

/// 8-byte pack identifier, derived from content hash.
///
/// Content-addressed: identical blocks at identical offsets produce the
/// same PackId, enabling cross-export dedup on shared S3 prefixes.
/// Collision-safe per chunk (birthday bound ~4.3 billion).
/// Hex representation distributes uniformly for S3 prefix sharding.
pub type PackId = u64;

/// Generate a random pack ID (used only by tests that don't care about content addressing).
#[cfg(test)]
pub fn new_pack_id() -> PackId {
    rand::random::<u64>()
}

/// Compute a content-addressed pack ID from sorted blocks.
///
/// BLAKE3 hash over the format domain (`PACK_MAGIC`, `PACK_VERSION`) and then `(chunk_offset, block_hash, comp_length, compressed_data)`
/// for each block, truncated to u64. Deterministic: same blocks in the same
/// order always produce the same ID.
///
/// Blocks must be sorted by chunk_offset before calling (the flush and
/// compaction paths already ensure this).
pub fn content_pack_id(blocks: &[(super::block_map::Blake3Hash, u32, bytes::Bytes)]) -> PackId {
    let mut hasher = blake3::Hasher::new();
    // The GLPK format version is the domain (s3.3): `pack_layout::thm_cids_of_different_format_versions_never_collide`.
    hasher.update(&pack_layout::cid_domain(PACK_VERSION));
    for (hash, chunk_offset, compressed) in blocks {
        hasher.update(&chunk_offset.to_le_bytes());
        hasher.update(hash.as_bytes());
        #[allow(clippy::cast_possible_truncation)]
        let compressed_len_u32 = compressed.len() as u32; // compressed block < 4GB
        hasher.update(&compressed_len_u32.to_le_bytes());
        hasher.update(compressed);
    }
    let hash = hasher.finalize();
    u64::from_le_bytes(hash.as_bytes()[..8].try_into().unwrap())
}

// ============================================================================
// GLPK v4 — footer-indexed packs with streaming writes
// ============================================================================

/// One entry in a pack's block index. Includes `chunk_offset` so packs are
/// self-describing for the chunk-based architecture (no external `.meta` needed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackIndexEntry {
    pub hash: Blake3Hash,
    /// Block offset within chunk (0–1023 for 128 MiB / 128 KB).
    pub chunk_offset: u32,
    /// Byte offset from start of pack file to the compressed block data.
    pub offset: u32,
    /// Compressed size in bytes.
    pub comp_length: u32,
}

/// Parsed pack header + block index.
#[derive(Debug)]
#[allow(dead_code)]
pub struct PackIndex {
    pub block_count: u16,
    pub chunk_size: u32,
    pub entries: Vec<PackIndexEntry>,
}

/// The 16-byte header of a v3 pack. The one definition both upload paths use (s3.3: the small and the multipart path write the same bytes).
fn pack_header(block_count: u16, chunk_size: u32) -> [u8; PACK_HEADER_SIZE] {
    pack_layout::header(block_count, chunk_size)
}

/// The index entries of blocks laid out back to back after the header, given `(hash, chunk_offset, compressed length)` in file order.
fn pack_entries(blocks: impl Iterator<Item = (Blake3Hash, u32, usize)>) -> io::Result<Vec<PackIndexEntry>> {
    let mut entries = Vec::with_capacity(blocks.size_hint().0);
    let mut running_offset = PACK_HEADER_SIZE as u32;
    for (hash, chunk_offset, len) in blocks {
        let comp_length = len as u32;
        entries.push(PackIndexEntry { hash, chunk_offset, offset: running_offset, comp_length });
        running_offset = running_offset.checked_add(comp_length).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("pack data exceeds u32::MAX bytes at block {}", entries.len()))
        })?;
    }
    Ok(entries)
}

/// Everything after the block data: the checksum, the block index (28 bytes per entry) and the 8-byte trailer.
fn pack_footer(entries: &[PackIndexEntry], block_count: u16) -> Vec<u8> {
    let mut buf = Vec::with_capacity(pack_footer_len(entries.len()));
    buf.extend_from_slice(&[0u8; INDEX_SUM_SIZE]);
    for entry in entries {
        buf.extend_from_slice(&pack_layout::entry(&entry.hash.0, entry.chunk_offset, entry.offset, entry.comp_length));
    }
    buf.extend_from_slice(&pack_layout::trailer(block_count));
    let sum = blake3_128(&buf[INDEX_SUM_SIZE..]);
    buf[..INDEX_SUM_SIZE].copy_from_slice(sum.as_bytes());
    buf
}

/// Assemble a v3 pack from pre-compressed blocks (in-memory).
///
/// `blocks` contains `(hash, chunk_offset, compressed_data)` triples.
/// Entries are sorted by `chunk_offset` before writing for read locality.
/// Returns the complete pack bytes and the sorted index entries.
///
/// For production uploads, prefer [`stream_pack_to_writer`] which streams
/// blocks to S3 via `WriteMultipart` without buffering the entire pack.
#[allow(dead_code)]
pub fn assemble_pack(
    mut blocks: Vec<(Blake3Hash, u32, Vec<u8>)>,
    chunk_size: u32,
) -> io::Result<(Vec<u8>, Vec<PackIndexEntry>)> {
    blocks.sort_by_key(|&(_, co, _)| co);

    let block_count: u16 = blocks.len().try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("block count {} exceeds u16::MAX", blocks.len()),
        )
    })?;

    let entries = pack_entries(blocks.iter().map(|(hash, co, c)| (*hash, *co, c.len())))?;
    let total_compressed: usize = blocks.iter().map(|(_, _, c)| c.len()).sum();
    let footer = pack_footer(&entries, block_count);
    let total_size = PACK_HEADER_SIZE + total_compressed + footer.len();
    let mut buf = Vec::with_capacity(total_size);

    buf.extend_from_slice(&pack_header(block_count, chunk_size));

    // -- Block Data (consumes blocks — each Vec<u8> freed after copy) --
    for (_, _, compressed) in blocks {
        buf.extend_from_slice(&compressed);
    }

    buf.extend_from_slice(&footer);

    debug_assert_eq!(buf.len(), total_size);
    Ok((buf, entries))
}

/// S3 multipart part size. Must be ≥ 5 MiB (S3 minimum for non-final parts).
/// Larger parts mean fewer requests (less per-request overhead) at the cost of
/// more buffered bytes per in-flight part. This is an efficiency knob; it does
/// not affect the concurrency bound (that's [`BoundedMultipart`]'s semaphore).
const PART_SIZE: usize = 8 * 1024 * 1024;
// The largest upload request is what `request_bound` proves is given up before an attach is.
const _: () = assert!(PART_SIZE as u64 == glidefs_kernels::request_bound::PART_BYTES);

/// Process-wide counts of how multipart uploads ended without completing, rendered by `GET /metrics` as
/// `glidefs_multipart_abort_total{result=...}`. `abandoned` and `unscheduled` mean an upload may still hold billed parts: each also logs
/// at ERROR, and the bucket's `AbortIncompleteMultipartUpload` rule is the only thing left to reclaim them.
pub static ABORT_ABORTED: AtomicU64 = AtomicU64::new(0);
pub static ABORT_RETRIED: AtomicU64 = AtomicU64::new(0);
pub static ABORT_ABANDONED: AtomicU64 = AtomicU64::new(0);
pub static ABORT_UNSCHEDULED: AtomicU64 = AtomicU64::new(0);
/// Drop-spawned aborts that had not finished when the runtime or the process ended (counted by [`drain_drop_aborts`] or by the task's guard).
pub static ABORT_SHUTDOWN_PENDING: AtomicU64 = AtomicU64::new(0);
/// Drop-spawned aborts in flight, and the wake for [`drain_drop_aborts`].
static DROP_ABORTS_PENDING: AtomicU64 = AtomicU64::new(0);
static DROP_ABORTS_NOTIFY: tokio::sync::Notify = tokio::sync::Notify::const_new();
/// Set once a drain gave up and counted what was left: a guard dropped after that does not count its abort again.
static SHUTDOWN_PENDING_REPORTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Registered for the life of one Drop-spawned abort. Dropped unfinished (the runtime shut down under it) it counts and logs the lost abort.
struct DropAbortGuard {
    finished: bool,
}

impl DropAbortGuard {
    fn new() -> Self {
        DROP_ABORTS_PENDING.fetch_add(1, Ordering::SeqCst);
        Self { finished: false }
    }
}

impl Drop for DropAbortGuard {
    fn drop(&mut self) {
        if !self.finished && !SHUTDOWN_PENDING_REPORTED.load(Ordering::SeqCst) {
            ABORT_SHUTDOWN_PENDING.fetch_add(1, Ordering::Relaxed);
            error!("a multipart abort was cut off by runtime shutdown; its parts stay billed until the bucket's AbortIncompleteMultipartUpload rule runs");
        }
        DROP_ABORTS_PENDING.fetch_sub(1, Ordering::SeqCst);
        DROP_ABORTS_NOTIFY.notify_waiters();
    }
}

/// Graceful shutdown: wait up to `bound` for the Drop-spawned aborts in flight. Any left are counted (`shutdown_pending`) and logged at
/// ERROR; a hard kill after that is backstopped only by the bucket's lifecycle rule. Returns how many were left.
pub async fn drain_drop_aborts(bound: Duration) -> u64 {
    let deadline = tokio::time::Instant::now() + bound;
    loop {
        let notified = DROP_ABORTS_NOTIFY.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let left = DROP_ABORTS_PENDING.load(Ordering::SeqCst);
        if left == 0 {
            return 0;
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            let left = DROP_ABORTS_PENDING.load(Ordering::SeqCst);
            if left > 0 {
                SHUTDOWN_PENDING_REPORTED.store(true, Ordering::SeqCst);
                ABORT_SHUTDOWN_PENDING.fetch_add(left, Ordering::Relaxed);
                error!(left, "multipart aborts still pending at shutdown; their parts stay billed until the bucket's AbortIncompleteMultipartUpload rule runs");
            }
            return left;
        }
    }
}

/// The pause before abort attempt `attempt + 1`: 100 ms doubling (100, 200, 400, 800 ms; under 1.5 s for the whole bound).
fn abort_backoff(attempt: u32) -> Duration {
    Duration::from_millis(100 << attempt.min(6))
}

/// Abort `upload` until the store acknowledges it, says it no longer exists, or `MAX_ABORT_ATTEMPTS` have failed
/// (`glidefs_kernels::multipart_abort::abort_next` decides each step). True when the upload holds nothing afterwards.
async fn abort_upload(upload: &mut Box<dyn MultipartUpload>) -> bool {
    let mut attempt = 0u32;
    loop {
        let reply = match upload.abort().await {
            Ok(()) => AbortReply::Aborted,
            Err(object_store::Error::NotFound { .. }) => AbortReply::Gone,
            Err(e) => {
                warn!(attempt, error = %e, "multipart abort failed");
                AbortReply::Failed
            }
        };
        match abort_next(attempt, reply) {
            AbortNext::Done => {
                ABORT_ABORTED.fetch_add(1, Ordering::Relaxed);
                return true;
            }
            AbortNext::Retry => {
                ABORT_RETRIED.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(abort_backoff(attempt)).await;
                attempt += 1;
            }
            AbortNext::GiveUp => {
                ABORT_ABANDONED.fetch_add(1, Ordering::Relaxed);
                error!(
                    attempts = attempt + 1,
                    "multipart upload could not be aborted; its parts stay billed until the bucket's AbortIncompleteMultipartUpload rule runs"
                );
                return false;
            }
        }
    }
}

/// A part task's result, a panic included (a panicked part is a failed upload, not a panicked flush).
fn part_result(joined: Result<object_store::Result<()>, tokio::task::JoinError>) -> object_store::Result<()> {
    joined.unwrap_or_else(|e| Err(object_store::Error::Generic { store: "multipart", source: Box::new(e) }))
}

/// A multipart uploader that bounds concurrent part PUTs with a **shared**
/// semaphore.
///
/// Correctness invariant: every part PUT acquires one permit from the shared
/// semaphore before being issued and holds it until the request completes. The
/// permit count is therefore the exact maximum number of simultaneous outbound
/// S3 write requests **across all packs and exports** — the one quantity the
/// network and S3 actually see.
///
/// This replaces object_store's `WriteMultipart`, which spawns a part-upload
/// task per chunk with no concurrency limit (per its own docs: "will immediately
/// start new uploads ... regardless of how many outstanding uploads are already
/// in progress"). That let a single large pack fan out into ~20 PUTs and, across
/// concurrent packs, opened hundreds of connections — saturating the uplink into
/// bufferbloat + packet loss + congestion collapse.
///
/// When `sem` is `None` (tests without a configured limit) parts are unbounded.
///
/// An upload that was created is completed or aborted, on every end: [`Self::finish`] aborts after any failure, [`Self::abort`] is the
/// awaited abort for a caller that failed first, and `Drop` aborts a writer that is dropped in any other phase (a cancelled future, a
/// panic, an early return) on the runtime. `glidefs_kernels::multipart_abort::needs_abort` decides, from the phase, whether the upload
/// still holds parts. An abort that fails is retried and then counted (`ABORT_*`).
pub struct BoundedMultipart {
    /// `None` once an abort has taken it.
    upload: Option<Box<dyn MultipartUpload>>,
    phase: UploadPhase,
    buffer: Vec<u8>,
    part_size: usize,
    sem: Option<Arc<Semaphore>>,
    tasks: JoinSet<object_store::Result<()>>,
}

impl BoundedMultipart {
    pub fn new(upload: Box<dyn MultipartUpload>, sem: Option<Arc<Semaphore>>) -> Self {
        Self::new_with_part_size(upload, sem, PART_SIZE)
    }

    /// Construct with an explicit part size (tests use a small size to exercise
    /// multi-part behavior without large allocations).
    pub fn new_with_part_size(
        upload: Box<dyn MultipartUpload>,
        sem: Option<Arc<Semaphore>>,
        part_size: usize,
    ) -> Self {
        Self {
            upload: Some(upload),
            phase: UploadPhase::Open,
            buffer: Vec::with_capacity(part_size),
            part_size,
            sem,
            tasks: JoinSet::new(),
        }
    }

    /// Append bytes, flushing any full `PART_SIZE` parts.
    pub async fn write(&mut self, data: &[u8]) -> object_store::Result<()> {
        self.buffer.extend_from_slice(data);
        self.flush_full_parts().await
    }

    /// Append owned bytes (block payloads) to the part being built. This is no store request: a part is sent only when it is full (`spawn_part`) and the
    /// upload is completed or aborted on every end (`multipart_abort`), so nothing it buffers is visible in the store until `finish` completes it.
    pub async fn append(&mut self, data: Bytes) -> object_store::Result<()> {
        self.buffer.extend_from_slice(&data);
        // Mutation `mut_pack_append_sends`: an append sends what it buffered at once (a store request per append).
        if cfg!(feature = "mut_pack_append_sends") {
            let part = std::mem::take(&mut self.buffer);
            return self.spawn_part(part).await;
        }
        self.flush_full_parts().await
    }

    async fn flush_full_parts(&mut self) -> object_store::Result<()> {
        while self.buffer.len() >= self.part_size {
            let rest = self.buffer.split_off(self.part_size);
            let part = std::mem::replace(&mut self.buffer, rest);
            self.spawn_part(part).await?;
        }
        Ok(())
    }

    async fn spawn_part(&mut self, bytes: Vec<u8>) -> object_store::Result<()> {
        // Surface errors from already-finished parts promptly.
        while let Some(joined) = self.tasks.try_join_next() {
            part_result(joined)?;
        }
        // Global gate: this awaits here once `limit` parts are already in flight,
        // applying backpressure to part production (bounds memory too).
        let permit = match &self.sem {
            Some(s) => Some(
                Arc::clone(s)
                    .acquire_owned()
                    .await
                    .expect("upload semaphore unexpectedly closed"),
            ),
            None => None,
        };
        let upload = self.upload.as_mut().expect("an aborted upload takes no parts");
        let fut = upload.put_part(PutPayload::from(bytes));
        self.tasks.spawn(async move {
            let _permit = permit; // released when this part PUT completes
            fut.await
        });
        Ok(())
    }

    /// Flush the final partial part, await all parts, and complete the upload.
    /// On any failure (a part, the final flush, `complete`) the upload is aborted and the error returned.
    pub async fn finish(mut self) -> object_store::Result<()> {
        let result = self.finish_inner().await;
        if result.is_err() {
            self.abort_now().await;
        }
        result
    }

    async fn finish_inner(&mut self) -> object_store::Result<()> {
        if !self.buffer.is_empty() {
            let part = std::mem::take(&mut self.buffer);
            self.spawn_part(part).await?;
        }
        let mut first_err = None;
        while let Some(joined) = self.tasks.join_next().await {
            if let Err(e) = part_result(joined) {
                first_err.get_or_insert(e);
            }
        }
        if let Some(e) = first_err {
            return Err(e);
        }
        self.phase = UploadPhase::Completing;
        self.upload.as_mut().expect("an aborted upload completes nothing").complete().await?;
        self.phase = UploadPhase::Completed;
        Ok(())
    }

    /// Abort the upload and wait for the store's answer: for a caller whose stream failed before `finish`. Returns once the upload holds
    /// nothing, or the abort was given up on (counted and logged at ERROR).
    pub async fn abort(mut self) {
        self.abort_now().await;
    }

    async fn abort_now(&mut self) {
        if !needs_abort(self.phase) {
            return;
        }
        // No part may land after the abort: stop them first. The upload stays in `self` until the abort has answered, so a future
        // cancelled in here is still aborted by `Drop`.
        self.tasks.shutdown().await;
        if let Some(upload) = self.upload.as_mut() {
            abort_upload(upload).await;
        }
        self.upload = None;
        self.phase = UploadPhase::Aborted;
    }
}

impl Drop for BoundedMultipart {
    /// The backstop for every end that did not run [`Self::finish`] or [`Self::abort`] to the end: a dropped (cancelled) future, a panic, an
    /// early return. `Drop` cannot await, so the abort runs on the runtime; with no runtime it is counted and logged, never skipped silently.
    fn drop(&mut self) {
        if !needs_abort(self.phase) {
            return;
        }
        let Some(mut upload) = self.upload.take() else { return };
        let mut tasks = std::mem::take(&mut self.tasks);
        match tokio::runtime::Handle::try_current() {
            Ok(rt) => {
                let guard = DropAbortGuard::new();
                rt.spawn(async move {
                    let mut guard = guard; // the whole guard moves in (a field-only capture would drop it here at once)
                    tasks.shutdown().await;
                    abort_upload(&mut upload).await;
                    guard.finished = true;
                });
            }
            Err(_) => {
                ABORT_UNSCHEDULED.fetch_add(1, Ordering::Relaxed);
                error!("multipart upload dropped outside a runtime and not aborted; its parts stay billed until the bucket's AbortIncompleteMultipartUpload rule runs");
            }
        }
    }
}

/// Stream a v3 pack to a [`BoundedMultipart`] writer.
///
/// Blocks are written to the multipart stream as they're consumed. The index
/// and trailer are appended at the end. Concurrency of the underlying part
/// uploads is bounded globally by the writer's shared semaphore.
///
/// Returns sorted index entries (for `PackIndexCache` insertion).
pub async fn stream_pack_to_writer(
    mut blocks: Vec<(Blake3Hash, u32, Bytes)>,
    chunk_size: u32,
    writer: &mut BoundedMultipart,
) -> io::Result<Vec<PackIndexEntry>> {
    blocks.sort_by_key(|&(_, co, _)| co);

    let block_count: u16 = blocks.len().try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("block count {} exceeds u16::MAX", blocks.len()),
        )
    })?;

    let entries = pack_entries(blocks.iter().map(|(hash, co, c)| (*hash, *co, c.len())))?;
    writer.write(&pack_header(block_count, chunk_size)).await.map_err(io::Error::other)?;

    // -- Block Data (zero-copy: each Vec<u8> converted to Bytes) --
    for (_, _, compressed) in blocks {
        // Part concurrency is bounded inside the writer (shared semaphore), so
        // this naturally applies backpressure when the global limit is reached.
        writer.append(compressed).await.map_err(io::Error::other)?;
    }

    writer.write(&pack_footer(&entries, block_count)).await.map_err(io::Error::other)?;

    Ok(entries)
}

/// Parse a pack's block index from suffix data. This is the only parser of a pack index, and it believes nothing in one before the checksum
/// the writer stored has matched (`pack_index::footer_verdict`).
///
/// `data` is the last N bytes of the pack (suffix read). The trailer at the
/// end contains `block_count`, the version and `GLIX` magic. The index entries immediately
/// precede the trailer, and the checksum precedes the entries.
///
/// For full-pack bytes (tests), this also works: the suffix is the entire pack,
/// and the footer is at the end.
pub fn parse_pack_index(data: &[u8]) -> io::Result<PackIndex> {
    let invalid = |why: String| io::Error::new(io::ErrorKind::InvalidData, why);
    if data.len() < TRAILER_SIZE {
        return Err(invalid("pack too small for trailer".into()));
    }
    let required = index_suffix_len(data).ok_or_else(|| invalid("invalid trailer magic".into()))?;
    if data.len() < required {
        return Err(invalid(format!("suffix too small for index: need {required} bytes, got {}", data.len())));
    }

    // Parse trailer (last 8 bytes).
    let trailer_start = data.len() - TRAILER_SIZE;
    let block_count = u16::from_le_bytes([data[trailer_start], data[trailer_start + 1]]);
    let version = u16::from_le_bytes([data[trailer_start + 2], data[trailer_start + 3]]);

    // Checksum, then index entries, right before the trailer.
    let sum_start = data.len() - required;
    let index_start = sum_start + INDEX_SUM_SIZE;
    let stored = u128::from_le_bytes(data[sum_start..index_start].try_into().unwrap());
    let computed = u128::from_le_bytes(blake3_128(&data[index_start..]).0);
    match footer_verdict(version, stored, computed) {
        Footer::Believe => {}
        Footer::OtherFormat => return Err(invalid(format!("pack format {version}, this build reads {PACK_VERSION}"))),
        Footer::Damaged => return Err(invalid("pack index checksum mismatch".into())),
    }

    // Try to read chunk_size from header if the full pack is available.
    let chunk_size = if data.len() >= PACK_HEADER_SIZE
        && &data[..4] == PACK_MAGIC
    {
        u32::from_le_bytes(data[8..12].try_into().unwrap())
    } else {
        0 // suffix-only read; chunk_size not available (callers don't need it)
    };

    let mut entries = Vec::with_capacity(block_count as usize);
    // Every entry passes the kernel's validator: ascending chunk offsets, data laid end to end from the header, within a u32
    // (`glidefs_kernels::pack_index::admit`). An index no writer produces is refused, never searched.
    let mut walk = glidefs_kernels::pack_index::start();
    for i in 0..block_count as usize {
        let base = index_start + i * PACK_INDEX_ENTRY_SIZE;
        let mut hash_bytes = [0u8; 16];
        hash_bytes.copy_from_slice(&data[base..base + 16]);
        let chunk_offset =
            u32::from_le_bytes(data[base + 16..base + 20].try_into().unwrap());
        let offset =
            u32::from_le_bytes(data[base + 20..base + 24].try_into().unwrap());
        let comp_length =
            u32::from_le_bytes(data[base + 24..base + 28].try_into().unwrap());
        walk = glidefs_kernels::pack_index::admit(walk, chunk_offset, offset, comp_length).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("pack index entry {i} (chunk_offset {chunk_offset}, offset {offset}, comp_length {comp_length}) is out of order or overlaps"),
            )
        })?;
        entries.push(PackIndexEntry {
            hash: Blake3Hash::from_bytes(hash_bytes),
            chunk_offset,
            offset,
            comp_length,
        });
    }

    Ok(PackIndex {
        block_count,
        chunk_size,
        entries,
    })
}

/// The footer length the trailer of `data` asks for, so a reader whose first suffix was short knows what to fetch. `None`: no pack trailer.
/// The count is not yet verified: it sizes a read (at most `u16::MAX` entries) and nothing else.
pub fn index_suffix_len(data: &[u8]) -> Option<usize> {
    let trailer = data.last_chunk::<TRAILER_SIZE>()?;
    (&trailer[4..] == TRAILER_MAGIC).then(|| pack_footer_len(usize::from(u16::from_le_bytes([trailer[0], trailer[1]]))))
}

/// Lookup a block in a pack index by its chunk offset.
///
/// Entries are sorted by chunk_offset (guaranteed by `assemble_pack`), so this
/// uses binary search. Returns `(hash, pack_offset, comp_length)` if found.
#[cfg(test)]
pub fn lookup_block_in_index(
    entries: &[PackIndexEntry],
    chunk_offset: u32,
) -> Option<(Blake3Hash, u32, u32)> {
    entries
        .binary_search_by_key(&chunk_offset, |e| e.chunk_offset)
        .ok()
        .map(|idx| {
            let e = &entries[idx];
            (e.hash, e.offset, e.comp_length)
        })
}

/// Extract a single block's compressed data from pack bytes.
///
/// Returns a slice into `pack_data` at `[offset..offset+comp_length]`,
/// or `None` if the range is out of bounds.
#[allow(dead_code)] // used by pack_size_measure binary
pub fn extract_block(pack_data: &[u8], offset: u32, comp_length: u32) -> Option<&[u8]> {
    let start = offset as usize;
    let end = start.checked_add(comp_length as usize)?;
    if end > pack_data.len() {
        return None;
    }
    Some(&pack_data[start..end])
}



/// A multipart store that keeps the books `ListMultipartUploads` would: which uploads are open, with a failure injected at any call.
#[cfg(test)]
pub(crate) mod fake_multipart {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, AtomicU32, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use object_store::{MultipartUpload, PutPayload, PutResult, UploadPart};

    #[derive(Default)]
    pub struct Ledger {
        /// Uploads created and neither completed nor aborted: what `ListMultipartUploads` would show.
        pub open: AtomicI64,
        pub parts_started: AtomicUsize,
        pub abort_calls: AtomicU32,
        /// The part (by call index) that fails, and whether `complete` fails.
        pub fail_part: parking_lot::Mutex<Option<usize>>,
        pub fail_complete: std::sync::atomic::AtomicBool,
        /// `complete` lands (the object exists) but its reply is an error: S3's ambiguous complete.
        pub complete_lands_but_errors: std::sync::atomic::AtomicBool,
        /// Objects the store holds: uploads that completed.
        pub objects: AtomicI64,
        /// This many aborts fail before one succeeds.
        pub abort_failures: AtomicU32,
        /// A part PUT that never answers.
        pub hang_parts: std::sync::atomic::AtomicBool,
    }

    #[derive(Debug)]
    pub struct FakeUpload {
        ledger: Arc<Ledger>,
        done: bool,
        completed: bool,
    }

    impl Ledger {
        pub fn create(self: &Arc<Self>) -> Box<dyn MultipartUpload> {
            self.open.fetch_add(1, Ordering::SeqCst);
            Box::new(FakeUpload { ledger: Arc::clone(self), done: false, completed: false })
        }
        pub fn open(&self) -> i64 {
            self.open.load(Ordering::SeqCst)
        }
    }

    impl std::fmt::Debug for Ledger {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Ledger(open={})", self.open())
        }
    }

    fn injected(what: &'static str) -> object_store::Error {
        object_store::Error::Generic { store: "fake-multipart", source: what.into() }
    }

    #[async_trait]
    impl MultipartUpload for FakeUpload {
        fn put_part(&mut self, _data: PutPayload) -> UploadPart {
            let n = self.ledger.parts_started.fetch_add(1, Ordering::SeqCst);
            let fails = *self.ledger.fail_part.lock() == Some(n);
            let hang = self.ledger.hang_parts.load(Ordering::SeqCst);
            Box::pin(async move {
                if hang {
                    std::future::pending::<()>().await;
                }
                if fails { Err(injected("part failed")) } else { Ok(()) }
            })
        }
        async fn complete(&mut self) -> object_store::Result<PutResult> {
            if self.ledger.fail_complete.load(Ordering::SeqCst) {
                return Err(injected("complete failed"));
            }
            self.done = true;
            self.completed = true;
            self.ledger.open.fetch_sub(1, Ordering::SeqCst);
            self.ledger.objects.fetch_add(1, Ordering::SeqCst);
            if self.ledger.complete_lands_but_errors.load(Ordering::SeqCst) {
                return Err(injected("complete reply lost"));
            }
            Ok(PutResult { e_tag: None, version: None })
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            self.ledger.abort_calls.fetch_add(1, Ordering::SeqCst);
            let left = self.ledger.abort_failures.load(Ordering::SeqCst);
            if left > 0 {
                self.ledger.abort_failures.store(left - 1, Ordering::SeqCst);
                return Err(injected("abort failed"));
            }
            if self.completed {
                // S3 answers an abort of a completed upload with 404 NoSuchUpload; the object stays.
                return Err(object_store::Error::NotFound { path: "pack".into(), source: "NoSuchUpload".into() });
            }
            if !self.done {
                self.done = true;
                self.ledger.open.fetch_sub(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }
}

/// One flipped bit anywhere in a pack's footer is refused, never an index that names other blocks (`glidefs_kernels::pack_index::footer_verdict`).
#[cfg(test)]
mod checksum_tests {
    use super::*;

    #[test]
    fn every_flipped_bit_of_a_pack_footer_is_refused() {
        for blocks in [1usize, 4, 37] {
            let input = (0..blocks).map(|i| (Blake3Hash::from_bytes([i as u8 + 1; 16]), i as u32 * 3, vec![i as u8; 17 + i])).collect();
            let (pack, entries) = assemble_pack(input, 131072).unwrap();
            let footer = pack.len() - (blocks * PACK_INDEX_ENTRY_SIZE + 8 + 16);
            assert_eq!(parse_pack_index(&pack).unwrap().entries, entries);
            assert_eq!(parse_pack_index(&pack[footer..]).unwrap().entries, entries);
            let mut believed = Vec::new();
            for bit in footer * 8..pack.len() * 8 {
                let mut bad = pack.clone();
                bad[bit / 8] ^= 1 << (bit % 8);
                // The whole pack, and the footer alone as an exact suffix read returns it.
                for read in [&bad[..], &bad[footer..]] {
                    if parse_pack_index(read).is_ok() {
                        believed.push(bit - footer * 8);
                    }
                }
            }
            assert!(believed.is_empty(), "{blocks} blocks: {} damaged footers believed, first at footer bit {}", believed.len(), believed[0]);
        }
    }
}

/// An upload that was created is completed or aborted on every end (`glidefs_kernels::multipart_abort`): a failure injected at each part and at
/// `complete`, a stream that stops, a cancelled future, and an abort that fails, each leave `ListMultipartUploads` empty (or the failure counted).
#[cfg(test)]
mod abort_tests {
    use super::fake_multipart::Ledger;
    use super::*;
    use crate::block::block_map::{blake3_128, lz4_compress};
    use std::sync::Arc;
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::Duration;
    use tokio::sync::Mutex;

    /// The ABORT_* counters are process-wide: the tests that read their deltas run one at a time.
    static SERIAL: Mutex<()> = Mutex::const_new(());
    const PART: usize = 256;

    fn blocks() -> Vec<(Blake3Hash, u32, Bytes)> {
        (0..8u32)
            .map(|i| {
                let data: Vec<u8> = (0..4096usize).map(|j| ((i as usize * 31 + j * 7) % 251) as u8).collect();
                (blake3_128(&data), i, Bytes::from(lz4_compress(&data)))
            })
            .collect()
    }

    /// Wait for a drop's abort (it runs on the runtime): the books are empty, or the wait ran out.
    async fn settle(l: &Ledger) {
        for _ in 0..200 {
            if l.open() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// `content_store::upload_pack`'s multipart flow, with the end the caller chooses: the writer is dropped on a failed stream, as a cancelled caller would.
    async fn upload(l: &Arc<Ledger>, explicit_abort: bool) -> Result<(), String> {
        let mut w = BoundedMultipart::new_with_part_size(l.create(), None, PART);
        if let Err(e) = stream_pack_to_writer(blocks(), 131072, &mut w).await {
            if explicit_abort {
                w.abort().await;
            }
            return Err(e.to_string());
        }
        w.finish().await.map_err(|e| e.to_string())
    }

    async fn parts_of_a_pack() -> usize {
        let l = Arc::new(Ledger::default());
        upload(&l, true).await.unwrap();
        assert_eq!(l.open(), 0, "a finished upload is complete");
        l.parts_started.load(SeqCst)
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_part_aborts_the_upload() {
        let _g = SERIAL.lock().await;
        let parts = parts_of_a_pack().await;
        assert!(parts >= 4, "the pack must span several parts: {parts}");
        for k in 0..parts {
            for explicit in [true, false] {
                let l = Arc::new(Ledger::default());
                *l.fail_part.lock() = Some(k);
                assert!(upload(&l, explicit).await.is_err(), "part {k} fails the upload");
                settle(&l).await;
                assert_eq!(l.open(), 0, "part {k} failed (explicit abort: {explicit}): the upload must not stay open");
            }
        }
    }

    /// A12 (`GAPS.md` D10): `append` is no store request. Below a part's size it touches nothing (no part PUT, no complete, no abort, no object); only a
    /// full part is sent, and nothing is visible in the store until `finish` completes the upload.
    #[tokio::test(start_paused = true)]
    async fn append_below_a_part_touches_no_store_and_a_full_part_is_the_first_request() {
        let _g = SERIAL.lock().await;
        let l = Arc::new(Ledger::default());
        let mut w = BoundedMultipart::new_with_part_size(l.create(), None, PART);
        w.append(Bytes::from(vec![1u8; PART - 1])).await.unwrap();
        assert_eq!(l.parts_started.load(SeqCst), 0, "a partial part is buffered: no part PUT");
        assert_eq!((l.objects.load(SeqCst), l.abort_calls.load(SeqCst)), (0, 0), "nothing completed or aborted by an append");
        w.append(Bytes::from(vec![2u8; 1])).await.unwrap();
        assert_eq!(l.parts_started.load(SeqCst), 1, "the part that fills is the first request (the check has teeth)");
        assert_eq!(l.objects.load(SeqCst), 0, "no object is visible before finish completes the upload");
        w.finish().await.unwrap();
        assert_eq!((l.objects.load(SeqCst), l.open()), (1, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_complete_aborts_the_upload() {
        let _g = SERIAL.lock().await;
        let l = Arc::new(Ledger::default());
        l.fail_complete.store(true, SeqCst);
        assert!(upload(&l, true).await.is_err());
        settle(&l).await;
        assert_eq!(l.open(), 0, "a failed complete must not leave its parts billed");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_stream_aborts_the_upload() {
        let _g = SERIAL.lock().await;
        let l = Arc::new(Ledger::default());
        let mut w = BoundedMultipart::new_with_part_size(l.create(), None, PART);
        w.write(&[7u8; 3 * PART]).await.unwrap(); // three parts uploaded, then the stream stops
        drop(w);
        settle(&l).await;
        assert_eq!(l.open(), 0, "a writer dropped after a failed stream must abort its upload");
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_upload_is_aborted() {
        let _g = SERIAL.lock().await;
        let l = Arc::new(Ledger::default());
        l.hang_parts.store(true, SeqCst);
        // `finish` waits on parts that never answer; the timeout drops its future.
        let r = tokio::time::timeout(Duration::from_secs(5), upload(&l, true)).await;
        assert!(r.is_err(), "the upload must be pending when cancelled");
        settle(&l).await;
        assert_eq!(l.open(), 0, "a cancelled upload must be aborted");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_abort_is_retried_then_counted() {
        let _g = SERIAL.lock().await;
        // Two failed aborts, then the store answers: three requests, two retries counted, nothing left open.
        let (aborted, retried, abandoned) = (ABORT_ABORTED.load(SeqCst), ABORT_RETRIED.load(SeqCst), ABORT_ABANDONED.load(SeqCst));
        let l = Arc::new(Ledger::default());
        l.abort_failures.store(2, SeqCst);
        *l.fail_part.lock() = Some(1);
        assert!(upload(&l, true).await.is_err());
        assert_eq!(l.open(), 0);
        assert_eq!(l.abort_calls.load(SeqCst), 3);
        assert_eq!(ABORT_RETRIED.load(SeqCst) - retried, 2);
        assert_eq!(ABORT_ABORTED.load(SeqCst) - aborted, 1);
        // A store that never answers an abort: the bound is spent, the upload is counted abandoned, and the call returns.
        let l = Arc::new(Ledger::default());
        l.abort_failures.store(1_000, SeqCst);
        *l.fail_part.lock() = Some(1);
        let r = tokio::time::timeout(Duration::from_secs(60), upload(&l, true)).await.expect("an abort that always fails must give up");
        assert!(r.is_err());
        assert_eq!(l.abort_calls.load(SeqCst), glidefs_kernels::multipart_abort::MAX_ABORT_ATTEMPTS);
        assert_eq!(ABORT_ABANDONED.load(SeqCst) - abandoned, 1, "an abandoned upload is counted");
        assert_eq!(l.open(), 1, "the books still show the upload: the count is the alarm");
    }

    /// `complete` lands but answers with an error: the abort is told NoSuchUpload (`Gone`), the object stays, nothing counts as failed.
    #[tokio::test(start_paused = true)]
    async fn an_errored_but_landed_complete_keeps_the_object() {
        let _g = SERIAL.lock().await;
        let (aborted, retried, abandoned) = (ABORT_ABORTED.load(SeqCst), ABORT_RETRIED.load(SeqCst), ABORT_ABANDONED.load(SeqCst));
        let l = Arc::new(Ledger::default());
        l.complete_lands_but_errors.store(true, SeqCst);
        assert!(upload(&l, true).await.is_err(), "the caller sees the complete's error");
        settle(&l).await;
        assert_eq!(l.objects.load(SeqCst), 1, "the landed object must be kept");
        assert_eq!(l.open(), 0);
        assert_eq!(l.abort_calls.load(SeqCst), 1, "one abort, told the upload is gone");
        assert_eq!(ABORT_RETRIED.load(SeqCst), retried, "a Gone abort is not retried");
        assert_eq!(ABORT_ABANDONED.load(SeqCst), abandoned, "nothing is abandoned");
        assert_eq!(ABORT_ABORTED.load(SeqCst) - aborted, 1);
    }

    /// A drop-spawned abort still running at shutdown is waited for within the bound, then counted and logged.
    #[tokio::test(start_paused = true)]
    async fn shutdown_drains_drop_aborts_and_counts_what_is_left() {
        let _g = SERIAL.lock().await;
        let pending = ABORT_SHUTDOWN_PENDING.load(SeqCst);
        // An abort that finishes within the bound: drained, nothing counted.
        let l = Arc::new(Ledger::default());
        l.abort_failures.store(1, SeqCst);
        let mut w = BoundedMultipart::new_with_part_size(l.create(), None, PART);
        w.write(&[7u8; 2 * PART]).await.unwrap();
        drop(w);
        assert_eq!(drain_drop_aborts(Duration::from_secs(30)).await, 0);
        assert_eq!(l.open(), 0, "the drain waited for the abort (abort calls {}, pending {})", l.abort_calls.load(SeqCst), DROP_ABORTS_PENDING.load(SeqCst));
        assert_eq!(ABORT_SHUTDOWN_PENDING.load(SeqCst), pending);
        // An abort that cannot finish within the bound: counted as pending.
        let l = Arc::new(Ledger::default());
        l.abort_failures.store(1_000, SeqCst);
        let mut w = BoundedMultipart::new_with_part_size(l.create(), None, PART);
        w.write(&[7u8; 2 * PART]).await.unwrap();
        drop(w);
        assert_eq!(drain_drop_aborts(Duration::from_millis(50)).await, 1);
        assert_eq!(ABORT_SHUTDOWN_PENDING.load(SeqCst) - pending, 1);
        tokio::time::sleep(Duration::from_secs(30)).await; // let the spawned abort run out
    }

    /// The same bytes whether or not the upload is aborted along the way: a good upload completes and is never aborted.
    #[tokio::test(start_paused = true)]
    async fn a_finished_upload_is_never_aborted() {
        let _g = SERIAL.lock().await;
        let l = Arc::new(Ledger::default());
        upload(&l, false).await.unwrap();
        settle(&l).await;
        assert_eq!(l.open(), 0);
        assert_eq!(l.abort_calls.load(SeqCst), 0, "a completed upload is left alone");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::block_map::{
        blake3_128, compress_block, decompress_block, lz4_compress, lz4_decompress,
        COMPRESSION_LZ4,
    };

    /// Helper: generate deterministic test data for block `i`.
    fn test_block_data(i: usize, size: usize) -> Vec<u8> {
        (0..size).map(|j| ((i * 31 + j * 7) % 256) as u8).collect()
    }

    #[test]
    fn test_pack_round_trip() {
        let chunk_size: u32 = 131072;
        let block_count = DEFAULT_FLUSH_THRESHOLD;

        let mut blocks = Vec::with_capacity(block_count);
        let mut originals = Vec::with_capacity(block_count);
        for i in 0..block_count {
            let data = test_block_data(i, chunk_size as usize);
            let hash = blake3_128(&data);
            let compressed = lz4_compress(&data);
            originals.push((hash, data));
            blocks.push((hash, i as u32, compressed));
        }

        let (pack_bytes, entries) = assemble_pack(blocks, chunk_size).unwrap();

        let index = parse_pack_index(&pack_bytes).unwrap();
        assert_eq!(index.block_count as usize, block_count);
        assert_eq!(index.chunk_size, chunk_size);
        assert_eq!(index.entries.len(), block_count);

        // Entries sorted by chunk_offset (0, 1, 2, ...).
        for w in index.entries.windows(2) {
            assert!(w[0].chunk_offset < w[1].chunk_offset);
        }

        for entry in &index.entries {
            let i = entry.chunk_offset as usize;
            let compressed = extract_block(&pack_bytes, entry.offset, entry.comp_length).unwrap();
            let decompressed = lz4_decompress(compressed).unwrap();
            let hash = blake3_128(&decompressed);
            assert_eq!(hash, originals[i].0, "hash mismatch at block {i}");
            assert_eq!(decompressed, originals[i].1, "data mismatch at block {i}");
            assert_eq!(entry.offset, entries[entry.chunk_offset as usize].offset);
        }
    }

    #[test]
    fn test_pack_round_trip_mixed_codec() {
        // Compaction reuses each block's ORIGINAL compressed bytes when merging
        // packs, so a single pack can legitimately hold both LZ4- and zstd-framed
        // blocks. The read path must auto-detect per block.
        let chunk_size: u32 = 131072;
        let block_count = 8;
        let mut blocks = Vec::with_capacity(block_count);
        let mut originals = Vec::with_capacity(block_count);
        for i in 0..block_count {
            let data = test_block_data(i, chunk_size as usize);
            let hash = blake3_128(&data);
            // Alternate codecs block-by-block.
            let level = if i % 2 == 0 { COMPRESSION_LZ4 } else { 3 };
            let compressed = compress_block(&data, level);
            originals.push((hash, data));
            blocks.push((hash, i as u32, compressed));
        }

        let (pack_bytes, _entries) = assemble_pack(blocks, chunk_size).unwrap();
        let index = parse_pack_index(&pack_bytes).unwrap();
        assert_eq!(index.entries.len(), block_count);

        for entry in &index.entries {
            let i = entry.chunk_offset as usize;
            let compressed = extract_block(&pack_bytes, entry.offset, entry.comp_length).unwrap();
            let decompressed = decompress_block(compressed).unwrap();
            assert_eq!(blake3_128(&decompressed), originals[i].0, "hash mismatch at block {i}");
            assert_eq!(decompressed, originals[i].1, "data mismatch at block {i}");
        }
    }

    #[test]
    fn test_pack_header_and_trailer() {
        let data = vec![0u8; 4096];
        let hash = blake3_128(&data);
        let compressed = lz4_compress(&data);
        let blocks = vec![(hash, 0u32, compressed.clone()), (hash, 1u32, compressed)];

        let (pack_bytes, _) = assemble_pack(blocks, 4096).unwrap();

        // Header
        assert_eq!(&pack_bytes[..4], b"GLPK");
        assert_eq!(u16::from_le_bytes([pack_bytes[4], pack_bytes[5]]), 4);
        assert_eq!(u16::from_le_bytes([pack_bytes[6], pack_bytes[7]]), 2);

        // Trailer (last 8 bytes)
        let t = pack_bytes.len() - TRAILER_SIZE;
        assert_eq!(u16::from_le_bytes([pack_bytes[t], pack_bytes[t + 1]]), 2);
        assert_eq!(&pack_bytes[t + 4..t + 8], b"GLIX");
    }

    #[test]
    fn test_pack_lookup_by_chunk_offset() {
        let chunk_size: u32 = 4096;
        let mut blocks = Vec::new();

        for co in [10u32, 20, 30, 40, 50] {
            let data = vec![co as u8; chunk_size as usize];
            let hash = blake3_128(&data);
            let compressed = lz4_compress(&data);
            blocks.push((hash, co, compressed));
        }

        let (pack_bytes, _) = assemble_pack(blocks, chunk_size).unwrap();
        let index = parse_pack_index(&pack_bytes).unwrap();

        let (hash, offset, comp_length) = lookup_block_in_index(&index.entries, 30).unwrap();
        let compressed = extract_block(&pack_bytes, offset, comp_length).unwrap();
        let decompressed = lz4_decompress(compressed).unwrap();
        assert_eq!(blake3_128(&decompressed), hash);
        assert_eq!(decompressed, vec![30u8; chunk_size as usize]);

        assert!(lookup_block_in_index(&index.entries, 25).is_none());
        assert!(lookup_block_in_index(&index.entries, 0).is_none());
        assert!(lookup_block_in_index(&index.entries, 999).is_none());
    }

    #[test]
    fn test_pack_empty() {
        let (pack_bytes, entries) = assemble_pack(vec![], 131072).unwrap();
        assert!(entries.is_empty());
        // Header (16) + no data + the footer of an empty index (checksum 16 + trailer 8).
        assert_eq!(pack_bytes.len(), PACK_HEADER_SIZE + pack_footer_len(0));

        let index = parse_pack_index(&pack_bytes).unwrap();
        assert_eq!(index.block_count, 0);
        assert!(index.entries.is_empty());
        assert_eq!(index.chunk_size, 131072);
    }

    #[test]
    fn test_parse_invalid_trailer_magic() {
        let data = vec![0u8; 4096];
        let hash = blake3_128(&data);
        let compressed = lz4_compress(&data);
        let (mut pack_bytes, _) = assemble_pack(vec![(hash, 0, compressed)], 4096).unwrap();

        // Corrupt trailer magic
        let t = pack_bytes.len() - 4;
        pack_bytes[t..].copy_from_slice(b"NOPE");
        let err = parse_pack_index(&pack_bytes).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("trailer magic"), "error: {err}");
    }

    #[test]
    fn test_parse_truncated_trailer() {
        let err = parse_pack_index(&[0u8; 4]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("too small for trailer"),
            "error: {err}"
        );
    }

    #[test]
    fn test_parse_truncated_index() {
        let data = vec![0u8; 4096];
        let hash = blake3_128(&data);
        let compressed = lz4_compress(&data);
        let (pack_bytes, _) = assemble_pack(vec![(hash, 0, compressed)], 4096).unwrap();

        // Give just the trailer (8 bytes) but claim 1 entry → need 28 + 8 = 36
        let suffix = &pack_bytes[pack_bytes.len() - TRAILER_SIZE..];
        let err = parse_pack_index(suffix).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("too small for index"),
            "error: {err}"
        );
    }

    #[test]
    fn test_extract_block_out_of_bounds() {
        let data = vec![42u8; 4096];
        let hash = blake3_128(&data);
        let compressed = lz4_compress(&data);
        let (pack_bytes, entries) = assemble_pack(vec![(hash, 0, compressed)], 4096).unwrap();

        assert!(extract_block(&pack_bytes, entries[0].offset, entries[0].comp_length).is_some());
        assert!(extract_block(&pack_bytes, pack_bytes.len() as u32, 1).is_none());
        assert!(extract_block(&pack_bytes, entries[0].offset, pack_bytes.len() as u32).is_none());
        assert!(extract_block(&pack_bytes, u32::MAX, 1).is_none());
    }

    #[test]
    fn test_pack_sort_by_chunk_offset() {
        let chunk_size: u32 = 131072;

        let mut blocks = Vec::new();
        let mut originals = Vec::new();
        for i in [5u32, 2, 8, 0, 3] {
            let data = test_block_data(i as usize, chunk_size as usize);
            let hash = blake3_128(&data);
            let compressed = lz4_compress(&data);
            originals.push((i, hash, data));
            blocks.push((hash, i, compressed));
        }

        let (pack_bytes, entries) = assemble_pack(blocks, chunk_size).unwrap();

        // v3 header
        assert_eq!(&pack_bytes[..4], b"GLPK");
        assert_eq!(u16::from_le_bytes([pack_bytes[4], pack_bytes[5]]), 4);

        // Entries sorted by chunk_offset.
        for w in entries.windows(2) {
            assert!(
                w[0].chunk_offset < w[1].chunk_offset,
                "entries not sorted: {} >= {}",
                w[0].chunk_offset,
                w[1].chunk_offset
            );
        }

        let index = parse_pack_index(&pack_bytes).unwrap();
        assert_eq!(index.block_count, 5);

        for entry in &index.entries {
            let compressed = extract_block(&pack_bytes, entry.offset, entry.comp_length).unwrap();
            let decompressed = lz4_decompress(compressed).unwrap();
            let hash = blake3_128(&decompressed);
            assert_eq!(hash, entry.hash);

            let orig = originals
                .iter()
                .find(|(co, _, _)| *co == entry.chunk_offset)
                .unwrap();
            assert_eq!(decompressed, orig.2);
        }
    }

    /// Suffix-only parse: pass just the index + trailer portion.
    #[test]
    fn test_parse_suffix_only() {
        let chunk_size: u32 = 4096;
        let mut blocks = Vec::new();
        for co in [0u32, 1, 2] {
            let data = vec![co as u8; chunk_size as usize];
            let hash = blake3_128(&data);
            blocks.push((hash, co, lz4_compress(&data)));
        }

        let (pack_bytes, _) = assemble_pack(blocks, chunk_size).unwrap();

        // Simulate a suffix read: just the footer.
        let suffix_size = pack_footer_len(3);
        let suffix = &pack_bytes[pack_bytes.len() - suffix_size..];

        let index = parse_pack_index(suffix).unwrap();
        assert_eq!(index.block_count, 3);
        assert_eq!(index.entries.len(), 3);
        // chunk_size not available from suffix-only
        assert_eq!(index.chunk_size, 0);
    }

    #[test]
    fn test_pack_id_distribution() {
        let mut top_bytes = std::collections::HashSet::new();
        for _ in 0..100 {
            let id = new_pack_id();
            top_bytes.insert((id >> 56) as u8);
        }
        assert!(
            top_bytes.len() > 20,
            "poor distribution: only {} distinct top bytes out of 100",
            top_bytes.len()
        );
    }

    #[test]
    fn test_decompress_invalid_lz4_data() {
        let garbage = vec![0xFF, 0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x00, 0x00];
        let result = lz4_decompress(&garbage);
        assert!(result.is_err(), "invalid LZ4 data should return Err");
    }

    #[test]
    fn test_content_pack_id_deterministic() {
        let block_data = test_block_data(0, 128 * 1024);
        let hash = blake3_128(&block_data);
        let compressed = bytes::Bytes::from(lz4_compress(&block_data));

        let blocks = vec![(hash, 0u32, compressed.clone())];

        let id1 = content_pack_id(&blocks);
        let id2 = content_pack_id(&blocks);
        assert_eq!(id1, id2, "same blocks must produce same ID");
    }

    /// s3.3: the content id is taken over the GLPK format version as a domain, then each block's `(chunk_offset, hash, comp_length, bytes)`.
    /// An independent computation pins it (`mut_cid_no_domain` drops the domain and goes red), and a version bump moves every key.
    #[test]
    fn a_content_id_is_domain_separated_by_the_pack_format_version() {
        let data = test_block_data(7, 4096);
        let comp = bytes::Bytes::from(lz4_compress(&data));
        let blocks = vec![(blake3_128(&data), 3u32, comp.clone())];
        let mut h = blake3::Hasher::new();
        h.update(b"GLPK");
        h.update(&4u16.to_le_bytes());
        h.update(&3u32.to_le_bytes());
        h.update(blocks[0].0.as_bytes());
        h.update(&(comp.len() as u32).to_le_bytes());
        h.update(&comp);
        assert_eq!(content_pack_id(&blocks), u64::from_le_bytes(h.finalize().as_bytes()[..8].try_into().unwrap()));
        let mut other = blake3::Hasher::new();
        other.update(b"GLPK");
        other.update(&5u16.to_le_bytes());
        other.update(&3u32.to_le_bytes());
        other.update(blocks[0].0.as_bytes());
        other.update(&(comp.len() as u32).to_le_bytes());
        other.update(&comp);
        assert_ne!(
            content_pack_id(&blocks),
            u64::from_le_bytes(other.finalize().as_bytes()[..8].try_into().unwrap()),
            "another format version names another key"
        );
    }

    #[test]
    fn test_content_pack_id_differs_on_content() {
        let data_a = test_block_data(0, 128 * 1024);
        let data_b = test_block_data(1, 128 * 1024);
        let blocks_a = vec![(blake3_128(&data_a), 0u32, bytes::Bytes::from(lz4_compress(&data_a)))];
        let blocks_b = vec![(blake3_128(&data_b), 0u32, bytes::Bytes::from(lz4_compress(&data_b)))];

        assert_ne!(
            content_pack_id(&blocks_a),
            content_pack_id(&blocks_b),
            "different content must produce different IDs"
        );
    }

    #[test]
    fn test_content_pack_id_differs_on_offset() {
        let data = test_block_data(0, 128 * 1024);
        let hash = blake3_128(&data);
        let compressed = bytes::Bytes::from(lz4_compress(&data));

        let blocks_at_0 = vec![(hash, 0u32, compressed.clone())];
        let blocks_at_1 = vec![(hash, 1u32, compressed)];

        assert_ne!(
            content_pack_id(&blocks_at_0),
            content_pack_id(&blocks_at_1),
            "same content at different offsets must produce different IDs"
        );
    }

    /// Regression guard for the multipart connection explosion. The correctness
    /// invariant: total in-flight S3 part PUTs — **across all concurrent packs**
    /// — never exceeds the shared semaphore's permit count.
    ///
    /// We run several packs concurrently, all sharing one semaphore, against a
    /// fake `MultipartUpload` that counts globally-concurrent part uploads. The
    /// observed peak must not exceed the limit. Without the shared-semaphore
    /// design this would be (packs × parts-per-pack) — far above the limit.
    #[tokio::test]
    async fn stream_pack_bounds_global_inflight_part_uploads() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use async_trait::async_trait;
        use object_store::{MultipartUpload, PutPayload, PutResult, UploadPart};
        use tokio::sync::Semaphore;

        #[derive(Debug)]
        struct Probe {
            inflight: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl MultipartUpload for Probe {
            fn put_part(&mut self, _data: PutPayload) -> UploadPart {
                let inflight = Arc::clone(&self.inflight);
                let peak = Arc::clone(&self.peak);
                Box::pin(async move {
                    let now = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    inflight.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                })
            }
            async fn complete(&mut self) -> object_store::Result<PutResult> {
                Ok(PutResult { e_tag: None, version: None })
            }
            async fn abort(&mut self) -> object_store::Result<()> {
                Ok(())
            }
        }

        const LIMIT: usize = 4;
        const PART: usize = 1024;
        const PACKS: u32 = 3;
        const PARTS_PER_PACK: u32 = 6;

        let sem = Arc::new(Semaphore::new(LIMIT));
        let inflight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for p in 0..PACKS {
            let sem = Arc::clone(&sem);
            let inflight = Arc::clone(&inflight);
            let peak = Arc::clone(&peak);
            let blocks: Vec<(Blake3Hash, u32, Bytes)> = (0..PARTS_PER_PACK)
                .map(|i| {
                    let data = vec![(p * PARTS_PER_PACK + i) as u8; PART];
                    (blake3_128(&data), i, Bytes::from(data))
                })
                .collect();
            handles.push(tokio::spawn(async move {
                let probe = Probe { inflight, peak };
                let mut writer =
                    BoundedMultipart::new_with_part_size(Box::new(probe), Some(sem), PART);
                stream_pack_to_writer(blocks, 131072, &mut writer)
                    .await
                    .expect("stream pack");
                writer.finish().await.expect("finish multipart");
            }));
        }
        for h in handles {
            h.await.expect("upload task");
        }

        let observed = peak.load(Ordering::SeqCst);
        // Must reach EXACTLY the limit: there is far more demand
        // (PACKS * PARTS_PER_PACK parts) than permits, so a correct global
        // semaphore saturates to LIMIT and never exceeds it. `< LIMIT` would mean
        // we're over-throttling; `> LIMIT` would mean the bound leaks (the bug).
        assert_eq!(
            observed, LIMIT,
            "global in-flight part PUTs peaked at {observed}; expected to reach \
             exactly the shared limit of {LIMIT} given {PACKS} packs * \
             {PARTS_PER_PACK} parts of demand (= {} unbounded)",
            PACKS * PARTS_PER_PACK
        );
    }

    /// The streaming multipart path must produce a byte-identical pack to the
    /// in-memory `assemble_pack`, even when split across many small parts. Guards
    /// against the new part-splitting in `BoundedMultipart` corrupting layout or
    /// ordering. Uses a real object_store multipart upload (`InMemory`).
    #[tokio::test]
    async fn bounded_multipart_round_trips_pack_bytes() {
        use object_store::memory::InMemory;
        use object_store::path::Path as OPath;
        use object_store::{ObjectStore, PutMultipartOptions};

        let chunk_size = 131072u32;
        let blocks: Vec<(Blake3Hash, u32, Bytes)> = (0..8u32)
            .map(|i| {
                let data = test_block_data(i as usize, 4096);
                let comp = lz4_compress(&data);
                (blake3_128(&data), i, Bytes::from(comp))
            })
            .collect();

        // Canonical bytes from the in-memory assembler.
        let owned: Vec<(Blake3Hash, u32, Vec<u8>)> =
            blocks.iter().map(|(h, o, b)| (*h, *o, b.to_vec())).collect();
        let (expected, _) = assemble_pack(owned, chunk_size).unwrap();

        let store = InMemory::new();
        let path = OPath::from("test.pack");
        let upload = store
            .put_multipart_opts(&path, PutMultipartOptions::default())
            .await
            .unwrap();
        // 256-byte parts force many parts for a tiny pack.
        let mut writer = BoundedMultipart::new_with_part_size(upload, None, 256);
        let entries = stream_pack_to_writer(blocks, chunk_size, &mut writer)
            .await
            .unwrap();
        writer.finish().await.unwrap();

        let got = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            got.as_ref(),
            expected.as_slice(),
            "multipart-streamed pack bytes must equal the canonical assembled pack"
        );

        // And the reassembled object's index must parse and round-trip data.
        let index = parse_pack_index(&got).unwrap();
        assert_eq!(index.entries.len(), entries.len());
        for entry in &index.entries {
            let i = entry.chunk_offset as usize;
            let comp = extract_block(&got, entry.offset, entry.comp_length).unwrap();
            let data = lz4_decompress(comp).unwrap();
            assert_eq!(blake3_128(&data), entry.hash, "block {i} hash mismatch");
        }
    }

    /// s3.3, the byte lemma by test: for every block count (none, one, many) and every part size, the multipart writer's object is
    /// byte for byte `assemble_pack`'s, and both carry the same index entries. Both build their header, index and trailer from the same
    /// `pack_header` / `pack_entries` / `pack_footer`, so only the block bytes' order is left to compare.
    #[tokio::test]
    async fn the_small_and_the_multipart_path_write_the_same_object() {
        use object_store::memory::InMemory;
        use object_store::path::Path as OPath;
        use object_store::{ObjectStore, PutMultipartOptions};
        let chunk_size = 131072u32;
        for count in [0u32, 1, 2, 7, 64] {
            // Out of chunk-offset order and of unequal lengths: both paths sort, and both lay the sorted blocks out.
            let blocks: Vec<(Blake3Hash, u32, Bytes)> = (0..count)
                .map(|i| {
                    let co = (i * 37) % 1024;
                    let data = test_block_data(i as usize, 512 + (i as usize * 61) % 4000);
                    (blake3_128(&data), co, Bytes::from(lz4_compress(&data)))
                })
                .collect();
            let owned: Vec<(Blake3Hash, u32, Vec<u8>)> = blocks.iter().map(|(h, o, b)| (*h, *o, b.to_vec())).collect();
            let (expected, expected_entries) = assemble_pack(owned, chunk_size).unwrap();
            // The trailer, independent of the kernel: block count, format version 4, `GLIX`.
            let mut trailer = (count as u16).to_le_bytes().to_vec();
            trailer.extend_from_slice(&[4, 0, b'G', b'L', b'I', b'X']);
            assert!(expected.ends_with(&trailer), "{count} blocks: the trailer");
            for part_size in [1usize, 7, 256, PART_SIZE] {
                let store = InMemory::new();
                let path = OPath::from("p");
                let upload = store.put_multipart_opts(&path, PutMultipartOptions::default()).await.unwrap();
                let mut writer = BoundedMultipart::new_with_part_size(upload, None, part_size);
                let entries = stream_pack_to_writer(blocks.clone(), chunk_size, &mut writer).await.unwrap();
                writer.finish().await.unwrap();
                let got = store.get(&path).await.unwrap().bytes().await.unwrap();
                assert_eq!(got.as_ref(), expected.as_slice(), "{count} blocks, {part_size}-byte parts");
                assert_eq!(entries, expected_entries, "{count} blocks, {part_size}-byte parts");
            }
        }
    }

    /// An index no writer produces is refused, not searched (`glidefs_kernels::pack_index`, `mut_p1_today`).
    #[test]
    fn a_pack_index_that_no_writer_produces_is_refused() {
        let chunk_size = 4096u32;
        let blocks: Vec<_> = (0..3usize)
            .map(|i| {
                let data = test_block_data(i, chunk_size as usize);
                (blake3_128(&data), (i as u32) * chunk_size, lz4_compress(&data))
            })
            .collect();
        let (pack, entries) = assemble_pack(blocks, chunk_size).unwrap();
        assert!(parse_pack_index(&pack).is_ok());
        let index_start = pack.len() - TRAILER_SIZE - entries.len() * PACK_INDEX_ENTRY_SIZE;
        // Swap two entries' chunk offsets: the index is out of order.
        let mut unordered = pack.clone();
        let a = index_start + 16;
        let b = index_start + PACK_INDEX_ENTRY_SIZE + 16;
        let (x, y) = (unordered[a..a + 4].to_vec(), unordered[b..b + 4].to_vec());
        unordered[a..a + 4].copy_from_slice(&y);
        unordered[b..b + 4].copy_from_slice(&x);
        assert_eq!(parse_pack_index(&unordered).unwrap_err().kind(), io::ErrorKind::InvalidData);
        // An entry whose data starts inside the header.
        let mut in_header = pack.clone();
        in_header[index_start + 20..index_start + 24].copy_from_slice(&4u32.to_le_bytes());
        assert_eq!(parse_pack_index(&in_header).unwrap_err().kind(), io::ErrorKind::InvalidData);
        // Overlapping ranges: the second entry starts one byte early.
        let mut overlap = pack.clone();
        let c = index_start + PACK_INDEX_ENTRY_SIZE + 20;
        let off = u32::from_le_bytes(overlap[c..c + 4].try_into().unwrap()) - 1;
        overlap[c..c + 4].copy_from_slice(&off.to_le_bytes());
        assert_eq!(parse_pack_index(&overlap).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }
}
