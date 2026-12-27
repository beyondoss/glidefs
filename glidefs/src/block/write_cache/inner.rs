// Truncating casts here are block-index → `usize`/`u32` (the u32 block-number is
// a deliberate on-disk format invariant, shared with `page_crcs`), `u64` lengths
// → `usize`, and CRC `finalize() → u32`, all lossless on the 64-bit targets
// GlideFS runs on. Scoped to this one lint so `cast_possible_wrap` /
// `cast_sign_loss` stay active and catch genuinely new sign/wrap mistakes.
#![allow(clippy::cast_possible_truncation)]
use crate::block::local_sync::{LocalSync, SyncOf};
use parking_lot::Mutex;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write as IoWrite};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use tracing::{debug, error, info, warn};

use crate::block::block_map::{Blake3Hash, SequenceNumber, SparseBlockState, SparseStateMap};

use crate::block::wal::Wal;

use super::config::WriteCacheConfig;
use super::error::CacheError;

use bytes::Bytes;

/// Magic bytes for cache metadata file
pub(super) const METADATA_MAGIC: &[u8; 8] = b"GLIDECCH";
/// Version 5: sparse state map + trailing max_sequence u64
pub(super) const METADATA_VERSION: u32 = 5;


/// Sealed module for `SyncFile`. The `File` field is private to this module,
/// preventing any code outside from accessing seek-based methods. This makes
/// the `unsafe impl Sync` locally verifiable: only the methods below touch the
/// inner file, and all of them use positional I/O (pread/pwrite).
mod sync_file {
    use std::fs::{File, OpenOptions};
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tracing::info;

    /// A file handle safe for concurrent positional I/O.
    ///
    /// Only exposes positional I/O methods (`read_exact_at`, `write_all_at`)
    /// which use `pread`/`pwrite` system calls — no shared file position.
    /// Note: pwrite is NOT atomic for multi-page writes. A 128KB pwrite
    /// touches 32 pages; a concurrent pread can see partial updates.
    /// This is acceptable: the block device protocol does not require
    /// atomicity for concurrent overlapping requests.
    /// The inner `File` is module-private so no code outside this module
    /// can call seek-based methods.
    #[derive(Debug)]
    pub struct SyncFile {
        file: File,
        /// The end of the furthest write this file may hold: raised before each write, so a sync that reads it covers every write that had
        /// ended by then. `u64::MAX`: a file that was there before this handle, written by who knows whom.
        written_to: AtomicU64,
    }

    // SAFETY: SyncFile only exposes positional I/O methods (pread/pwrite via
    // FileExt::{read_exact_at, write_all_at}) which use independent offsets
    // per call — no shared file position that could race.
    // The `file` field is private to this module — no external code can access
    // seek-based methods (read, write, seek) that would introduce data races.
    unsafe impl Sync for SyncFile {}

    impl SyncFile {
        /// Open a file for concurrent positional I/O.
        pub fn open(path: &Path, create: bool, device_size: u64) -> std::io::Result<Self> {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(create)
                .truncate(false)
                .open(path)?;

            let file_size = file.metadata()?.len();
            if file_size < device_size {
                file.set_len(device_size)?;
            }

            info!(path = %path.display(), "opened cache file");
            Ok(SyncFile { file, written_to: AtomicU64::new(u64::MAX) })
        }

        /// Create the file, which must not be there: nothing is written in it yet.
        pub fn create(path: &Path, device_size: u64) -> std::io::Result<Self> {
            let file = OpenOptions::new().read(true).write(true).create_new(true).open(path)?;
            file.set_len(device_size)?;
            info!(path = %path.display(), "created cache file");
            Ok(SyncFile { file, written_to: AtomicU64::new(0) })
        }

        /// Every write of the file comes through here before it starts.
        #[inline]
        fn will_write(&self, offset: u64, len: u64) {
            self.written_to.fetch_max(offset.saturating_add(len), Ordering::AcqRel);
        }

        /// Read exact bytes at a specific offset (pread).
        #[inline]
        pub fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(buf, offset)
        }

        /// Write all bytes at a specific offset (pwrite).
        #[inline]
        pub fn write_all_at(&self, buf: &[u8], offset: u64) -> std::io::Result<()> {
            use std::os::unix::fs::FileExt;
            self.will_write(offset, buf.len() as u64);
            self.file.write_all_at(buf, offset)
        }

        /// Make every write that has ended durable, through the cache's one door (`LocalSync`).
        #[inline]
        pub fn sync_all(&self, door: &crate::block::local_sync::LocalSync, of: crate::block::local_sync::SyncOf) -> std::io::Result<()> {
            door.sync(of, || self.sync_written())
        }

        /// Sync the file up to its furthest write so far. A sync of the whole file waits for every page it finds under write-back up to the
        /// end of the file, so beside a guest that writes ahead of it, it ends when the guest stops.
        #[cfg(target_os = "linux")]
        fn sync_written(&self) -> std::io::Result<()> {
            #[cfg(debug_assertions)]
            self.check_written_to()?;
            // Never empty: a sync of a file nothing was written in still makes the file itself durable.
            let end = self.written_to.load(Ordering::Acquire).max(1);
            if end >= self.file.metadata()?.len() {
                return self.file.sync_all();
            }
            let Ok(len) = usize::try_from(end) else { return self.file.sync_all() };
            // `msync` is the system call that reaches `vfs_fsync_range`: the file's own fsync, on a range, with this open file's write-back
            // errors reported as `fsync` reports them.
            // SAFETY: a fresh shared read-only mapping of an open descriptor, inside the file; nothing reads or writes through it.
            let map = unsafe { libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, libc::MAP_SHARED, self.file_fd(), 0) };
            if map == libc::MAP_FAILED {
                return self.file.sync_all();
            }
            // SAFETY: the mapping made above, whole.
            let synced = if unsafe { libc::msync(map, len, libc::MS_SYNC) } == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) };
            // SAFETY: as above; it is not used after this.
            let unmapped = unsafe { libc::munmap(map, len) };
            debug_assert_eq!(unmapped, 0, "a mapping made here is unmapped");
            synced
        }

        /// No data lies past the furthest write: a write that did not come through `will_write` would be left out of every sync.
        #[cfg(all(target_os = "linux", debug_assertions))]
        fn check_written_to(&self) -> std::io::Result<()> {
            const PAGE: u64 = 4096;
            let end = self.written_to.load(Ordering::Acquire);
            if end < self.file.metadata()?.len()
                && let Some((at, _)) = self.next_data(end.next_multiple_of(PAGE))?
            {
                // A write since the first look raised the mark before it wrote.
                let now = self.written_to.load(Ordering::Acquire);
                assert!(at < now, "data at {at} past the furthest write ({now}): a write of the cache file was not recorded");
            }
            Ok(())
        }

        /// Sync the file.
        #[cfg(not(target_os = "linux"))]
        fn sync_written(&self) -> std::io::Result<()> {
            self.file.sync_all()
        }

        /// The next stretch at or after `from` that holds data, as `(start, end)`; `None`: the rest of the file is a hole.
        /// `lseek` moves the descriptor's position, which nothing reads: all I/O here is positional.
        #[cfg(target_os = "linux")]
        #[allow(clippy::cast_possible_wrap)] // offsets are below the device size
        pub fn next_data(&self, from: u64) -> std::io::Result<Option<(u64, u64)>> {
            let seek = |at: u64, whence| {
                // SAFETY: lseek on an open descriptor; no memory is passed.
                let r = unsafe { libc::lseek(self.file_fd(), at as libc::off_t, whence) };
                u64::try_from(r).map_err(|_| std::io::Error::last_os_error())
            };
            match seek(from, libc::SEEK_DATA) {
                Ok(start) => Ok(Some((start, seek(start, libc::SEEK_HOLE)?))),
                Err(e) if e.raw_os_error() == Some(libc::ENXIO) => Ok(None),
                Err(e) => Err(e),
            }
        }

        /// Without hole seeking the whole rest of the file counts as data.
        #[cfg(not(target_os = "linux"))]
        pub fn next_data(&self, from: u64) -> std::io::Result<Option<(u64, u64)>> {
            let len = self.file.metadata()?.len();
            Ok((from < len).then_some((from, len)))
        }

        /// Make `[offset, offset + len)` read zeros and hold no blocks (a punched hole).
        #[cfg(target_os = "linux")]
        #[allow(clippy::cast_possible_wrap)] // offsets are below the device size
        pub fn punch(&self, offset: u64, len: u64) -> std::io::Result<()> {
            let mode = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
            // SAFETY: fallocate on an open descriptor; no memory is passed.
            let r = unsafe { libc::fallocate(self.write_fd(offset, len), mode, offset as libc::off_t, len as libc::off_t) };
            if r == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
        }

        /// Without hole punching: write zeros over whatever is not zero already.
        #[cfg(not(target_os = "linux"))]
        pub fn punch(&self, offset: u64, len: u64) -> std::io::Result<()> {
            let mut buf = vec![0u8; len as usize];
            self.read_exact_at(&mut buf, offset)?;
            if buf.iter().any(|&b| b != 0) {
                buf.fill(0);
                self.write_all_at(&buf, offset)?;
            }
            Ok(())
        }

        #[cfg(target_os = "linux")]
        fn file_fd(&self) -> std::os::unix::io::RawFd {
            use std::os::unix::io::AsRawFd;
            self.file.as_raw_fd()
        }

        /// The descriptor, to read from. A write needs [`Self::write_fd`]: a sync covers no other.
        ///
        /// Call this and `write_fd` through a `data_file` read-guard deref, never via a fresh `data_file.read()` while another guard is
        /// held (it would deadlock against a queued writer under parking_lot's task-fair policy).
        #[cfg(target_os = "linux")]
        pub fn read_fd(&self) -> std::os::unix::io::RawFd {
            self.file_fd()
        }

        /// The descriptor, for one write (or punch) of `[offset, offset + len)` by the kernel.
        #[cfg(target_os = "linux")]
        pub fn write_fd(&self, offset: u64, len: u64) -> std::os::unix::io::RawFd {
            self.will_write(offset, len);
            self.file_fd()
        }
    }
}

pub use sync_file::SyncFile;

/// Punch every slot `cache_slot::reopen_slot` calls stale, before a cold open serves anything: a block that is not present has no bytes in
/// the file. Walks only what the file holds, so a sparse cache costs what it stores, not what the device could. Punching is idempotent: an
/// open that dies here runs it again.
pub(super) fn empty_absent_slots(
    file: &SyncFile,
    states: &SparseStateMap,
    block_size: u64,
    device_size: u64,
    passive: bool,
) -> std::io::Result<()> {
    use glidefs_kernels::cache_slot::{Slot, reopen_slot};
    let mut at = 0;
    while let Some((start, end)) = file.next_data(at)? {
        if start >= device_size {
            break;
        }
        let blocks = start / block_size..end.min(device_size).div_ceil(block_size);
        at = blocks.end * block_size;
        // Neighbouring stale blocks go in one punch.
        let mut run: Option<u64> = None;
        for block in blocks.start..=blocks.end {
            let stale = block < blocks.end
                && reopen_slot(crate::block::block_map::phase_of_raw(states.get(block as usize)), passive) == Slot::Empty;
            match (stale, run) {
                (true, None) => run = Some(block),
                (false, Some(first)) => {
                    let from = first * block_size;
                    file.punch(from, (block * block_size).min(device_size) - from)?;
                    run = None;
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Check if a block is all zeros.
///
/// Uses SIMD when available:
/// - AVX2 on x86_64 (32 bytes/iter → 4,096 iterations for 128KB)
/// - NEON on aarch64 (2×16 bytes/iter → 4,096 iterations for 128KB)
/// - u64 fallback on other arches (8 bytes/iter → 16,384 iterations for 128KB)
#[inline]
pub(super) fn is_zero_block(data: &[u8]) -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") {
            // SAFETY: We've verified AVX2 is available
            return unsafe { is_zero_block_avx2(data) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        // NEON is always available on aarch64 (baseline ISA).
        return is_zero_block_neon(data);
    }
    #[allow(unreachable_code)]
    is_zero_block_u64(data)
}

/// AVX2 implementation - checks 32 bytes at a time.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn is_zero_block_avx2(data: &[u8]) -> bool {
    use std::arch::x86_64::*;

    // SAFETY: This function is only called when AVX2 is available (checked by caller).
    // All pointer operations stay within the bounds of `data`.
    unsafe {
        let mut ptr = data.as_ptr();
        let end = ptr.add(data.len());

        // Process 32-byte chunks with AVX2
        // _mm256_loadu_si256 handles unaligned loads
        while ptr.add(32) <= end {
            let chunk = _mm256_loadu_si256(ptr as *const __m256i);
            // testz returns 1 if all bits are zero: (chunk AND chunk) == 0
            if _mm256_testz_si256(chunk, chunk) == 0 {
                return false;
            }
            ptr = ptr.add(32);
        }

        // Handle remainder (0-31 bytes) with scalar code
        while ptr < end {
            if *ptr != 0 {
                return false;
            }
            ptr = ptr.add(1);
        }

        true
    }
}

/// NEON implementation for aarch64 — checks 32 bytes at a time (2×128-bit loads + OR).
/// NEON is baseline on aarch64, so no runtime detection needed.
#[cfg(target_arch = "aarch64")]
#[inline]
fn is_zero_block_neon(data: &[u8]) -> bool {
    use std::arch::aarch64::*;

    // SAFETY: NEON is always available on aarch64. All pointer operations
    // stay within the bounds of `data`.
    unsafe {
        let mut ptr = data.as_ptr();
        let end = ptr.add(data.len());

        // Process 32 bytes at a time: load 2×16B, OR together, check.
        // Same throughput as AVX2 (32 bytes/branch) using 128-bit registers.
        while ptr.add(32) <= end {
            let a = vld1q_u8(ptr);
            let b = vld1q_u8(ptr.add(16));
            let combined = vorrq_u8(a, b);
            if vmaxvq_u8(combined) != 0 {
                return false;
            }
            ptr = ptr.add(32);
        }

        // Handle 16-byte remainder
        if ptr.add(16) <= end {
            let chunk = vld1q_u8(ptr);
            if vmaxvq_u8(chunk) != 0 {
                return false;
            }
            ptr = ptr.add(16);
        }

        // Handle trailing bytes (0-15)
        while ptr < end {
            if *ptr != 0 {
                return false;
            }
            ptr = ptr.add(1);
        }

        true
    }
}

/// Fallback implementation using 64-bit words.
#[inline]
fn is_zero_block_u64(data: &[u8]) -> bool {
    // Process as u64 for 8x fewer comparisons than byte-by-byte
    // SAFETY: we're just reading, alignment doesn't matter for correctness
    let (prefix, middle, suffix) = unsafe { data.align_to::<u64>() };

    // Check unaligned prefix bytes
    if prefix.iter().any(|&b| b != 0) {
        return false;
    }

    // Check aligned u64 words (bulk of the work)
    if middle.iter().any(|&w| w != 0) {
        return false;
    }

    // Check unaligned suffix bytes
    suffix.iter().all(|&b| b == 0)
}

/// True from the moment a handoff successor starts until its takeover completes.
/// Caches built while it is set are born `Warming`; caches built after it is
/// cleared are born `Idle`, so they flush. Process-global because the successor
/// builds its router before any cache exists to carry the state.
/// Checkpoint temporaries (`{name}.meta.tmp.{id}`) a failed save could not remove; the next cold open's sweep removes them.
static CHECKPOINT_TMP_STRAYS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

static SUCCESSOR_PASSIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Set by `run_server_as_successor` before any cache is built; cleared when
/// takeover completes (and the existing caches are set `Idle`).
pub fn set_successor_passive(on: bool) {
    SUCCESSOR_PASSIVE.store(on, std::sync::atomic::Ordering::Release);
}

pub(crate) fn successor_passive() -> bool {
    SUCCESSOR_PASSIVE.load(std::sync::atomic::Ordering::Acquire)
}

/// Per-export handoff phase. Reflects which window of the graceful
/// daemon-handoff state machine the cache is currently inside.
///
/// Stored as an `AtomicU8` on `CacheInner::handoff_phase`. Readers
/// check `is_active()` (any non-Idle) to gate flush rotation and WAL
/// truncation; writers (the handoff coordinator) transition the
/// phase as the predecessor moves through SIGHUP → freeze → cutover.
///
/// The variants intentionally encode the protocol's logical phases
/// even though all current readers collapse on `is_active`. This
/// leaves room for phase-specific gating (e.g. PIOD distinguishing
/// per-tag handoff windows from CRH's QUIESCED window) without
/// adding new flags.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum HandoffPhase {
    /// No handoff in flight. Default state.
    Idle = 0,
    /// Successor has opened the cache; predecessor is still serving.
    /// On the predecessor side: set as soon as SIGHUP fires (covers
    /// the WARMING + READY-wait + freeze + cutover window).
    Warming = 1,
    /// Predecessor's `freeze_all` is in progress.
    Freezing = 2,
    /// Post-CUTOVER, before the successor sends ALIVE.
    Cutover = 3,
}

impl HandoffPhase {
    /// Decode from the raw u8 stored in the atomic. Unknown values
    /// fall back to `Idle` (defensive — no caller should ever store
    /// out-of-range values via `set_handoff_phase`).
    pub(crate) fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Warming,
            2 => Self::Freezing,
            3 => Self::Cutover,
            _ => Self::Idle,
        }
    }

    /// True when any handoff phase is in flight. Both current
    /// readers (`flush_packs`, `checkpoint`) gate on this.
    pub fn is_active(self) -> bool {
        !matches!(self, Self::Idle)
    }
}

/// Internal state shared across all cache states.
///
/// Uses lock-free atomics for block states and presence to avoid contention
/// under high write concurrency. The data file uses positional I/O which is
/// inherently thread-safe, eliminating all locking on the hot path.
/// Sparse per-block "promote pwrite in progress" claim, used by
/// `promote_syncing_blocks` to serialize the pread+pwrite window across
/// concurrent promoters of the same block without changing the state
/// machine (state stays SYNCING through the claim so eviction can still
/// race in; see `pf02_eviction_during_promote_read`).
///
/// **Sparse on purpose.** The claim is held only across the pread+pwrite
/// window (~30–100 µs per block), so at any instant the in-flight set is
/// bounded by `num_queues × queue_depth` across the device — typically
/// <256 entries. Storing this as a fixed-size bitmap would cost 1 byte
/// per block per export (8 MiB per 1 TiB export at 128 KiB blocks); at
/// the 20k-export fleet scale that's hundreds of GB of allocator-resident
/// state for an occasionally-held flag. Sparse storage costs O(in-flight),
/// independent of device size.
///
/// Empty cost: `Mutex<HashMap>` ≈ 64 B per export.
/// Per-claim cost: one short mutex critical section (insert/remove). The
/// mutex contends only during the promote handshake itself, never on the
/// data plane.
///
/// ## Claim identity (`ClaimToken`)
///
/// A materialization claim ([`WriteCache::claim_block_for_materialization`])
/// is held across an S3 fetch — seconds, not microseconds. `CLEAN` alone is
/// therefore NOT proof that the block is still the one the holder claimed:
/// the block can be stolen (CLEAN→DIRTY), flushed (→SYNCING→NOT_PRESENT) and
/// re-claimed by an unrelated writer, ending back at CLEAN. A commit gated
/// only on "state == CLEAN" would land the holder's now-stale pre-image on
/// top of that later writer's data — resurrecting a pre-image over an
/// already-durable page.
///
/// Every claim therefore carries a monotonically-increasing [`ClaimToken`],
/// and any `NOT_PRESENT → CLEAN` transition that does NOT go through the
/// claim ([`CacheInner::set_present`], i.e. the ublk ZC `pre_write` path)
/// invalidates whatever claim is live for that block *before* it flips the
/// state. `is_valid(idx, token)` is then an exact "this CLEAN is still
/// mine" test, and the holder aborts instead of clobbering.
pub(crate) struct PromoteClaimBitmap {
    in_flight: parking_lot::Mutex<std::collections::HashMap<usize, ClaimSlot>>,
    released: parking_lot::Condvar,
    /// Async twin of `released`: woken on every release, for a zero-copy write that waits a slot out (`zc_prepare_write`).
    released_async: tokio::sync::Notify,
    next_token: AtomicU64,
}

/// Identity of one claim on a block. Compared by value — a claim that was
/// invalidated or replaced never matches its holder's token again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ClaimToken(u64);

/// Proof that the data-file write lock is held, so every writer is outside the rotation gate. Made only by [`CacheInner::drain`]; an eviction
/// ([`CacheInner::evict_synced`]) takes one, so an eviction cannot run under a writer.
pub(super) struct Drained<'a> {
    df: parking_lot::RwLockWriteGuard<'a, SyncFile>,
    _turn: parking_lot::RwLockWriteGuard<'a, ()>,
}

impl Drained<'_> {
    /// The active data file, held exclusively.
    pub(super) fn file(&self) -> &SyncFile {
        &self.df
    }

    /// Put `new` in the active file's place (a rotation) and return the old one.
    pub(super) fn swap(&mut self, new: SyncFile) -> SyncFile {
        std::mem::replace(&mut *self.df, new)
    }
}

/// The active data file, held shared for a sync ([`CacheInner::for_sync`]).
pub(super) struct ForSync<'a> {
    df: parking_lot::RwLockReadGuard<'a, SyncFile>,
    _turn: parking_lot::RwLockReadGuard<'a, ()>,
}

impl std::ops::Deref for ForSync<'_> {
    type Target = SyncFile;
    fn deref(&self) -> &SyncFile {
        &self.df
    }
}

/// One block's slot: `glidefs_kernels::preimage::Slot` (token, valid, materializing). Every change to it is `preimage::claim_step`.
type ClaimSlot = glidefs_kernels::preimage::Slot;

impl PromoteClaimBitmap {
    pub(super) fn new() -> Self {
        Self {
            in_flight: parking_lot::Mutex::new(std::collections::HashMap::new()),
            released: parking_lot::Condvar::new(),
            released_async: tokio::sync::Notify::new(),
            next_token: AtomicU64::new(1),
        }
    }

    /// Insert `idx` into the in-flight set. `true` iff this caller's
    /// insertion was new (i.e., they own the claim).
    #[allow(dead_code)] // tests
    pub(super) fn try_claim(&self, idx: usize) -> bool {
        self.claim(idx, false).is_some()
    }

    /// [`Self::try_claim`], returning the claim's identity.
    pub(super) fn try_claim_promote(&self, idx: usize) -> Option<ClaimToken> {
        self.claim(idx, false)
    }

    /// [`Self::try_claim`], returning the claim's identity. Callers that
    /// hold the claim across an await point (S3 materialization) must use
    /// this and gate their commit on [`Self::is_valid`].
    pub(super) fn try_claim_token(&self, idx: usize) -> Option<ClaimToken> {
        self.claim(idx, true)
    }

    /// Apply `e` to `idx`'s slot (`preimage::claim_step`, under the map's lock) and store what it returns; whether `e` took effect.
    fn step(g: &mut std::collections::HashMap<usize, ClaimSlot>, idx: usize, e: glidefs_kernels::preimage::CEv) -> bool {
        let (slot, took) = glidefs_kernels::preimage::claim_step(g.get(&idx).copied(), e);
        match slot {
            Some(s) => {
                g.insert(idx, s);
            }
            None => {
                g.remove(&idx);
            }
        }
        took
    }

    fn claim(&self, idx: usize, materializing: bool) -> Option<ClaimToken> {
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let mut g = self.in_flight.lock();
        Self::step(&mut g, idx, glidefs_kernels::preimage::CEv::Claim { token, materializing }).then_some(ClaimToken(token))
    }

    /// Is `token` still the live, un-invalidated claim on `idx`?
    pub(super) fn is_valid(&self, idx: usize, token: ClaimToken) -> bool {
        self.if_valid(idx, token, || ()).is_some()
    }

    /// Run `f` iff `token` is still the live claim on `idx`, holding the
    /// claim map across it — so a bypassing `NOT_PRESENT → CLEAN` cannot
    /// slip in between the validity test and the commit it guards.
    ///
    /// `f` must not re-enter the claim map (the mutex is not reentrant).
    pub(super) fn if_valid<R>(
        &self,
        idx: usize,
        token: ClaimToken,
        f: impl FnOnce() -> R,
    ) -> Option<R> {
        let g = self.in_flight.lock();
        glidefs_kernels::preimage::slot_live(g.get(&idx).copied(), token.0).then(f)
    }

    /// Run `f(live)` holding the claim map across it, `live` being whether `token` is still the live, un-invalidated claim on `idx`: the
    /// caller decides (`write_guard::preimage_lands`) and, if it lands, writes inside the same critical section.
    ///
    /// `f` must not re-enter the claim map (the mutex is not reentrant).
    pub(super) fn with_claim<R>(&self, idx: usize, token: ClaimToken, f: impl FnOnce(bool) -> R) -> R {
        let g = self.in_flight.lock();
        f(glidefs_kernels::preimage::slot_live(g.get(&idx).copied(), token.0))
    }

    /// Invalidate the live claim on `idx`, if any. Called by every
    /// `NOT_PRESENT → CLEAN` transition that bypasses the claim, BEFORE the
    /// state flips — so a holder that reads `CLEAN` and then finds its token
    /// still valid is guaranteed to be looking at its own claim.
    pub(super) fn invalidate(&self, idx: usize) {
        Self::step(&mut self.in_flight.lock(), idx, glidefs_kernels::preimage::CEv::Invalidate);
    }

    /// Park until another task `release`s `idx` (or `deadline` passes).
    /// Returns `true` if the claim was actually released; `false` on
    /// timeout. Real parking via `Condvar`, NOT a busy-spin / sleep
    /// loop — calling this from a tokio task still blocks the executor
    /// thread, but only for the actual wait, with no CPU burn.
    pub(super) fn wait_for_release(&self, idx: usize, deadline: std::time::Instant) -> bool {
        let mut g = self.in_flight.lock();
        while g.contains_key(&idx) {
            let now = std::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let timeout = deadline.duration_since(now);
            // Spurious wake-ups are fine — the while-loop re-checks
            // `contains` and re-arms if needed.
            let _ = self.released.wait_for(&mut g, timeout);
        }
        true
    }

    #[allow(dead_code)] // tests
    pub(super) fn release(&self, idx: usize) {
        self.in_flight.lock().remove(&idx);
        self.released.notify_all();
            self.released_async.notify_waiters();
    }

    /// Release `idx` only if `token` is still the live claim on it. A claim
    /// that was taken over (a promoter took it over: `promote::claim_attempt`) is no
    /// longer its original holder's to release.
    /// Woken (`notify_waiters`) whenever any slot is released.
    pub(super) fn released_async(&self) -> &tokio::sync::Notify {
        &self.released_async
    }

    pub(super) fn release_token(&self, idx: usize, token: ClaimToken) {
        let mut g = self.in_flight.lock();
        if Self::step(&mut g, idx, glidefs_kernels::preimage::CEv::Release { token: token.0 }) {
            self.released.notify_all();
            self.released_async.notify_waiters();
        }
    }

    /// Whether any task currently holds the claim for `idx`.
    #[allow(dead_code)] // tests
    pub(super) fn is_claimed(&self, idx: usize) -> bool {
        self.in_flight.lock().contains_key(&idx)
    }

    /// Run `f(claimed)` holding the claim map across it, `claimed` being whether `idx`'s slot is held: a promoter reads the block's state in the same
    /// critical section (`promote::read_verdict`).
    ///
    /// `f` must not re-enter the claim map (the mutex is not reentrant).
    pub(super) fn with_presence<R>(&self, idx: usize, f: impl FnOnce(bool) -> R) -> R {
        let g = self.in_flight.lock();
        f(g.contains_key(&idx))
    }

    /// A promoter's claim of `idx` (`promote::claim_attempt`, one step under the map's lock): granted to a free slot, taken over from a
    /// materialization (its landing needs a CLEAN block and the promoter's is not), else `None`: another promoter holds it.
    pub(super) fn claim_promote(&self, idx: usize) -> Option<ClaimToken> {
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let mut g = self.in_flight.lock();
        let (slot, held) = glidefs_kernels::promote::claim_attempt(g.get(&idx).copied(), token);
        if !held {
            return None;
        }
        match slot {
            Some(s) => {
                g.insert(idx, s);
            }
            None => {
                g.remove(&idx);
            }
        }
        Some(ClaimToken(token))
    }
}

/// Default pack-window readahead size: 32 MiB of pack bytes per cold-miss GET.
/// This is the production baseline the boot-set work is measured against.
pub(crate) const DEFAULT_READAHEAD_WINDOW_BYTES: u32 = 32 * 1024 * 1024;

/// The CRC baselines of the pages a rotation put in the flushing file, by block.
pub(super) type Baselines = Arc<std::collections::HashMap<usize, Box<[u32]>>>;

pub(crate) struct CacheInner {
    /// Every sync of the data file, the rotated file and the WAL, and the latch a failed one sets.
    pub(super) local_sync: LocalSync,
    /// The in-memory manifest names bytes the local files do not durably hold: every commit of it says so (`head::Commit::ahead_of_disk`). Set
    /// when such a pass is staged, cleared when the manifest is rebuilt from the stored head.
    pub(super) published_ahead: AtomicBool,
    /// The open held nothing older than the store: a fresh cache, or files removed because the store had passed them. The attach then takes
    /// back a behind mark (`AttachGo::renewed`).
    pub(crate) renewed: AtomicBool,

    /// Configuration
    pub(super) config: WriteCacheConfig,

    /// Block compression level used by the flush path. `COMPRESSION_LZ4`
    /// selects legacy LZ4; any other value selects zstd at that level. Defaults
    /// to zstd-1 (or `GLIDEFS_COMPRESSION_LEVEL`); bless overrides to zstd-19 via
    /// `WriteCache::set_compression_level`. The read path always auto-detects,
    /// so legacy LZ4 packs stay readable regardless of this.
    /// Atomic so it can be set post-construction; set once before any flush.
    pub(super) compression_level: AtomicI32,

    /// Pack-window readahead size in bytes for the cold-miss fetch path
    /// (`fetch_with_window`). On a cold miss we pull one contiguous range GET of
    /// this many pack bytes and cache every block in it. Defaults to
    /// [`DEFAULT_READAHEAD_WINDOW_BYTES`] (the production value). Atomic so the
    /// boot-set replay harness can sweep it — `0` disables the window (pure
    /// demand fetch, the cold floor arm); larger values raise coverage at the
    /// cost of accuracy (the accuracy↔coverage tradeoff). Not on the hot path:
    /// read once per cold-miss batch.
    pub(super) readahead_window_bytes: AtomicU32,

    /// Local cache file (data).
    /// Uses positional I/O (pread/pwrite) which is thread-safe. RwLock is
    /// read-locked for all I/O (~2ns overhead); write-locked only during
    /// file rotation (once per flush cycle).
    /// Active data file behind an `Arc<RwLock<_>>` so the ublk ZC path can
    /// acquire an owned [`parking_lot::lock_api::ArcRwLockReadGuard`] that
    /// outlives the async io_uring boundary. The guard is held from
    /// "SQE submission" through "after_write metadata commit"; rotation
    /// takes `.write()` and blocks until every inflight ZC I/O drops its
    /// guard. Without this, a flush rotating between WRITE_FIXED and the
    /// state-machine commit would land the data in the now-flushing file
    /// while the state map says DIRTY-in-active — silent corruption.
    pub(super) data_file: Arc<parking_lot::RwLock<SyncFile>>,

    /// Taken before `data_file` by whoever holds it for a sync (shared, [`Self::for_sync`]) and by whoever needs it alone ([`Self::drain`]). A
    /// sync takes as long as the disk needs for what is dirty, seconds to tens of seconds on a slow one, and a taker of the `data_file` write
    /// lock that waits stops every reader behind it: here it waits for the sync while guest reads and writes go on.
    pub(super) sync_turn: parking_lot::RwLock<()>,

    /// Flushing file: the previous active file being uploaded to S3.
    /// Only set during an active flush. Immutable once set
    /// (no writes, only reads by compute_flush_batch).
    /// Arc-wrapped so rayon workers can share the reference without holding the Mutex.
    pub(super) flushing_file: parking_lot::Mutex<Option<Arc<SyncFile>>>,

    /// True while a flush rotation is in progress (between rotate_data_file()
    /// and flushing file deletion). Used by the read path to avoid reading
    /// SYNCING blocks from the active file (their data lives in the flushing
    /// file during flush).
    pub(super) flushing_active: AtomicBool,

    /// Evictions so far: SYNCING to NOT_PRESENT, counted after the block's state changed (`flushing_file::unlink_verdict`'s `evicted`).
    pub(super) evicted_epoch: AtomicU64,
    /// Writers that are making (or about to make) a block DIRTY and have not finished appending its WAL record (`write_order::append_needed`:
    /// a write that finds its block DIRTY appends nothing only when this is zero).
    pub(super) unlogged_appends: AtomicUsize,

    /// The rotation marker file (`WriteCacheConfig::rotation_path`): the boundary sequence is written and synced here before every rotation's
    /// rename.
    pub(super) rotation_file: std::fs::File,

    /// The evictions the `.meta` on disk covers: the value of `evicted_epoch` read before the snapshot of the last durable save
    /// (`flushing_file::unlink_verdict`'s `checkpointed`). Raised only, by `save_block_states`.
    pub(super) checkpointed_epoch: AtomicU64,

    /// Copies from the flushing file to the active file so far (a promote, a failed flush's give-back, a skipped block, recovery), counted after
    /// the write (`flushing_file::unlink_verdict`'s `copied`).
    pub(super) copied_epoch: AtomicU64,

    /// The copies the last data-file `fsync` covers: `copied_epoch` read before it. Raised only, by `sync_data`.
    pub(super) synced_epoch: AtomicU64,

    /// Sparse block state map - LOCK-FREE
    /// Combines block state and presence into a single sparse page table.
    /// State encoding: 0=NotPresent, 1=Clean (transient), 2=Dirty, 3=Syncing
    pub(super) state_map: SparseStateMap,

    /// Side-band per-block "promote pwrite in progress" claim. Held only
    /// across `promote_syncing_blocks`'s `ff.read_exact_at` →
    /// `df.write_all_at` window, so two concurrent promoters can't both
    /// pwrite OLD bytes that race a sibling bio's `WRITE_FIXED` NEW bytes
    /// (blktests block/042 corruption flake). Orthogonal to the state
    /// map: `state == SYNCING` is preserved across the pread+pwrite, so
    /// the flush thread's `transition_syncing_to_not_present` eviction
    /// can still race through (see `pf02_eviction_during_promote_read`).
    pub(super) promote_claim: PromoteClaimBitmap,

    /// Who owns each CLEAN block a `ClaimSet` made: block -> owner id, set in the same critical section as the
    /// NOT_PRESENT to CLEAN CAS. A release carries its owner id and gives the block back only if it is still
    /// the live owner (`claim_kernel::release_verdict`), so a claim whose block was stolen, flushed and
    /// re-claimed by someone else never knocks the later claim back.
    pub(super) clean_owners: parking_lot::Mutex<std::collections::HashMap<usize, u64>>,
    pub(super) next_owner: AtomicU64,

    /// The blocks a zero-copy write is preparing, with how many writes pin each (`zc_pin`). An eviction of a SYNCING block skips a pinned one
    /// (`promote::evict_admitted`: the block stays SYNCING and the write's promote copies it back from the flushing file), so a write never loses a
    /// block to the flusher between its backfill and its rotation gate.
    pub(super) zc_pins: parking_lot::Mutex<std::collections::HashMap<usize, u32>>,

    /// Number of blocks (for bounds checking)
    pub(super) num_blocks: usize,

    /// Dirty/syncing block counters. These are not pure telemetry: the flush
    /// scheduler reads `dirty_block_count` cross-thread to decide whether to
    /// run a flush cycle (see `flush_scheduler.rs`, `handler.rs`). Publishing
    /// RMWs use `Release` and gating loads use `Acquire` so a thread that
    /// observes the bumped count also observes the block-state transition that
    /// preceded it — the standard message-passing pairing.
    pub(super) dirty_block_count: AtomicU64,
    pub(super) syncing_block_count: AtomicU64,

    /// Test-only: blocks whose copy from the flushing file back to the active file fails (an injected SSD fault).
    #[cfg(test)]
    pub(super) copy_fault: parking_lot::Mutex<Vec<usize>>,
    /// Test-only: the next `write_data` lands this many bytes and fails; punching a failed write fails.
    #[cfg(test)]
    pub(super) write_fault: parking_lot::Mutex<Option<usize>>,
    /// Test seam: runs once, right after the next write or zeroing has landed.
    #[cfg(test)]
    pub(super) beside_landing: parking_lot::Mutex<Option<Box<dyn FnOnce(&CacheInner) + Send>>>,
    #[cfg(test)]
    pub(super) punch_fault: AtomicBool,
    /// Test-only: the disk has no room, so every `write_data` fails.
    #[cfg(test)]
    pub(super) disk_full: AtomicBool,
    /// Latched when a failed write's slot could not be emptied (`discard_failed_write`): writes are refused until a restart.
    pub(super) slot_unemptied: AtomicBool,

    /// The writer's name this open found on the head and has not yet replaced (`(mark, mark_since)`, `head_kernel::owes_restamp`): `None` owes
    /// nothing. Set before the flush scheduler starts; the scheduler settles it (`WriteCache::restamp`).
    pub(super) restamp: tokio::sync::watch::Sender<Option<(u128, u64)>>,

    /// Monotonic sequence counter for WAL replay ordering and snapshot versioning.
    /// Lock-free AtomicU64.
    pub(super) sequence: SequenceNumber,

    /// Write-ahead log for crash recovery.
    /// Uses O_APPEND for lock-free concurrent appends. The internal RwLock
    /// only contends during checkpoint truncation (~every 5s).
    pub(super) wal: Wal,

    /// Export name (used in WAL entries).
    pub(super) export_name: String,

    /// Pre-computed zero-block hash for this export's block_size.
    /// Used by flush, write, and read paths to identify trimmed/unwritten chunks.
    pub(super) zero_block_hash: Blake3Hash,

    /// Pre-computed zero-block bytes for this export's block_size.
    /// Avoids a heap allocation on every sparse read.
    pub(super) zero_block_bytes: Bytes,

    /// Number of recovery issues encountered during cache open (WAL replay
    /// failure, block map load failure). Exposed via metrics for monitoring.
    pub(super) recovery_warnings: AtomicU64,

    /// Current handoff phase. Set non-Idle during a graceful handoff
    /// to suppress WAL truncation in
    /// [`crate::block::write_cache::WriteCache::checkpoint`] and to
    /// skip new flushes in
    /// [`crate::block::write_cache::WriteCache::flush_packs`]. Without
    /// these gates, the predecessor's checkpoint/flush can truncate
    /// or rotate between the successor's WARMING-time replay and
    /// PREDS_DEAD, dropping entries or breaking inode sharing.
    /// `save_block_states` still runs (metadata file stays current);
    /// only the truncate/rotate is skipped. The WAL grows briefly
    /// (handoff window is bounded), then the successor's WAL fully
    /// replaces it on predecessor exit.
    ///
    /// Stored as an `AtomicU8` representation of [`HandoffPhase`].
    /// Use `WriteCache::handoff_phase()` / `set_handoff_phase()`
    /// rather than reading this directly.
    pub(super) handoff_phase: AtomicU8,

    /// Per-export flush serialization lock.
    ///
    /// Serializes flush + manifest upload operations to prevent concurrent
    /// callers (drain, flush_scheduler, snapshot) from uploading stale
    /// manifests. Without this, two concurrent `flush_to_s3` calls can each
    /// serialize the in-memory VolumeManifest at different points, and
    /// last-writer-wins on S3 can overwrite a correct manifest with a stale one.
    pub(crate) flush_lock: crate::block::cut_hold::CutLock,

    /// This writer's hold on its volume's head (`V_own` and `V_a`, DESIGN-v5.1 s2.3), set by the owner of V_own (`WriteCache::set_head`: the attach,
    /// the create, the handoff successor's adopt) and by nothing else. Every publish is `HeadHandle::commit` on it; a cache with none commits
    /// nothing (`CacheError::NoHead`).
    pub(crate) head: Mutex<Option<Arc<crate::head::HeadHandle>>>,

    /// The `rollbacks` of that head, set with it: a rollback counted after this writer attached also fences it.
    pub(crate) head_rollbacks: Mutex<Option<u64>>,

    /// The `pack_epoch` of the manifest this writer last stored (`WriteCache::publish_live`). The in-memory manifest is *ahead* of the stored
    /// one while its `pack_epoch` is greater: a flush then PUTs before it evicts anything (`manifest_cover::needs_put`).
    pub(crate) manifest_published_epoch: std::sync::atomic::AtomicU64,

    /// Single-attach fencing generation this writer was granted at attach (the
    /// orchestrator's monotonic per-instance placement generation; see
    /// [`crate::block::fence`]). Seeded at attach. Stamped into the manifest on
    /// every sync and compared against S3 on a precondition failure: if a strictly
    /// newer generation has taken the volume, this writer is FENCED. `0` =
    /// un-fenced (legacy / non-participating caller); the fence is a no-op.
    pub(crate) current_generation: Mutex<u64>,

    /// Single-attach fencing token, low half: the node-lease claim revision this
    /// writer was granted at attach. Composed with [`Self::current_generation`]
    /// into the `u128` fence token (see [`crate::block::fence::compose_token`]),
    /// stamped into the manifest on every sync, and compared against S3 on a
    /// precondition failure. Orders same-`node_id` incarnations (a node-death
    /// re-fork does NOT advance the orchestrator generation). `0` = un-fenced on
    /// this half.
    pub(crate) current_lease_revision: Mutex<u64>,

    /// V_own's incarnation and last slot: where this flush's packs are named (`PackSlot`). `None` until the owner of V_own sets it
    /// (`WriteCache::set_pack_slot`): a flush with no slot fails loudly and uploads nothing.
    pub(crate) pack_slot: Mutex<Option<crate::block::pack_ref::PackSlot>>,
    /// The pack (`PackRef::cache_key`) each block of a pass was last uploaded in and no commit of this writer has named yet: the `key` of
    /// `manifest_publish::LocalBlock` when a `SlotLost` asks `restage_plan` which blocks to upload again. Cleared when a commit lands.
    pub(crate) staged_keys: Mutex<std::collections::HashMap<usize, u128>>,

    /// This cache writes a base image (bless, OCI import): its packs are `chunks/` packs (`PackRef::Chunk`), not a volume's `p/` packs
    /// (layout v5.1 s1: "base/layer packs ... bless/OCI only"). Set by `WriteCache::write_base_packs`.
    pub(crate) chunk_packs: std::sync::atomic::AtomicBool,

    /// Set once this writer is FENCED — a strictly-newer generation took the
    /// volume (detected at manifest sync). Latches forever: once fenced, the
    /// write path rejects further guest writes so the guest stops receiving
    /// ACKs for writes that can never durably commit, and the flush scheduler
    /// stops. Self-contained so the cache fences itself without reaching for the
    /// handler/router.
    pub(crate) fenced: AtomicBool,

    /// An attach was granted in this process. Until then the head this cache holds is the one its open read (a boot's recovery), and only a
    /// fresh read may grant the token it names: another node may have attached since.
    pub(crate) attached: AtomicBool,

    /// Set with `fenced` when what latched it was another owner seen (`latch_fenced_by_newer_owner`); read only into the refusal's
    /// `CacheError::Fenced { newer_owner }`.
    pub(crate) newer_owner: AtomicBool,
    /// This cache's unpublished blocks were already counted as dropped (`ExportRouter::report_stranded`).
    pub(crate) stranded_counted: AtomicBool,

    /// The flush gate (`handoff::gate`, the proven `handoff_phase` kernel): every path that PUTs to the store (`flush_dirty_inner`, the snapshot
    /// and drain passes, `sync_manifest`, the attach stamp) holds a guard from it. The predecessor freezes it when a handoff starts and cuts it
    /// before PREDS_DEAD, so it issues no PUT once the successor may replay. A successor's starts frozen (passive) until its takeover is done.
    pub(crate) flush_gate: crate::handoff::gate::WriteGate,

    /// Per-page CRC32C checksums captured at pwrite time from the guest's write
    /// buffer. One entry per block, value is per-page CRC array. Upsert via
    /// `insert()` — allocation happens outside the shard lock, lock hold time
    /// is just a pointer swap.
    pub(super) page_crcs: dashmap::DashMap<u32, Box<[u32]>>,

    /// The baselines of the blocks a flush that stopped for an attach left SYNCING in the flushing file: the next flush uploads them from there.
    /// Under `flush_lock`.
    pub(super) kept_baselines: parking_lot::Mutex<Option<Baselines>>,

    /// Number of 4KB pages per block (block_size / 4096).
    pub(super) pages_per_block: usize,

    /// Sequence number at the last file rotation. 0 when no rotation is active.
    /// Persisted to metadata so crash recovery can distinguish pre- vs
    /// post-rotation WAL entries: entries with sequence > rotation_seq were
    /// written after rotation, so their data in the active file is
    /// authoritative (even if all zeros).
    pub(super) rotation_seq: AtomicU64,

    /// Consecutive checkpoints that kept the WAL because a block was dirtied
    /// while they ran. At `CKPT_MAX_SKIPS` the next checkpoint holds the WAL
    /// guard across its snapshot, so the WAL stays bounded.
    pub(super) ckpt_skips: std::sync::atomic::AtomicU32,

    /// Every write in the rotated (flushing) file is durable: set once a FLUSH synced that file, cleared by each rotation (under the
    /// data-file write lock). `durability::flush_plan` reads it under the data-file read lock, so no rotation falls between plan and syncs.
    pub(super) rotated_synced: AtomicBool,

    /// Directory changes made to the cache directory (a rotation's rename and new file, a metadata snapshot's rename), and the highest count
    /// a directory fsync has covered. A change is durable only after a directory fsync (`durability` E-rename).
    pub(super) dir_epoch: AtomicU64,
    pub(super) dir_synced_epoch: AtomicU64,
    /// Directory fsyncs that failed after the flushing file's unlink, for this cache (also added to the process-wide `UNLINK_DIR_SYNC_FAILURES`).
    pub(super) unlink_dir_sync_failures: AtomicU64,
    /// Directory fsyncs that failed before a rotation (it did not run).
    pub(super) rotation_dir_sync_failures: AtomicU64,

    /// Group commit of FLUSHes (`WriteCache::flush`, `durability::group_verdict`): the flush in progress and the outcome of the ones done.
    pub(super) flush_group: parking_lot::Mutex<glidefs_kernels::durability::GroupState>,
    pub(super) flush_group_cv: parking_lot::Condvar,

    /// Test seam: the metadata snapshot fails at its first write (a full disk), before it syncs any data.
    #[cfg(test)]
    pub(super) meta_write_fails: AtomicBool,
    /// Test: every directory fsync fails.
    #[cfg(test)]
    pub(super) dir_sync_fails: AtomicBool,

    /// Serializes whole checkpoints (snapshot through truncate) and `save_metadata`.
    /// Two overlapping checkpoints could otherwise rename an older snapshot over a
    /// newer one after the newer one truncated the WAL: stale metadata, empty WAL.
    /// Lock order: `ckpt_lock` then the WAL guard; neither is taken while holding
    /// `data_file`, and writers never take `ckpt_lock`.
    pub(super) ckpt_lock: parking_lot::Mutex<()>,

    /// Test-only: sync points for flush path interleaving tests.
    #[cfg(feature = "test-utils")]
    pub(crate) flush_sync: parking_lot::Mutex<Option<std::sync::Arc<FlushSyncPoints>>>,

    /// Test-only: sync points for promote path interleaving tests.
    #[cfg(feature = "test-utils")]
    pub(crate) promote_sync: parking_lot::Mutex<Option<std::sync::Arc<PromoteSyncPoints>>>,

    /// Test-only: sync points for read path interleaving tests.
    #[cfg(feature = "test-utils")]
    pub(crate) read_sync: parking_lot::Mutex<Option<std::sync::Arc<ReadSyncPoints>>>,
}

// ============================================================================
// Test-only: sync point types for deterministic interleaving tests
// ============================================================================

/// Flush pipeline sync points.
#[cfg(feature = "test-utils")]
pub struct FlushSyncPoints {
    pub tx: tokio::sync::mpsc::UnboundedSender<FlushGateEvent>,
    rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<()>>,
    /// Steps that gate. Empty = every step (the flush tests' default).
    only: Vec<FlushStep>,
    /// Gate only the first hit; later hits pass straight through.
    once: bool,
    fired: std::sync::atomic::AtomicBool,
}

/// Consecutive checkpoints allowed to keep the WAL (see `CacheInner::ckpt_skips`).
pub(super) const CKPT_MAX_SKIPS: u32 = 2;

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushStep {
    BeforeRotation,   // F1→F2
    AfterRotation,    // F5
    AfterCompute,     // F6→F7
    BeforeEvict,      // F7→F8
    AfterEvict,       // F8→F9
    /// checkpoint(): after save_block_states, before wal.truncate.
    CheckpointAfterSnapshot,
    /// save_block_states(): after the entries are collected, before the
    /// metadata is written.
    MetadataAfterEntries,
    /// save_block_states(): metadata serialized and fsynced, not yet renamed over
    /// the live file.
    MetadataBeforeRename,
    /// wal_append_and_mark_dirty(): block marked DIRTY and sequenced, WAL entry
    /// not yet appended.
    WriterMarkedBeforeAppend,
}

#[cfg(feature = "test-utils")]
impl FlushStep {
    /// Steps outside the flush pipeline; gated only when named in `only(..)`.
    fn is_opt_in(self) -> bool {
        matches!(
            self,
            Self::CheckpointAfterSnapshot
                | Self::MetadataAfterEntries
                | Self::MetadataBeforeRename
                | Self::WriterMarkedBeforeAppend
        )
    }
}

#[cfg(feature = "test-utils")]
#[derive(Debug)]
pub struct FlushGateEvent {
    pub step: FlushStep,
    pub block_count: usize,
}

#[cfg(feature = "test-utils")]
impl FlushSyncPoints {
    pub fn new() -> (Self, tokio::sync::mpsc::UnboundedReceiver<FlushGateEvent>, tokio::sync::mpsc::UnboundedSender<()>) {
        let (event_tx, event_rx) = tokio::sync::mpsc::unbounded_channel();
        let (proceed_tx, proceed_rx) = tokio::sync::mpsc::unbounded_channel();
        (Self { tx: event_tx, rx: tokio::sync::Mutex::new(proceed_rx), only: Vec::new(), once: false, fired: std::sync::atomic::AtomicBool::new(false) }, event_rx, proceed_tx)
    }

    /// Gate only at these steps; every other step passes straight through.
    pub fn only(mut self, steps: &[FlushStep]) -> Self {
        self.only = steps.to_vec();
        self
    }

    /// Gate only the first hit of the selected steps.
    pub fn once(mut self) -> Self {
        self.once = true;
        self
    }

    pub(crate) fn wants(&self, step: FlushStep) -> bool {
        // The checkpoint and writer steps are opt-in: the flush interleaving tests
        // build an unfiltered set and never release them.
        (if self.only.is_empty() { !step.is_opt_in() } else { self.only.contains(&step) })
            && !(self.once && self.fired.load(std::sync::atomic::Ordering::Acquire))
    }

    pub(crate) async fn gate(&self, step: FlushStep, block_count: usize) {
        self.fired.store(true, std::sync::atomic::Ordering::Release);
        let _ = self.tx.send(FlushGateEvent { step, block_count });
        let _ = self.rx.lock().await.recv().await;
    }
}

/// Promote path sync points.
#[cfg(feature = "test-utils")]
pub struct PromoteSyncPoints {
    pub tx: tokio::sync::mpsc::UnboundedSender<PromoteGateEvent>,
    rx: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    /// Opt-in: parks exactly one promoter at [`PromoteStep::BeforeClaim`] and
    /// lets every other promoter, at every step, run free. Off by default so
    /// tests that gate the other steps never see this one.
    before_claim_armed: std::sync::atomic::AtomicBool,
    before_claim_only: std::sync::atomic::AtomicBool,
}

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromoteStep {
    AfterCloneArc,  // P1
    AfterRead,      // P3→P4 (between pread and pwrite)
    BeforeCas,      // P4→P5 (between pwrite and CAS)
    /// Between a promoter's state read and its `try_claim`. Opt-in, one-shot:
    /// see [`PromoteSyncPoints::arm_before_claim`].
    BeforeClaim,
}

#[cfg(feature = "test-utils")]
#[derive(Debug)]
pub struct PromoteGateEvent {
    pub step: PromoteStep,
    pub block_idx: usize,
}

/// Read path sync points.
#[cfg(feature = "test-utils")]
pub struct ReadSyncPoints {
    pub tx: tokio::sync::mpsc::UnboundedSender<ReadGateEvent>,
    rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<()>>,
}

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadStep {
    AfterStateCheck,   // R3: after locate_block state check
    AfterRecheck,      // R4: after sync_read_local_block re-check
    BeforePread,       // R2/R5: before pread from active or flushing file
}

#[cfg(feature = "test-utils")]
#[derive(Debug)]
pub struct ReadGateEvent {
    pub step: ReadStep,
    pub block_idx: usize,
    pub block_state: u8,
}

#[cfg(feature = "test-utils")]
impl ReadSyncPoints {
    pub fn new() -> (Self, tokio::sync::mpsc::UnboundedReceiver<ReadGateEvent>, tokio::sync::mpsc::UnboundedSender<()>) {
        let (event_tx, event_rx) = tokio::sync::mpsc::unbounded_channel();
        let (proceed_tx, proceed_rx) = tokio::sync::mpsc::unbounded_channel();
        (Self { tx: event_tx, rx: tokio::sync::Mutex::new(proceed_rx) }, event_rx, proceed_tx)
    }

    pub(crate) async fn gate(&self, step: ReadStep, block_idx: usize, block_state: u8) {
        let _ = self.tx.send(ReadGateEvent { step, block_idx, block_state });
        let _ = self.rx.lock().await.recv().await;
    }
}

#[cfg(feature = "test-utils")]
impl PromoteSyncPoints {
    pub fn new() -> (Self, tokio::sync::mpsc::UnboundedReceiver<PromoteGateEvent>, std::sync::mpsc::SyncSender<()>) {
        let (event_tx, event_rx) = tokio::sync::mpsc::unbounded_channel();
        let (proceed_tx, proceed_rx) = std::sync::mpsc::sync_channel(1);
        (Self {
            tx: event_tx,
            rx: std::sync::Mutex::new(proceed_rx),
            before_claim_armed: std::sync::atomic::AtomicBool::new(false),
            before_claim_only: std::sync::atomic::AtomicBool::new(false),
        }, event_rx, proceed_tx)
    }

    /// Park the next promoter between its state read and its claim attempt.
    pub fn arm_before_claim(&self) {
        self.before_claim_only
            .store(true, std::sync::atomic::Ordering::Release);
        self.before_claim_armed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn gate_sync(&self, step: PromoteStep, block_idx: usize) {
        let only = self
            .before_claim_only
            .load(std::sync::atomic::Ordering::Acquire);
        if step == PromoteStep::BeforeClaim {
            if !self
                .before_claim_armed
                .swap(false, std::sync::atomic::Ordering::AcqRel)
            {
                return;
            }
        } else if only {
            return;
        }
        let _ = self.tx.send(PromoteGateEvent { step, block_idx });
        // Blocking recv for sync (non-async) promote path.
        let _ = self.rx.lock().unwrap().recv();
    }
}


/// The tail of a copy-back from the flushing file (`durability::recover_plan`): the plan's fsync of the active file and of the directory,
/// then the unlink of the flushing file. The copied blocks are then the only copy, and they are durable before the other goes.
pub(super) fn finish_copy_back(
    plan: &glidefs_kernels::durability::RecoverPlan,
    data_file: &SyncFile,
    dir: &std::path::Path,
    flushing_path: &std::path::Path,
    door: &LocalSync,
) -> std::io::Result<()> {
    if plan.sync_data_before_unlink() {
        data_file.sync_all(door, SyncOf::Data)?;
    }
    if plan.sync_dir_before_unlink() {
        File::open(dir)?.sync_all()?;
    }
    if plan.unlink() {
        match std::fs::remove_file(flushing_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// The recovery plan for a copy-back made while running (a failed flush giving its blocks back, a post-takeover recovery): the same
/// decision as `open`'s, over the facts at the call.
///
/// `wal_corrupt: false` is the fact at every call, not a default: `open` refuses a WAL with a corrupt non-tail record (`recover_plan` answers
/// `Refuse`, `init.rs`), so a cache that exists, and so a running one that reaches a copy-back, opened over a WAL with `corrupt_records == 0`;
/// the running cache replays nothing, it only appends (an append's torn tail is `replay`'s torn-tail, never a corrupt record). A copy-back
/// therefore never meets the fact `recover_plan` refuses on. `copy_back_plan_agrees_with_the_open_decision_on_a_clean_wal` pins it.
pub(super) fn copy_back_plan(sequence: u64) -> Result<glidefs_kernels::durability::RecoverPlan, CacheError> {
    use glidefs_kernels::durability::{Recover, RecoverFacts, recover_plan};
    match recover_plan(RecoverFacts {
        flushing_exists: true,
        passive: successor_passive(),
        wal_corrupt: false,
        wal_torn: false,
        // The process that reads its own writes: the latch, not the plan, refuses the syncs of a cache whose sync failed.
        trust: glidefs_kernels::durability::Trust::PageCache,
        persisted_max_seq: sequence,
        wal_max_seq: sequence,
    }) {
        Recover::Go(plan) => Ok(plan),
        Recover::Refuse => Err(CacheError::Io(std::io::Error::other("copy-back refused"))),
    }
}

/// One writer's obligation, between its decision to mark a block DIRTY and its settled append. Entered BEFORE the state-map CAS, so any writer that
/// observes the DIRTY it made also observes the count (the CAS releases, the observing load acquires). The counter moves only by
/// `write_order::obligation_after`. Dropped unsettled (a panic), the obligation stands.
#[must_use = "an obligation must be settled with the result of the append"]
pub(super) struct Unlogged<'a>(&'a AtomicUsize);

impl<'a> Unlogged<'a> {
    pub(super) fn enter(count: &'a AtomicUsize) -> Self {
        use glidefs_kernels::write_order::{ObEv, obligation_after};
        let _ = count.fetch_update(Ordering::AcqRel, Ordering::Acquire, |c| Some(obligation_after(c, ObEv::Enter)));
        Self(count)
    }

    /// The append returned `ok`: a successful one releases the obligation, a failed one leaves it standing.
    pub(super) fn settle(self, ok: bool) {
        use glidefs_kernels::write_order::{ObEv, obligation_after};
        let _ = self.0.fetch_update(Ordering::Release, Ordering::Acquire, |c| Some(obligation_after(c, ObEv::Settle { ok })));
    }
}

impl CacheInner {
    /// Acquire an owned read-lock guard that gates `data_file` rotation.
    ///
    /// The returned guard is `Send` and `'static`. Hold it across the entire
    /// ublk ZC I/O lifetime (SQE submission → kernel data plane →
    /// `after_*` metadata commit). While any inflight guard is held,
    /// `rotate_data_file` blocks on `data_file.write()` and cannot swap
    /// the file. This serializes ZC I/O with rotation so the state-map
    /// transition in `commit_after_zc_write` always operates on the same
    /// file the kernel wrote to.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub(crate) fn zc_inflight_enter(
        &self,
    ) -> parking_lot::lock_api::ArcRwLockReadGuard<parking_lot::RawRwLock, SyncFile> {
        self.data_file.read_arc()
    }

    /// Whether a zero-copy write (or a rotation) holds the data file's rotation gate now: the handoff cut counts it as one more write in flight.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub(crate) fn zc_busy(&self) -> bool {
        self.data_file.try_write().is_none()
    }

    /// Non-blocking variant: returns `None` if `data_file.write()` is
    /// held or queued (task-fair `parking_lot` would block a `read_arc`
    /// here). Used by the ZC dispatch inline fast path.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub(crate) fn try_zc_inflight_enter(
        &self,
    ) -> Option<parking_lot::lock_api::ArcRwLockReadGuard<parking_lot::RawRwLock, SyncFile>> {
        self.data_file.try_read_arc()
    }

    /// Write data to the data file via the RwLock'd handle (always correct fd).
    ///
    /// Used by the ublk write path — pwrite via the RwLock ensures writes
    /// always target the current active file, even after file rotation.
    #[cfg(any(test, all(target_os = "linux", feature = "ublk")))]
    #[inline]
    pub(crate) fn pwrite_data_file(&self, data: &[u8], offset: u64) -> std::io::Result<()> {
        self.data_file.read().write_all_at(data, offset)
    }

    /// Record per-page CRCs from the guest's write buffer.
    ///
    /// For each 4KB page fully covered by the write, computes CRC32C and
    /// upserts into the DashMap. Allocation of the per-block CRC array
    /// happens outside the shard lock — lock hold time is a pointer swap.
    #[inline]
    pub(super) fn capture_page_crcs(&self, offset: u64, data: &[u8]) {
        const PAGE_SIZE: u64 = 4096;
        let block_size = self.config.block_size as u64;
        let end = offset + data.len() as u64;
        let start_block = offset / block_size;
        let end_block = (end - 1) / block_size;
        let ppb = self.pages_per_block;

        // Fast path: single page-aligned write within one block (common case).
        if start_block == end_block
            && offset.is_multiple_of(PAGE_SIZE)
            && {
                #[allow(clippy::cast_possible_truncation)]
                let page_size = PAGE_SIZE as usize; // usize >= u64 on 64-bit
                data.len() == page_size
            }
        {
            let page = ((offset % block_size) / PAGE_SIZE) as usize;
            let crc = crc_fast::crc32_iscsi(data);
            // Try update existing entry first (common after first write).
            #[allow(clippy::cast_possible_truncation)]
            if let Some(mut entry) = self.page_crcs.get_mut(&(start_block as u32)) { // block numbers fit in u32
                entry[page] = crc;
            } else {
                // Allocate outside any lock, then insert.
                let mut crcs = vec![0u32; ppb].into_boxed_slice();
                crcs[page] = crc;
                #[allow(clippy::cast_possible_truncation)]
                let block_key = start_block as u32; // block numbers fit in u32
                self.page_crcs.insert(block_key, crcs);
            }
            return;
        }

        // General path: multi-page or unaligned writes.
        for block in start_block..=end_block {
            let block_start = block * block_size;

            #[allow(clippy::cast_possible_truncation)]
            let block_key = block as u32; // block numbers fit in u32
            if let Some(mut entry) = self.page_crcs.get_mut(&block_key) {
                for page in 0..ppb {
                    let page_start = block_start + (page as u64) * PAGE_SIZE;
                    let page_end = page_start + PAGE_SIZE;
                    if offset <= page_start && end >= page_end {
                        #[allow(clippy::cast_possible_truncation)]
                        let slice_start = (page_start - offset) as usize; // usize >= u64 on 64-bit
                        #[allow(clippy::cast_possible_truncation)]
                        let page_size = PAGE_SIZE as usize; // usize >= u64 on 64-bit
                        entry[page] = crc_fast::crc32_iscsi(
                            &data[slice_start..slice_start + page_size],
                        );
                    } else if end > page_start && offset < page_end {
                        entry[page] = 0;
                    }
                }
            } else {
                let mut crcs = vec![0u32; ppb].into_boxed_slice();
                for page in 0..ppb {
                    let page_start = block_start + (page as u64) * PAGE_SIZE;
                    let page_end = page_start + PAGE_SIZE;
                    if offset <= page_start && end >= page_end {
                        #[allow(clippy::cast_possible_truncation)]
                        let slice_start = (page_start - offset) as usize; // usize >= u64 on 64-bit
                        #[allow(clippy::cast_possible_truncation)]
                        let page_size = PAGE_SIZE as usize; // usize >= u64 on 64-bit
                        crcs[page] = crc_fast::crc32_iscsi(
                            &data[slice_start..slice_start + page_size],
                        );
                    } else if end > page_start && offset < page_end {
                        crcs[page] = 0;
                    }
                }
                self.page_crcs.insert(block_key, crcs);
            }
        }
    }

    /// Drop write-time CRC baselines for every page a write touched, without
    /// supplying a replacement.
    ///
    /// The ublk zero-copy path never sees the bytes (the kernel writes them
    /// straight into the cache file), so it cannot compute a new baseline. But
    /// an earlier USER_COPY / zero_range write in the same flush window may have
    /// left one; if it survived, flush would compare the new bytes against the
    /// old CRC and skip the block as corrupt. Entry 0 means "no baseline, skip
    /// verification" (see `compute_flush_batch`).
    pub(super) fn invalidate_page_crcs(&self, offset: u64, len: u64) {
        const PAGE_SIZE: u64 = 4096;
        if len == 0 || self.page_crcs.is_empty() {
            return;
        }
        let block_size = self.config.block_size as u64;
        let end = offset + len;
        for block in offset / block_size..=(end - 1) / block_size {
            #[allow(clippy::cast_possible_truncation)]
            let block_key = block as u32; // block numbers fit in u32
            if let Some(mut entry) = self.page_crcs.get_mut(&block_key) {
                let block_start = block * block_size;
                let first = offset.saturating_sub(block_start) / PAGE_SIZE;
                let last = (end.min(block_start + block_size) - block_start).div_ceil(PAGE_SIZE);
                for page in first..last {
                    entry[page as usize] = 0;
                }
            }
        }
    }

    /// Record per-page CRCs for a zero_range operation.
    pub(super) fn capture_zero_page_crcs(&self, offset: u64, len: u64) {
        const PAGE_SIZE: u64 = 4096;
        let zero_page_crc = crc_fast::crc32_iscsi(&[0u8; 4096]);
        let block_size = self.config.block_size as u64;
        let end = offset + len;
        let start_block = offset / block_size;
        let end_block = (end - 1) / block_size;
        let ppb = self.pages_per_block;

        for block in start_block..=end_block {
            let block_start = block * block_size;

            #[allow(clippy::cast_possible_truncation)]
            let block_key = block as u32; // block numbers fit in u32
            if let Some(mut entry) = self.page_crcs.get_mut(&block_key) {
                for page in 0..ppb {
                    let page_start = block_start + (page as u64) * PAGE_SIZE;
                    let page_end = page_start + PAGE_SIZE;
                    if offset <= page_start && end >= page_end {
                        entry[page] = zero_page_crc;
                    } else if end > page_start && offset < page_end {
                        entry[page] = 0;
                    }
                }
            } else {
                let mut crcs = vec![0u32; ppb].into_boxed_slice();
                for page in 0..ppb {
                    let page_start = block_start + (page as u64) * PAGE_SIZE;
                    let page_end = page_start + PAGE_SIZE;
                    if offset <= page_start && end >= page_end {
                        crcs[page] = zero_page_crc;
                    } else if end > page_start && offset < page_end {
                        crcs[page] = 0;
                    }
                }
                self.page_crcs.insert(block_key, crcs);
            }
        }
    }

    /// Put a write's bytes in the active file, their baselines first: a zero-copy write beside this one lands and then clears the baselines
    /// (`commit_after_zc_write_with`), so whichever lands last, no baseline is left of bytes that are gone.
    pub(super) fn land_data(&self, df: &SyncFile, data: &[u8], offset: u64) -> std::io::Result<()> {
        #[cfg(not(feature = "mut_baseline_after_the_bytes"))]
        self.capture_page_crcs(offset, data);
        self.write_data(df, data, offset)?;
        #[cfg(test)]
        self.landed_beside();
        #[cfg(feature = "mut_baseline_after_the_bytes")]
        self.capture_page_crcs(offset, data);
        Ok(())
    }

    /// Punch a range out of the active file, in the order of [`Self::land_data`]. A punch that fails may have emptied part of the range.
    pub(super) fn land_zeros(&self, df: &SyncFile, offset: u64, len: u64) -> std::io::Result<()> {
        #[cfg(not(feature = "mut_baseline_after_the_bytes"))]
        self.capture_zero_page_crcs(offset, len);
        #[cfg(not(feature = "mut_zeroes_take_room"))]
        self.punch_active(df, offset, len).inspect_err(|_| self.invalidate_page_crcs(offset, len))?;
        #[cfg(feature = "mut_zeroes_take_room")]
        df.write_all_at(&vec![0u8; len as usize], offset)?;
        #[cfg(test)]
        self.landed_beside();
        #[cfg(feature = "mut_baseline_after_the_bytes")]
        self.capture_zero_page_crcs(offset, len);
        Ok(())
    }

    fn punch_active(&self, df: &SyncFile, offset: u64, len: u64) -> std::io::Result<()> {
        #[cfg(test)]
        if self.punch_fault.load(Ordering::Acquire) {
            return Err(std::io::Error::from_raw_os_error(libc::EIO));
        }
        df.punch(offset, len)
    }

    /// Test seam: what another writer does once these bytes are in the file.
    #[cfg(test)]
    fn landed_beside(&self) {
        let beside = self.beside_landing.lock().take();
        if let Some(beside) = beside {
            beside(self);
        }
    }

    /// Write `data` into the active file. A write that fails may have landed part of itself (`discard_failed_write`).
    pub(super) fn write_data(&self, df: &SyncFile, data: &[u8], offset: u64) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(landed) = self.write_fault.lock().take().or_else(|| self.disk_full.load(Ordering::Acquire).then_some(0)) {
            df.write_all_at(&data[..landed.min(data.len())], offset)?;
            self.discard_failed_write(df, offset, data.len() as u64);
            return Err(std::io::Error::from_raw_os_error(libc::ENOSPC));
        }
        df.write_all_at(data, offset).inspect_err(|_| self.discard_failed_write(df, offset, data.len() as u64))
    }

    /// A data write of `[offset, offset + len)` failed. Punch that range out of every block `cache_slot::failed_write_slot` names, before the
    /// block's claim is given back: a block given back is not present, so it holds no bytes. Only the failed write's own range is touched, so
    /// a writer beside it in the same block loses nothing. A range that cannot be emptied stops every later write of this cache until the
    /// restart whose cold open empties it (`slot_unemptied`): no later write can then make those bytes visible.
    /// A block that keeps its bytes may hold part of the failed write, so the range's baselines go: an older one would call the block corrupt.
    pub(super) fn discard_failed_write(&self, df: &SyncFile, offset: u64, len: u64) {
        #[cfg(not(feature = "mut_failed_write_keeps_its_crc"))]
        self.invalidate_page_crcs(offset, len);
        use glidefs_kernels::cache_slot::{Slot, failed_write_slot};
        let block_size = self.config.block_size as u64;
        let end = offset.saturating_add(len).min(self.config.device_size);
        for block in offset / block_size..end.div_ceil(block_size) {
            let state = self.state_map.get(block as usize);
            if failed_write_slot(crate::block::block_map::phase_of_raw(state)) == Slot::Keep {
                continue;
            }
            let from = offset.max(block * block_size);
            let to = end.min((block + 1) * block_size);
            if let Err(e) = self.punch_active(df, from, to - from) {
                self.slot_unemptied.store(true, Ordering::Release);
                super::SLOT_PUNCH_FAILURES.fetch_add(1, Ordering::Relaxed);
                error!(block, error = %e, "cannot empty the slot of a failed write: refusing every further write until a restart");
            }
        }
    }

    /// Check if block is present (lock-free read).
    #[inline]
    pub(super) fn is_present(&self, block_num: usize) -> bool {
        if block_num >= self.num_blocks {
            return false;
        }
        self.state_map.is_present(block_num)
    }

    /// Mark block as present (lock-free CAS NOT_PRESENT -> CLEAN).
    ///
    /// Unlike [`WriteCache::try_claim_block`] this does NOT linearize through
    /// the promote claim — the ublk ZC `pre_write` marks its blocks present
    /// and only lands the guest bytes later (kernel `WRITE_FIXED`), so it
    /// cannot hold the claim across the transition. That makes it the one
    /// path that can install a CLEAN on a block some materializer still
    /// believes it owns (its claim's CLEAN having been stolen + flushed +
    /// evicted meanwhile). Invalidate that claim BEFORE flipping the state:
    /// the holder's `write_materialized` then aborts instead of landing its
    /// stale S3 pre-image over the newer, already-durable data.
    ///
    /// The claim map is only touched when the block is actually NOT_PRESENT
    /// — the steady-state overwrite path (block already present) stays
    /// lock-free.
    #[inline]
    #[cfg(test)]
    pub(super) fn set_present(&self, block_num: usize) -> bool {
        if block_num >= self.num_blocks {
            return false;
        }
        if self.state_map.is_present(block_num) {
            return false;
        }
        self.promote_claim.invalidate(block_num);
        self.state_map.try_set_present(block_num)
    }

    /// NOT_PRESENT to CLEAN for `block_num`, owned by the caller's `ClaimSet` (the capability proves it):
    /// the CAS and the owner record are one critical section. Returns the owner id when this call won.
    #[inline]
    pub(super) fn make_clean(&self, block_num: usize, cap: &super::claim::ClaimCap) -> Option<u64> {
        if block_num >= self.num_blocks {
            return None;
        }
        let mut owners = self.clean_owners.lock();
        if !self.state_map.try_set_present_with(block_num, cap) {
            return None;
        }
        let owner = self.next_owner.fetch_add(1, Ordering::Relaxed);
        owners.insert(block_num, owner);
        Some(owner)
    }

    /// Test-only: block the calling (blocking-pool) thread at a sync point.
    /// No-op when no sync points are attached. Never call from a runtime worker.
    #[cfg(feature = "test-utils")]
    pub(crate) fn sync_gate(&self, step: FlushStep) {
        let sp = self.flush_sync.lock().clone();
        if let Some(sp) = sp.filter(|sp| sp.wants(step)) {
            tokio::runtime::Handle::current().block_on(sp.gate(step, 0));
        }
    }

    /// Move the dirty and syncing counters for one block that just went from phase `from` to phase `to` by a CAS that succeeded: each by
    /// the step `block_counters::move_delta` gives, so after every move the counters are the numbers of DIRTY and SYNCING blocks
    /// (`block_counters::lemma_a_block_move_keeps_the_counters_equal`, with `recount` at the open).
    #[inline]
    pub(super) fn count_move(&self, from: u8, to: u8) {
        use glidefs_kernels::block_counters::{move_delta, Step};
        let d = move_delta(from, to);
        for (counter, step) in [(&self.dirty_block_count, d.dirty), (&self.syncing_block_count, d.syncing)] {
            match step {
                Step::Up => {
                    counter.fetch_add(1, Ordering::Release);
                }
                Step::Down => {
                    counter.fetch_sub(1, Ordering::Release);
                }
                Step::Same => {}
            }
        }
    }

    /// CAS loop to transition a block to Dirty state (lock-free).
    ///
    /// Delegates the CAS logic to `SparseStateMap::transition_to_dirty()` and
    /// handles counter bookkeeping based on the result.
    ///
    /// Returns `true` if the state actually changed, `false` if already DIRTY.
    /// Used by the write path to skip redundant WAL entries.
    #[inline]
    pub(super) fn transition_to_dirty(&self, idx: usize) -> bool {
        use crate::block::block_map::DirtyTransition;
        match self.state_map.transition_to_dirty(idx) {
            DirtyTransition::AlreadyDirty => false,
            DirtyTransition::FromCleanOrNotPresent => {
                self.count_move(SparseBlockState::CLEAN, SparseBlockState::DIRTY);
                true
            }
            DirtyTransition::FromSyncing => {
                self.count_move(SparseBlockState::SYNCING, SparseBlockState::DIRTY);
                true
            }
        }
    }

    /// Atomically claim a dirty block for flushing: CAS DIRTY→SYNCING.
    ///
    /// Returns true if the CAS succeeded (block claimed for this flush cycle).
    /// Returns false if the block is no longer DIRTY (already claimed or cleaned).
    #[inline]
    pub(super) fn transition_dirty_to_syncing(&self, idx: usize) -> bool {
        if self.state_map.transition_dirty_to_syncing(idx) {
            self.count_move(SparseBlockState::DIRTY, SparseBlockState::SYNCING);
            true
        } else {
            false
        }
    }

    /// Atomically evict a flushed block: CAS SYNCING→NOT_PRESENT.
    ///
    /// After a successful S3 upload, the block data lives in S3 (and optionally
    /// in the clean cache). The local SSD copy is no longer needed.
    /// Returns true if the CAS succeeded (block evicted).
    /// Returns false if a concurrent write transitioned SYNCING→DIRTY.
    #[inline]
    pub(super) fn transition_syncing_to_not_present(&self, idx: usize) -> bool {
        if self.state_map.transition_syncing_to_not_present(idx) {
            self.count_move(SparseBlockState::SYNCING, SparseBlockState::NOT_PRESENT);
            self.evicted_epoch.fetch_add(1, Ordering::AcqRel);
            true
        } else {
            false
        }
    }

    /// Give claimed blocks back to the next flush, their bytes copied to the active file: SYNCING→DIRTY, and a WAL record for each
    /// (`flushing_file::handback_records`). The record is what tells recovery that the active file holds the block: later writes find it DIRTY
    /// and log nothing, and a block with no record newer than the rotation is recopied from the flushing file, over every one of them. A block
    /// no longer SYNCING was written since the rotation, which logged it. The only way a block leaves SYNCING for DIRTY besides a guest write.
    ///
    /// The data-file write lock is held (`_drained`), so no writer sees a block DIRTY before its record is appended. A failed append leaves
    /// the obligation standing (`write_order::obligation_after`): every later write that finds a DIRTY block logs its own record.
    pub(super) fn hand_back(&self, _drained: &Drained<'_>, blocks: impl IntoIterator<Item = usize>) {
        use glidefs_kernels::flushing_file::handback_records;
        let unlogged = Unlogged::enter(&self.unlogged_appends);
        let mut batch = Vec::new();
        for idx in blocks {
            // Marked before its sequence number is taken, as a write marks (`write.rs::wal_append_and_mark_dirty`).
            let records = handback_records(crate::block::block_map::phase_of_raw(self.state_map.get(idx)));
            self.requeue_syncing(idx);
            if records {
                crate::block::wal::serialize_entry(&mut batch, idx as u64, self.sequence.next());
            }
        }
        let appended = if batch.is_empty() { Ok(()) } else { self.wal.append_batch(&mut batch).and_then(|()| self.wal.flush()) };
        unlogged.settle(appended.is_ok());
        if let Err(e) = appended {
            error!(error = %e, "cannot log the blocks a flush gave back: every later write of a dirty block logs its own record until a restart");
        }
    }

    /// Give back every block of `blocks` that is still SYNCING, as a guest write to it would: [`Self::promote_syncing_blocks`] copies it from the
    /// flushing file, makes it DIRTY and logs it, under the block's own claim. The data file's lock is held shared and for one block at a time, so
    /// guest I/O goes on beside it: a failed flush can owe gigabytes, and a copy of all of them under the write lock stopped every read and
    /// write of the volume, and the runtime threads they were on, until it ended. A block whose copy fails stays SYNCING. Blocking.
    pub(super) fn give_back(&self, blocks: &[usize], stop: &tokio_util::sync::CancellationToken) {
        for &idx in blocks {
            if stop.is_cancelled() {
                return;
            }
            // Written since the rotation: its bytes are in the active file and logged.
            if self.state_map.get(idx) != SparseBlockState::SYNCING {
                continue;
            }
            #[cfg(test)]
            if self.copy_fault.lock().contains(&idx) {
                continue;
            }
            let df = self.data_file.read();
            if let Err(e) = self.promote_syncing_blocks(&df, idx as u64, idx as u64, true) {
                warn!(block = idx, error = %e, "giving a block back from the flushing file to the active file failed");
            }
        }
    }

    /// SYNCING→DIRTY (`flush_kernel::Event::Requeue`), with no record: [`Self::hand_back`] is the caller.
    #[inline]
    pub(super) fn requeue_syncing(&self, idx: usize) -> bool {
        if self.state_map.requeue_syncing(idx) {
            self.count_move(SparseBlockState::SYNCING, SparseBlockState::DIRTY);
            true
        } else {
            false
        }
    }

    /// Take the data-file write lock: it is granted only once every writer has left the rotation gate (AX-rwlock), and the [`Drained`] it
    /// returns is what an eviction needs. The one place that takes it. A running sync is waited for first, with no guest request behind
    /// (`sync_turn`); what then holds the lock is requests in flight.
    pub(super) fn drain(&self) -> Drained<'_> {
        let turn = self.sync_turn.write();
        Drained { df: self.data_file.write(), _turn: turn }
    }

    /// The active data file for a sync: no rotation runs until it drops. Every sync that holds the data file takes it here, never by
    /// `data_file.read()` (see `sync_turn`). Not under a `data_file` guard.
    pub(super) fn for_sync(&self) -> ForSync<'_> {
        let turn = self.sync_turn.read();
        ForSync { df: self.data_file.read(), _turn: turn }
    }

    /// Evict a flushed block: SYNCING→NOT_PRESENT, only when `covered` (the manifest in the store names the content the flush uploaded;
    /// `flush_kernel::step`). Counters as `transition_syncing_to_not_present`. `_drained`: no writer is between its gate entry and its commit,
    /// so no block flips to NOT_PRESENT under a writer (a sibling's pre-image would then land over the writer's data).
    #[inline]
    pub(super) fn evict_synced(&self, _drained: &Drained<'_>, idx: usize, covered: bool) -> bool {
        // The kernel's decision (`promote::evict_admitted`): with the data-file write lock held, so that no promoter's claimed state flips under it.
        let pinned = glidefs_kernels::promote::is_pinned(self.zc_pins.lock().get(&idx).copied().unwrap_or(0));
        let admitted = glidefs_kernels::promote::evict_admitted(self.data_file.is_locked_exclusive(), covered, pinned);
        if self.state_map.evict_synced(idx, admitted) {
            self.count_move(SparseBlockState::SYNCING, SparseBlockState::NOT_PRESENT);
            self.evicted_epoch.fetch_add(1, Ordering::AcqRel);
            true
        } else {
            false
        }
    }

    /// `fsync` the active file, then record the copies it covers (`copied_epoch` read before the sync: a copy landing during it is not claimed).
    pub(super) fn sync_data(&self) -> std::io::Result<()> {
        let copied = self.copied_epoch.load(Ordering::Acquire);
        self.for_sync().sync_all(&self.local_sync, SyncOf::Data)?;
        self.synced_epoch.fetch_max(copied, Ordering::AcqRel);
        Ok(())
    }

    /// Make the rotated file durable before the store is given its blocks (`durability::publish_syncs_rotated`). The caller holds `flush_lock`:
    /// no rotation runs.
    pub(super) fn sync_rotated_for_publish(&self) -> std::io::Result<()> {
        let Some(rotated) = self.flushing_file.lock().clone() else { return Ok(()) };
        if glidefs_kernels::durability::publish_syncs_rotated(self.rotated_synced.load(Ordering::Acquire)) {
            rotated.sync_all(&self.local_sync, SyncOf::Rotated)?;
            self.rotated_synced.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Count present blocks (for metrics/logging).
    #[allow(dead_code)]
    pub(super) fn count_present(&self) -> usize {
        self.state_map.count_present()
    }

    /// Promote SYNCING blocks from flushing → active file before a guest write.
    ///
    /// When a guest writes to a block being flushed (SYNCING), its pre-rotation
    /// data lives only in the flushing file. Without promotion, the guest's
    /// sub-block write lands in the active file but the rest of the block is
    /// zeros — the block is split across two files.
    ///
    /// Promote copies the full block from flushing → active BEFORE the guest
    /// pwrite, so the active file always has complete data for every DIRTY block.
    /// After the copy, CAS SYNCING→DIRTY so the flush thread's eviction CAS
    /// will fail — preventing a race where eviction clears the block between
    /// promote and the caller's transition_to_dirty.
    ///
    /// Idempotent: multiple concurrent promotions of the same block copy the
    /// same data. The flushing file is immutable after rotation.
    ///
    /// Called under the data_file read lock (passed as `df`).
    pub(super) fn promote_syncing_blocks(
        &self,
        df: &SyncFile,
        start_block: u64,
        end_block: u64,
        require_promotion: bool,
    ) -> Result<(), super::CacheError> {
        use crate::block::block_map::{phase_of_raw, SparseBlockState};
        use glidefs_kernels::flush_kernel::Phase;
        use glidefs_kernels::promote::{self, CopyV, ReadV, WaitV};

        let block_size = self.config.block_size as u64;
        // Clone the flushing file Arc under the lock and release immediately.
        // The Arc keeps the SyncFile (and its fd) alive even after the flush
        // thread clears flushing_file and deletes the physical file — Unix
        // guarantees an unlinked file remains accessible via open fds.
        //
        // This avoids holding the Mutex across the entire IO loop (potentially
        // dozens of pread+pwrite calls), which would block rotate_data_file
        // and compute_flush_batch from accessing flushing_file.
        let ff = self.flushing_file.lock().clone();

        #[cfg(feature = "test-utils")]
        {
            let sp = self.promote_sync.lock().clone();
            if let Some(sp) = sp {
                sp.gate_sync(PromoteStep::AfterCloneArc, start_block as usize);
            }
        }

        let ffp = ff.is_some();
        // Allocate once, reuse across blocks (avoids per-block 128KB alloc churn).
        let mut buf = if ffp { vec![0u8; block_size as usize] } else { Vec::new() };
        for block in start_block..=end_block {
            let idx = block as usize;
            if idx >= self.num_blocks {
                continue;
            }
            let offset = block * block_size;
            let valid = std::cmp::min(
                block_size,
                self.config.device_size.saturating_sub(offset),
            ) as usize;
            if valid == 0 {
                continue;
            }
            // One overall deadline bounds the total time spent waiting
            // on other promoters of this block, so a panicking holder
            // can't park us indefinitely across re-check iterations.
            let mut deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            // The promote of one block is the steps of `glidefs_kernels::promote` (the model in `glidefs_kernels::preimage` takes the same
            // functions for the same steps, over pages and any number of writers, backfills and flushes): read the state, claim the block's
            // promote slot, re-read the state under the claim, read the flushing file, land the copy. This loop only carries the verdicts out.
            //
            // The `promote_claim` slot is a side-band gate orthogonal to the state machine: at most one task pwrites per block at a time (two
            // promoters' pwrites interleaving with a writer's WRITE_FIXED let the older bytes clobber the newer: the blktests block/042
            // flake), but `state == SYNCING` is preserved across the pread+pwrite window so the flush thread's eviction can still race
            // through to NOT_PRESENT (`pf02_eviction_during_promote_read`).
            //
            // **Why a waiter RE-CHECKS (`promote::after_wait`):** the claim holder may have promoted NOTHING (it bails with `BlockEvicted`
            // on a NOT_PRESENT block whose flushing bytes are stale zeros). A waiter that went on after the release would return `Ok` with
            // the block's bytes unrecovered; its caller's sub-block write then lands on sparse zeros and the commit marks the half-zero block
            // DIRTY: the residual `fio_verify_random_cold_wake` corruption. Re-reading the state closes it.
            let mut reread = false;
            loop {
                // The state and whether the slot is held, read in one critical section of the claim map (as the model's read step).
                let (state, claimed) = self.promote_claim.with_presence(idx, |claimed| (self.state_map.get(idx), claimed));
                #[cfg(feature = "test-utils")]
                {
                    let sp = self.promote_sync.lock().clone();
                    if let Some(sp) = sp {
                        sp.gate_sync(PromoteStep::BeforeClaim, idx);
                    }
                }
                let seen = phase_of_raw(state);
                match promote::read_verdict(ffp, seen, claimed, require_promotion, reread) {
                    // Present, or nothing to recover; a CLEAN block is another writer's (its zero-prior claim, or a full-block writer whose
                    // own write covers every byte), safe to write beside only when it was CLEAN at the first read and its claim is free.
                    ReadV::Done => break,
                    // The caller re-backfills from the store: a CLEAN block whose slot is held is an S3 materialization in flight (parking
                    // here, inside the gate, behind a landing that needs the gate empty is a lock-order deadlock), a CLEAN one met on a re-read
                    // is a bypassing writer's, and without a flushing file a SYNCING or NOT_PRESENT block cannot be recovered.
                    ReadV::Bail => return Err(super::CacheError::BlockEvicted),
                    ReadV::Claim => {}
                }
                let Some(ff) = ff.as_ref() else {
                    // `read_verdict` claims only with a flushing file.
                    return Err(super::CacheError::BlockEvicted);
                };
                let Some(token) = self.promote_claim.claim_promote(idx) else {
                    // A promoter holds the slot, and is itself inside the gate. Park until it releases, then RE-CHECK from the top.
                    let released = self.promote_claim.wait_for_release(idx, deadline);
                    match promote::after_wait(released, require_promotion) {
                        WaitV::Bail => {
                            tracing::warn!(block = idx, "promote: still waiting for the block's promote claim");
                            // Refuse to proceed on an unverified block: the caller re-backfills from S3. Erring is recoverable; proceeding
                            // can corrupt.
                            return Err(super::CacheError::BlockEvicted);
                        }
                        WaitV::Recheck => {
                            if !released {
                                tracing::warn!(block = idx, "promote: still waiting for the block's promote claim");
                                // Plain writers have no retry path and must not proceed unpromoted. The holder needs only a disk read and
                                // write and drops its claim through a RAII guard: a slow disk delays this write, it does not fail it.
                                deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                            }
                            reread = true;
                            continue;
                        }
                        WaitV::Proceed => break,
                    }
                };
                // We hold the claim. Wrap the rest in a RAII guard so a panic or early return, including the `?` propagation on pwrite
                // errors, releases the claim and wakes waiters. Without this, a panicking holder would park every subsequent promoter for
                // the full 5 s deadline.
                struct ClaimGuard<'a> {
                    claim: &'a PromoteClaimBitmap,
                    idx: usize,
                    token: ClaimToken,
                }
                impl<'a> Drop for ClaimGuard<'a> {
                    fn drop(&mut self) {
                        self.claim.release_token(self.idx, self.token);
                    }
                }
                let _guard = ClaimGuard { claim: &self.promote_claim, idx, token };

                // `state` was read before the claim, and a holder releases the claim as soon as it has promoted (DIRTY), before its caller's
                // WRITE_FIXED / pwrite lands. Winning the claim after such a holder and acting on that stale `state` would copy the flushing
                // file's pre-image over the holder's just-landed bytes. The claim now excludes every other promoter, so a re-read is
                // authoritative: if the state moved, drop the claim and re-evaluate from the top.
                if !promote::recheck_verdict(seen, phase_of_raw(self.state_map.get(idx))) {
                    reread = true;
                    continue;
                }

                // Propagate errors: silent skip on a flushing-read failure would leave the active file as zeros for un-covered bytes of
                // the sibling's WRITE_FIXED.
                ff.read_exact_at(&mut buf[..valid], offset)?;
                // The flushing file is only an authoritative data source for SYNCING blocks (claimed by the CURRENT flush's rotation), and
                // for a NOT_PRESENT block this flush evicted. A block an EARLIER flush evicted has its data in the store and zeros here:
                // copying them masks the real data and the next flush packs zeros (`promote::copy_verdict`).
                let zero = buf[..valid].iter().all(|&b| b == 0);

                #[cfg(feature = "test-utils")]
                {
                    let sp = self.promote_sync.lock().clone();
                    if let Some(sp) = sp {
                        sp.gate_sync(PromoteStep::AfterRead, idx);
                    }
                }

                // The copy and the CAS. The block turns DIRTY here, before the write path's own `transition_to_dirty` (which then sees it
                // DIRTY and logs nothing): this is the write's WAL record. Without it a crash before the next checkpoint finds a block written
                // after a rotation with no record newer than the rotation (`flushing_file::recopy_verdict` reads the record's sequence).
                // The block is marked first and the sequence taken after, as in `wal_append_and_mark_dirty`; it is counted from before the CAS
                // to the end of the append (`write_order::append_needed`).
                let mut copy = Some(|| -> Result<(Unlogged<'_>, bool), super::CacheError> {
                    self.write_data(df, &buf[..valid], offset)?;
                    // A copy from the flushing file, not synced: the file stays until a data-file sync covers it (`flushing_file::unlink_verdict`).
                    self.copied_epoch.fetch_add(1, Ordering::AcqRel);

                    #[cfg(feature = "test-utils")]
                    {
                        let sp = self.promote_sync.lock().clone();
                        if let Some(sp) = sp {
                            sp.gate_sync(PromoteStep::BeforeCas, idx);
                        }
                    }

                    // Final CAS: SYNCING to DIRTY or NOT_PRESENT to DIRTY at the end of promote. Eviction may have raced (state to
                    // NOT_PRESENT) for a SYNCING block: the CAS fails harmlessly, the pwrite we already landed is still correct in the active
                    // file and the write's own commit dirties the block.
                    let unlogged = Unlogged::enter(&self.unlogged_appends);
                    let from = if seen == Phase::Syncing { SparseBlockState::SYNCING } else { SparseBlockState::NOT_PRESENT };
                    let dirtied = self.state_map.cas(idx, from, SparseBlockState::DIRTY).is_ok();
                    if dirtied {
                        self.count_move(from, SparseBlockState::DIRTY);
                    }
                    Ok((unlogged, dirtied))
                });
                // The verdict is taken under the claim map's lock, and a copy it calls `CopyLocked` lands inside it: a bypassing
                // `NOT_PRESENT` to `CLEAN` invalidates the claim under the same lock before it flips the state, so a copy that finds its claim
                // live lands before any such write can, and one that does not retries.
                let (verdict, locked) = self.promote_claim.with_claim(idx, token, |live| {
                    let v = promote::copy_verdict(seen, zero, require_promotion, live);
                    let landed = if v == CopyV::CopyLocked { copy.take().map(|f| f()) } else { None };
                    (v, landed)
                });
                let landed = match verdict {
                    CopyV::Bail => return Err(super::CacheError::BlockEvicted),
                    CopyV::Skip => {
                        // Best-effort (plain write): leave NOT_PRESENT so the caller's `mark_present` and full-block write reconstruct it;
                        // don't write zeros.
                        break;
                    }
                    CopyV::Retry => {
                        reread = true;
                        continue;
                    }
                    CopyV::CopyLocked => locked,
                    CopyV::Copy => copy.take().map(|f| f()),
                };
                let Some(landed) = landed else { return Err(super::CacheError::BlockEvicted) };
                let (unlogged, dirtied) = landed?;
                let appended = if dirtied {
                    let mut batch = Vec::new();
                    crate::block::wal::serialize_entry(&mut batch, idx as u64, self.sequence.next());
                    self.wal.append_batch(&mut batch).and_then(|()| self.wal.flush())
                } else {
                    Ok(())
                };
                // A failed append leaves the obligation standing (`write_order::obligation_after`).
                unlogged.settle(appended.is_ok());
                appended?;
                // _guard drops here, releasing the claim + waking waiters.
                break;
            }
        }
        Ok(())
    }

    /// Persist block states to metadata file.
    ///
    /// v5 sparse format: only writes entries with non-zero state (present blocks),
    /// plus a trailing max_sequence u64. Uses atomic write pattern: temp file ->
    /// fsync -> rename.
    ///
    /// Returns the sequence number the snapshot covers. It is read BEFORE the
    /// state map is serialized: a writer marks its block DIRTY before taking a
    /// sequence number, so every block with `seq <= returned` is DIRTY in the
    /// snapshot. Reading it after (as this once did) persisted a sequence newer
    /// than the state it described, and `Wal::replay` then dropped the entry
    /// of a block dirtied in between.
    ///
    /// The data of every block the snapshot names is made durable first (`durability::checkpoint_data_plan`), after the blocks are collected: a
    /// durable DIRTY mark over data that never reached the disk reads zeros where the store holds an older value (H-2).
    pub(super) fn save_block_states(&self) -> Result<(u64, u64), CacheError> {
        self.save_block_states_with(None)
    }

    /// [`Self::save_block_states`] for a caller that holds the data file's read lock (`held`). One that holds the WAL guard must: a writer takes
    /// the data file, then the guard.
    pub(super) fn save_block_states_with(&self, held: Option<&SyncFile>) -> Result<(u64, u64), CacheError> {
        let covered_seq = self.sequence.current();
        // Read BEFORE the state map is serialized: every eviction counted here changed its block's state before it was counted, so the
        // snapshot shows it. An eviction counted later is not claimed as covered.
        let evicted_at_snapshot = self.evicted_epoch.load(Ordering::Acquire);
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = self.config.metadata_path();
        // Use a unique temp file name to prevent a race between concurrent
        // callers (flush_to_s3's checkpoint vs flush_scheduler's checkpoint).
        // Without this, the first caller's rename moves .meta.tmp away and
        // the second caller's rename fails with ENOENT.
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp_path = path.with_extension(format!("meta.tmp.{id}"));
        // The temporary is the export's own (`{name}.meta.tmp.{id}`, `local_files::own_file`): a write that fails removes it here, and one a crash left
        // is swept by the next cold open (`local_tmp::sweep_strays`) or the purge (`remove_local_files`).
        let tmp = tmp_path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| glidefs_kernels::local_files::own_file(&self.config.device_name, n))
            .ok_or_else(|| CacheError::Io(std::io::Error::other("the checkpoint's temporary is not a file of its export")))?;
        let saved = self.write_block_states(held, &path, &tmp_path, &tmp, covered_seq, evicted_at_snapshot);
        if saved.is_err() && !cfg!(feature = "mut_save_leaves_tmp") {
            // Whatever failed after (or at) the create leaves the temporary: remove it. The save returns the error that caused the cleanup; a temporary
            // that cannot be removed is counted and logged, and the next cold open's sweep removes it.
            if let Err(e) = crate::block::local_tmp::discard(&self.config.cache_dir, &tmp) {
                let strays = CHECKPOINT_TMP_STRAYS.fetch_add(1, Ordering::Relaxed) + 1;
                error!(path = %tmp_path.display(), error = %e, strays, "a failed checkpoint's temporary file could not be removed: it stays until the next open");
            }
        }
        saved
    }

    /// The body of [`save_block_states`]: write the snapshot to `tmp_path` (the file `tmp` names), sync it and rename it over `path`.
    fn write_block_states(
        &self,
        held: Option<&SyncFile>,
        path: &std::path::Path,
        tmp_path: &std::path::Path,
        tmp: &glidefs_kernels::local_files::OwnFile,
        covered_seq: u64,
        evicted_at_snapshot: u64,
    ) -> Result<(u64, u64), CacheError> {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(tmp_path)?;
        #[cfg(test)]
        if self.meta_write_fails.load(Ordering::Acquire) {
            return Err(CacheError::Io(std::io::Error::from_raw_os_error(libc::ENOSPC)));
        }

        // Incremental CRC32 hasher — fed every byte written to the file.
        let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32Iscsi);

        // Helper: write to file and feed the hasher.
        macro_rules! write_hashed {
            ($data:expr) => {{
                let d = $data;
                file.write_all(d)?;
                hasher.update(d);
            }};
        }

        // Write header
        write_hashed!(METADATA_MAGIC);
        write_hashed!(&METADATA_VERSION.to_le_bytes());
        write_hashed!(&self.config.device_size.to_le_bytes());
        write_hashed!(&(self.config.block_size as u64).to_le_bytes());
        write_hashed!(&(self.num_blocks as u64).to_le_bytes());

        // v4/v5 sparse format: entry_count(u64) + entries of (index u32, state u8).
        // Collect into a Vec first so entry_count is consistent with the
        // entries written. Without this, a concurrent set_present() between
        // count_present() and iter_present() could yield more entries than
        // the header claims, failing CRC on reload.
        let entries: Vec<(usize, u8)> = self.state_map.iter_present().collect();
        let entry_count = entries.len() as u64;
        #[cfg(feature = "test-utils")]
        self.sync_gate(FlushStep::MetadataAfterEntries);
        match held {
            Some(df) => self.sync_data_for_snapshot(df),
            None => self.sync_data_for_snapshot(&self.for_sync()),
        }
        .map_err(CacheError::Io)?;
        write_hashed!(&entry_count.to_le_bytes());

        for (idx, state) in &entries {
            write_hashed!(&(*idx as u32).to_le_bytes());
            write_hashed!(&[*state]);
        }

        // Trailing fields: max_sequence + rotation_seq (u64 LE each)
        write_hashed!(&covered_seq.to_le_bytes());
        write_hashed!(&self.rotation_seq.load(Ordering::Relaxed).to_le_bytes());

        // CRC32 trailer over all preceding bytes.
        let crc = hasher.finalize() as u32;
        file.write_all(&crc.to_le_bytes())?;

        // Fsync temp file to ensure data is on disk
        file.sync_all()?;
        drop(file);

        #[cfg(feature = "test-utils")]
        self.sync_gate(FlushStep::MetadataBeforeRename);

        // Atomic rename (POSIX guarantees this is atomic). The rename is a directory change: it counts toward `dir_epoch` and is durable
        // only once a directory fsync covers its count.
        let rename_epoch = self.dir_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        crate::block::local_tmp::commit(&self.config.cache_dir, tmp, path)?;
        // A failed directory fsync leaves the change pending: the checkpoint keeps the WAL (`durability::checkpoint_verdict`) and every FLUSH
        // retries the sync until it succeeds (`durability::flush_plan`).
        if let Err(e) = self.sync_cache_dir(rename_epoch) {
            warn!(error = %e, "dir fsync after metadata rename failed: the WAL is kept and every FLUSH retries it");
        }

        // The `.meta` naming these evictions is in place: the flushing file is no longer the only way back for them.
        self.checkpointed_epoch.fetch_max(evicted_at_snapshot, Ordering::AcqRel);

        let present_count = entry_count;
        debug!(
            path = %path.display(),
            blocks = self.num_blocks,
            present = present_count,
            "saved block states (atomic)"
        );
        Ok((covered_seq, rename_epoch))
    }

    /// Sync the data files a snapshot's blocks live in, as `durability::checkpoint_data_plan` says.
    pub(super) fn sync_data_for_snapshot(&self, df: &SyncFile) -> std::io::Result<()> {
        let rotated = self.flushing_file.lock().clone();
        let plan = glidefs_kernels::durability::checkpoint_data_plan(rotated.is_some(), self.rotated_synced.load(Ordering::Acquire));
        if plan.active {
            df.sync_all(&self.local_sync, SyncOf::Data)?;
        }
        if plan.rotated {
            if let Some(rotated) = &rotated {
                rotated.sync_all(&self.local_sync, SyncOf::Rotated)?;
                self.rotated_synced.store(true, Ordering::Release);
            }
        }
        Ok(())
    }

    /// fsync the cache directory and record that every directory change up to `epoch` is durable.
    pub(super) fn sync_cache_dir(&self, epoch: u64) -> std::io::Result<()> {
        #[cfg(test)]
        if self.dir_sync_fails.load(Ordering::Acquire) {
            return Err(std::io::Error::other("injected directory fsync failure"));
        }
        let dir = File::open(&self.config.cache_dir)?;
        dir.sync_all()?;
        self.dir_synced_epoch.fetch_max(epoch, Ordering::AcqRel);
        Ok(())
    }

    /// Persist block states and presence.
    pub(super) fn save_metadata(&self) -> Result<(), CacheError> {
        let _ck = self.ckpt_lock.lock();
        let (_, rename_epoch) = self.save_block_states()?;
        if self.dir_synced_epoch.load(Ordering::Acquire) < rename_epoch {
            return Err(CacheError::Io(std::io::Error::other("metadata rename not yet durable: directory fsync failed")));
        }
        Ok(())
    }

    /// The metadata file's bytes, checked against its CRC32C trailer before anything reads them; `None` when there is none.
    pub(super) fn read_metadata(path: &std::path::Path) -> Result<Option<Vec<u8>>, CacheError> {
        crate::block::local_record::read(path, None, "the cache metadata")
    }

    /// Load block states and presence from metadata file.
    ///
    /// Returns `(SparseStateMap, max_sequence, rotation_seq)`. The block counters are not returned: `open` counts the final phases
    /// after recovery (`block_counters::recount`).
    pub(super) fn load_metadata(
        config: &WriteCacheConfig,
    ) -> Result<(SparseStateMap, u64, u64), CacheError> {
        let path = config.metadata_path();
        let num_blocks = config.num_blocks();

        let Some(meta) = Self::read_metadata(&path)? else {
            // No metadata file -- all blocks are NOT_PRESENT
            debug!(path = %path.display(), "no metadata file, starting fresh");
            return Ok((SparseStateMap::new(num_blocks), 0, 0));
        };
        let mut file = meta.as_slice();

        let mut header = [0u8; 8 + 4 + 8 + 8 + 8]; // magic + version + size + block_size + num_blocks
        file.read_exact(&mut header)?;

        // Validate header
        if &header[0..8] != METADATA_MAGIC {
            warn!("Invalid cache metadata magic bytes");
            return Err(CacheError::invalid_metadata());
        }

        let version = u32::from_le_bytes(header[8..12].try_into().unwrap());

        let device_size = u64::from_le_bytes(header[12..20].try_into().unwrap());
        let block_size = u64::from_le_bytes(header[20..28].try_into().unwrap());
        let stored_num_blocks = u64::from_le_bytes(header[28..36].try_into().unwrap()) as usize;

        // Validate block size matches (must be identical)
        if block_size != config.block_size as u64 {
            warn!(
                stored_block = block_size,
                config_block = config.block_size,
                "Block size mismatch"
            );
            return Err(CacheError::invalid_metadata());
        }

        // Validate device size (allow grow, reject shrink)
        if config.device_size < device_size {
            warn!(
                stored_size = device_size,
                config_size = config.device_size,
                "Cannot shrink device"
            );
            return Err(CacheError::invalid_metadata());
        }

        let is_growing = config.device_size > device_size;
        if is_growing {
            info!(
                old_size = device_size,
                new_size = config.device_size,
                "Growing device"
            );
        }

        let state_map = SparseStateMap::new(num_blocks);
        // max_sequence persisted in v5+, defaults to 0 for older formats
        let mut persisted_max_seq: u64 = 0;

        if version < 4 {
            return Err(CacheError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("unsupported metadata version {version} (minimum 4)"),
            )));
        }

        // v4/v5: sparse format -- entry_count(u64) + entries of index(u32) + state(u8)
        let mut count_buf = [0u8; 8];
        file.read_exact(&mut count_buf)?;
        let entry_count = u64::from_le_bytes(count_buf) as usize;

        let mut entry_buf = [0u8; 5]; // u32 index + u8 state
        for _ in 0..entry_count {
            file.read_exact(&mut entry_buf)?;
            let idx = u32::from_le_bytes(entry_buf[0..4].try_into().unwrap()) as usize;
            let state = entry_buf[4];

            if idx >= num_blocks {
                continue; // skip out-of-bounds (shrink safety)
            }

            // SYNCING→DIRTY conversion is deferred to init.rs so crash recovery can use the SYNCING state to identify
            // pre-rotation blocks whose data is in the flushing file.
            // Populate state_map from NOT_PRESENT straight to the target state. A CLEAN block is a claim of an I/O
            // that did not survive the restart, so it loads as NOT_PRESENT (`restore` gives it back).
            // Ignore budget errors during load (no budget set yet).
            state_map.restore(idx, state);
        }

        // Trailing fields: max_sequence + rotation_seq
        let mut seq_buf = [0u8; 8];
        file.read_exact(&mut seq_buf)?;
        persisted_max_seq = u64::from_le_bytes(seq_buf);

        let mut rot_buf = [0u8; 8];
        file.read_exact(&mut rot_buf)?;
        let rotation_seq = u64::from_le_bytes(rot_buf);

        if is_growing {
            info!(
                old_blocks = stored_num_blocks,
                new_blocks = num_blocks,
                "Growing device (new blocks are NOT_PRESENT)"
            );
        }

        let present_count = state_map.count_present();
        info!(
            path = %path.display(),
            blocks = num_blocks,
            present = present_count,
            "loaded cache metadata"
        );

        Ok((state_map, persisted_max_seq, rotation_seq))
    }
}
