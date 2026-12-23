#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! Volume manifest v5: binary GLVM format with pack ID lists per chunk.
//!
//! The volume manifest maps chunk indices to ordered lists of pack IDs.
//! Stored as binary GLVM at `manifests/{export_name}` in S3.
//! Sparse: only chunks with written data appear. Absent = all-zero / unwritten.
//!
//! v5 changes from v4: pack_count widened from u8 to u16 to avoid silent
//! truncation when a chunk accumulates 256+ packs (possible if compaction
//! keeps failing).

use std::collections::BTreeMap;

use super::pack::PackId;
use super::pack_ref::{Ids, PackRef, PackSource};

/// GLVM magic bytes.
pub const GLVM_MAGIC: &[u8; 4] = b"GLVM";

/// Volume manifest version 5 (v5: pack_count widened from u8 to u16).
pub const VOLUME_MANIFEST_VERSION: u16 = 5;

/// Version 6 adds an 8-byte `prefetch_len` trailer (before the CRC). Written
/// ONLY when a prefetch hint is present; manifests without one stay byte-for-byte
/// v5, so existing exports see zero churn. A v6-aware daemon reads both.
///
/// DEPLOY-ORDER CAVEAT: once any export persists a v6 manifest, an older daemon
/// that predates this constant will reject it with [`VolumeManifestError::
/// UnsupportedVersion`]. Roll out the v6-aware binary to every node that may
/// serve an export BEFORE enabling prefetch hints for it.
pub const VOLUME_MANIFEST_VERSION_PREFETCH: u16 = 6;

/// Version 7 adds an 8-byte `generation` trailer (the single-attach fencing
/// token, see [`super::fence`]) after the chunk entries, before the CRC.
/// Written ONLY when `generation > 0`, so an un-fenced manifest is byte-identical
/// to v5/v6. `prefetch_len` and `generation` are independent options, so the
/// four combinations get distinct versions:
///   - v5 — neither trailer
///   - v6 — prefetch_len only
///   - v7 — generation only
///   - v8 — both (prefetch_len first, then generation)
///
/// DEPLOY-ORDER CAVEAT (same as v6): once any export persists a v7/v8 manifest,
/// an older daemon that predates these constants rejects it with
/// [`VolumeManifestError::UnsupportedVersion`]. Roll out the v7-aware binary to
/// every node that may serve an export BEFORE enabling fencing for it.
pub const VOLUME_MANIFEST_VERSION_GENERATION: u16 = 7;

/// Version 8 — both the `prefetch_len` (v6) and `generation` (v7) trailers.
pub const VOLUME_MANIFEST_VERSION_PREFETCH_GENERATION: u16 = 8;

/// Version 9 widens the fencing token to the **composite** `(generation,
/// lease_revision)` (see [`super::fence`]). When `lease_revision > 0` the
/// manifest must persist both halves, so v9 carries a fixed 16-byte fence
/// trailer (`generation` u64 LE, then `lease_revision` u64 LE) after the chunk
/// entries (no prefetch trailer), before the CRC.
///
/// v9/v10 are emitted ONLY when `lease_revision > 0` — a participating same-node
/// token. A volume fenced on the orchestrator generation alone (lease_revision
/// == 0) stays byte-identical to v5/v6/v7/v8, so existing exports and
/// generation-only callers see zero churn. A v9/v10 manifest read by a daemon
/// that predates these constants is rejected as
/// [`VolumeManifestError::UnsupportedVersion`]; same deploy-order caveat as v7 —
/// roll out the v9-aware binary before enabling lease-revision fencing.
///   - v9  — composite fence trailer only (no prefetch_len)
///   - v10 — prefetch_len (8B) then composite fence trailer (16B)
pub const VOLUME_MANIFEST_VERSION_COMPOSITE: u16 = 9;

/// Version 10 — both the `prefetch_len` (v6) trailer and the v9 composite fence
/// trailer (`generation` then `lease_revision`). See [`VOLUME_MANIFEST_VERSION_COMPOSITE`].
pub const VOLUME_MANIFEST_VERSION_PREFETCH_COMPOSITE: u16 = 10;

/// Default chunk size for v4: 128 MiB (= 1 ext4 block group).
pub const DEFAULT_CHUNK_SIZE: u64 = 128 * 1024 * 1024;

/// GLVM header size in bytes.
const GLVM_HEADER_SIZE: usize = 32;

/// One chunk's pack list in the v4 manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkEntry {
    /// Ordered pack list: oldest first, newest last (last = highest priority).
    /// After compaction: single entry covering all written blocks.
    pub packs: Vec<PackRef>,
    /// Blocks in this chunk whose newest pack-index entry is non-zero
    /// (`comp_length > 0`): the data actually stored, and what is billed.
    ///
    /// A pure function of the chunk's *logical* content, so compaction (which
    /// rewrites packs but not content) never changes it. Flush recomputes it
    /// from the merged pack indexes whenever it appends a pack. `None` =
    /// unknown (a manifest written before counts existed); while any chunk is
    /// unknown [`VolumeManifest::stored_bytes`] is `None` and the count is
    /// computed from the pack indexes before a figure is given.
    pub live_blocks: Option<u32>,
}

/// `live_blocks == None` on disk.
const LIVE_UNKNOWN: u32 = u32::MAX;

/// Header `reserved[0]` flag: the manifest carries the per-chunk live-block
/// counts trailer (`chunk_count` x u32 LE, in chunk order, after the fence
/// trailer, before the CRC). Readers that predate it stop before the trailer
/// and ignore it.
const FLAG_LIVE_COUNTS: u8 = 1;
/// Flags bit 1: a 16-byte writer nonce trailer follows the live-block counts ([`VolumeManifest::writer`]).
const FLAG_WRITER: u8 = 2;
/// Flags bit 2: the pack refs are in the source-table form (layout v5.1, s2). A source table `(vol, inc, tok)` follows the header, and every
/// ref is `src: u16 LE` (`SRC_CHUNK` = a `chunks/` pack: then `cid: u64 LE`; else `seq` as a LEB128 varint, then `cid: u64 LE`). A manifest that
/// names only `chunks/` packs (a base) keeps the plain `[u64 LE]` form and its bytes.
const FLAG_SOURCES: u8 = 4;
/// The source index of a `chunks/` ref.
const SRC_CHUNK: u16 = u16::MAX;

/// Volume manifest v4: binary format mapping chunk indices to pack ID lists.
///
/// Stored as binary GLVM at the same `manifests/{export_name}` S3 key.
/// Sparse: only chunks with written data appear. Absent = all-zero / unwritten.
/// A mark of the last change to which packs the manifest names: a process-wide counter, so a manifest replaced wholesale (a reload from the
/// store carries mark 0) is never mistaken for one ahead of the store. Not part of the manifest: never serialized, always equal.
#[derive(Debug, Clone, Copy, Eq)]
pub struct PackEpoch(pub u64);

impl PartialEq for PackEpoch {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

static PACK_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl PackEpoch {
    fn next() -> Self {
        Self(PACK_EPOCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1)
    }
}

/// The volume packs appended to this manifest that no commit has named yet ([`VolumeManifest::unnamed`]). Only [`VolumeManifest::append_pack`]
/// and the pack swaps add to it, so none can be appended without being tracked; a manifest replaced wholesale (a reload from the store) has none.
/// Not part of the manifest: never serialized, always equal.
#[derive(Debug, Clone, Default, Eq)]
pub struct Unnamed(Vec<PackRef>);

impl PartialEq for Unnamed {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeManifest {
    /// Device size in bytes.
    pub size: u64,
    /// Bytes per chunk (default 128 MiB).
    pub chunk_size: u64,
    /// Bytes per block (default 131072 = 128 KB).
    pub block_size: u32,
    /// Sparse map: chunk_idx → ordered pack list.
    /// Only written chunks appear. Absent = all-zero / unwritten.
    pub chunks: BTreeMap<u32, ChunkEntry>,
    /// Cold-start prefetch hint: the boot working set lives in the first
    /// `prefetch_len` bytes (the trace-ordered priority region). On device open
    /// the server warms `[0, prefetch_len)` into the clean cache so the guest's
    /// first reads are cache hits. `None` = no hint (legacy / non-prioritized).
    pub prefetch_len: Option<u64>,
    /// Single-attach fencing token, high half: the orchestrator's per-instance
    /// placement generation. The highest generation that has owned this volume;
    /// checked (composed with [`Self::lease_revision`]) at attach and at every
    /// manifest sync to fence a partitioned/superseded writer (see
    /// [`super::fence`]). `0` = un-fenced on this half.
    pub generation: u64,
    /// Single-attach fencing token, low half: the node-lease claim revision.
    /// Orders same-`node_id` incarnations (a node-death re-fork onto the same
    /// node does NOT advance `generation`, so this is what fences it). The fence
    /// compares the composite `(generation, lease_revision)`; see
    /// [`super::fence::compose_token`]. `0` = un-fenced on this half (legacy
    /// export, generation-only caller, or non-participating caller). Persisted
    /// only when `> 0` (manifest v9/v10), so generation-only exports stay
    /// byte-identical to v5/v6/v7/v8.
    pub lease_revision: u64,
    /// The mark of the last change to the packs this manifest names (`append_pack`, `replace_packs_cas`). The cache compares it with the mark of
    /// the manifest it last stored: a manifest ahead of the stored one is PUT before any block is evicted (`manifest_cover::needs_put`).
    pub pack_epoch: PackEpoch,
    /// The packs a commit of this manifest names for the first time.
    pub(crate) unnamed: Unnamed,
    /// A random nonce a create/fork stamps on the manifest it PUTs under a new name (`0` = none, and then nothing is written). Two creators
    /// of one name from one source otherwise PUT byte-identical manifests, and a create-only PUT refused for one reads as its own bytes
    /// (`manifest_publish::on_conflict` `Adopt`); with a nonce a creator never adopts or deletes another creator's object
    /// (`ExportRouter::rollback_fork_child`). Persisted as the flag-bit-1 trailer, so a manifest without one stays byte-identical to before.
    pub writer: u128,
}

/// The bytes of one ref in the source-table form.
fn ref_len(r: &PackRef) -> usize {
    match r {
        PackRef::Chunk(_) => 2 + 8,
        PackRef::Vol { seq, .. } => 2 + varint_len(*seq) + 8,
    }
}

fn varint_len(mut n: u64) -> usize {
    let mut len = 1;
    while n >= 0x80 {
        n >>= 7;
        len += 1;
    }
    len
}

fn put_ref(buf: &mut Vec<u8>, r: &PackRef, sources: &[&'static PackSource]) {
    match r {
        PackRef::Chunk(id) => {
            buf.extend_from_slice(&SRC_CHUNK.to_le_bytes());
            buf.extend_from_slice(&id.to_le_bytes());
        }
        PackRef::Vol { src, seq, cid } => {
            let i = sources.iter().position(|s| std::ptr::eq(*s, *src)).expect("every source of a ref is in the table");
            buf.extend_from_slice(&(i as u16).to_le_bytes());
            let mut n = *seq;
            while n >= 0x80 {
                buf.push((n & 0x7f) as u8 | 0x80);
                n >>= 7;
            }
            buf.push(n as u8);
            buf.extend_from_slice(&cid.to_le_bytes());
        }
    }
}

fn read_sources(data: &[u8], pos: &mut usize, end: usize) -> Result<Vec<&'static PackSource>, VolumeManifestError> {
    let take = |pos: &mut usize, n: usize| -> Result<&[u8], VolumeManifestError> {
        if *pos + n > end {
            return Err(VolumeManifestError::TooShort);
        }
        let b = &data[*pos..*pos + n];
        *pos += n;
        Ok(b)
    };
    let count = usize::from(u16::from_le_bytes(take(pos, 2)?.try_into().unwrap()));
    let mut out = Vec::with_capacity(count.min(end.saturating_sub(*pos) / 34));
    for _ in 0..count {
        let len = usize::from(u16::from_le_bytes(take(pos, 2)?.try_into().unwrap()));
        let vol = std::str::from_utf8(take(pos, len)?).map_err(|_| VolumeManifestError::BadPackRef { src: 0, sources: count })?;
        let inc = u128::from_le_bytes(take(pos, 16)?.try_into().unwrap());
        let tok = u128::from_le_bytes(take(pos, 16)?.try_into().unwrap());
        out.push(PackSource::intern(vol, inc, tok));
    }
    Ok(out)
}

fn get_ref(data: &[u8], pos: &mut usize, end: usize, sources: &[&'static PackSource]) -> Result<PackRef, VolumeManifestError> {
    if *pos + 2 > end {
        return Err(VolumeManifestError::TooShort);
    }
    let src = u16::from_le_bytes(data[*pos..*pos + 2].try_into().unwrap());
    *pos += 2;
    let seq = if src == SRC_CHUNK {
        0
    } else {
        let (mut n, mut shift) = (0u64, 0u32);
        loop {
            if *pos >= end || shift > 63 {
                return Err(VolumeManifestError::TooShort);
            }
            let b = data[*pos];
            *pos += 1;
            n |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        n
    };
    if *pos + 8 > end {
        return Err(VolumeManifestError::TooShort);
    }
    let cid = u64::from_le_bytes(data[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    if src == SRC_CHUNK {
        return Ok(PackRef::Chunk(cid));
    }
    let s = sources.get(usize::from(src)).ok_or(VolumeManifestError::BadPackRef { src, sources: sources.len() })?;
    Ok(PackRef::Vol { src: s, seq, cid })
}

#[derive(Debug, thiserror::Error)]
pub enum VolumeManifestError {
    #[error("unsupported volume manifest version: {0}")]
    UnsupportedVersion(u32),
    #[error("invalid config: block_size and chunk_size must be non-zero")]
    InvalidConfig,
    #[error("binary manifest data too short")]
    TooShort,
    #[error("bad GLVM magic bytes")]
    BadMagic,
    #[error("CRC32 mismatch: stored={stored:#010x}, computed={computed:#010x}")]
    CrcMismatch { stored: u32, computed: u32 },
    #[error("chunk {chunk_idx} has {pack_count} packs, exceeds u16::MAX (65535)")]
    PackCountOverflow { chunk_idx: u32, pack_count: usize },
    #[error("chunk size {0} does not fit the format's u32")]
    ChunkSizeOverflow(u64),
    #[error("chunk entry {chunk_idx} is a duplicate or out of order")]
    ChunkOutOfOrder { chunk_idx: u32 },
    #[error("a pack ref names source {src} of {sources}, or its source table is malformed")]
    BadPackRef { src: u16, sources: usize },
    #[error("{0} pack sources exceed the format's u16")]
    TooManySources(usize),
    #[error("{extra} unexpected bytes between the manifest's trailers and its CRC")]
    TrailingBytes { extra: usize },
}

impl VolumeManifest {
    /// Create an empty v4 manifest for a new device.
    pub fn new(size: u64, block_size: u32) -> Self {
        Self {
            size,
            chunk_size: DEFAULT_CHUNK_SIZE,
            block_size,
            chunks: BTreeMap::new(),
            prefetch_len: None,
            generation: 0,
            lease_revision: 0,
            pack_epoch: PackEpoch(0),
            unnamed: Unnamed::default(),
            writer: 0,
        }
    }

    /// Number of blocks that fit in one chunk.
    pub fn blocks_per_chunk(&self) -> u32 {
        (self.chunk_size / u64::from(self.block_size)) as u32
    }

    /// Estimated heap bytes — used as the weighter for the manifest cache so
    /// budgeting is in bytes, not entry count. A 10TB volume's manifest is
    /// ~80× larger than a 128GB volume's, and a count-based cap can't tell
    /// the difference. Conservative per-entry overhead (48B node + 24B Vec
    /// header) so we don't under-account on tightly-bounded caches.
    pub fn size_estimate(&self) -> usize {
        use std::mem::size_of;
        let header = size_of::<Self>();
        let chunks: usize = self
            .chunks
            .values()
            .map(|e| 48 + 24 + std::mem::size_of::<PackRef>() * e.packs.len())
            .sum();
        header + chunks
    }

    /// Total number of chunks needed to cover the device.
    #[allow(dead_code)]
    pub fn num_chunks(&self) -> u32 {
        self.size.div_ceil(self.chunk_size) as u32
    }

    /// Which chunk index contains the given block index.
    pub fn chunk_idx_for_block(&self, block_index: u64) -> u32 {
        let block_byte_offset = block_index * u64::from(self.block_size);
        (block_byte_offset / self.chunk_size) as u32
    }

    /// Block offset within its chunk (0-based).
    pub fn block_offset_in_chunk(&self, block_index: u64) -> u32 {
        let blocks_per_chunk = u64::from(self.blocks_per_chunk());
        (block_index % blocks_per_chunk) as u32
    }

    /// Get pack IDs for a chunk. Returns None if unwritten.
    pub fn chunk_pack_ids(&self, chunk_idx: u32) -> Option<&[PackRef]> {
        self.chunks.get(&chunk_idx).map(|e| e.packs.as_slice())
    }

    /// Collect all (chunk_idx, pack_id) pairs across the manifest.
    ///
    /// Pairs are structurally unique: each pack_id appears exactly once per chunk.
    /// Returns a Vec (no hashing overhead) — callers that need set semantics
    /// can collect into a HashSet.
    pub fn all_pack_ids(&self) -> Vec<(u32, PackRef)> {
        let mut result = Vec::new();
        for (&chunk_idx, entry) in &self.chunks {
            for &pack_id in &entry.packs {
                result.push((chunk_idx, pack_id));
            }
        }
        result
    }

    /// The `(chunk_idx, id)` of every `chunks/` pack the manifest names: what the `chunks/` collector scans for. A `p/` pack is named by the
    /// slot rule and the `p/` collector, never by this one.
    pub fn chunk_packs(&self) -> Vec<(u32, PackId)> {
        self.all_pack_ids().into_iter().filter_map(|(c, r)| matches!(r, PackRef::Chunk(_)).then_some((c, r.cid()))).collect()
    }

    /// Append a new pack to a chunk's pack list (after flush), recording the
    /// chunk's live-block count *after* the pack applies (`None` = unknown).
    pub fn append_pack(&mut self, chunk_idx: u32, pack_id: PackRef, live_blocks: Option<u32>) {
        let entry = self
            .chunks
            .entry(chunk_idx)
            .or_insert_with(|| ChunkEntry { packs: Vec::new(), live_blocks: Some(0) });
        entry.packs.push(pack_id);
        entry.live_blocks = live_blocks;
        if matches!(pack_id, PackRef::Vol { .. }) {
            self.unnamed.0.push(pack_id);
        }
        self.pack_epoch = PackEpoch::next();
    }

    /// The volume packs this manifest names that no commit has named yet.
    pub fn unnamed(&self) -> &[PackRef] {
        &self.unnamed.0
    }

    /// A commit named `packs`: they are committed.
    pub fn named(&mut self, packs: &[PackRef]) {
        self.unnamed.0.retain(|r| !packs.contains(r));
    }

    /// Record a chunk's live-block count, computed from `packs`, if it is still
    /// unknown and the pack list is still exactly `packs`. A flush that landed
    /// meanwhile has set (or invalidated) the count itself; keep that.
    pub fn set_live_blocks_if_unknown(&mut self, chunk_idx: u32, packs: &[PackRef], live_blocks: u32) {
        if let Some(e) = self.chunks.get_mut(&chunk_idx)
            && e.live_blocks.is_none()
            && e.packs == packs
        {
            e.live_blocks = Some(live_blocks);
        }
    }

    /// Chunks whose live-block count is unknown, with their pack lists.
    pub fn unknown_live_chunks(&self) -> Vec<(u32, Vec<PackRef>)> {
        self.chunks
            .iter()
            .filter(|(_, e)| e.live_blocks.is_none())
            .map(|(&idx, e)| (idx, e.packs.clone()))
            .collect()
    }

    /// Bytes actually stored: non-zero blocks x block_size, summed over chunks.
    /// O(chunks), no I/O. `None` while any chunk's count is unknown: a partial
    /// sum is never returned, because a smaller figure would under-bill without
    /// bound.
    pub fn stored_bytes(&self) -> Option<u64> {
        let mut blocks = 0u64;
        for e in self.chunks.values() {
            blocks += u64::from(e.live_blocks?);
        }
        Some(blocks * u64::from(self.block_size))
    }

    /// Replace a chunk's entire pack list (after compaction).
    ///
    /// **WARNING**: This is a blind overwrite. Prefer `replace_packs_cas` for
    /// compaction to avoid losing packs appended by concurrent drain/flush.
    #[cfg(test)]
    pub fn replace_packs(&mut self, chunk_idx: u32, packs: Vec<PackRef>) {
        if packs.is_empty() {
            self.chunks.remove(&chunk_idx);
        } else {
            self.chunks.insert(chunk_idx, ChunkEntry { packs, live_blocks: None });
        }
    }

    /// Compare-and-swap replacement: replaces `old_packs` with `new_packs`,
    /// preserving any packs appended after `old_packs` was snapshotted.
    ///
    /// Returns `true` if the replacement was applied, `false` if the pack list
    /// diverged (e.g., a concurrent drain appended packs during compaction).
    /// On `false`, the caller should abort — the orphaned new base pack in S3
    /// will be cleaned up by GC.
    #[cfg(test)]
    pub fn replace_packs_cas(
        &mut self,
        chunk_idx: u32,
        old_packs: &[PackRef],
        new_packs: Vec<PackRef>,
    ) -> bool {
        self.replace_packs_cas_listing(chunk_idx, old_packs, new_packs).is_some()
    }

    /// `replace_packs_cas`, answering the chunk's pack list after the swap (`None`: aborted, nothing changed).
    pub fn replace_packs_cas_listing(
        &mut self,
        chunk_idx: u32,
        old_packs: &[PackRef],
        new_packs: Vec<PackRef>,
    ) -> Option<Vec<PackRef>> {
        // The kernel decides: `old_packs` must be the head of the current list (else a concurrent operation
        // modified the chunk, or it vanished); packs appended after the snapshot stay named.
        let mut ids = Ids::default();
        let cur = self.chunks.get(&chunk_idx).map(|e| ids.ids(&e.packs));
        let (old, new) = (ids.ids(old_packs), ids.ids(&new_packs));
        let merged = ids.refs(&glidefs_kernels::compaction_kernel::swap_packs(cur.as_deref(), &old, &new)?);
        self.unnamed.0.retain(|r| !old_packs.contains(r) || merged.contains(r));
        self.unnamed.0.extend(new_packs.iter().filter(|r| matches!(r, PackRef::Vol { .. }) && !old_packs.contains(r)));

        if merged.is_empty() {
            self.chunks.remove(&chunk_idx);
        } else if let Some(entry) = self.chunks.get_mut(&chunk_idx) {
            entry.packs = merged.clone();
        }
        self.pack_epoch = PackEpoch::next();

        Some(merged)
    }

    /// Serialize to binary GLVM format.
    ///
    /// ```text
    /// Header (32 bytes):
    ///   magic:        [u8; 4]  = b"GLVM"
    ///   version:      u16 LE   = 5
    ///   chunk_count:  u32 LE
    ///   chunk_size:   u32 LE
    ///   block_size:   u32 LE
    ///   device_size:  u64 LE
    ///   flags:        u8       (bit 0: live-block counts trailer present)
    ///   reserved:     [u8; 5]
    ///
    /// Chunk entries (sorted by chunk_idx):
    ///   chunk_idx:    u32 LE
    ///   pack_count:   u16 LE
    ///   packs:        [u64 LE; pack_count]
    ///
    /// Trailers, in order (each present per version): prefetch_len, fence,
    /// then live-block counts ([u32 LE; chunk_count], u32::MAX = unknown).
    ///
    /// CRC32 trailer: 4 bytes
    /// ```
    pub fn serialize(&self) -> Result<Vec<u8>, VolumeManifestError> {
        // Pre-compute size.
        let mut sources: Vec<&'static PackSource> = Vec::new();
        for r in self.chunks.values().flat_map(|e| e.packs.iter()) {
            if let PackRef::Vol { src, .. } = r
                && !sources.iter().any(|s| std::ptr::eq(*s, *src))
            {
                sources.push(src);
            }
        }
        let with_sources = !sources.is_empty();
        if sources.len() >= usize::from(SRC_CHUNK) {
            return Err(VolumeManifestError::TooManySources(sources.len()));
        }
        let table_size: usize = if with_sources { 2 + sources.iter().map(|s| 2 + s.vol.len() + 32).sum::<usize>() } else { 0 };
        let entries_size: usize = self
            .chunks
            .values()
            .map(|e| 4 + 2 + if with_sources { e.packs.iter().map(ref_len).sum::<usize>() } else { e.packs.len() * 8 })
            .sum();
        // v6 appends an 8-byte prefetch_len trailer; v7 an 8-byte generation
        // trailer; v8 both. v9/v10 widen the fence to a 16-byte composite
        // trailer (generation + lease_revision). Each is emitted only when
        // present, so an un-hinted, un-fenced manifest stays byte-identical to
        // v5 (no churn), and a generation-only fence stays byte-identical to
        // v7/v8 (the lease half only forces v9/v10 once it is non-zero).
        let has_prefetch = self.prefetch_len.is_some();
        let has_lease_revision = self.lease_revision > 0;
        let has_generation = self.generation > 0;
        let prefetch_trailer = if has_prefetch { 8 } else { 0 };
        // Fence trailer: 16 bytes (composite) when lease_revision participates,
        // else 8 bytes (generation only) when generation participates, else 0.
        let fence_trailer = if has_lease_revision {
            16
        } else if has_generation {
            8
        } else {
            0
        };
        let version = if has_lease_revision {
            if has_prefetch {
                VOLUME_MANIFEST_VERSION_PREFETCH_COMPOSITE
            } else {
                VOLUME_MANIFEST_VERSION_COMPOSITE
            }
        } else {
            match (has_prefetch, has_generation) {
                (false, false) => VOLUME_MANIFEST_VERSION,
                (true, false) => VOLUME_MANIFEST_VERSION_PREFETCH,
                (false, true) => VOLUME_MANIFEST_VERSION_GENERATION,
                (true, true) => VOLUME_MANIFEST_VERSION_PREFETCH_GENERATION,
            }
        };
        let live_trailer = self.chunks.len() * 4;
        let writer_trailer = if self.writer != 0 { 16 } else { 0 };
        let total = GLVM_HEADER_SIZE
            + table_size
            + entries_size
            + prefetch_trailer
            + fence_trailer
            + live_trailer
            + writer_trailer
            + 4; // +4 for CRC32
        // The format stores the chunk size in a u32: a size it cannot hold is refused, never truncated (`manifest_decode::chunk_size_fits`).
        if !glidefs_kernels::manifest_decode::chunk_size_fits(self.chunk_size) {
            return Err(VolumeManifestError::ChunkSizeOverflow(self.chunk_size));
        }
        let mut buf = Vec::with_capacity(total);

        // Header (32 bytes).
        buf.extend_from_slice(GLVM_MAGIC); // 4
        buf.extend_from_slice(&version.to_le_bytes()); // 2
        buf.extend_from_slice(&(self.chunks.len() as u32).to_le_bytes()); // 4
        // chunk_size: checked above to fit a u32 (128 MiB does)
        buf.extend_from_slice(&(self.chunk_size as u32).to_le_bytes()); // 4
        buf.extend_from_slice(&self.block_size.to_le_bytes()); // 4
        buf.extend_from_slice(&self.size.to_le_bytes()); // 8
        buf.push(FLAG_LIVE_COUNTS | if self.writer != 0 { FLAG_WRITER } else { 0 } | if with_sources { FLAG_SOURCES } else { 0 }); // reserved[0]: feature flags
        buf.extend_from_slice(&[0u8; 5]); // 5 reserved

        if with_sources {
            buf.extend_from_slice(&(sources.len() as u16).to_le_bytes());
            for s in &sources {
                buf.extend_from_slice(&(s.vol.len() as u16).to_le_bytes());
                buf.extend_from_slice(s.vol.as_bytes());
                buf.extend_from_slice(&s.inc.to_le_bytes());
                buf.extend_from_slice(&s.tok.to_le_bytes());
            }
        }

        // Chunk entries (sorted by chunk_idx via BTreeMap iteration order).
        for (&chunk_idx, entry) in &self.chunks {
            if entry.packs.len() > u16::MAX as usize {
                return Err(VolumeManifestError::PackCountOverflow {
                    chunk_idx,
                    pack_count: entry.packs.len(),
                });
            }
            buf.extend_from_slice(&chunk_idx.to_le_bytes());
            buf.extend_from_slice(&(entry.packs.len() as u16).to_le_bytes());
            for r in &entry.packs {
                if with_sources {
                    put_ref(&mut buf, r, &sources);
                } else {
                    buf.extend_from_slice(&r.cid().to_le_bytes());
                }
            }
        }

        // Trailers (before CRC, covered by it). Order is fixed: prefetch_len
        // first, then the fence trailer — deserialize reads them in the same
        // order. The fence trailer is the composite (generation + lease_revision,
        // 16 bytes) when lease_revision participates (v9/v10), else generation
        // only (8 bytes, v7/v8).
        if let Some(len) = self.prefetch_len {
            buf.extend_from_slice(&len.to_le_bytes());
        }
        if has_lease_revision {
            buf.extend_from_slice(&self.generation.to_le_bytes());
            buf.extend_from_slice(&self.lease_revision.to_le_bytes());
        } else if has_generation {
            buf.extend_from_slice(&self.generation.to_le_bytes());
        }
        // Live-block counts, last so readers that predate them stop before it.
        for entry in self.chunks.values() {
            buf.extend_from_slice(&entry.live_blocks.unwrap_or(LIVE_UNKNOWN).to_le_bytes());
        }
        if self.writer != 0 {
            buf.extend_from_slice(&self.writer.to_le_bytes());
        }

        // CRC32 trailer.
        let crc = crc_fast::crc32_iscsi(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        debug_assert_eq!(buf.len(), total);
        Ok(buf)
    }

    /// Decode an object read from the store as it was stored: a promoted base's attempt trailer (`base_trailer`) is taken off first, a plain
    /// manifest has none. Every reader of raw object bytes calls this; `deserialize` refuses trailing bytes, so it is for bytes already known
    /// to be a manifest alone (`ContentStore::get_manifest` output, a head's body, a serialize round trip).
    pub fn deserialize_stored(stored: &[u8]) -> Result<Self, VolumeManifestError> {
        let manifest = if cfg!(feature = "mut_gc_manifest_unsplit") { stored } else { super::base_trailer::split(stored).0 };
        Self::deserialize(manifest)
    }

    /// Deserialize from binary GLVM format (a manifest alone: see `deserialize_stored` for bytes read from the store).
    pub fn deserialize(data: &[u8]) -> Result<Self, VolumeManifestError> {
        if data.len() < GLVM_HEADER_SIZE + 4 {
            return Err(VolumeManifestError::TooShort);
        }

        // Verify CRC32.
        let crc_offset = data.len() - 4;
        let stored_crc = u32::from_le_bytes(data[crc_offset..].try_into().unwrap());
        let computed_crc = crc_fast::crc32_iscsi(&data[..crc_offset]);
        if !glidefs_kernels::manifest_decode::crc_admits(stored_crc, computed_crc) {
            return Err(VolumeManifestError::CrcMismatch {
                stored: stored_crc,
                computed: computed_crc,
            });
        }

        // Parse header.
        if &data[0..4] != GLVM_MAGIC {
            return Err(VolumeManifestError::BadMagic);
        }
        let version = u16::from_le_bytes(data[4..6].try_into().unwrap());
        if !matches!(
            version,
            VOLUME_MANIFEST_VERSION
                | VOLUME_MANIFEST_VERSION_PREFETCH
                | VOLUME_MANIFEST_VERSION_GENERATION
                | VOLUME_MANIFEST_VERSION_PREFETCH_GENERATION
                | VOLUME_MANIFEST_VERSION_COMPOSITE
                | VOLUME_MANIFEST_VERSION_PREFETCH_COMPOSITE
        ) {
            return Err(VolumeManifestError::UnsupportedVersion(u32::from(version)));
        }
        let has_prefetch = matches!(
            version,
            VOLUME_MANIFEST_VERSION_PREFETCH
                | VOLUME_MANIFEST_VERSION_PREFETCH_GENERATION
                | VOLUME_MANIFEST_VERSION_PREFETCH_COMPOSITE
        );
        // v7/v8 carry a generation-only (8-byte) fence trailer.
        let has_generation = matches!(
            version,
            VOLUME_MANIFEST_VERSION_GENERATION | VOLUME_MANIFEST_VERSION_PREFETCH_GENERATION
        );
        // v9/v10 carry the composite (16-byte) fence trailer: generation + lease_revision.
        let has_composite = matches!(
            version,
            VOLUME_MANIFEST_VERSION_COMPOSITE | VOLUME_MANIFEST_VERSION_PREFETCH_COMPOSITE
        );
        let chunk_count = u32::from_le_bytes(data[6..10].try_into().unwrap()) as usize;
        let chunk_size = u64::from(u32::from_le_bytes(data[10..14].try_into().unwrap()));
        let block_size = u32::from_le_bytes(data[14..18].try_into().unwrap());
        let device_size = u64::from_le_bytes(data[18..26].try_into().unwrap());
        let has_live_counts = data[26] & FLAG_LIVE_COUNTS != 0;
        // reserved: data[27..32]

        if block_size == 0 || chunk_size == 0 {
            return Err(VolumeManifestError::InvalidConfig);
        }

        let mut pos = GLVM_HEADER_SIZE;
        let sources = if data[26] & FLAG_SOURCES != 0 { Some(read_sources(data, &mut pos, crc_offset)?) } else { None };

        // Parse chunk entries (pack_count is u16 LE).
        let mut chunks = BTreeMap::new();
        let mut prev_chunk: Option<u32> = None;
        for _ in 0..chunk_count {
            if pos + 6 > crc_offset {
                return Err(VolumeManifestError::TooShort);
            }
            let chunk_idx = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
            let pack_count =
                u16::from_le_bytes(data[pos + 4..pos + 6].try_into().unwrap()) as usize;
            pos += 6;
            // Entries arrive in strictly ascending index order (the writer walks a BTreeMap): a duplicate would overwrite an earlier
            // entry's pack list silently (`manifest_decode::chunk_admit`).
            if !glidefs_kernels::manifest_decode::chunk_admit(prev_chunk, chunk_idx) {
                return Err(VolumeManifestError::ChunkOutOfOrder { chunk_idx });
            }
            prev_chunk = Some(chunk_idx);

            let mut packs = Vec::with_capacity(pack_count.min((crc_offset - pos) / 8));
            for _ in 0..pack_count {
                packs.push(match &sources {
                    Some(sources) => get_ref(data, &mut pos, crc_offset, sources)?,
                    None => {
                        if pos + 8 > crc_offset {
                            return Err(VolumeManifestError::TooShort);
                        }
                        let id = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
                        pos += 8;
                        PackRef::Chunk(id)
                    }
                });
            }

            chunks.insert(chunk_idx, ChunkEntry { packs, live_blocks: None });
        }

        // Trailers sit between the last chunk entry and the CRC, in fixed order:
        // prefetch_len (v6/v8) first, then generation (v7/v8).
        let prefetch_len = if has_prefetch {
            if pos + 8 > crc_offset {
                return Err(VolumeManifestError::TooShort);
            }
            let v = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
            pos += 8;
            Some(v)
        } else {
            None
        };
        let (generation, lease_revision) = if has_composite {
            // v9/v10: composite (generation u64 LE, then lease_revision u64 LE).
            if pos + 16 > crc_offset {
                return Err(VolumeManifestError::TooShort);
            }
            let g = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
            let l = u64::from_le_bytes(data[pos + 8..pos + 16].try_into().unwrap());
            pos += 16;
            (g, l)
        } else if has_generation {
            // v7/v8: generation only; lease_revision defaults to 0 (back-compat).
            if pos + 8 > crc_offset {
                return Err(VolumeManifestError::TooShort);
            }
            let g = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
            pos += 8;
            (g, 0)
        } else {
            (0, 0)
        };

        // Live-block counts: one u32 per chunk entry, in chunk order. A manifest
        // without the flag predates them; every chunk stays unknown (`None`).
        if has_live_counts {
            if pos + chunk_count * 4 > crc_offset {
                return Err(VolumeManifestError::TooShort);
            }
            for entry in chunks.values_mut() {
                let n = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
                entry.live_blocks = (n != LIVE_UNKNOWN).then_some(n);
                pos += 4;
            }
        }

        // The writer nonce, after the live-block counts, when flag bit 1 says so.
        let writer = if data[26] & FLAG_WRITER != 0 {
            if pos + 16 > crc_offset {
                return Err(VolumeManifestError::TooShort);
            }
            let w = u128::from_le_bytes(data[pos..pos + 16].try_into().unwrap());
            pos += 16;
            w
        } else {
            0
        };

        // The trailers end exactly at the CRC: bytes between are refused, not ignored (`manifest_decode::exact_end`).
        if !glidefs_kernels::manifest_decode::exact_end(pos, crc_offset) {
            return Err(VolumeManifestError::TrailingBytes { extra: crc_offset.saturating_sub(pos) });
        }

        Ok(VolumeManifest {
            size: device_size,
            chunk_size,
            block_size,
            chunks,
            prefetch_len,
            generation,
            lease_revision,
            pack_epoch: PackEpoch(0),
            unnamed: Unnamed::default(),
            writer,
        })
    }
}

/// Manifest copies refused because the bytes read from the store do not decode (`glidefs_store_damaged_total{object="manifest"}`).
pub static DAMAGED_MANIFEST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Manifest bytes that decoded (checksum and structure): what a reader may compare, and the only bytes a copy of a stored manifest writes
/// (`ContentStore::create_base` takes nothing else). The bytes are the store's own, so a copy is byte-identical to its source.
#[derive(Debug)]
pub struct VerifiedManifest(Vec<u8>);

impl VerifiedManifest {
    pub fn new(bytes: Vec<u8>) -> Result<Self, VolumeManifestError> {
        VolumeManifest::deserialize(&bytes).inspect_err(|_| {
            DAMAGED_MANIFEST.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })?;
        Ok(Self(bytes))
    }

    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use PackRef::Chunk as C;

    /// A manifest with no writer nonce serializes exactly as before the field existed (flags bit 1 clear, no trailer: an old manifest parses and
    /// re-serializes byte for byte), and one with a nonce round-trips it, so the nonce is told apart from a manifest that has none.
    #[test]
    fn the_writer_nonce_is_an_optional_trailer_old_manifests_parse_without() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(0xdead_beef), None);
        let old = m.serialize().unwrap();
        assert_eq!(old[26] & FLAG_WRITER, 0, "no nonce, no flag");
        let parsed = VolumeManifest::deserialize(&old).unwrap();
        assert_eq!(parsed.writer, 0, "an old manifest has no writer");
        assert_eq!(parsed.serialize().unwrap(), old, "and re-serializes byte for byte");

        m.writer = 0x0123_4567_89ab_cdef_0011_2233_4455_6677;
        let new = m.serialize().unwrap();
        assert_eq!(new.len(), old.len() + 16);
        assert_ne!(new, old, "two creators with different nonces PUT different bytes");
        assert_eq!(VolumeManifest::deserialize(&new).unwrap().writer, m.writer);
    }

    /// Without a prefetch hint, output stays byte-identical v5 (zero churn for
    /// existing exports) and round-trips to `None`.
    #[test]
    fn prefetch_none_stays_v5_and_roundtrips() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(0xdead_beef), None);
        let bytes = m.serialize().unwrap();
        // version field is bytes [4..6]
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION,
            "no hint must still be written as v5"
        );
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.prefetch_len, None);
        assert_eq!(back, m);
    }

    /// With a prefetch hint, output is v6 and the value round-trips; a v6-aware
    /// reader handles both formats.
    #[test]
    fn prefetch_some_is_v6_and_roundtrips() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        m.append_pack(0, C(2), None);
        m.append_pack(3, C(9), None);
        m.prefetch_len = Some(11 * 1024 * 1024);
        let bytes = m.serialize().unwrap();
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION_PREFETCH,
            "a hint must be written as v6"
        );
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.prefetch_len, Some(11 * 1024 * 1024));
        assert_eq!(back, m);
    }

    /// Generation 0 (un-fenced) stays byte-identical v5 — zero churn for
    /// existing exports — and round-trips to 0.
    #[test]
    fn generation_zero_stays_v5_and_roundtrips() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(0xdead_beef), None);
        let bytes = m.serialize().unwrap();
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION,
            "generation 0 must still be written as v5"
        );
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.generation, 0);
        assert_eq!(back, m);
    }

    /// A fenced manifest (generation > 0, no prefetch) is written as v7 and the
    /// token round-trips.
    #[test]
    fn generation_only_is_v7_and_roundtrips() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        m.append_pack(3, C(9), None);
        m.generation = 42;
        let bytes = m.serialize().unwrap();
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION_GENERATION,
            "a fenced manifest must be written as v7"
        );
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.generation, 42);
        assert_eq!(back, m);
    }

    /// Both options present → v8, with prefetch_len first then generation, both
    /// round-tripping.
    #[test]
    fn prefetch_and_generation_is_v8_and_roundtrips() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        m.prefetch_len = Some(7 * 1024 * 1024);
        m.generation = 99;
        let bytes = m.serialize().unwrap();
        let live_len = m.chunks.len() * 4; // live-count trailer, after the fence trailer
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION_PREFETCH_GENERATION,
            "prefetch + generation must be written as v8"
        );
        // Trailer order: prefetch_len (8) then generation (8), before the CRC (4).
        let plen = &bytes[bytes.len() - 20 - live_len..bytes.len() - 12 - live_len];
        let gen_bytes = &bytes[bytes.len() - 12 - live_len..bytes.len() - 4 - live_len];
        assert_eq!(u64::from_le_bytes(plen.try_into().unwrap()), 7 * 1024 * 1024);
        assert_eq!(u64::from_le_bytes(gen_bytes.try_into().unwrap()), 99);
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.prefetch_len, Some(7 * 1024 * 1024));
        assert_eq!(back.generation, 99);
        assert_eq!(back.lease_revision, 0);
        assert_eq!(back, m);
    }

    /// lease_revision 0 (un-participating low half) never forces v9/v10: a
    /// generation-only fence stays byte-identical to v7, so existing fenced
    /// exports see zero churn.
    #[test]
    fn lease_revision_zero_stays_v7() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        m.generation = 42;
        m.lease_revision = 0;
        let bytes = m.serialize().unwrap();
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION_GENERATION,
            "lease_revision 0 must stay v7 (generation-only)"
        );
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.generation, 42);
        assert_eq!(back.lease_revision, 0);
        assert_eq!(back, m);
    }

    /// A composite fence (lease_revision > 0, no prefetch) is written as v9 and
    /// both halves round-trip. This is the same-node re-fork case: generation may
    /// be unchanged while the lease revision advances.
    #[test]
    fn composite_is_v9_and_roundtrips() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        m.append_pack(3, C(9), None);
        m.generation = 7;
        m.lease_revision = 4;
        let bytes = m.serialize().unwrap();
        let live_len = m.chunks.len() * 4; // live-count trailer, after the fence trailer
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION_COMPOSITE,
            "a composite fence must be written as v9"
        );
        // Trailer: generation (8) then lease_revision (8), before the CRC (4).
        let gen_bytes = &bytes[bytes.len() - 20 - live_len..bytes.len() - 12 - live_len];
        let lease_bytes = &bytes[bytes.len() - 12 - live_len..bytes.len() - 4 - live_len];
        assert_eq!(u64::from_le_bytes(gen_bytes.try_into().unwrap()), 7);
        assert_eq!(u64::from_le_bytes(lease_bytes.try_into().unwrap()), 4);
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.generation, 7);
        assert_eq!(back.lease_revision, 4);
        assert_eq!(back, m);
    }

    /// A lease-only composite (generation 0, lease_revision > 0) still persists
    /// both halves as v9 and round-trips — a participating same-node token need
    /// not carry an orchestrator generation.
    #[test]
    fn composite_lease_only_is_v9_and_roundtrips() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        m.generation = 0;
        m.lease_revision = 5;
        let bytes = m.serialize().unwrap();
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION_COMPOSITE,
        );
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.generation, 0);
        assert_eq!(back.lease_revision, 5);
        assert_eq!(back, m);
    }

    /// prefetch + composite fence → v10, with prefetch_len first then the
    /// composite (generation, lease_revision), all round-tripping.
    #[test]
    fn prefetch_and_composite_is_v10_and_roundtrips() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        m.prefetch_len = Some(3 * 1024 * 1024);
        m.generation = 12;
        m.lease_revision = 8;
        let bytes = m.serialize().unwrap();
        let live_len = m.chunks.len() * 4; // live-count trailer, after the fence trailer
        assert_eq!(
            u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            VOLUME_MANIFEST_VERSION_PREFETCH_COMPOSITE,
            "prefetch + composite must be written as v10"
        );
        // Trailer order: prefetch_len (8), generation (8), lease_revision (8), CRC (4).
        let plen = &bytes[bytes.len() - 28 - live_len..bytes.len() - 20 - live_len];
        let gen_bytes = &bytes[bytes.len() - 20 - live_len..bytes.len() - 12 - live_len];
        let lease_bytes = &bytes[bytes.len() - 12 - live_len..bytes.len() - 4 - live_len];
        assert_eq!(u64::from_le_bytes(plen.try_into().unwrap()), 3 * 1024 * 1024);
        assert_eq!(u64::from_le_bytes(gen_bytes.try_into().unwrap()), 12);
        assert_eq!(u64::from_le_bytes(lease_bytes.try_into().unwrap()), 8);
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.prefetch_len, Some(3 * 1024 * 1024));
        assert_eq!(back.generation, 12);
        assert_eq!(back.lease_revision, 8);
        assert_eq!(back, m);
    }

    /// Format stability: the v6 trailer is purely additive — a v6 manifest is
    /// exactly 8 bytes longer than the identical v5 one, and those 8 bytes are
    /// the LE `prefetch_len` sitting right before the CRC32.
    #[test]
    fn prefetch_trailer_is_additive_8_bytes() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(0x1122_3344_5566_7788), None);
        let v5 = m.serialize().unwrap();
        m.prefetch_len = Some(0x0123_4567_89ab_cdef);
        let v6 = m.serialize().unwrap();
        let live_len = m.chunks.len() * 4; // live-count trailer, after the fence trailer
        assert_eq!(v6.len(), v5.len() + 8, "v6 adds exactly 8 bytes");
        // The 8 bytes before the 4-byte CRC are the prefetch_len.
        let trailer = &v6[v6.len() - 12 - live_len..v6.len() - 4 - live_len];
        assert_eq!(u64::from_le_bytes(trailer.try_into().unwrap()), 0x0123_4567_89ab_cdef);
    }

    /// A v6 manifest whose prefetch trailer was truncated must be rejected, not
    /// silently read as v5 or read with garbage. (CRC would also catch it, but we
    /// reject on the length check first.)
    #[test]
    fn truncated_v6_trailer_is_rejected() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        m.prefetch_len = Some(999);
        let mut bytes = m.serialize().unwrap();
        let live_len = m.chunks.len() * 4; // live-count trailer, after the fence trailer
        // Drop 4 bytes from the middle of the trailer (keep CRC length valid-ish):
        // remove the prefetch trailer entirely but keep header claiming v6.
        bytes.drain(bytes.len() - 12 - live_len..bytes.len() - 4 - live_len); // remove the 8 trailer bytes
        let err = VolumeManifest::deserialize(&bytes);
        assert!(err.is_err(), "truncated v6 must not deserialize");
    }

    /// An unknown future version is rejected.
    #[test]
    fn unknown_version_rejected() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), None);
        let mut bytes = m.serialize().unwrap();
        bytes[4..6].copy_from_slice(&99u16.to_le_bytes()); // forge an unknown version
        // recompute CRC so we exercise the version check, not the CRC check
        let crc_off = bytes.len() - 4;
        let crc = crc_fast::crc32_iscsi(&bytes[..crc_off]);
        bytes[crc_off..].copy_from_slice(&crc.to_le_bytes());
        match VolumeManifest::deserialize(&bytes) {
            Err(VolumeManifestError::UnsupportedVersion(99)) => {}
            other => panic!("expected UnsupportedVersion(99), got {other:?}"),
        }
    }

    /// Regression guard for the bug that motivated dropping the `.hot-set`
    /// artifact: a *block* index is NOT a *chunk* index. The old boot prefetch
    /// stored block indices but fed them to `prefetch_chunks` (which expects
    /// chunk indices), so with 1024 blocks/chunk a hot-set entry like block 5000
    /// addressed "chunk 5000" — which doesn't exist → the prefetch was a no-op.
    /// Index warming must come from the manifest's real chunk indices instead.
    #[test]
    fn block_index_is_not_chunk_index() {
        let m = VolumeManifest::new(8 * 1024 * 1024 * 1024, 131072); // 128 KiB blocks
        assert_eq!(m.blocks_per_chunk(), 1024); // 128 MiB / 128 KiB
        // A block deep in the image maps to a small chunk index, NOT itself.
        assert_eq!(m.chunk_idx_for_block(5000), 4); // 5000 * 128KiB / 128MiB = 4
        assert_ne!(m.chunk_idx_for_block(5000), 5000);
        // Only block indices < blocks_per_chunk (all in chunk 0) coincidentally
        // map a value that is also a valid chunk index — which is why the old
        // code "worked" for tiny single-chunk images and silently did nothing
        // for the rest.
        assert_eq!(m.chunk_idx_for_block(1023), 0);
        assert_eq!(m.chunk_idx_for_block(1024), 1);
    }

    #[test]
    fn test_v4_new_manifest() {
        let m = VolumeManifest::new(1024 * 1024 * 1024 * 1024, 131072); // 1 TB
        assert_eq!(m.size, 1024 * 1024 * 1024 * 1024);
        assert_eq!(m.chunk_size, DEFAULT_CHUNK_SIZE);
        assert_eq!(m.block_size, 131072);
        assert!(m.chunks.is_empty());
        // 128 MiB / 128 KB = 1024 blocks per chunk
        assert_eq!(m.blocks_per_chunk(), 1024);
        // 1 TB / 128 MiB = 8192 chunks
        assert_eq!(m.num_chunks(), 8192);
    }

    #[test]
    fn test_v4_binary_round_trip() {
        let mut m = VolumeManifest::new(100 * 1024 * 1024 * 1024, 131072); // 100 GiB
        m.append_pack(0, C(0xDEADBEEF01234567), None);
        m.append_pack(0, C(0xCAFEBABE89ABCDEF), None);
        m.append_pack(5, C(0x1111111111111111), None);
        m.append_pack(800, C(0x2222222222222222), None);

        let bytes = m.serialize().unwrap();
        let m2 = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(m, m2);

        // Verify chunk lookups.
        assert_eq!(
            m2.chunk_pack_ids(0),
            Some([C(0xDEADBEEF01234567), C(0xCAFEBABE89ABCDEF)].as_slice())
        );
        assert_eq!(
            m2.chunk_pack_ids(5),
            Some([C(0x1111111111111111)].as_slice())
        );
        assert_eq!(
            m2.chunk_pack_ids(800),
            Some([C(0x2222222222222222)].as_slice())
        );
        assert_eq!(m2.chunk_pack_ids(1), None);
    }

    #[test]
    fn test_v4_sparse_only_written_chunks() {
        let m = VolumeManifest::new(1024 * 1024 * 1024 * 1024, 131072); // 1 TB, empty
        let bytes = m.serialize().unwrap();
        // Header (32) + CRC32 (4) = 36 bytes for empty manifest.
        assert_eq!(bytes.len(), 36);

        let m2 = VolumeManifest::deserialize(&bytes).unwrap();
        assert!(m2.chunks.is_empty());
        assert_eq!(m2.size, 1024 * 1024 * 1024 * 1024);
    }

    #[test]
    fn test_v4_manifest_size_matches_predictions() {
        // 1 TB, 50% written, compacted (1 pack/chunk) = ~53 KB per plan.
        let mut m = VolumeManifest::new(1024 * 1024 * 1024 * 1024, 131072);
        for i in 0..4096 {
            // 50% of 8192 chunks
            m.append_pack(i * 2, C(0x1234567890ABCDEF), None);
        }
        let bytes = m.serialize().unwrap();
        // 32 (header) + 4096 * (4 + 2 + 8) (entries) + 4096 * 4 (live counts) + 4 (crc)
        // = 32 + 57344 + 16384 + 4 = 73764
        assert_eq!(bytes.len(), 73764);

        // Verify round-trip.
        let m2 = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(m, m2);
    }

    #[test]
    fn test_v4_crc_corruption_detected() {
        let mut m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        m.append_pack(0, C(42), None);

        let mut bytes = m.serialize().unwrap();
        // Corrupt a data byte.
        bytes[GLVM_HEADER_SIZE + 2] ^= 0xFF;
        let err = VolumeManifest::deserialize(&bytes).unwrap_err();
        assert!(matches!(err, VolumeManifestError::CrcMismatch { .. }));
    }

    #[test]
    fn test_v4_bad_magic() {
        let m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        let mut bytes = m.serialize().unwrap();
        bytes[0] = b'X';
        // Fix CRC so we test magic detection, not CRC.
        let crc_offset = bytes.len() - 4;
        let crc = crc_fast::crc32_iscsi(&bytes[..crc_offset]);
        bytes[crc_offset..].copy_from_slice(&crc.to_le_bytes());

        let err = VolumeManifest::deserialize(&bytes).unwrap_err();
        assert!(matches!(err, VolumeManifestError::BadMagic));
    }

    #[test]
    fn test_v4_truncated_data() {
        let err = VolumeManifest::deserialize(&[0u8; 10]).unwrap_err();
        assert!(matches!(err, VolumeManifestError::TooShort));
    }

    #[test]
    fn test_v4_append_and_replace_packs() {
        let mut m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        m.append_pack(0, C(100), None);
        m.append_pack(0, C(200), None);
        m.append_pack(0, C(300), None);
        assert_eq!(m.chunk_pack_ids(0), Some([C(100), C(200), C(300)].as_slice()));

        // Compaction: replace 3 packs with 1.
        m.replace_packs(0, vec![C(400)]);
        assert_eq!(m.chunk_pack_ids(0), Some([C(400)].as_slice()));

        // Replace with empty removes the chunk.
        m.replace_packs(0, vec![]);
        assert_eq!(m.chunk_pack_ids(0), None);
        assert!(m.chunks.is_empty());
    }

    #[test]
    fn test_v4_replace_packs_cas_basic() {
        let mut m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        m.append_pack(0, C(100), None);
        m.append_pack(0, C(200), None);
        m.append_pack(0, C(300), None);

        // CAS with correct old_packs succeeds.
        assert!(m.replace_packs_cas(0, &[C(100), C(200), C(300)], vec![C(400)]));
        assert_eq!(m.chunk_pack_ids(0), Some([C(400)].as_slice()));
    }

    #[test]
    fn test_v4_replace_packs_cas_preserves_concurrent_appends() {
        let mut m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        m.append_pack(0, C(100), None);
        m.append_pack(0, C(200), None);

        // Simulate compaction snapshot: old_packs = [100, 200]
        let old_packs = vec![C(100u64), C(200)];

        // Simulate concurrent drain appending pack 300.
        m.append_pack(0, C(300), None);
        // Now chunk 0 = [100, 200, 300]

        // CAS with old snapshot preserves the concurrent append.
        assert!(m.replace_packs_cas(0, &old_packs, vec![C(400)]));
        assert_eq!(m.chunk_pack_ids(0), Some([C(400), C(300)].as_slice()));
    }

    #[test]
    fn test_v4_replace_packs_cas_fails_on_diverged_prefix() {
        let mut m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        m.append_pack(0, C(100), None);
        m.append_pack(0, C(200), None);

        // Another compaction already replaced the pack list.
        m.replace_packs(0, vec![C(999)]);

        // CAS with stale snapshot fails.
        assert!(!m.replace_packs_cas(0, &[C(100), C(200)], vec![C(400)]));
        // Manifest is unchanged.
        assert_eq!(m.chunk_pack_ids(0), Some([C(999)].as_slice()));
    }

    #[test]
    fn test_v4_replace_packs_cas_fails_on_missing_chunk() {
        let mut m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        // Chunk doesn't exist.
        assert!(!m.replace_packs_cas(0, &[C(100)], vec![C(200)]));
    }

    #[test]
    fn test_v4_all_pack_ids() {
        let mut m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        m.append_pack(0, C(100), None);
        m.append_pack(0, C(200), None);
        m.append_pack(5, C(300), None);
        m.append_pack(5, C(100), None); // same pack_id in different chunk is distinct

        let ids = m.all_pack_ids();
        assert_eq!(ids.len(), 4);
        assert!(ids.contains(&(0, C(100))));
        assert!(ids.contains(&(0, C(200))));
        assert!(ids.contains(&(5, C(300))));
        assert!(ids.contains(&(5, C(100))));
    }

    #[test]
    fn test_v4_chunk_idx_for_block() {
        let m = VolumeManifest::new(1024 * 1024 * 1024 * 1024, 131072); // 1 TB
        // 128 MiB / 128 KB = 1024 blocks per chunk
        assert_eq!(m.chunk_idx_for_block(0), 0);
        assert_eq!(m.chunk_idx_for_block(1023), 0);
        assert_eq!(m.chunk_idx_for_block(1024), 1);
        assert_eq!(m.chunk_idx_for_block(2048), 2);
    }

    #[test]
    fn test_v4_block_offset_in_chunk() {
        let m = VolumeManifest::new(1024 * 1024 * 1024 * 1024, 131072);
        assert_eq!(m.block_offset_in_chunk(0), 0);
        assert_eq!(m.block_offset_in_chunk(1023), 1023);
        assert_eq!(m.block_offset_in_chunk(1024), 0);
        assert_eq!(m.block_offset_in_chunk(1025), 1);
    }

    #[test]
    fn test_v4_deserialize_empty() {
        let err = VolumeManifest::deserialize(&[]).unwrap_err();
        assert!(matches!(err, VolumeManifestError::TooShort));
    }

    #[test]
    fn test_v4_deserialize_random_bytes() {
        // 64 bytes of garbage — long enough to pass the length check,
        // but CRC won't match.
        let garbage: Vec<u8> = (0u8..64).collect();
        let err = VolumeManifest::deserialize(&garbage).unwrap_err();
        assert!(matches!(err, VolumeManifestError::CrcMismatch { .. }));
    }

    #[test]
    fn test_v4_deserialize_truncated_entry() {
        // Serialize a valid manifest, then chop it so the chunk entry data
        // is incomplete. We re-compute the CRC over the truncated payload
        // so that the CRC check passes but entry parsing hits TooShort.
        let mut m = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        m.append_pack(0, C(42), None);
        m.append_pack(0, C(43), None);

        let full = m.serialize().unwrap();
        // Keep header + partial entry (first 6 bytes = chunk_idx + pack_count,
        // but not the pack data). Then append a valid CRC for this truncated body.
        let body = &full[..GLVM_HEADER_SIZE + 6];
        let mut truncated = body.to_vec();
        let crc = crc_fast::crc32_iscsi(&truncated);
        truncated.extend_from_slice(&crc.to_le_bytes());

        let err = VolumeManifest::deserialize(&truncated).unwrap_err();
        assert!(matches!(err, VolumeManifestError::TooShort));
    }

    /// Per-chunk live-block counts round-trip, including unknown, alongside
    /// every other trailer; `stored_bytes` sums known counts only.
    #[test]
    fn live_counts_roundtrip_and_sum() {
        let mut m = VolumeManifest::new(512 * 1024 * 1024, 131072);
        m.append_pack(0, C(1), Some(10));
        m.append_pack(0, C(2), Some(12));
        m.append_pack(3, C(9), None);
        m.append_pack(2, C(7), Some(5));
        m.prefetch_len = Some(4096);
        m.generation = 3;
        m.lease_revision = 9;
        let back = VolumeManifest::deserialize(&m.serialize().unwrap()).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.chunks[&0].live_blocks, Some(12), "append sets the count after the pack");
        assert_eq!(back.chunks[&3].live_blocks, None);
        assert_eq!(back.stored_bytes(), None, "an unknown chunk makes the figure unavailable, not smaller");
        let mut full = back.clone();
        full.chunks.get_mut(&3).unwrap().live_blocks = Some(2);
        assert_eq!(full.stored_bytes(), Some((12 + 5 + 2) * 131072));
        assert_eq!(back.unknown_live_chunks(), vec![(3, vec![C(9)])]);
    }

    /// A manifest written before counts existed (flag clear, no trailer) loads
    /// with every count unknown and bills nothing.
    #[test]
    fn legacy_manifest_without_counts_loads_unknown() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), Some(4));
        m.append_pack(1, C(2), Some(6));
        let mut bytes = m.serialize().unwrap();
        // Strip the counts trailer and the flag, re-seal the CRC.
        let crc_at = bytes.len() - 4;
        let trailer = m.chunks.len() * 4;
        bytes.truncate(crc_at - trailer);
        bytes[26] = 0;
        let crc = crc_fast::crc32_iscsi(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert!(back.chunks.values().all(|e| e.live_blocks.is_none()));
        assert_eq!(back.stored_bytes(), None, "unknown counts give no figure");
    }

    /// A CAS compaction swaps packs but never changes the count; a stale
    /// backfill must not overwrite a count a flush set, nor apply to a changed
    /// pack list.
    #[test]
    fn cas_keeps_count_and_backfill_is_guarded() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.append_pack(0, C(1), Some(4));
        m.append_pack(0, C(2), Some(6));
        assert!(m.replace_packs_cas(0, &[C(1), C(2)], vec![C(3)]));
        assert_eq!(m.chunks[&0].live_blocks, Some(6));

        m.set_live_blocks_if_unknown(0, &[C(3)], 99);
        assert_eq!(m.chunks[&0].live_blocks, Some(6), "known count is kept");

        m.append_pack(1, C(8), None);
        m.set_live_blocks_if_unknown(1, &[C(7)], 5);
        assert_eq!(m.chunks[&1].live_blocks, None, "stale pack list is ignored");
        m.set_live_blocks_if_unknown(1, &[C(8)], 5);
        assert_eq!(m.chunks[&1].live_blocks, Some(5));
    }

    /// NEW-7: a chunk size the format cannot hold is refused at write, never truncated (`mut_new7_today`).
    #[test]
    fn a_chunk_size_the_format_cannot_hold_is_refused() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024, 4096);
        m.chunk_size = u64::from(u32::MAX) + 1;
        assert!(matches!(m.serialize(), Err(VolumeManifestError::ChunkSizeOverflow(_))));
        m.chunk_size = DEFAULT_CHUNK_SIZE;
        assert_eq!(VolumeManifest::deserialize(&m.serialize().unwrap()).unwrap().chunk_size, DEFAULT_CHUNK_SIZE);
    }

    fn recrc(mut body: Vec<u8>) -> Vec<u8> {
        let n = body.len() - 4;
        let crc = crc_fast::crc32_iscsi(&body[..n]);
        body[n..].copy_from_slice(&crc.to_le_bytes());
        body
    }

    /// NEW-8: a CRC-valid manifest with a duplicate chunk entry, or bytes before the CRC the decoder does not read, is refused (`mut_new8_today`).
    #[test]
    fn a_malformed_manifest_body_is_refused() {
        let mut m = VolumeManifest::new(8 * 1024 * 1024 * 1024, 4096);
        m.append_pack(5, C(0xaa), Some(1));
        m.append_pack(7, C(0xbb), Some(1));
        let good = m.serialize().unwrap();
        assert!(VolumeManifest::deserialize(&good).is_ok());
        // The second entry's index patched to the first's: a duplicate.
        let second = GLVM_HEADER_SIZE + 4 + 2 + 8;
        let mut dup = good.clone();
        dup[second..second + 4].copy_from_slice(&5u32.to_le_bytes());
        assert!(matches!(VolumeManifest::deserialize(&recrc(dup)), Err(VolumeManifestError::ChunkOutOfOrder { chunk_idx: 5 })));
        // A byte between the last trailer and the CRC.
        let mut extra = good.clone();
        extra.insert(extra.len() - 4, 0);
        assert!(matches!(VolumeManifest::deserialize(&recrc(extra)), Err(VolumeManifestError::TrailingBytes { extra: 1 })));
    }

    /// A manifest with volume packs carries a source table: it round-trips, names the same refs, and a base manifest (only `chunks/` packs)
    /// keeps its plain form and bytes.
    #[test]
    fn volume_packs_round_trip_through_the_source_table_and_a_base_stays_plain() {
        let mut base = VolumeManifest::new(8 * 1024 * 1024, 4096);
        base.append_pack(0, C(0xabc), None);
        let plain = base.serialize().unwrap();
        assert_eq!(plain[26] & FLAG_SOURCES, 0, "a base names only chunks/ packs: no table");
        assert_eq!(VolumeManifest::deserialize(&plain).unwrap(), base);

        let mut m = base.clone();
        m.append_pack(0, PackRef::vol("vm-1", 7, 9, 300, 0xdef), None);
        m.append_pack(1, PackRef::vol("vm-1", 7, 9, 1, 0x1), None);
        m.append_pack(1, PackRef::vol("vm-2", 8, 0, u64::MAX, u64::MAX), Some(1)); // a fork names another volume's pack
        let bytes = m.serialize().unwrap();
        assert_ne!(bytes[26] & FLAG_SOURCES, 0);
        let back = VolumeManifest::deserialize(&bytes).unwrap();
        assert_eq!(back.chunks, m.chunks);
        assert_eq!(back.serialize().unwrap(), bytes, "re-serializes byte for byte");
        // a ref naming a source that is not in the table is refused, never read as a pack
        let ref_bytes = [5u8, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0];
        assert!(matches!(get_ref(&ref_bytes, &mut 0, ref_bytes.len(), &[]), Err(VolumeManifestError::BadPackRef { src: 5, .. })));
    }
}
