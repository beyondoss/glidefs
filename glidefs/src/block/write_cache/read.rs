#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
use std::collections::HashMap;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use tracing::{debug, instrument, warn};

use crate::block::cache::BlockCache;
use crate::block::content_store::ContentStore;
use crate::block::pack_ref::PackRef;
use crate::block::state::Active;
use glidefs_kernels::read_locate;

use super::{CacheError, WriteCache};

/// Where a block lives after resolution (before S3 fetch).
enum BlockLocation {
    /// Block is on local SSD — data already read.
    Local(Bytes),
    /// Block is in clean_cache — data already available.
    Cached(Bytes),
    /// Block is unwritten — all zeros.
    Zero,
    /// Block needs to be fetched from S3.
    NeedsFetch {
        pack_id: PackRef,
        chunk_idx: u32,
        expected_hash: crate::block::block_map::Blake3Hash,
        pack_offset: u32,
        comp_length: u32,
    },
}

/// Source of data for a single chunk in a read plan.
///
/// Used by the ublk zero-copy path to determine how to fill each chunk
/// of a read request without going through an intermediate buffer. A plan never names a position in the
/// data file (it would go stale across a flush rotation): every entry owns its bytes or is zeros, so
/// the plan is valid under any rotation gate the caller takes after resolving it.
#[cfg(all(target_os = "linux", feature = "ublk"))]
pub enum ChunkSource {
    /// Block is all zeros — kernel can `READ_FIXED` from `/dev/zero` (or
    /// equivalent) into the bio.
    Zero,
    /// Block data already in memory (clean cache or S3 fetch) — memcpy to
    /// destination via a userspace bounce. Cold path; not hot-path eligible.
    InMemory(Bytes),
}

/// One entry in a read plan: a chunk source plus the slice within that chunk
/// needed to satisfy the original read request.
#[cfg(all(target_os = "linux", feature = "ublk"))]
pub struct ChunkPlanEntry {
    pub source: ChunkSource,
    /// Byte offset of the *block* (chunk) this entry covers — i.e.
    /// `block_idx * block_size`. The ZC cold-read path pwrites
    /// `InMemory(data)` at this offset before issuing READ_FIXED.
    pub block_start: u64,
    /// Byte offset within the chunk to start copying from.
    pub slice_start: usize,
    /// Number of bytes to copy from this chunk.
    pub slice_len: usize,
}

/// A fully-resolved read plan: a sequence of chunk entries that together
/// cover the requested byte range.
///
/// The caller iterates `entries` in order, writing `slice_len` bytes to the
/// destination buffer for each entry. For `LocalSsd`, submit an io_uring Read
/// at `file_offset + slice_start`. For `InMemory`, memcpy from
/// `data[slice_start..slice_start+slice_len]`. For `Zero`, memset.
#[cfg(all(target_os = "linux", feature = "ublk"))]
pub struct ReadPlan {
    pub entries: Vec<ChunkPlanEntry>,
}

impl WriteCache<Active> {
    /// Try to pread directly into a caller-provided buffer (zero-alloc fast path).
    ///
    /// Returns `Some(Ok(len))` if all blocks in range are present on local SSD
    /// and the pread succeeded. Returns `None` if any block is not present,
    /// signaling the caller to fall back to the full `read()` path.
    #[cfg_attr(not(all(target_os = "linux", feature = "ublk")), allow(dead_code))]
    #[inline]
    pub fn try_pread_local(&self, offset: u64, len: usize, buf: &mut [u8]) -> Option<Result<usize, CacheError>> {
        let block_size = self.inner.config.block_size as u64;
        let start_block = offset / block_size;
        let end_block = (offset + len as u64 - 1) / block_size;

        // Hold the read lock across both the state check and the pread.
        // This prevents rotate_data_file from swapping the file handle
        // between our check and our read (the swap needs the write lock).
        let df = self.inner.data_file.read();

        // Bail if a flush rotation is in progress — data for some blocks
        // may be in the flushing file, not the active file.
        if self.inner.flushing_active.load(Ordering::Acquire) {
            return None;
        }

        // Only take the fast path for DIRTY blocks. CLEAN blocks may not
        // have data on SSD yet (CAS'd but not pwritten). SYNCING blocks
        // have data in the flushing file, not the active file.
        if !(start_block..=end_block).all(|i| {
            #[allow(clippy::cast_possible_truncation)]
            let idx = i as usize; // usize >= u64 on 64-bit systems
            self.inner.state_map.get(idx)
                == crate::block::block_map::SparseBlockState::DIRTY
        }) {
            return None;
        }

        Some(match df.read_exact_at(&mut buf[..len], offset) {
            Ok(()) => Ok(len),
            Err(e) => Err(CacheError::from(e)),
        })
    }

    /// Read data from local cache only (no S3 fetch).
    ///
    /// Used internally and by sync worker. Caller must ensure blocks are present.
    #[instrument(skip(self), fields(offset = offset, len = len))]
    pub fn read_local(&self, offset: u64, len: usize) -> Result<Bytes, CacheError> {
        if offset + len as u64 > self.inner.config.device_size {
            return Err(CacheError::offset_out_of_bounds(
                offset + len as u64,
                self.inner.config.device_size,
            ));
        }

        if len == 0 {
            return Ok(Bytes::new());
        }

        let mut buf = vec![0u8; len];
        self.inner.data_file.read().read_exact_at(&mut buf, offset)?;

        Ok(Bytes::from(buf))
    }

    /// Read from local cache only (sync, no S3 fetch).
    ///
    /// **WARNING**: Returns zeros for blocks not present locally.
    /// Use the async `read()` for NBD I/O to get proper S3 read-through.
    #[allow(dead_code)] // Used by tests
    #[instrument(skip(self), fields(offset = offset, len = len))]
    pub fn read_local_only(&self, offset: u64, len: usize) -> Result<Bytes, CacheError> {
        self.read_local(offset, len)
    }

    /// Read a single block from local cache.
    /// Handles partial last block correctly when device_size is not a multiple of block_size.
    #[allow(dead_code)] // Used by tests
    pub fn read_local_block(&self, block_num: u64) -> Result<Bytes, CacheError> {
        self.sync_read_local_block(block_num)
            .map(|opt| opt.unwrap_or_else(|| Bytes::from(vec![0u8; self.inner.config.block_size])))
    }

    /// Read a single block for sync worker.
    /// Reads from local disk cache (likely from page cache for recently written blocks).
    ///
    /// For the last block of a device, if device_size is not a multiple of block_size,
    /// this reads only the valid bytes and pads the rest with zeros. This is necessary
    /// because the cache file is sized to device_size, not num_blocks * block_size.
    /// Returns `None` if the block was evicted (SYNCING→NOT_PRESENT) between
    /// the caller's `is_present()` check and this read. The caller should
    /// fall through to the cold (S3) resolution path.
    pub fn sync_read_local_block(&self, block_num: u64) -> Result<Option<Bytes>, CacheError> {
        let block_size = self.inner.config.block_size;
        let device_size = self.inner.config.device_size;
        let offset = block_num * block_size as u64;

        // Calculate how many bytes are valid for this block
        // For most blocks this is block_size, but for the last partial block
        // it may be less (device_size - offset)
        let valid_bytes = if offset >= device_size {
            // Block is entirely beyond device - shouldn't happen but handle gracefully
            return Ok(Some(Bytes::from(vec![0u8; block_size])));
        } else {
            #[allow(clippy::cast_possible_truncation)]
            let bytes = std::cmp::min(block_size as u64, device_size - offset) as usize; // usize >= u64 on 64-bit
            bytes
        };

        let mut buf = vec![0u8; block_size];

        // Hold the data_file read lock across the state check AND the pread.
        // Without this, rotation can interleave:
        //   1. state check → DIRTY (no lock)
        //   2. rotation: write lock, DIRTY→SYNCING, swap files (new empty active)
        //   3. pread from new active → zeros
        // The read lock prevents rotation (which needs write lock) from
        // swapping files between our state check and pread.
        let df = self.inner.data_file.read();

        // Re-check state: the block may have been evicted (SYNCING→NOT_PRESENT)
        // between the caller's is_present() check and now.
        #[allow(clippy::cast_possible_truncation)]
        let state = self.inner.state_map.get(block_num as usize); // usize >= u64 on 64-bit systems
        if state == crate::block::block_map::SparseBlockState::NOT_PRESENT {
            return Ok(None);
        }

        // SYNCING blocks live in the flushing file during flush.
        // The active file is empty (sparse) for those blocks after rotation.
        if state == crate::block::block_map::SparseBlockState::SYNCING {
            let guard = self.inner.flushing_file.lock();
            if let Some(ref ff) = *guard {
                ff.read_exact_at(&mut buf[..valid_bytes], offset)?;
                return Ok(Some(Bytes::from(buf)));
            }
            // Flushing file gone — flush completed between state check and
            // lock acquisition. Block is now NOT_PRESENT (or re-dirtied).
            #[allow(clippy::cast_possible_truncation)]
            let state2 = self.inner.state_map.get(block_num as usize); // usize >= u64 on 64-bit systems
            if state2 == crate::block::block_map::SparseBlockState::NOT_PRESENT {
                return Ok(None);
            }
            // Block was re-dirtied by a concurrent write — data is in active file.
        }

        if valid_bytes == block_size {
            // Full block - read normally
            df.read_exact_at(&mut buf, offset)?;
        } else {
            // Partial block (last block) - read only valid bytes, rest stays zero
            df.read_exact_at(&mut buf[..valid_bytes], offset)?;
        }
        Ok(Some(Bytes::from(buf)))
    }

    /// Under-gate hot-path check: is every block in `[start_block,
    /// end_block]` currently DIRTY, with no flush rotation in progress?
    /// Mirrors the inline check at the top of `resolve_read_plan` but
    /// exposes it so the ZC dispatch can test eligibility WHILE holding
    /// the rotation gate (without taking the gate, the observation can
    /// be invalidated by a concurrent flush before the I/O reaches the
    /// kernel — caught by the soak test).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub fn zc_all_dirty(&self, start_block: u64, end_block: u64) -> bool {
        if self.inner.flushing_active.load(Ordering::Acquire) {
            return false;
        }
        (start_block..=end_block).all(|b| {
            #[allow(clippy::cast_possible_truncation)]
            let idx = b as usize;
            self.inner.state_map.get(idx)
                == crate::block::block_map::SparseBlockState::DIRTY
        })
    }

    /// Build a read plan for the ublk zero-copy path.
    ///
    /// Same resolution order as `read`, but instead of copying data into a
    /// `Bytes` buffer, returns a plan describing where each chunk's data lives.
    /// The caller (io_task_zc) uses the plan to issue io_uring ops for `LocalSsd`
    /// chunks and memcpy for `InMemory` chunks, writing directly into the
    /// kernel-mapped bio pages.
    ///
    /// The cold path (S3 fetch) is boxed to keep the hot-path future small.
    /// This matters because 128 per-tag io_task_zc futures share L1 cache.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn resolve_read_plan(
        &self,
        offset: u64,
        len: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: &super::super::metrics::ExportMetrics,
    ) -> Result<ReadPlan, CacheError> {
        if offset + len as u64 > self.inner.config.device_size {
            return Err(CacheError::offset_out_of_bounds(
                offset + len as u64,
                self.inner.config.device_size,
            ));
        }

        if len == 0 {
            return Ok(ReadPlan {
                entries: Vec::new(),
            });
        }

        let chunk_size = self.inner.config.block_size as u64;
        let start_chunk = offset / chunk_size;
        let end_chunk = (offset + len as u64 - 1) / chunk_size;

        // No hot-path branch here. The ZC dispatcher
        // (ublk/device.rs::try_zc_read_hot_path) handles the all-DIRTY
        // → LocalSsd case under the rotation gate. Emitting LocalSsd
        // entries from here would be unsafe — without the gate held by
        // the caller, the `file_offset` pointers can be invalidated by a
        // flush rotation between plan return and SQE submission, causing
        // READ_FIXED to read sparse zeros from a post-rotation active
        // file (soak-test-caught corruption). This path now exclusively
        // produces `InMemory(data)` / `Zero` plan entries — the dispatch
        // path pwrites those into the cache file under the gate and then
        // issues READ_FIXED from the same fd, which is race-free because
        // the data is owned by the userspace `Bytes` until pwrite.
        //
        // Box to keep the parent future small — locate_block /
        // fetch_coalesced have deep async call trees that inflate the
        // state machine.
        let cold = || self.resolve_read_plan_cold(
            offset, len, start_chunk, end_chunk, clean_cache,
            pack_index_cache, volume_manifest, content_store, metrics,
        );
        match Box::pin(cold()).await {
            Err(e) if e.is_damaged_block() => Box::pin(cold()).await,
            plan => plan,
        }
    }

    /// Cold path for resolve_read_plan: locate blocks and fetch from S3.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[allow(clippy::too_many_arguments)]
    async fn resolve_read_plan_cold(
        &self,
        offset: u64,
        len: usize,
        start_chunk: u64,
        end_chunk: u64,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: &super::super::metrics::ExportMetrics,
    ) -> Result<ReadPlan, CacheError> {
        let chunk_size = self.inner.config.block_size as u64;
        #[allow(clippy::cast_possible_truncation)]
        let num_chunks = (end_chunk - start_chunk + 1) as usize; // usize >= u64 on 64-bit systems

        // Locate all blocks concurrently, then coalesce S3 fetches.
        // All local reads go through pread (via locate_block → sync_read_local_block)
        // which uses the RwLock'd data_file — always the correct fd after rotation.
        let locate_futures: Vec<_> = (start_chunk..=end_chunk)
            .map(|block_idx| {
                async move {
                    let loc = self.locate_block(
                        block_idx as usize,
                        clean_cache,
                        pack_index_cache,
                        volume_manifest,
                        content_store,
                        Some(metrics),
                    ).await?;
                    Ok::<_, CacheError>((block_idx, loc))
                }
            })
            .collect();
        let located = futures::future::try_join_all(locate_futures).await?;

        // Partition into sources and NeedsFetch entries
        let mut sources: HashMap<usize, ChunkSource> = HashMap::new();
        let mut fetch_entries = Vec::new();

        for (i, (_block_idx, location)) in located.into_iter().enumerate() {
            match location {
                BlockLocation::Local(data) => {
                    if data.iter().all(|&b| b == 0) {
                        sources.insert(i, ChunkSource::Zero);
                    } else {
                        sources.insert(i, ChunkSource::InMemory(data));
                    }
                }
                BlockLocation::Cached(data) => {
                    if data.iter().all(|&b| b == 0) {
                        sources.insert(i, ChunkSource::Zero);
                    } else {
                        sources.insert(i, ChunkSource::InMemory(data));
                    }
                }
                BlockLocation::Zero => {
                    sources.insert(i, ChunkSource::Zero);
                }
                BlockLocation::NeedsFetch {
                    pack_id,
                    chunk_idx,
                    expected_hash,
                    pack_offset,
                    comp_length,
                } => {
                    fetch_entries.push((i, pack_id, chunk_idx, expected_hash, pack_offset, comp_length));
                }
            }
        }

        // Cold fetch via the shared pack-window prefetch (+ per-block fallback):
        // one range GET per touched pack covers the scattered working set. Same
        // helper used by `read()` and `resolve_block` so every cold path — ZC and
        // user_copy, single- and multi-block — gets identical, tested behavior.
        if !fetch_entries.is_empty() {
            let fetched = Self::fetch_with_window(
                &fetch_entries,
                content_store,
                clean_cache,
                pack_index_cache,
                Some(metrics),
                self.inner.readahead_window_bytes.load(Ordering::Relaxed),
            )
            .await?;
            for (i, data) in fetched {
                if data.iter().all(|&b| b == 0) {
                    sources.insert(i, ChunkSource::Zero);
                } else {
                    sources.insert(i, ChunkSource::InMemory(data));
                }
            }
        }

        // Build plan entries in order
        let mut entries = Vec::with_capacity(num_chunks);
        for i in 0..num_chunks {
            let source = sources.remove(&i).ok_or_else(|| {
                CacheError::DecompressFailed("missing block in coalesced read plan".to_string())
            })?;
            let block_idx = start_chunk + i as u64;
            let chunk_start_byte = block_idx * chunk_size;

            let slice_start = if block_idx == start_chunk {
                (offset - chunk_start_byte) as usize
            } else {
                0
            };
            let slice_end = if block_idx == end_chunk {
                let end_byte = offset + len as u64;
                #[allow(clippy::cast_possible_truncation)]
                let relative_end = (end_byte - chunk_start_byte) as usize; // usize >= u64 on 64-bit systems
                std::cmp::min(relative_end, self.inner.config.block_size)
            } else {
                self.inner.config.block_size
            };

            entries.push(ChunkPlanEntry {
                source,
                block_start: chunk_start_byte,
                slice_start,
                slice_len: slice_end - slice_start,
            });
        }

        Ok(ReadPlan { entries })
    }

    /// Read via VolumeManifest → PackIndexCache → clean_cache → S3.
    ///
    /// A block that fails its hash has dropped its pack's cached index (`fetch_with_window`): the read is made once more, index and all, then
    /// fails.
    ///
    /// Chunks are resolved concurrently — a multi-block read that spans multiple
    /// chunks fetches them in parallel.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip(self, clean_cache, pack_index_cache, volume_manifest, content_store, metrics), fields(offset = offset, len = len))]
    pub async fn read(
        &self,
        offset: u64,
        len: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: &super::super::metrics::ExportMetrics,
    ) -> Result<Bytes, CacheError> {
        let once = || self.read_once(offset, len, clean_cache, pack_index_cache, volume_manifest, content_store, metrics);
        match once().await {
            Err(e) if e.is_damaged_block() => once().await,
            read => read,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_once(
        &self,
        offset: u64,
        len: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: &super::super::metrics::ExportMetrics,
    ) -> Result<Bytes, CacheError> {
        if offset + len as u64 > self.inner.config.device_size {
            return Err(CacheError::offset_out_of_bounds(
                offset + len as u64,
                self.inner.config.device_size,
            ));
        }

        if len == 0 {
            return Ok(Bytes::new());
        }

        let block_size = self.inner.config.block_size as u64;
        let start_block = offset / block_size;
        let end_block = (offset + len as u64 - 1) / block_size;
        let num_blocks = (end_block - start_block + 1) as usize;

        // Fast path: all blocks present on local SSD, no SYNCING blocks
        // → single pread of exact bytes.
        //
        // Hold the read lock across check + pread so rotate_data_file
        // can't swap the file handle between them (swap needs write lock).
        {
            let df = self.inner.data_file.read();
            // Fast path only for DIRTY blocks — guaranteed to have data on SSD.
            // CLEAN: CAS'd but may not have data yet (sparse zeros).
            // SYNCING: data in flushing file, not active file.
            // NOT_PRESENT: needs S3 fetch.
            let can_fast_path = !self.inner.flushing_active.load(Ordering::Acquire)
                && (start_block..=end_block).all(|i| {
                    self.inner.state_map.get(i as usize)
                        == crate::block::block_map::SparseBlockState::DIRTY
                });

            if can_fast_path {
                let mut buf = vec![0u8; len];
                df.read_exact_at(&mut buf, offset)?;
                return Ok(Bytes::from(buf));
            }
        }

        // Single block fast path
        if num_blocks == 1 {
            #[allow(clippy::cast_possible_truncation)]
            let start_block_idx = start_block as usize; // usize >= u64 on 64-bit systems
            let block_data = self
                .resolve_block_once(
                    start_block_idx,
                    clean_cache,
                    pack_index_cache,
                    volume_manifest,
                    content_store,
                    Some(metrics),
                    self.inner.readahead_window_bytes.load(Ordering::Relaxed),
                )
                .await?;
            let block_start_byte = start_block * block_size;
            #[allow(clippy::cast_possible_truncation)]
            let slice_start = (offset - block_start_byte) as usize; // usize >= u64 on 64-bit systems
            let slice_end = slice_start + len;
            return Ok(block_data.slice(slice_start..std::cmp::min(slice_end, block_data.len())));
        }

        // Multi-block: locate + coalesce S3 fetches
        let locate_futures: Vec<_> = (start_block..=end_block)
            .map(|block_idx| {
                self.locate_block(
                    block_idx as usize,
                    clean_cache,
                    pack_index_cache,
                    volume_manifest,
                    content_store,
                    Some(metrics),
                )
            })
            .collect();
        let locations = futures::future::try_join_all(locate_futures).await?;

        let mut resolved_blocks: Vec<Option<Bytes>> = vec![None; num_blocks];
        let mut fetch_entries = Vec::new();

        for (i, location) in locations.into_iter().enumerate() {
            match location {
                BlockLocation::Local(data) | BlockLocation::Cached(data) => {
                    resolved_blocks[i] = Some(data);
                }
                BlockLocation::Zero => {
                    resolved_blocks[i] = Some(self.inner.zero_block_bytes.clone());
                }
                BlockLocation::NeedsFetch {
                    pack_id,
                    chunk_idx,
                    expected_hash,
                    pack_offset,
                    comp_length,
                } => {
                    fetch_entries.push((i, pack_id, chunk_idx, expected_hash, pack_offset, comp_length));
                }
            }
        }

        if !fetch_entries.is_empty() {
            let fetched = Self::fetch_with_window(
                &fetch_entries,
                content_store,
                clean_cache,
                pack_index_cache,
                Some(metrics),
                self.inner.readahead_window_bytes.load(Ordering::Relaxed),
            )
            .await?;
            for (i, data) in fetched {
                resolved_blocks[i] = Some(data);
            }
        }

        let block_data_vec: Vec<Bytes> = {
            let mut vec = Vec::with_capacity(num_blocks);
            for (i, slot) in resolved_blocks.into_iter().enumerate() {
                let data = slot.ok_or_else(|| {
                    CacheError::DecompressFailed(format!("missing block {} in coalesced read", i))
                })?;
                vec.push(data);
            }
            vec
        };

        // Assemble result in block order
        let mut result = Vec::with_capacity(len);
        for (i, block_data) in block_data_vec.iter().enumerate() {
            let block_idx = start_block + i as u64;
            let block_start_byte = block_idx * block_size;
            let slice_start = if block_idx == start_block {
                (offset - block_start_byte) as usize
            } else {
                0
            };
            let slice_end = if block_idx == end_block {
                let end_byte = offset + len as u64;
                let relative_end = (end_byte - block_start_byte) as usize;
                std::cmp::min(relative_end, block_data.len())
            } else {
                block_data.len()
            };
            result.extend_from_slice(&block_data[slice_start..slice_end]);
        }

        debug!(blocks = num_blocks, "read complete");
        Ok(Bytes::from(result))
    }

    /// Locate where a block lives without fetching from S3.
    ///
    /// Resolution order:
    /// 1. is_present → Local (pread from SSD)
    /// 2. VolumeManifest → PackIndexCache → clean_cache → Cached
    /// 3. PackIndexCache miss → parallel prefetch ALL pack indices for chunk
    /// 4. Block found → NeedsFetch (S3 coordinates)
    /// 5. Block not in any pack → Zero
    async fn locate_block(
        &self,
        block_index: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: Option<&super::super::metrics::ExportMetrics>,
    ) -> Result<BlockLocation, CacheError> {
        // Hot path: block has data on local SSD (DIRTY or SYNCING).
        //
        // CLEAN blocks are excluded: CLEAN means another writer CAS'd
        // (NOT_PRESENT→CLEAN) but may not have pwritten data yet. The
        // SSD file is still sparse zeros for that block. Reading it would
        // return zeros instead of the real S3 data, causing backfill loss.
        //
        // sync_read_local_block returns None if the block was evicted
        // (SYNCING→NOT_PRESENT) between our state check and the actual
        // read — in that case, fall through to the cold path.
        {
            let state = self.inner.state_map.get(block_index);

            #[cfg(feature = "test-utils")]
            {
                let sp = self.inner.read_sync.lock().clone();
                if let Some(sp) = sp {
                    sp.gate(
                        super::inner::ReadStep::AfterStateCheck,
                        block_index,
                        state,
                    ).await;
                }
            }

            // The decision is `read_locate::local_candidate`: only a DIRTY or SYNCING block may be read from the local file; a block this node
            // does not hold (NOT_PRESENT, as on every block of a fresh attach) falls through to the store.
            if read_locate::local_candidate(state)
                && let Some(data) = self.sync_read_local_block(block_index as u64)?
            {
                return Ok(BlockLocation::Local(data));
            }
        }

        // Cold path: resolve via VolumeManifest → PackIndexCache
        let (chunk_idx, block_offset, pack_ids) = {
            let vm = volume_manifest.read();
            let ci = vm.chunk_idx_for_block(block_index as u64);
            let bo = vm.block_offset_in_chunk(block_index as u64);
            let pids = vm
                .chunk_pack_ids(ci)
                .map(|ids| ids.to_vec())
                .unwrap_or_default();
            (ci, bo, pids)
        };

        if pack_ids.is_empty() {
            return Ok(BlockLocation::Zero);
        }

        // Iterate packs newest-first (last element = newest).
        // Critical: once we encounter an uncached pack we must NOT resolve from
        // older cached packs — the uncached pack might contain a newer version of
        // the block. We stop the first-pass search and fall through to the fetch
        // path which will load all uncached packs and re-resolve in order.
        let mut resolved = None;
        let mut uncached_packs: Vec<PackRef> = Vec::new();

        for &pack_id in pack_ids.iter().rev() {
            if !uncached_packs.is_empty() {
                // Already have uncached newer packs — collect remaining uncached
                // but don't resolve from older cached entries.
                if pack_index_cache.get_entries(pack_id).await.is_none() {
                    uncached_packs.push(pack_id);
                }
                continue;
            }
            // Use get_entries + linear scan instead of lookup_block to avoid
            // a race where foyer's async insertion hasn't committed for
            // lookup_block's .get() but has for get_entries' .get(). Both
            // call the same foyer .get(), but the timing can differ.
            match pack_index_cache.get_entries(pack_id).await {
                Some(entries) => {
                    if let Some(e) = entries.iter().find(|e| e.chunk_offset == block_offset) {
                        resolved = Some((pack_id, e.hash, e.offset, e.comp_length));
                        break;
                    }
                    // Pack cached but block not in it — try older packs.
                }
                None => {
                    uncached_packs.push(pack_id);
                }
            }
        }

        // On cache miss: parallel prefetch ALL uncached pack indices for this chunk
        if !uncached_packs.is_empty() {
            for &pack_id in &pack_ids {
                if !uncached_packs.contains(&pack_id)
                    && pack_index_cache.get_entries(pack_id).await.is_none()
                {
                    uncached_packs.push(pack_id);
                }
            }

            let mut fetch_futures = Vec::new();
            for &pack_id in &uncached_packs {
                let cs = content_store;
                let ci = chunk_idx;
                let pid = pack_id;
                fetch_futures.push(async move {
                    let result = cs.get_pack_index(ci, pid).await;
                    (pid, result)
                });
            }

            let results = futures::future::join_all(fetch_futures).await;
            let mut last_fetch_error = None;
            let mut failed_pack_ids: Vec<PackRef> = Vec::new();
            for (pid, result) in results {
                match result {
                    Ok(entries) => {
                        pack_index_cache.insert_entries(pid, &entries);
                    }
                    Err(e) => {
                        warn!(
                            chunk_idx, pack_id = %pid,
                            error = %e,
                            "failed to fetch pack index from S3"
                        );
                        failed_pack_ids.push(pid);
                        last_fetch_error = Some(e);
                    }
                }
            }

            // Re-resolve newest-first using get_entries (not lookup_block)
            // to avoid the foyer async insertion race. If we encounter a
            // failed pack before finding a resolution, we must error — that
            // pack might contain a newer version of the block, and returning
            // older data would be a silent consistency violation.
            for &pack_id in pack_ids.iter().rev() {
                if failed_pack_ids.contains(&pack_id)
                    && let Some(e) = last_fetch_error
                {
                    return Err(e.into());
                }
                if let Some(entries) = pack_index_cache.get_entries(pack_id).await
                    && let Some(e) = entries.iter().find(|e| e.chunk_offset == block_offset)
                {
                    resolved = Some((pack_id, e.hash, e.offset, e.comp_length));
                    break;
                }
            }

            if resolved.is_none() && let Some(e) = last_fetch_error {
                return Err(e.into());
            }
        }

        // The index walk is over. Where the block comes from is `read_locate::cold_location`'s decision, the one exit to zeros on this path: no
        // pack names the block (`resolved` is None), or the pack that does names a zero tombstone (comp_length == 0: the entry overrides older
        // non-zero entries via "newest wins", and there is no compressed data to fetch). A block the index names with data is the clean cache's
        // copy of its hash or a fetch from the store.
        let named = resolved.is_some();
        let comp = resolved.map_or(0, |(_, _, _, c)| c);
        let cached_data = match resolved {
            Some((_, hash, _, c)) if c != 0 => super::super::cache::verified_hit(clean_cache, &hash).await,
            _ => None,
        };
        match read_locate::cold_location(named, comp, cached_data.is_some()) {
            read_locate::Cold::Cached => {
                if let Some(m) = metrics {
                    m.record_cache_hit();
                }
                return Ok(BlockLocation::Cached(cached_data.expect("cold_location: Cached means the cache holds it")));
            }
            read_locate::Cold::Zero => return Ok(BlockLocation::Zero),
            read_locate::Cold::Fetch => {}
        }
        let Some((pack_id, expected_hash, pack_offset, comp_length)) = resolved else {
            return Err(CacheError::DecompressFailed("cold_location: Fetch means the index names the block".into()));
        };

        if let Some(m) = metrics {
            m.record_cache_miss();
        }

        Ok(BlockLocation::NeedsFetch {
            pack_id,
            chunk_idx,
            expected_hash,
            pack_offset,
            comp_length,
        })
    }

    /// Resolve a single block through the full tier hierarchy (single-block path).
    ///
    /// Calls `locate_block`, then fetches from S3 if needed.
    /// Resolve a block through the full tier hierarchy (local → cache → S3).
    ///
    /// Public wrapper used by the handler for backfill-on-write: when a
    /// sub-block write targets a NOT_PRESENT block, the handler fetches
    /// the complete block via this method, overlays the sub-block data,
    /// and writes the full block to avoid sparse holes.
    ///
    /// The fetch takes the block's materialization claim and is the claim's next kernel step (`MaterializationClaim::advance`,
    /// `glidefs_kernels::preimage::mat_step`: claim, then fetch, then land; red under `mut_x9_fetch_before_claim`): a pre-image is fetched only
    /// under the claim that pins the block, so it cannot go stale before it lands.
    pub async fn resolve_block_for_backfill(
        &self,
        claim: &super::flush::MaterializationClaim<'_>,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: Option<&super::super::metrics::ExportMetrics>,
    ) -> Result<Bytes, CacheError> {
        claim.advance(glidefs_kernels::preimage::MEv::Fetch)?;
        self.resolve_block(claim.block_idx(), clean_cache, pack_index_cache, volume_manifest, content_store, metrics).await
    }

    /// Test-only: resolve a block with no claim, to probe what a read of a CLEAN or DIRTY block returns.
    #[cfg(feature = "test-utils")]
    pub async fn resolve_block_unclaimed(
        &self,
        block_index: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: Option<&super::super::metrics::ExportMetrics>,
    ) -> Result<Bytes, CacheError> {
        self.resolve_block(block_index, clean_cache, pack_index_cache, volume_manifest, content_store, metrics).await
    }

    async fn resolve_block(
        &self,
        block_index: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: Option<&super::super::metrics::ExportMetrics>,
    ) -> Result<Bytes, CacheError> {
        self.resolve_block_windowed(
            block_index,
            clean_cache,
            pack_index_cache,
            volume_manifest,
            content_store,
            metrics,
            self.inner.readahead_window_bytes.load(Ordering::Relaxed),
        )
        .await
    }

    /// `resolve_block` with an explicit cold-fetch `window`. `window == 0` fetches
    /// EXACTLY the requested block (no pack-window over-fetch) — used by the
    /// precise boot warm; the guest read paths pass the configured readahead
    /// window so this never changes their behavior.
    #[allow(clippy::too_many_arguments)] // mirrors the read-path resolver's deps
    async fn resolve_block_windowed(
        &self,
        block_index: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: Option<&super::super::metrics::ExportMetrics>,
        window: u32,
    ) -> Result<Bytes, CacheError> {
        let once = || self.resolve_block_once(block_index, clean_cache, pack_index_cache, volume_manifest, content_store, metrics, window);
        match once().await {
            Err(e) if e.is_damaged_block() => once().await,
            block => block,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn resolve_block_once(
        &self,
        block_index: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: Option<&super::super::metrics::ExportMetrics>,
        window: u32,
    ) -> Result<Bytes, CacheError> {
        let location = self
            .locate_block(
                block_index,
                clean_cache,
                pack_index_cache,
                volume_manifest,
                content_store,
                metrics,
            )
            .await?;

        match location {
            BlockLocation::Local(data) => Ok(data),
            BlockLocation::Cached(data) => Ok(data),
            BlockLocation::Zero => Ok(self.inner.zero_block_bytes.clone()),
            BlockLocation::NeedsFetch {
                pack_id,
                chunk_idx,
                expected_hash,
                pack_offset,
                comp_length,
            } => {
                let mut fetched = Self::fetch_with_window(
                    &[(0, pack_id, chunk_idx, expected_hash, pack_offset, comp_length)],
                    content_store,
                    clean_cache,
                    pack_index_cache,
                    metrics,
                    window,
                )
                .await?;
                // fetch_with_window always returns the requested block or errors
                // (every leftover goes through fetch_coalesced, which is
                // complete-or-Err). A missing entry would be a logic bug — fail
                // loud (the kernel retries the I/O) rather than silently serving
                // zeros, which a guest reads as data corruption.
                fetched.remove(&0).ok_or_else(|| {
                    CacheError::DecompressFailed(format!(
                        "resolve_block: fetch returned no data for block {block_index}"
                    ))
                })
            }
        }
    }

    /// Cold-miss fetch with pack-window prefetch — the single implementation
    /// shared by EVERY cold read path (single-block `resolve_block`, multi-block
    /// `read()`, and the zero-copy `resolve_read_plan_cold`). This is the fix for
    /// serial S3 round-trips on cold start: a boot faults hundreds of scattered
    /// 128 KiB blocks one at a time, and at ~50 ms/GET that serializes into
    /// seconds. But the S3 pack is dense and POSITIONAL (blocks sorted by
    /// `chunk_offset`, stored back-to-back) and a boot's working set is clustered
    /// within it. So for each pack a miss touches we pull a large CONTIGUOUS
    /// WINDOW (anchored at the lowest requested offset) in ONE range GET and cache
    /// every block in it; the following scattered faults then hit cache. Returns
    /// the requested blocks keyed by caller index. Bounded over-fetch = the
    /// window. Falls back to per-block coalesced fetch for packs with no cached
    /// index, a ≤1-block window (nothing to amortize), a transient GET error, or
    /// a request landing past the window.
    ///
    /// `entries`: `(caller_index, pack_id, chunk_idx, expected_hash, pack_offset, comp_length)`.
    async fn fetch_with_window(
        entries: &[(usize, PackRef, u32, crate::block::block_map::Blake3Hash, u32, u32)],
        content_store: &ContentStore,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        metrics: Option<&super::super::metrics::ExportMetrics>,
        window: u32,
    ) -> Result<HashMap<usize, Bytes>, CacheError> {
        use crate::block::block_map::{blake3_128, decompress_block, Blake3Hash};
        // Pack bytes pulled per cold-miss GET. Production default is
        // `DEFAULT_READAHEAD_WINDOW_BYTES` (32 MiB); the boot-set replay harness
        // sweeps it via `WriteCache::set_readahead_window_bytes`. `window == 0`
        // yields an empty in-window set → every request falls through to the
        // per-block coalesced fetch (pure demand, no speculative over-fetch).

        let mut out: HashMap<usize, Bytes> = HashMap::new();
        // (index, pack_id, chunk_idx, hash, offset, comp_len) for per-block fallback.
        let mut leftover: Vec<(usize, PackRef, u32, Blake3Hash, u32, u32)> = Vec::new();

        // Group misses by pack.
        let mut by_pack: HashMap<(u32, PackRef), Vec<(usize, Blake3Hash, u32, u32)>> = HashMap::new();
        for &(i, pack_id, chunk_idx, hash, pack_offset, comp_length) in entries {
            by_pack
                .entry((chunk_idx, pack_id))
                .or_default()
                .push((i, hash, pack_offset, comp_length));
        }

        for ((chunk_idx, pack_id), reqs) in by_pack {
            let idx_entries = match pack_index_cache.get_entries(pack_id).await {
                Some(e) if !e.is_empty() => e,
                _ => {
                    for &(i, h, off, cl) in &reqs {
                        leftover.push((i, pack_id, chunk_idx, h, off, cl));
                    }
                    continue;
                }
            };
            let win_start = reqs.iter().map(|t| t.2).min().unwrap_or(0);
            let win_end = win_start.saturating_add(window);
            let mut in_win: Vec<&crate::block::pack::PackIndexEntry> = idx_entries
                .iter()
                .filter(|e| e.offset >= win_start && e.offset < win_end)
                .collect();
            if in_win.len() <= 1 {
                for &(i, h, off, cl) in &reqs {
                    leftover.push((i, pack_id, chunk_idx, h, off, cl));
                }
                continue;
            }
            in_win.sort_by_key(|e| e.offset);
            let range_start = in_win.first().unwrap().offset;
            let last = in_win.last().unwrap();
            let range_len = last.offset + last.comp_length - range_start;

            let pack_bytes = match content_store
                .get_chunk_block(chunk_idx, pack_id, range_start, range_len)
                .await
            {
                Ok(b) => b,
                Err(_) => {
                    for &(i, h, off, cl) in &reqs {
                        leftover.push((i, pack_id, chunk_idx, h, off, cl));
                    }
                    continue;
                }
            };
            if let Some(m) = metrics {
                m.record_s3_read(pack_bytes.len() as u64);
            }

            let want: HashMap<Blake3Hash, usize> = reqs.iter().map(|t| (t.1, t.0)).collect();
            let mut satisfied: std::collections::HashSet<usize> = std::collections::HashSet::new();
            for e in in_win {
                let s = (e.offset - range_start) as usize;
                let end = s + e.comp_length as usize;
                if end > pack_bytes.len() {
                    continue;
                }
                let decomp = match decompress_block(&pack_bytes.slice(s..end)) {
                    Ok(d) => d,
                    Err(_) => continue,
                };
                if blake3_128(&decomp) != e.hash {
                    continue;
                }
                let data = Bytes::from(decomp);
                clean_cache.insert(e.hash, data.clone());
                if let Some(&i) = want.get(&e.hash) {
                    out.insert(i, data);
                    satisfied.insert(i);
                }
            }
            // Any requested block the window didn't cover → per-block fallback.
            for &(i, h, off, cl) in &reqs {
                if !satisfied.contains(&i) {
                    leftover.push((i, pack_id, chunk_idx, h, off, cl));
                }
            }
        }

        if !leftover.is_empty() {
            let fetched = Self::fetch_coalesced(&leftover, content_store, clean_cache, metrics)
                .await
                .inspect_err(|e| {
                    if e.is_damaged_block() {
                        crate::block::pack::DAMAGED_BLOCK.fetch_add(1, Ordering::Relaxed);
                        tracing::error!(error = %e, packs = ?leftover.iter().map(|l| l.1.to_string()).collect::<Vec<_>>(), "a stored block is damaged");
                        for l in &leftover {
                            pack_index_cache.remove(l.1);
                        }
                    }
                })?;
            for (i, data) in fetched {
                out.insert(i, data);
            }
        }
        Ok(out)
    }

    /// Fetch, decompress, verify, and cache a single block from S3.
    #[allow(clippy::too_many_arguments)]
    async fn fetch_single_block(
        content_store: &ContentStore,
        clean_cache: &dyn BlockCache,
        metrics: Option<&super::super::metrics::ExportMetrics>,
        chunk_idx: u32,
        pack_id: PackRef,
        expected_hash: crate::block::block_map::Blake3Hash,
        pack_offset: u32,
        comp_length: u32,
    ) -> Result<Bytes, CacheError> {
        use crate::block::block_map::{blake3_128, decompress_block};

        let fetch_start = std::time::Instant::now();
        let compressed = match content_store
            .get_chunk_block(chunk_idx, pack_id, pack_offset, comp_length)
            .await
        {
            Ok(data) => data,
            Err(e) => {
                if let Some(m) = metrics {
                    m.record_s3_get_error();
                }
                return Err(e.into());
            }
        };

        let decompressed = decompress_block(&compressed)
            .map_err(|e| CacheError::DecompressFailed(e.to_string()))?;

        let actual_hash = blake3_128(&decompressed);
        if actual_hash != expected_hash {
            return Err(CacheError::HashMismatch {
                expected: format!("{:?}", expected_hash),
                actual: format!("{:?}", actual_hash),
            });
        }

        if let Some(m) = metrics {
            m.record_s3_read(compressed.len() as u64);
            m.record_s3_fetch_latency(fetch_start.elapsed());
        }

        let data = Bytes::from(decompressed);
        clean_cache.insert(expected_hash, data.clone());
        Ok(data)
    }

    /// Fetch multiple blocks from S3 with coalesced range requests.
    ///
    /// Groups blocks by (chunk_idx, pack_id), fetches each group as a single
    /// S3 range request covering all blocks in the group, then splits, decompresses,
    /// verifies, and caches each block individually.
    ///
    /// `entries`: Vec of (original_index, NeedsFetch fields)
    async fn fetch_coalesced(
        entries: &[(usize, PackRef, u32, crate::block::block_map::Blake3Hash, u32, u32)],
        content_store: &ContentStore,
        clean_cache: &dyn BlockCache,
        metrics: Option<&super::super::metrics::ExportMetrics>,
    ) -> Result<HashMap<usize, Bytes>, CacheError> {
        use crate::block::block_map::{blake3_128, decompress_block};

        if entries.is_empty() {
            return Ok(HashMap::new());
        }

        // Group by (chunk_idx, pack_id)
        type FetchGroup = Vec<(usize, crate::block::block_map::Blake3Hash, u32, u32)>;
        let mut groups: HashMap<(u32, PackRef), FetchGroup> = HashMap::new();
        for &(idx, pack_id, chunk_idx, hash, offset, comp_len) in entries {
            groups
                .entry((chunk_idx, pack_id))
                .or_default()
                .push((idx, hash, offset, comp_len));
        }

        // Fetch each group (potentially in parallel).
        //
        // Within each group, blocks are coalesced into a single range request
        // when they are densely packed. Sparse groups (gap > data) are fetched
        // individually to avoid wasting bandwidth.
        let mut group_futures = Vec::new();
        for ((chunk_idx, pack_id), mut blocks) in groups {
            let cs = content_store;
            let cc = clean_cache;
            group_futures.push(async move {
                // Sort by pack_offset for contiguous range
                blocks.sort_by_key(|&(_, _, offset, _)| offset);

                // Determine fetch strategy based on block density.
                let range_start = blocks.first().unwrap().2;
                let last = blocks.last().unwrap();
                let range_end = last.2 + last.3;
                let span = u64::from(range_end - range_start);
                let total_data: u64 = blocks.iter().map(|&(_, _, _, cl)| u64::from(cl)).sum();
                let gap = span - total_data;

                // Sparse or single block — fetch each block individually.
                if blocks.len() == 1 || gap > total_data {
                    let mut results: Vec<(usize, Bytes)> =
                        Vec::with_capacity(blocks.len());
                    for (idx, expected_hash, offset, comp_len) in blocks {
                        let fetch_start = std::time::Instant::now();
                        let compressed = match cs
                            .get_chunk_block(chunk_idx, pack_id, offset, comp_len)
                            .await
                        {
                            Ok(data) => data,
                            Err(e) => {
                                if let Some(m) = metrics {
                                    m.record_s3_get_error();
                                }
                                return Err(CacheError::from(e));
                            }
                        };
                        if let Some(m) = metrics {
                            m.record_s3_read(compressed.len() as u64);
                            m.record_s3_fetch_latency(fetch_start.elapsed());
                        }
                        let decompressed = decompress_block(&compressed)
                            .map_err(|e| CacheError::DecompressFailed(e.to_string()))?;
                        let actual_hash = blake3_128(&decompressed);
                        if actual_hash != expected_hash {
                            return Err(CacheError::HashMismatch {
                                expected: format!("{:?}", expected_hash),
                                actual: format!("{:?}", actual_hash),
                            });
                        }
                        let data = Bytes::from(decompressed);
                        cc.insert(expected_hash, data.clone());
                        results.push((idx, data));
                    }
                    return Ok(results);
                }

                // Dense — coalesce into a single range request.
                let range_len = range_end - range_start;

                let fetch_start = std::time::Instant::now();
                let coalesced = match cs
                    .get_chunk_block(chunk_idx, pack_id, range_start, range_len)
                    .await
                {
                    Ok(data) => data,
                    Err(e) => {
                        if let Some(m) = metrics {
                            m.record_s3_get_error();
                        }
                        return Err(CacheError::from(e));
                    }
                };

                if let Some(m) = metrics {
                    m.record_s3_read(coalesced.len() as u64);
                    m.record_s3_fetch_latency(fetch_start.elapsed());
                }

                // Split coalesced response into individual blocks
                let mut results: Vec<(usize, Bytes)> = Vec::with_capacity(blocks.len());
                for (idx, expected_hash, offset, comp_len) in blocks {
                    let local_start = (offset - range_start) as usize;
                    let local_end = local_start + comp_len as usize;
                    if local_end > coalesced.len() {
                        return Err(CacheError::DecompressFailed(format!("pack {pack_id}: short reply for the block at {offset}")));
                    }
                    let compressed = coalesced.slice(local_start..local_end);

                    let decompressed = decompress_block(&compressed)
                        .map_err(|e| CacheError::DecompressFailed(e.to_string()))?;

                    let actual_hash = blake3_128(&decompressed);
                    if actual_hash != expected_hash {
                        return Err(CacheError::HashMismatch {
                            expected: format!("{:?}", expected_hash),
                            actual: format!("{:?}", actual_hash),
                        });
                    }

                    let data = Bytes::from(decompressed);
                    cc.insert(expected_hash, data.clone());
                    results.push((idx, data));
                }
                Ok(results)
            });
        }

        let group_results = futures::future::try_join_all(group_futures).await?;
        let mut map = HashMap::new();
        for results in group_results {
            for (idx, data) in results {
                map.insert(idx, data);
            }
        }
        Ok(map)
    }

    /// Warm the PackIndexCache for a chunk (readahead/prefetch).
    ///
    /// Fetches all pack indices for the given chunk in parallel and inserts them
    /// into the PackIndexCache. This is a best-effort background operation —
    /// errors are logged and the result ignored by callers.
    pub async fn prefetch_chunk(
        &self,
        chunk_idx: u32,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
    ) -> Result<(), CacheError> {
        let pack_ids: Vec<crate::block::pack_ref::PackRef> = {
            let vm = volume_manifest.read();
            vm.chunk_pack_ids(chunk_idx)
                .map(|ids| ids.to_vec())
                .unwrap_or_default()
        };

        if pack_ids.is_empty() {
            return Ok(());
        }

        let futures: Vec<_> = pack_ids
            .into_iter()
            .map(|pack_id| async move {
                if pack_index_cache.get_entries(pack_id).await.is_some() {
                    return; // already in cache
                }
                match content_store.get_pack_index(chunk_idx, pack_id).await {
                    Ok(entries) => pack_index_cache.insert_entries(pack_id, &entries),
                    Err(e) => warn!(chunk_idx, %pack_id, error = %e, "prefetch pack index failed"),
                }
            })
            .collect();

        futures::future::join_all(futures).await;
        Ok(())
    }

    /// Batch warm the PackIndexCache for the given chunk indices (boot index
    /// prefetch). Callers pass the manifest's REAL chunk indices.
    pub async fn prefetch_chunks(
        &self,
        chunk_indices: &[u64],
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
    ) {
        use futures::stream::{self, StreamExt};

        stream::iter(chunk_indices.iter().copied())
            .for_each_concurrent(8, |chunk_idx| async move {
                let _ = self
                    .prefetch_chunk(
                        chunk_idx as u32,
                        pack_index_cache,
                        volume_manifest,
                        content_store,
                    )
                    .await;
            })
            .await;
    }

    /// Warm the clean cache with the actual DATA of `[0, len)` — the EROFS
    /// build-time priority region (the metadata region plus the contiguous
    /// boot working-set data run laid down first by `WriterOption::PriorityOrder`).
    /// Unlike [`prefetch_chunk`](Self::prefetch_chunk) (which warms only pack
    /// *indices*), this drives the full read path so decompressed blocks land in
    /// the clean cache; the guest's first boot reads then hit cache instead of
    /// S3. Because the region is contiguous and positional, the read path's
    /// pack-window coalescing collapses it into a single range GET. Best-effort:
    /// a failed sub-read is logged and skipped, never propagated. Reads in
    /// bounded steps to cap peak memory.
    pub async fn prefetch_data_range(
        &self,
        len: u64,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: &super::super::metrics::ExportMetrics,
    ) {
        const STEP: u64 = 4 * 1024 * 1024; // 4 MiB read window
        let mut off = 0u64;
        while off < len {
            let n = STEP.min(len - off) as usize;
            match self
                .read(
                    off,
                    n,
                    clean_cache,
                    pack_index_cache,
                    volume_manifest,
                    content_store,
                    metrics,
                )
                .await
            {
                Ok(_) => {}
                Err(e) => {
                    warn!(off, n, error = %e, "boot data prefetch read failed");
                    break;
                }
            }
            off += n as u64;
        }
    }

    /// Warm the clean cache with the DATA of a bounded boot working set — the
    /// precise warm for any base that cannot reorder into a contiguous prefix
    /// (ext4/raw/btrfs/f2fs), and also the EROFS warm once its exact boot blocks
    /// are captured. PRECISE-COALESCED: the block list is sorted and contiguous
    /// runs are fetched as single range GETs (exact bytes, ZERO over-fetch), with
    /// runs issued in PARALLEL so the scattered round-trips overlap. Best-effort.
    ///
    /// "Coalesced" here means joining ADJACENT boot blocks into one range GET —
    /// not the 32 MiB pack-window: a window pulls unrequested bytes and, fetched
    /// concurrently before the cache fills, races into 900 MiB-2.3 GiB of
    /// over-fetch (the "warm-window" catastrophe). Run-coalescing has none of
    /// that — it fetches exactly the boot blocks, just in fewer requests
    /// (measured: a 213-block boot set is 72 runs → 72 GETs, not 213).
    ///
    /// `MAX_WARM_BLOCKS` bounds the warm so the lazy tail still faults on demand.
    /// Callers should warm pack indices first (`prefetch_chunks`) so per-pack
    /// index lookups don't add a GET per run.
    pub async fn prefetch_data_blocks(
        &self,
        blocks: &[u64],
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: &super::super::metrics::ExportMetrics,
    ) {
        use futures::stream::{self, StreamExt};
        const CONCURRENCY: usize = 128; // overlap the runs; the warm is I/O-bound
        const MAX_WARM_BLOCKS: usize = 8192; // 1 GiB ceiling; preserves lazy tail
        // Gap-coalescing: merge runs separated by <= MAX_GAP blocks into one range
        // GET. This optimizes the warm's REQUEST FOOTPRINT, not its wall-clock: it
        // collapses a boot set to ~one GET per pack (ext4 python 72→6, EROFS 51→8),
        // so the warm holds only a handful of the shared S3 download permits. That
        // makes a mass cold-start (many exports forking at once) a non-event — the
        // warm can't crowd guests' demand reads out of the budget — WITHOUT needing
        // a priority semaphore. Cost is bounded byte over-fetch (the merged gaps,
        // ~2.6-4.8× here) — still LESS than readahead would fetch, so the warm
        // stays a strict win; and it's safe because readahead backstops any boot
        // block the (now fatter, slightly slower) warm hasn't reached yet. 64 is
        // the knee: large GET collapse, bounded over-fetch (won't bridge a pack's
        // one huge internal gap the way an unbounded per-pack span would).
        const MAX_GAP: u64 = 64;

        let mut sorted: Vec<u64> = blocks.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.len() > MAX_WARM_BLOCKS {
            warn!(total = sorted.len(), capped = MAX_WARM_BLOCKS, "boot block list exceeds warm cap; truncating");
            sorted.truncate(MAX_WARM_BLOCKS);
        }

        // Coalesce sorted blocks into [start, span) runs, joining runs whose gap
        // is <= MAX_GAP. `span` includes the merged gaps; prefetch_run fetches the
        // written ones and skips holes.
        let mut runs: Vec<(u64, usize)> = Vec::new();
        let mut i = 0;
        while i < sorted.len() {
            let start = sorted[i];
            let mut end = sorted[i];
            let mut j = i + 1;
            while j < sorted.len() && sorted[j] <= end + MAX_GAP + 1 {
                end = sorted[j];
                j += 1;
            }
            runs.push((start, (end - start + 1) as usize));
            i = j;
        }

        stream::iter(runs)
            .for_each_concurrent(CONCURRENCY, |(start, count)| async move {
                if let Err(e) = self
                    .prefetch_run(
                        start,
                        count,
                        clean_cache,
                        pack_index_cache,
                        volume_manifest,
                        content_store,
                        metrics,
                    )
                    .await
                {
                    warn!(start, count, error = %e, "boot run precise warm failed");
                }
            })
            .await;
    }

    /// Warm one contiguous run `[start, start+count)` precisely: locate each
    /// block, then fetch the still-needed ones with `window = 0`, which coalesces
    /// same-pack adjacent blocks into a single range GET (exact bytes, no
    /// over-fetch). Blocks already local/cached/zero are skipped.
    #[allow(clippy::too_many_arguments)] // mirrors the read-path resolver's deps
    async fn prefetch_run(
        &self,
        start: u64,
        count: usize,
        clean_cache: &dyn BlockCache,
        pack_index_cache: &crate::block::pack_index_cache::PackIndexCache,
        volume_manifest: &parking_lot::RwLock<crate::block::volume_manifest::VolumeManifest>,
        content_store: &ContentStore,
        metrics: &super::super::metrics::ExportMetrics,
    ) -> Result<(), CacheError> {
        let mut entries = Vec::with_capacity(count);
        for k in 0..count {
            let block = (start as usize) + k;
            if let BlockLocation::NeedsFetch {
                pack_id,
                chunk_idx,
                expected_hash,
                pack_offset,
                comp_length,
            } = self
                .locate_block(block, clean_cache, pack_index_cache, volume_manifest, content_store, Some(metrics))
                .await?
            {
                entries.push((k, pack_id, chunk_idx, expected_hash, pack_offset, comp_length));
            }
        }
        if !entries.is_empty() {
            Self::fetch_with_window(&entries, content_store, clean_cache, pack_index_cache, Some(metrics), 0).await?;
        }
        Ok(())
    }
}


#[cfg(test)]
mod read_locate_tests {
    const READ_RS: &str = include_str!("read.rs");

    /// Every breach of the structure, as text: past the index walk of `locate_block`, the only way to zeros is `read_locate::cold_location`'s
    /// `Cold::Zero` arm.
    fn breaches(src: &str) -> Vec<String> {
        let mut b = Vec::new();
        let f = src.find("async fn locate_block(").unwrap_or(0);
        let walk = src[f..].find("let named = resolved.is_some();").map(|i| f + i);
        let Some(walk) = walk else { return vec!["the index walk's end is not marked by `let named = resolved.is_some();`".into()] };
        let end = src[walk..].find("\n    }\n").map_or(src.len(), |i| walk + i);
        let tail = &src[walk..end];
        let zeros: Vec<&str> = tail.lines().filter(|l| l.contains("BlockLocation::Zero")).collect();
        if zeros.len() != 1 || !zeros[0].contains("read_locate::Cold::Zero =>") {
            b.push(format!("past the index walk, a zero exit other than the kernel's Cold::Zero arm: {zeros:?}"));
        }
        if !tail.contains("read_locate::cold_location(named, comp, cached_data.is_some())") {
            b.push("cold_location is not called with the index walk's result".into());
        }
        b
    }

    #[test]
    fn past_the_index_walk_the_kernel_is_the_only_exit_to_zeros() {
        assert!(breaches(READ_RS).is_empty(), "{:?}", breaches(READ_RS));
    }

    #[test]
    fn the_pin_sees_a_breach() {
        let extra = READ_RS.replacen("        let Some((pack_id, expected_hash, pack_offset, comp_length)) = resolved else {", "        if comp == 0 {\n            return Ok(BlockLocation::Zero);\n        }\n        let Some((pack_id, expected_hash, pack_offset, comp_length)) = resolved else {", 1);
        assert!(!breaches(&extra).is_empty(), "a shell zero exit after the index walk");
        let literal = READ_RS.replacen("read_locate::cold_location(named, comp, cached_data.is_some())", "read_locate::cold_location(true, comp, cached_data.is_some())", 1);
        assert!(!breaches(&literal).is_empty(), "a literal fed to the kernel");
    }

    use crate::block::block_map::SparseBlockState;
    use glidefs_kernels::read_locate;

    /// The kernel's state codes are the state map's: a drift would make the kernel judge another state.
    #[test]
    fn the_kernels_state_codes_are_the_state_maps() {
        assert_eq!(read_locate::NOT_PRESENT, SparseBlockState::NOT_PRESENT);
        assert_eq!(read_locate::CLEAN, SparseBlockState::CLEAN);
        assert_eq!(read_locate::DIRTY, SparseBlockState::DIRTY);
        assert_eq!(read_locate::SYNCING, SparseBlockState::SYNCING);
    }
}
