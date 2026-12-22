//! V4 inline compaction: merge delta packs into a single base pack.
//!
//! Runs inline after flush when a chunk's pack count exceeds the threshold.
//! Reads all live blocks from existing packs (newest wins per chunk_offset),
//! assembles a new GLPK v3 base pack, uploads it, and replaces the chunk's
//! pack list in the manifest. Old packs are returned for deletion by the caller.
//!
//! Key property: no decompress/recompress cycle. Compressed block data is
//! copied directly from source packs to the new base pack.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, StreamExt};
use tracing::{debug, info, warn};

use crate::block::cache::BlockCache;
use crate::block::content_store::ContentStore;
use crate::block::pack::{PackId, PackIndexEntry};
use crate::block::pack_ref::PackRef;
use crate::block::pack_index_cache::PackIndexCache;
use crate::block::volume_manifest::VolumeManifest;
use crate::block::block_map::Blake3Hash;
use glidefs_kernels::compaction_kernel::{self as kernel, Trigger};

use super::CacheError;

type FetchResult = Result<(Blake3Hash, u32, Bytes), CacheError>;

/// Default compaction threshold: compact when a chunk has more than this many packs.
pub const DEFAULT_COMPACTION_THRESHOLD: usize = 16;

/// Default dead-block ratio threshold: compact when >50% of entries across
/// a chunk's packs are superseded by newer entries.
pub const DEFAULT_DEAD_RATIO_THRESHOLD: f32 = 0.5;

/// Result of compacting a single chunk.
pub struct CompactionResult {
    /// Chunk index that was compacted.
    pub chunk_idx: u32,
    /// The new base pack; `None` when the chunk has no live block and its list is now empty.
    pub new_pack: Option<PackRef>,
    /// The packs of the old list that the swapped manifest list no longer names (`compaction_kernel::released`). The result can carry the
    /// content id of an old pack: that one stays named and is not listed. Compaction deletes nothing; the collector decides from every root.
    pub old_pack_ids: Vec<PackRef>,
    /// Number of live blocks in the new base pack.
    pub live_blocks: usize,
    /// Size of the new base pack in bytes.
    pub new_pack_size: u64,
}

/// A namer for tests that call `compact_chunk` on a hand-built manifest: every pack is volume `vol`'s, incarnation 1, token 0, slot 1.
#[cfg(any(test, feature = "test-utils"))]
pub fn test_namer(vol: &'static str) -> impl Fn(PackId) -> Result<PackRef, CacheError> + Sync {
    move |cid| Ok(PackRef::vol(vol, 1, 0, 1, cid))
}

/// The packs of `old` that `kept` no longer names (`compaction_kernel::released`).
fn released(old: &[PackRef], kept: &[PackRef]) -> Vec<PackRef> {
    let mut ids = crate::block::pack_ref::Ids::default();
    let (o, k) = (ids.ids(old), ids.ids(kept));
    ids.refs(&kernel::released(&o, &k))
}

/// Count the dead (superseded) entries across all packs for a chunk: `(dead, total)`.
///
/// An entry is "dead" if a newer entry has the same chunk_offset
/// (`compaction_kernel::dead_entries`). The caller compares it with the threshold
/// (`compaction_kernel::dead_exceeds`).
async fn dead_block_counts(
    pack_ids: &[PackRef],
    pack_index_cache: &Arc<PackIndexCache>,
    content_store: &ContentStore,
    chunk_idx: u32,
) -> Result<(usize, usize), CacheError> {
    if pack_ids.len() < 2 {
        return Ok((0, 0));
    }

    // Fetch all pack indices concurrently (cache hits resolve immediately,
    // S3 misses run in parallel via buffer_unordered).
    let results: Vec<Result<(usize, Arc<[PackIndexEntry]>), CacheError>> =
        stream::iter(pack_ids.iter().copied().enumerate())
            .map(|(pack_idx, pack_id)| async move {
                let entries: Arc<[PackIndexEntry]> =
                    match pack_index_cache.get_entries(pack_id).await {
                        Some(entries) => entries,
                        None => {
                            let fetched =
                                content_store.get_pack_index(chunk_idx, pack_id).await?;
                            pack_index_cache.insert_entries(pack_id, &fetched);
                            Arc::from(fetched)
                        }
                    };
                Ok((pack_idx, entries))
            })
            .buffer_unordered(8)
            .collect()
            .await;

    // Only the count of distinct offsets matters, so the order the indices arrived in does not.
    let mut offsets: Vec<u32> = Vec::new();
    for result in results {
        let (_, entries) = result?;
        offsets.extend(entries.iter().map(|e| e.chunk_offset));
    }
    Ok((kernel::dead_entries(&offsets), offsets.len()))
}

/// Compact a single chunk: merge N delta packs into 1 base pack.
///
/// Algorithm:
/// 1. Load all pack indices (from cache or S3)
/// 2. Build merged block map: newest entry wins per chunk_offset
/// 3. For each live block: S3 range-read compressed data from source pack
/// 4. Assemble new GLPK v3 base pack (no decompress/recompress)
/// 5. Upload base pack
/// 6. Update manifest: replace_packs(chunk_idx, [new_pack_id])
/// 7. Update PackIndexCache with new base pack entries
/// 8. Return old pack_ids for deletion by caller
#[allow(clippy::too_many_arguments)]
pub async fn compact_chunk(
    chunk_idx: u32,
    pack_ids: &[PackRef],
    blocks_per_chunk: u32,
    content_store: &ContentStore,
    pack_index_cache: &Arc<PackIndexCache>,
    volume_manifest: &Arc<parking_lot::RwLock<VolumeManifest>>,
    _clean_cache: &Arc<dyn BlockCache>,
    name_pack: &(dyn Fn(PackId) -> Result<PackRef, CacheError> + Sync),
) -> Result<CompactionResult, CacheError> {
    info!(
        chunk_idx,
        pack_count = pack_ids.len(),
        "starting compaction"
    );

    // 1. Load all pack indices in parallel (from cache, or fetch from S3 on miss)
    let all_entries: Vec<(PackRef, std::sync::Arc<[PackIndexEntry]>)> = {
        let results: Vec<Result<(PackRef, std::sync::Arc<[PackIndexEntry]>), CacheError>> =
            stream::iter(pack_ids.iter().copied())
                .map(|pid| async move {
                    let entries: std::sync::Arc<[PackIndexEntry]> = match pack_index_cache.get_entries(pid).await {
                        Some(e) => e,
                        None => {
                            let fetched = content_store
                                .get_pack_index(chunk_idx, pid)
                                .await?;
                            pack_index_cache.insert_entries(pid, &fetched);
                            std::sync::Arc::from(fetched)
                        }
                    };
                    Ok((pid, entries))
                })
                .buffer_unordered(16)
                .collect()
                .await;
        let mut entries = Vec::with_capacity(results.len());
        for r in results {
            entries.push(r?);
        }
        // Restore original oldest-to-newest ordering (buffer_unordered
        // completes out of order). Needed for "newest wins" merge below.
        let id_order: HashMap<PackRef, usize> = pack_ids
            .iter()
            .enumerate()
            .map(|(i, &pid)| (pid, i))
            .collect();
        entries.sort_by_key(|(pid, _)| id_order[pid]);
        entries
    };

    // 2. Merge: newest entry wins per chunk_offset (`compaction_kernel::plan`).
    // pack_ids are ordered oldest-to-newest, so a later entry is a newer one.
    let mut flat: Vec<(PackRef, &PackIndexEntry)> = Vec::new();
    for (pid, entries) in &all_entries {
        flat.extend(entries.iter().map(|e| (*pid, e)));
    }
    let offsets: Vec<u32> = flat.iter().map(|(_, e)| e.chunk_offset).collect();
    let comp_lengths: Vec<u32> = flat.iter().map(|(_, e)| e.comp_length).collect();
    let merge_plan = kernel::plan(&offsets, &comp_lengths);

    if merge_plan.live() == 0 {
        // Edge case: all packs were empty. Remove them from the manifest
        // without uploading an empty pack to S3.
        let Some(swapped) = volume_manifest
            .write()
            .replace_packs_cas_listing(chunk_idx, pack_ids, vec![])
        else {
            warn!(
                chunk_idx,
                "compaction aborted: pack list changed during compaction (empty merge)"
            );
            return Err(CacheError::Io(std::io::Error::other(
                "compaction aborted: concurrent manifest modification",
            )));
        };

        return Ok(CompactionResult {
            chunk_idx,
            new_pack: None,
            old_pack_ids: released(pack_ids, &swapped),
            live_blocks: 0,
            new_pack_size: 0,
        });
    }

    // 3. Fetch compressed block data from source packs.
    // Partition: zero tombstones (comp_length == 0) go directly into the output
    // without an S3 fetch. Non-zero blocks use concurrent range-reads.
    let zero_tombstones: Vec<(Blake3Hash, u32, Bytes)> = merge_plan
        .tombstones
        .iter()
        .map(|&i| (flat[i].1.hash, flat[i].1.chunk_offset, Bytes::new()))
        .collect();
    let blocks_to_fetch: Vec<(u32, PackRef, Blake3Hash, u32, u32)> = merge_plan
        .fetches
        .iter()
        .map(|&i| {
            let (pid, e) = flat[i];
            (e.chunk_offset, pid, e.hash, e.offset, e.comp_length)
        })
        .collect();

    let live_block_count = merge_plan.live();

    // S3-first fetch: S3 range-reads return already-compressed data (zero-copy).
    // The clean cache stores uncompressed blocks, so hits would require LZ4
    // recompression (~40µs/block) — wasteful when the compressed bytes are
    // already sitting in S3. Only fall back to the clean cache if the S3
    // fetch fails.
    let need_s3 = blocks_to_fetch;

    let fetched_blocks: Vec<FetchResult> =
        stream::iter(need_s3)
            .map(|(chunk_offset, pid, hash, pack_offset, comp_length)| {
                let cs = content_store;
                async move {
                    let compressed = cs
                        .get_chunk_block(chunk_idx, pid, pack_offset, comp_length)
                        .await?;
                    // Verify integrity: decompress and check blake3 hash.
                    // Compaction is the one data-movement path where corrupted
                    // S3 data could become the sole copy after GC deletes the
                    // original packs. The decompress+hash cost is acceptable
                    // since compaction is not latency-sensitive.
                    // A damaged block drops the cached index of its pack, as on the read path.
                    let damaged = || {
                        crate::block::pack::DAMAGED_BLOCK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        pack_index_cache.remove(pid);
                    };
                    let decompressed = crate::block::block_map::decompress_block(&compressed)
                        .map_err(|e| {
                            damaged();
                            CacheError::DecompressFailed(format!(
                                "compaction: chunk {} pack {} offset {}: {}",
                                chunk_idx, pid, pack_offset, e
                            ))
                        })?;
                    let actual_hash = crate::block::block_map::blake3_128(&decompressed);
                    if !kernel::hash_matches(&hash.0, &actual_hash.0) {
                        damaged();
                        return Err(CacheError::HashMismatch {
                            expected: format!("{:?}", hash),
                            actual: format!("{:?}", actual_hash),
                        });
                    }
                    Ok((hash, chunk_offset, Bytes::copy_from_slice(&compressed)))
                }
            })
            .buffer_unordered(8) // bounded concurrency for S3 reads
            .collect()
            .await;

    // Collect results, propagating errors
    let mut blocks_for_pack: Vec<(Blake3Hash, u32, Bytes)> =
        Vec::with_capacity(live_block_count);
    blocks_for_pack.extend(zero_tombstones);
    for result in fetched_blocks {
        blocks_for_pack.push(result?);
    }

    // 4. Stream new GLPK v3 base pack to S3.
    // Sort by chunk_offset for deterministic content-addressed pack ID. NB: the
    // pack is positional BY CONSTRUCTION — `pack::stream_pack_to_writer` /
    // `assemble_pack` re-sort by chunk_offset and the index is binary-searched by
    // chunk_offset, so a boot-set reorder cannot be done here; it must happen
    // where chunk_offset is assigned (the FS writer, i.e. EROFS) or via an opt-in
    // pack-writer change that decouples data order from index order. For
    // writable/non-EROFS volumes, the runtime precise warm is the cold-read lever.
    blocks_for_pack.sort_by_key(|&(_, co, _)| co);
    let base_pack = name_pack(crate::block::pack::content_pack_id(&blocks_for_pack))?;
    let index_entries = content_store.put_volume_pack(base_pack, &blocks_for_pack, blocks_per_chunk).await?;

    // Derive pack size from index entries (for logging/stats only).
    let pack_size: u64 = index_entries
        .iter()
        .map(|e| u64::from(e.offset) + u64::from(e.comp_length))
        .max()
        .unwrap_or(0)
        + crate::block::pack::pack_footer_len(index_entries.len()) as u64;

    // 5. Update manifest: replace N packs with 1, preserving concurrent appends
    // The result is named in memory only; the stored manifest names it once the caller syncs it, and names the old packs until then.
    let Some(swapped) = volume_manifest
        .write()
        .replace_packs_cas_listing(chunk_idx, pack_ids, vec![base_pack])
    else {
        warn!(
            chunk_idx,
            "compaction aborted: pack list changed during compaction"
        );
        return Err(CacheError::Io(std::io::Error::other(
            "compaction aborted: concurrent manifest modification",
        )));
    };

    // 6. Update PackIndexCache
    pack_index_cache.insert_entries(base_pack, &index_entries);

    info!(
        chunk_idx,
        live_blocks = live_block_count,
        old_packs = pack_ids.len(),
        new_pack_size = pack_size,
        "compaction complete"
    );

    Ok(CompactionResult {
        chunk_idx,
        new_pack: Some(base_pack),
        old_pack_ids: released(pack_ids, &swapped),
        live_blocks: live_block_count,
        new_pack_size: pack_size,
    })
}

/// Check all chunks in the manifest and compact any that exceed the threshold.
///
/// Called inline after flush. Returns the list of old pack IDs that were replaced
/// (the caller is responsible for deleting them, respecting snapshot references).
#[allow(clippy::too_many_arguments)]
pub async fn compact_if_needed(
    threshold: usize,
    dead_ratio_threshold: f32,
    cooldown: u64,
    chunk_idle_age: &HashMap<u32, u64>,
    content_store: &ContentStore,
    pack_index_cache: &Arc<PackIndexCache>,
    volume_manifest: &Arc<parking_lot::RwLock<VolumeManifest>>,
    clean_cache: &Arc<dyn BlockCache>,
    name_pack: &(dyn Fn(PackId) -> Result<PackRef, CacheError> + Sync),
) -> Result<Vec<CompactionResult>, CacheError> {
    // Pass 1: collect chunks exceeding pack-count threshold (existing behavior)
    // Pass 2: collect chunks with 2+ packs for dead-ratio evaluation
    #[allow(clippy::type_complexity)]
    let (mut chunks_to_compact, ratio_candidates): (
        Vec<(u32, Vec<PackRef>)>,
        Vec<(u32, Vec<PackRef>)>,
    ) = {
        let vm = volume_manifest.read();
        let mut compact = Vec::new();
        let mut candidates = Vec::new();
        for (&idx, entry) in &vm.chunks {
            // Pack-count cap: unconditional greedy fallback, independent of
            // cooldown — a still-hot chunk that piles up packs is still
            // bounded. Otherwise a dead-ratio candidate behind the cooldown gate
            // (F2FS-style age deferral): when enabled, evaluating a chunk is
            // deferred until it has been idle (unwritten) for `cooldown` flush
            // cycles. Skipping here also avoids the candidate's pack-index
            // fetches in `dead_block_counts`. A chunk absent from the age map is
            // treated as age 0 (just written) → deferred.
            match kernel::trigger(
                entry.packs.len(),
                threshold,
                cooldown,
                chunk_idle_age.get(&idx).copied().unwrap_or(0),
            ) {
                Trigger::Compact => compact.push((idx, entry.packs.clone())),
                Trigger::EvalDeadRatio => candidates.push((idx, entry.packs.clone())),
                Trigger::Skip => {}
            }
        }
        (compact, candidates)
    };

    // The threshold, in millionths of the entries (the kernel's unit).
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let threshold_ppm = (dead_ratio_threshold * 1_000_000.0).round().clamp(0.0, u32::MAX as f32) as u32;

    // Evaluate dead-block ratio for candidates concurrently.
    {
        use futures::stream::{self, StreamExt};

        let ratio_results: Vec<(u32, Vec<PackRef>, Result<(usize, usize), CacheError>)> =
            stream::iter(ratio_candidates)
                .map(|(chunk_idx, pack_ids)| {
                    let cs = &content_store;
                    let pic = &pack_index_cache;
                    async move {
                        let result = dead_block_counts(&pack_ids, pic, cs, chunk_idx).await;
                        (chunk_idx, pack_ids, result)
                    }
                })
                .buffer_unordered(16)
                .collect()
                .await;

        for (chunk_idx, pack_ids, result) in ratio_results {
            match result {
                Ok((dead, total)) if kernel::dead_exceeds(dead, total, threshold_ppm) => {
                    debug!(
                        chunk_idx,
                        packs = pack_ids.len(),
                        dead_ratio = format!("{:.1}%", dead as f32 / total as f32 * 100.0),
                        "dead-block ratio exceeds threshold"
                    );
                    chunks_to_compact.push((chunk_idx, pack_ids));
                }
                Ok(_) => {} // below threshold, skip
                Err(e) => {
                    // Non-fatal: skip this candidate, will retry next cycle
                    warn!(
                        chunk_idx,
                        error = %e,
                        "failed to compute dead-block ratio, skipping"
                    );
                }
            }
        }
    }

    if chunks_to_compact.is_empty() {
        return Ok(Vec::new());
    }

    debug!(
        chunks = chunks_to_compact.len(),
        threshold, "compacting chunks"
    );

    let blocks_per_chunk = {
        let vm = volume_manifest.read();
        vm.blocks_per_chunk()
    };

    // Compact chunks concurrently. Each compact_chunk does S3 reads +
    // upload + manifest CAS independently.
    use futures::stream::{self, StreamExt};

    let compact_results: Vec<(u32, Result<CompactionResult, CacheError>)> =
        stream::iter(chunks_to_compact)
            .map(|(chunk_idx, pack_ids)| {
                let cs = &content_store;
                let pic = &pack_index_cache;
                let vm = &volume_manifest;
                let cc = &clean_cache;
                async move {
                    let result = compact_chunk(
                        chunk_idx,
                        &pack_ids,
                        blocks_per_chunk,
                        cs,
                        pic,
                        vm,
                        cc,
                        name_pack,
                    )
                    .await;
                    (chunk_idx, result)
                }
            })
            .buffer_unordered(16)
            .collect()
            .await;

    let mut results = Vec::new();
    for (chunk_idx, result) in compact_results {
        match result {
            Ok(result) => results.push(result),
            Err(e) => {
                warn!(
                    chunk_idx,
                    error = %e,
                    "compaction failed for chunk, will retry next cycle"
                );
                // Non-fatal: chunk stays with multiple packs, compacted next time
            }
        }
    }

    Ok(results)
}

