//! Per-chunk live-block counts that are unknown (manifests written before
//! counts existed): computing them from the pack indexes, in the background
//! after export open and on demand when a figure is asked for.
//!
//! A count is recorded only if the chunk is still unknown and its pack list is
//! unchanged: a flush that landed meanwhile has already set an exact value, and
//! compaction never changes a chunk's logical content.
//!
//! Index fetches are capped process-wide ([`MAX_CONCURRENT_CHUNKS`]), so a host
//! with many unknown exports cannot stampede the object store. Flush is
//! foreground work and is never throttled by it.

use std::sync::{Arc, LazyLock};

use futures::stream::{self, StreamExt};
use tokio::sync::Semaphore;
use tracing::{info, warn};

use super::content_store::{ContentStore, ContentStoreError};
use super::pack::PackIndexEntry;
use super::pack_ref::PackRef;
use super::pack_index_cache::{ExistingBlocks, PackIndexCache, live_blocks_after};
use super::state::Active;
use super::volume_manifest::VolumeManifest;
use super::write_cache::WriteCache;

/// Chunks whose indexes are being fetched at once, across every export in the
/// process. Each fetches its packs one at a time, so this is also the cap on
/// concurrent index GETs from this module.
pub const MAX_CONCURRENT_CHUNKS: usize = 8;

/// Chunks in flight per call (the global cap above is the real bound).
const PER_CALL_CONCURRENCY: usize = 4;

/// Attempts at making every count known before giving up on an exact figure
/// (a compaction can swap a chunk's packs between the read and the record).
const ENSURE_ROUNDS: usize = 3;

static CHUNK_PERMITS: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(MAX_CONCURRENT_CHUNKS));

/// The merged (newest wins) view of a chunk's packs, fetching any index the
/// cache lacks from the object store. Never partial: a failed fetch is an error.
pub async fn load_existing(
    pack_index_cache: &PackIndexCache,
    content_store: &ContentStore,
    chunk_idx: u32,
    pack_ids: &[PackRef],
) -> Result<ExistingBlocks, ContentStoreError> {
    let mut map = ExistingBlocks::new();
    for &pid in pack_ids {
        let entries: Arc<[PackIndexEntry]> = match pack_index_cache.get_entries(pid).await {
            Some(e) => e,
            None => {
                let fetched = content_store.get_pack_index(chunk_idx, pid).await?;
                pack_index_cache.insert_entries(pid, &fetched);
                Arc::from(fetched)
            }
        };
        for e in entries.iter() {
            map.insert(e.chunk_offset, (e.hash, e.comp_length));
        }
    }
    Ok(map)
}

/// Whether any chunk's live-block count is unknown.
pub fn needs_backfill(vm: &parking_lot::RwLock<VolumeManifest>) -> bool {
    vm.read().chunks.values().any(|e| e.live_blocks.is_none())
}

/// Compute and record every unknown count once. Fails on the first chunk whose
/// indexes could not be loaded (others are still recorded).
async fn ensure_once(
    vm: &Arc<parking_lot::RwLock<VolumeManifest>>,
    content_store: &ContentStore,
    pack_index_cache: &Arc<PackIndexCache>,
) -> Result<(), ContentStoreError> {
    let unknown = vm.read().unknown_live_chunks();
    let results: Vec<Result<(), ContentStoreError>> = stream::iter(unknown)
        .map(|(chunk_idx, pack_ids)| async move {
            let _permit = CHUNK_PERMITS.acquire().await.expect("semaphore is never closed");
            let existing = load_existing(pack_index_cache, content_store, chunk_idx, &pack_ids).await?;
            let live = live_blocks_after(&existing, []).ok_or_else(|| {
                ContentStoreError::Undecodable(format!("chunk {chunk_idx}: the live-block count is not a u32"))
            })?;
            vm.write().set_live_blocks_if_unknown(chunk_idx, &pack_ids, live);
            Ok(())
        })
        .buffer_unordered(PER_CALL_CONCURRENCY)
        .collect()
        .await;
    results.into_iter().collect()
}

/// The export's exact stored bytes, computing any unknown chunk counts first.
/// `None` when an exact figure could not be produced: never a partial sum.
pub async fn stored_bytes_exact(
    vm: &Arc<parking_lot::RwLock<VolumeManifest>>,
    content_store: &ContentStore,
    pack_index_cache: &Arc<PackIndexCache>,
) -> Option<u64> {
    for _ in 0..ENSURE_ROUNDS {
        if let Some(bytes) = vm.read().stored_bytes() {
            return Some(bytes);
        }
        if let Err(e) = ensure_once(vm, content_store, pack_index_cache).await {
            warn!(error = %e, "stored bytes unavailable: a chunk's pack indexes could not be loaded");
            return None;
        }
    }
    vm.read().stored_bytes()
}

/// The bytes the volume holds: what the store has ([`stored_bytes_exact`]) and the changed or uploading blocks it does not have yet. A block
/// both have counts once; a hole counts only while the store still has the block's old bytes. `None` when an exact figure could not be produced.
pub async fn held_bytes_exact(
    cache: &Arc<WriteCache<Active>>,
    vm: &Arc<parking_lot::RwLock<VolumeManifest>>,
    content_store: &ContentStore,
    pack_index_cache: &Arc<PackIndexCache>,
) -> Option<u64> {
    let look = Arc::clone(cache);
    // Before the manifest (`held_blocks`). Off the runtime: a seek waits for a write that is changing the file.
    let held = match tokio::task::spawn_blocking(move || look.held_blocks()).await {
        Ok(Ok(held)) => held,
        Ok(Err(e)) => {
            warn!(error = %e, "stored bytes unavailable: the cache file could not be searched for data");
            return None;
        }
        Err(e) => {
            warn!(error = %e, "stored bytes unavailable: the look at the cache file did not finish");
            return None;
        }
    };
    stored_bytes_exact(vm, content_store, pack_index_cache).await?;
    // The figure and the packs it was counted from, in one read.
    let (stored, chunks) = {
        let vm = vm.read();
        let mut chunks: Vec<(u32, Vec<PackRef>, Vec<u32>)> = Vec::new();
        for &block in &held {
            let (at, place) = (vm.chunk_idx_for_block(block), vm.block_offset_in_chunk(block));
            match chunks.last_mut() {
                Some((last, _, places)) if *last == at => places.push(place),
                _ => chunks.push((at, vm.chunk_pack_ids(at).unwrap_or_default().to_vec(), vec![place])),
            }
        }
        (vm.stored_bytes()?, chunks)
    };
    let added: Vec<Result<u64, ContentStoreError>> = stream::iter(chunks)
        .map(|(at, packs, places)| async move {
            let _permit = CHUNK_PERMITS.acquire().await.expect("semaphore is never closed");
            let existing = load_existing(pack_index_cache, content_store, at, &packs).await?;
            let count = |new: Vec<(u32, bool)>| {
                live_blocks_after(&existing, new)
                    .map(u64::from)
                    .ok_or_else(|| ContentStoreError::Undecodable(format!("chunk {at}: the live-block count is not a u32")))
            };
            // Every held block taken as landed, less what the figure already has.
            Ok(count(places.into_iter().map(|p| (p, true)).collect())? - count(Vec::new())?)
        })
        .buffer_unordered(PER_CALL_CONCURRENCY)
        .collect()
        .await;
    match added.into_iter().sum::<Result<u64, _>>() {
        Ok(added) => Some(stored + added * cache.block_size() as u64),
        Err(e) => {
            warn!(error = %e, "stored bytes unavailable: a chunk's pack indexes could not be loaded");
            None
        }
    }
}

/// Why a snapshot could not be sized.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotSizeError {
    #[error("snapshot not found")]
    NotFound,
    #[error("snapshot manifest: {0}")]
    Corrupt(String),
    #[error(transparent)]
    Store(#[from] ContentStoreError),
}

/// A registered snapshot's stored bytes, from its own manifest: exact, or
/// `Ok(None)` when an exact figure could not be produced (same rules and the
/// same process-wide cap as an export's). Needs no attached export, so it
/// works after the boot export is gone.
pub async fn snapshot_stored_bytes(
    content_store: &ContentStore,
    pack_index_cache: &Arc<PackIndexCache>,
    name: &str,
    inc: u128,
    sequence: u64,
) -> Result<Option<u64>, SnapshotSizeError> {
    let data = content_store
        .get_snapshot(name, inc, sequence)
        .await?
        .ok_or(SnapshotSizeError::NotFound)?;
    let vm = VolumeManifest::deserialize(&data).map_err(|e| SnapshotSizeError::Corrupt(e.to_string()))?;
    let vm = Arc::new(parking_lot::RwLock::new(vm));
    Ok(stored_bytes_exact(&vm, content_store, pack_index_cache).await)
}

/// Background form, after export open: warm the counts so the first API read
/// does not pay for them.
pub async fn backfill_live_counts(
    vm: &Arc<parking_lot::RwLock<VolumeManifest>>,
    content_store: &ContentStore,
    pack_index_cache: &Arc<PackIndexCache>,
) {
    if !needs_backfill(vm) {
        return;
    }
    if stored_bytes_exact(vm, content_store, pack_index_cache).await.is_some() {
        info!("live-block counts backfilled");
    }
}
