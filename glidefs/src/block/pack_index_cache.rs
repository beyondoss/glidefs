#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! Two-tier pack index cache backed by foyer HybridCache.
//!
//! Keyed by `PackRef::cache_key` (128 bits). Each entry stores the block index for one pack,
//! enabling block-level resolution without round-tripping to S3.
//!
//! Memory tier holds parsed `Vec<PackIndexEntry>` directly (~100ns lookup).
//! SSD tier stores extent-encoded + zstd-compressed entries (~100µs lookup).
//! Miss → caller fetches pack index from S3.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use foyer::{
    BlockEngineConfig, Code, DeviceBuilder, EvictionConfig, FileDeviceBuilder, HybridCache,
    HybridCacheBuilder, RecoverMode, S3FifoConfig,
};

use super::block_map::Blake3Hash;
use super::pack::{PackIndexEntry, PACK_HEADER_SIZE};
use super::pack_ref::PackRef;

/// Default memory tier: 64MB.
const DEFAULT_MEMORY_BYTES: usize = 64 * 1024 * 1024;

/// Default SSD tier: 2GB in production, 128MB in test builds.
/// 2GB holds ~117M entries = 7.5TB at 64KB blocks.
/// Tests use tiny volumes; 128MB avoids FD exhaustion in stress tests
/// that create/destroy many cache instances.
#[cfg(not(feature = "test-utils"))]
const DEFAULT_SSD_BYTES: usize = 2 * 1024 * 1024 * 1024;
#[cfg(feature = "test-utils")]
const DEFAULT_SSD_BYTES: usize = 128 * 1024 * 1024;

/// Cached pack index — wraps sorted entries for a single pack.
///
/// In the memory tier, this holds the parsed entries directly (zero-cost access).
/// On SSD, entries are extent-encoded + zstd-compressed via the `Code` trait.
#[derive(Debug, Clone)]
struct CachedPackIndex(Arc<[PackIndexEntry]>);

impl Code for CachedPackIndex {
    fn encode(&self, writer: &mut impl std::io::Write) -> foyer::Result<()> {
        let raw = extent_encode(&self.0);
        let compressed =
            zstd::bulk::compress(&raw, 1).map_err(foyer::Error::io_error)?;
        writer
            .write_all(&compressed)
            .map_err(foyer::Error::io_error)
    }

    fn decode(reader: &mut impl std::io::Read) -> foyer::Result<Self>
    where
        Self: Sized,
    {
        let mut compressed = Vec::new();
        reader
            .read_to_end(&mut compressed)
            .map_err(foyer::Error::io_error)?;
        // Fallible, right-sized decode. `zstd::bulk::decompress` would do an
        // infallible `Vec::with_capacity(1 MiB)` here — on the block-read path
        // (SSD-tier index hit) that aborts the daemon under memory pressure
        // instead of failing the one lookup. `zstd_decompress` try_reserves the
        // frame's real size so OOM surfaces as a decode error (cache miss).
        let raw = super::block_map::zstd_decompress(&compressed, 1024 * 1024)
            .map_err(foyer::Error::io_error)?;
        extent_decode(&raw)
            .map(|v| CachedPackIndex(Arc::from(v)))
            .ok_or_else(|| foyer::Error::io_error(
                std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid extent-encoded pack index"),
            ))
    }

    fn estimated_size(&self) -> usize {
        // Estimate compressed size on SSD: ~17 bytes per entry.
        self.0.len() * 17
    }
}

/// Two-tier cache for pack indices, backed by foyer HybridCache.
///
/// foyer's engine tasks (flushers, reclaimers) hold each other alive through a reference cycle
/// that is only broken when their runtime shuts down. On the caller's runtime that never
/// happens, so a dropped cache kept its SSD file's fd and its tasks for the life of the
/// process. The cache therefore owns the runtime its tasks run on: dropping the cache closes it
/// (flushing the SSD tier) and shuts the runtime down, which drops the tasks and the fd.
pub struct PackIndexCache {
    inner: HybridCache<u128, CachedPackIndex>,
    /// `Some` until `Drop` hands it to the closing thread.
    runtime: Option<OwnedRuntime>,
    /// Tests: while set, every read answers an error, as a failing disk tier does.
    #[cfg(test)]
    read_fails: std::sync::atomic::AtomicBool,
}

/// A tokio runtime that is never dropped on an async thread: dropping it (on any path,
/// including an error return or a closure that never ran) shuts it down in the background,
/// which never blocks. Dropping a bare `Runtime` there panics.
struct OwnedRuntime(Option<tokio::runtime::Runtime>);

impl OwnedRuntime {
    fn handle(&self) -> tokio::runtime::Handle {
        self.0.as_ref().expect("runtime present until drop").handle().clone()
    }
}

impl Drop for OwnedRuntime {
    fn drop(&mut self) {
        if let Some(rt) = self.0.take() {
            rt.shutdown_background();
        }
    }
}

/// Closer threads that could not be spawned (the cache was shut down without a final flush).
pub static CLOSER_SPAWN_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Drop for PackIndexCache {
    fn drop(&mut self) {
        let Some(rt) = self.runtime.take() else { return };
        let inner = self.inner.clone();
        // Never block (or drop a runtime) on the caller's async thread: a plain thread closes
        // the cache on its own runtime, then shuts that runtime down.
        let spawned = std::thread::Builder::new().name("pack-index-close".into()).spawn(move || {
            if let Err(e) = rt.handle().block_on(inner.close()) {
                tracing::warn!(error = %e, "pack index cache close failed");
            }
            drop(inner);
            drop(rt); // shutdown_background
        });
        if let Err(e) = spawned {
            // The closure, and the `OwnedRuntime` it holds, is dropped unrun: the runtime shuts
            // down in the background (no panic), the fd is released, the final flush is lost.
            CLOSER_SPAWN_FAILURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::error!(error = %e, "cannot spawn the pack index cache closer; shut down without a final flush");
        }
    }
}

/// Remove a directory an earlier layout left (`local_files::retired_dir` named it from what a `stat` found: the token, not a caller's path, says what
/// goes). A directory that is not there is gone already (`Ok`); any other failure is returned.
fn remove_retired_dir(cache_dir: &Path, retired: &glidefs_kernels::local_files::RetiredDir) -> std::io::Result<()> {
    match std::fs::remove_dir_all(cache_dir.join(retired.dir_name())) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

impl PackIndexCache {
    /// Open the pack index cache with default tier sizes (64MB memory, 2GB SSD).
    /// Open with default tier sizes and buffered I/O (for ephemeral/CLI use).
    pub async fn open(cache_dir: &Path) -> anyhow::Result<Self> {
        Self::open_with_sizes(cache_dir, DEFAULT_MEMORY_BYTES, DEFAULT_SSD_BYTES, false, false).await
    }

    /// Open with custom tier sizes. `direct` prefers `O_DIRECT` (falls back to
    /// buffered if the backing filesystem doesn't support it). `io_uring` prefers
    /// foyer's io_uring engine (falls back to psync); defaults off because it
    /// busy-polls a core when idle (see `crate::block::foyer_engine`).
    pub async fn open_with_sizes(
        cache_dir: &Path,
        memory_bytes: usize,
        ssd_bytes: usize,
        direct: bool,
        io_uring: bool,
    ) -> anyhow::Result<Self> {
        // foyer's FsDevice opens one file (one fd, held for the cache's life) per 16 MiB
        // block: the 2 GiB default cost 128 fds per cache, so a handful of routers in one
        // process hit EMFILE. FileDevice keeps the whole SSD tier in one file: one fd,
        // whatever the capacity. The v2 directory layout is retired; its blocks are junk.
        for name in glidefs_kernels::local_files::retired_names() {
            let seen = crate::block::local_seen(&cache_dir.join(name));
            match glidefs_kernels::local_files::retired_dir(name, seen) {
                Some(retired) => remove_retired_dir(cache_dir, &retired)?,
                // A path that could not be examined is not known to be gone: the open fails (never opens over an unknown directory).
                None if seen == glidefs_kernels::local_files::Seen::Unknown => anyhow::bail!("the retired pack-index directory {name} could not be examined"),
                None => {}
            }
        }
        let dir = cache_dir.join(glidefs_kernels::local_files::LIVE_PACK_INDEX_DIR);
        std::fs::create_dir_all(&dir)?;
        let file = dir.join("pack_index.cache");

        let direct = direct && crate::block::foyer_engine::o_direct_supported(&dir);

        // Optionally prefer the io_uring I/O engine on Linux (falls back to
        // psync); the builder closure is reconstructed per attempt because
        // foyer's device and storage builders are consuming.
        let runtime = OwnedRuntime(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("pack-index-cache")
                .enable_all()
                .build()?,
        ));
        let spawner = foyer::Spawner::from(runtime.handle());
        let inner = crate::block::foyer_engine::build_preferring_uring(
            "glidefs-pack-index-cache",
            io_uring,
            |engine| {
                let file = &file;
                let spawner = spawner.clone();
                async move {
                    let device = FileDeviceBuilder::new(file)
                        .with_capacity(ssd_bytes)
                        .with_direct(direct)
                        .build()?;
                    let storage = HybridCacheBuilder::new()
                        .with_name("glidefs-pack-index-cache")
                        .memory(memory_bytes)
                        .with_eviction_config(EvictionConfig::S3Fifo(S3FifoConfig::default()))
                        .with_weighter(|_key: &u128, value: &CachedPackIndex| {
                            value.0.len() * std::mem::size_of::<PackIndexEntry>()
                        })
                        .storage()
                        .with_spawner(spawner)
                        .with_engine_config(BlockEngineConfig::new(device));
                    let storage = match engine {
                        Some(e) => storage.with_io_engine_config(e),
                        None => storage,
                    };
                    storage.with_recover_mode(RecoverMode::Quiet).build().await
                }
            },
        )
        .await?;

        Ok(Self {
            inner,
            runtime: Some(runtime),
            #[cfg(test)]
            read_fails: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// The one read of the cache: an error is a counted miss (`failloud::cache_read`), the caller fetches the index from the store.
    async fn read(&self, pack: PackRef) -> Option<foyer::HybridCacheEntry<u128, CachedPackIndex>> {
        #[cfg(test)]
        if self.read_fails.load(std::sync::atomic::Ordering::SeqCst) {
            return crate::failloud::cache_read::<_, &str>(Err("injected read error"), &|| format!("pack {pack}"));
        }
        crate::failloud::cache_read(self.inner.get(&pack.cache_key()).await, &|| format!("pack {pack}"))
    }

    /// Get all index entries for a pack.
    ///
    /// Returns an `Arc<[PackIndexEntry]>` — callers share the cached slice
    /// without cloning ~14 KB of entry data per call.
    pub async fn get_entries(&self, pack: PackRef) -> Option<Arc<[PackIndexEntry]>> {
        let entry = self.read(pack).await?;
        Some(Arc::clone(&entry.value().0))
    }

    /// Insert pack index entries into the cache (fire-and-forget).
    /// Drop `pack`'s index from both tiers: a block it named failed its hash, so the next read asks the store again.
    pub fn remove(&self, pack: PackRef) {
        self.inner.remove(&pack.cache_key());
    }

    pub fn insert_entries(&self, pack: PackRef, entries: &[PackIndexEntry]) {
        self.inner
            .insert(pack.cache_key(), CachedPackIndex(Arc::from(entries)));
    }

    /// Look up a single block by chunk_offset within a cached pack index.
    ///
    /// Returns `(hash, pack_offset, comp_length)` on hit.
    pub async fn lookup_block(
        &self,
        pack: PackRef,
        chunk_offset: u32,
    ) -> Option<(Blake3Hash, u32, u32)> {
        // A disk-cache read error is served as a miss (the caller fetches the index from the store), counted so a failing disk shows.
        let entry = self.read(pack).await?;
        let entries = &entry.value().0;
        entries
            .binary_search_by_key(&chunk_offset, |e| e.chunk_offset)
            .ok()
            .map(|idx| {
                let e = &entries[idx];
                (e.hash, e.offset, e.comp_length)
            })
    }

    /// Close the cache, releasing file descriptors and flushing SSD state.
    #[allow(dead_code)]
    pub async fn close(&self) -> anyhow::Result<()> {
        self.inner.close().await.map_err(Into::into)
    }

    /// Collect all block hashes across multiple packs (for flush dedup).
    pub async fn known_hashes(&self, packs: &[PackRef]) -> HashSet<Blake3Hash> {
        let mut hashes = HashSet::new();
        for &pack in packs {
            if let Some(entries) = self.get_entries(pack).await {
                for entry in entries.iter() {
                    hashes.insert(entry.hash);
                }
            }
        }
        hashes
    }

    /// Build a merged (chunk_offset → (hash, comp_length)) map across multiple
    /// packs.
    ///
    /// Packs are iterated in order (oldest → newest, matching
    /// `VolumeManifest::chunk_pack_ids` ordering). Later entries overwrite
    /// earlier ones (newest wins). Used for cross-flush dedup (if a block's
    /// (chunk_offset, hash) matches the map, it's already in S3) and for the
    /// chunk's live-block count (`comp_length > 0`; 0 is a zero tombstone).
    ///
    /// Returns `None` if any pack index is missing from the cache. An
    /// incomplete map could cause the caller to skip a necessary upload
    /// (e.g., treating a zero block as deduped when a non-zero entry exists
    /// in the uncached pack). Callers must treat `None` as "dedup unsafe."
    pub async fn existing_blocks(&self, packs: &[PackRef]) -> Option<ExistingBlocks> {
        let mut map = ExistingBlocks::new();
        for &pack in packs {
            let entries = self.get_entries(pack).await?;
            for entry in entries.iter() {
                map.insert(entry.chunk_offset, (entry.hash, entry.comp_length));
            }
        }
        Some(map)
    }
}

/// A chunk's merged view: `chunk_offset → (hash, comp_length)`, newest wins.
pub type ExistingBlocks = std::collections::HashMap<u32, (Blake3Hash, u32)>;

/// Live blocks (newest entry non-zero) in `existing` after `new` entries are
/// applied over it, newest entry per `chunk_offset` winning (`new` is
/// `(chunk_offset, is_live)` per block the new pack writes; `is_live` = not a
/// zero tombstone). Exact for every input, duplicate offsets in `new` included
/// (`glidefs_kernels::live_after::live_after`); `None` only past `u32::MAX`.
pub fn live_blocks_after(
    existing: &ExistingBlocks,
    new: impl IntoIterator<Item = (u32, bool)>,
) -> Option<u32> {
    let old: Vec<(u32, bool)> = existing.iter().map(|(&offset, &(_, comp_length))| (offset, comp_length > 0)).collect();
    let new: Vec<(u32, bool)> = new.into_iter().collect();
    glidefs_kernels::live_after::live_after(&old, &new)
}

// ============================================================================
// Extent encoding: groups consecutive chunk_offsets into extents
// ============================================================================

/// Encode pack index entries as extents.
///
/// Format per extent:
///   start_chunk_offset: u32 LE
///   count:              u16 LE
///   per block: hash [u8; 16] + comp_length u32 LE
///
/// `offset` is implicit: PACK_HEADER_SIZE + cumulative comp_length.
fn extent_encode(entries: &[PackIndexEntry]) -> Vec<u8> {
    if entries.is_empty() {
        return Vec::new();
    }

    // ~20 bytes per entry + 6 bytes per extent header, few extents expected
    let mut buf = Vec::with_capacity(entries.len() * 20 + 64);
    let mut i = 0;

    while i < entries.len() {
        let start = i;
        let start_offset = entries[start].chunk_offset;

        // Find extent: consecutive chunk_offsets with diff == 1
        i += 1;
        while i < entries.len()
            && entries[i].chunk_offset == start_offset + (i - start) as u32
            && (i - start) < u16::MAX as usize
        {
            i += 1;
        }

        let count = (i - start) as u16;
        buf.extend_from_slice(&start_offset.to_le_bytes());
        buf.extend_from_slice(&count.to_le_bytes());

        for entry in &entries[start..i] {
            buf.extend_from_slice(entry.hash.as_bytes());
            buf.extend_from_slice(&entry.comp_length.to_le_bytes());
        }
    }

    buf
}

/// Decode extent-encoded data back to flat entries.
fn extent_decode(data: &[u8]) -> Option<Vec<PackIndexEntry>> {
    let mut entries = Vec::new();
    let mut pos = 0;
    let mut pack_offset = PACK_HEADER_SIZE as u32;

    while pos + 6 <= data.len() {
        let start_chunk_offset = u32::from_le_bytes(data[pos..pos + 4].try_into().ok()?);
        let count = u16::from_le_bytes(data[pos + 4..pos + 6].try_into().ok()?) as usize;
        pos += 6;

        for j in 0..count {
            if pos + 20 > data.len() {
                return None;
            }
            let mut hash = [0u8; 16];
            hash.copy_from_slice(&data[pos..pos + 16]);
            let comp_length = u32::from_le_bytes(data[pos + 16..pos + 20].try_into().ok()?);
            pos += 20;

            entries.push(PackIndexEntry {
                hash: Blake3Hash::from_bytes(hash),
                chunk_offset: start_chunk_offset + j as u32,
                offset: pack_offset,
                comp_length,
            });

            pack_offset += comp_length;
        }
    }

    if pos != data.len() {
        return None;
    }

    Some(entries)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn new_pack_id() -> PackRef {
        PackRef::Chunk(crate::block::pack::new_pack_id())
    }
    use tempfile::TempDir;

    /// Small cache sizes for tests (foyer needs real directories).
    async fn open_test_cache(dir: &Path) -> PackIndexCache {
        PackIndexCache::open_with_sizes(dir, 16 * 1024 * 1024, 64 * 1024 * 1024, false, false)
            .await
            .expect("failed to open test cache")
    }

    fn make_entry(chunk_offset: u32) -> PackIndexEntry {
        PackIndexEntry {
            hash: Blake3Hash([chunk_offset as u8; 16]),
            chunk_offset,
            offset: chunk_offset * 1000,
            comp_length: 65536,
        }
    }

    /// Create entries with realistic offsets (cumulative comp_length from PACK_HEADER_SIZE).
    fn make_consecutive_entries(start: u32, count: u32, comp_len: u32) -> Vec<PackIndexEntry> {
        let mut entries = Vec::new();
        let mut offset = PACK_HEADER_SIZE as u32;
        for i in 0..count {
            entries.push(PackIndexEntry {
                hash: Blake3Hash([(start + i) as u8; 16]),
                chunk_offset: start + i,
                offset,
                comp_length: comp_len,
            });
            offset += comp_len;
        }
        entries
    }

    /// An error after the runtime is built must return Err from inside a tokio runtime, not
    /// panic by dropping the cache's runtime on an async thread.
    #[tokio::test]
    async fn test_open_failure_after_runtime_build_is_an_error_not_a_panic() {
        let tmp = TempDir::new().unwrap();
        // The SSD file's path is a directory: the device build fails after the runtime exists.
        std::fs::create_dir_all(tmp.path().join("foyer_pack_index_v3/pack_index.cache")).unwrap();
        let r = PackIndexCache::open_with_sizes(tmp.path(), 1 << 20, 8 << 20, false, false).await;
        assert!(r.is_err());
    }

    /// Opening removes the retired v2 layout and nothing else: the live tier's directory (and what sits in it) survives a reopen. The kernel names the retired directories (`retired_names`, never the live tier), so no open can ask to remove the live one:
    /// `mut_retired_dirs_include_live` is red in the kernels test `the_live_tier_is_never_retired` (it retires the live tier, removed with its contents),
    /// and `mut_retired_dir_unseen` is red in the kernels test `a_retired_dir_is_licensed_only_when_it_is_there` (it licenses a directory nothing found).
    #[tokio::test]
    async fn test_open_removes_the_retired_layout_and_keeps_the_live_tier() {
        let tmp = TempDir::new().unwrap();
        let v2 = tmp.path().join("foyer_pack_index_v2");
        std::fs::create_dir_all(v2.join("sub")).unwrap();
        std::fs::write(v2.join("sub/block"), b"junk").unwrap();
        let live = tmp.path().join("foyer_pack_index_v3");
        std::fs::create_dir_all(&live).unwrap();
        std::fs::write(live.join("keep"), b"kept").unwrap();
        let _cache = PackIndexCache::open_with_sizes(tmp.path(), 1 << 20, 8 << 20, false, false).await.unwrap();
        assert!(!v2.exists(), "the retired layout is removed");
        assert_eq!(std::fs::read(live.join("keep")).unwrap(), b"kept", "the live tier is not");
    }

    #[tokio::test]
    async fn test_insert_and_get() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;

        let pack_id = new_pack_id();
        let entries = vec![make_entry(0), make_entry(5), make_entry(10)];
        cache.insert_entries(pack_id, &entries);

        let got = cache.get_entries(pack_id).await.expect("should find in cache");
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].chunk_offset, 0);
        assert_eq!(got[1].chunk_offset, 5);
        assert_eq!(got[2].chunk_offset, 10);
    }

    #[tokio::test]
    async fn test_miss_returns_none() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;
        assert!(cache.get_entries(PackRef::Chunk(0xDEADBEEF)).await.is_none());
    }

    #[tokio::test]
    async fn test_lookup_block() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;

        let pack_id = new_pack_id();
        let entries = vec![make_entry(10), make_entry(20), make_entry(30)];
        cache.insert_entries(pack_id, &entries);

        let (hash, offset, comp_len) = cache
            .lookup_block(pack_id, 20)
            .await
            .expect("should find block");
        assert_eq!(hash, Blake3Hash([20; 16]));
        assert_eq!(offset, 20000);
        assert_eq!(comp_len, 65536);

        // Miss: block not in pack
        assert!(cache.lookup_block(pack_id, 99).await.is_none());
    }

    #[tokio::test]
    async fn test_known_hashes() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;

        let pack1 = new_pack_id();
        let pack2 = new_pack_id();
        cache.insert_entries(pack1, &[make_entry(0), make_entry(1)]);
        cache.insert_entries(pack2, &[make_entry(2), make_entry(3)]);

        let hashes = cache.known_hashes(&[pack1, pack2]).await;
        assert_eq!(hashes.len(), 4);
        assert!(hashes.contains(&Blake3Hash([0; 16])));
        assert!(hashes.contains(&Blake3Hash([1; 16])));
        assert!(hashes.contains(&Blake3Hash([2; 16])));
        assert!(hashes.contains(&Blake3Hash([3; 16])));
    }

    #[tokio::test]
    async fn test_known_hashes_missing_pack() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;

        let pack1 = new_pack_id();
        cache.insert_entries(pack1, &[make_entry(0)]);

        // One real pack + one missing pack — should not error.
        let hashes = cache.known_hashes(&[pack1, PackRef::Chunk(0xDEADBEEF)]).await;
        assert_eq!(hashes.len(), 1);
    }

    #[tokio::test]
    async fn test_ssd_persistence() {
        let tmp = TempDir::new().unwrap();

        let pack_id = new_pack_id();
        let entries = make_consecutive_entries(42, 1, 65536);

        // Insert into first cache instance, then drop it
        {
            let cache = open_test_cache(tmp.path()).await;
            cache.insert_entries(pack_id, &entries);
            cache.inner.close().await.unwrap();
        }

        // Open a new cache instance (memory is fresh, SSD should have the data)
        let cache2 = open_test_cache(tmp.path()).await;
        let got = cache2
            .get_entries(pack_id)
            .await
            .expect("should find on SSD");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].chunk_offset, 42);
        assert_eq!(got[0].hash, entries[0].hash);
        assert_eq!(got[0].comp_length, 65536);
    }

    #[test]
    fn test_extent_encode_decode_round_trip() {
        // Consecutive entries (one extent)
        let entries = make_consecutive_entries(0, 500, 63000);
        let encoded = extent_encode(&entries);
        let decoded = extent_decode(&encoded).expect("should decode");

        assert_eq!(decoded.len(), entries.len());
        for (a, b) in entries.iter().zip(decoded.iter()) {
            assert_eq!(a.hash, b.hash);
            assert_eq!(a.chunk_offset, b.chunk_offset);
            assert_eq!(a.offset, b.offset);
            assert_eq!(a.comp_length, b.comp_length);
        }
    }

    #[test]
    fn test_extent_encode_multiple_extents() {
        // Two extents: 0-2 and 10-12 (gap at 3-9)
        let mut entries = Vec::new();
        let mut offset = PACK_HEADER_SIZE as u32;
        for co in [0, 1, 2, 10, 11, 12] {
            entries.push(PackIndexEntry {
                hash: Blake3Hash([co as u8; 16]),
                chunk_offset: co,
                offset,
                comp_length: 1000,
            });
            offset += 1000;
        }

        let encoded = extent_encode(&entries);
        let decoded = extent_decode(&encoded).expect("should decode");

        assert_eq!(decoded.len(), 6);
        for (a, b) in entries.iter().zip(decoded.iter()) {
            assert_eq!(a.hash, b.hash);
            assert_eq!(a.chunk_offset, b.chunk_offset);
            assert_eq!(a.offset, b.offset);
            assert_eq!(a.comp_length, b.comp_length);
        }
    }

    #[test]
    fn test_extent_encode_single_entry() {
        let entries = make_consecutive_entries(42, 1, 65536);
        let encoded = extent_encode(&entries);
        let decoded = extent_decode(&encoded).expect("should decode");
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].chunk_offset, 42);
        assert_eq!(decoded[0].offset, entries[0].offset);
    }

    #[test]
    fn test_extent_encode_empty() {
        let encoded = extent_encode(&[]);
        assert!(encoded.is_empty());
        let decoded = extent_decode(&encoded).expect("should decode");
        assert!(decoded.is_empty());
    }

    #[test]
    fn test_extent_encode_all_scattered() {
        // Every entry is its own extent (no consecutive offsets)
        let mut entries = Vec::new();
        let mut offset = PACK_HEADER_SIZE as u32;
        for co in [0, 5, 10, 100, 200] {
            entries.push(PackIndexEntry {
                hash: Blake3Hash([co as u8; 16]),
                chunk_offset: co,
                offset,
                comp_length: 2000,
            });
            offset += 2000;
        }

        let encoded = extent_encode(&entries);
        let decoded = extent_decode(&encoded).expect("should decode");
        assert_eq!(decoded.len(), 5);
        for (a, b) in entries.iter().zip(decoded.iter()) {
            assert_eq!(a.hash, b.hash);
            assert_eq!(a.chunk_offset, b.chunk_offset);
            assert_eq!(a.offset, b.offset);
            assert_eq!(a.comp_length, b.comp_length);
        }
    }

    #[test]
    fn test_extent_decode_rejects_truncated() {
        let entries = make_consecutive_entries(0, 3, 1000);
        let mut encoded = extent_encode(&entries);
        encoded.truncate(encoded.len() - 1); // corrupt
        assert!(extent_decode(&encoded).is_none());
    }

    #[test]
    fn test_code_round_trip() {
        use std::io::Cursor;

        let entries = make_consecutive_entries(0, 100, 63000);
        let cached = CachedPackIndex(Arc::from(entries.clone()));

        let mut buf = Vec::new();
        cached.encode(&mut buf).expect("encode should succeed");

        let decoded = CachedPackIndex::decode(&mut Cursor::new(&buf)).expect("decode should succeed");
        assert_eq!(decoded.0.len(), entries.len());
        for (a, b) in entries.iter().zip(decoded.0.iter()) {
            assert_eq!(a.hash, b.hash);
            assert_eq!(a.chunk_offset, b.chunk_offset);
            assert_eq!(a.offset, b.offset);
            assert_eq!(a.comp_length, b.comp_length);
        }

        // Verify compression: encoded should be smaller than raw 28B * 100
        assert!(buf.len() < 100 * 28, "compressed size {} should be < {}", buf.len(), 100 * 28);
    }

    #[tokio::test]
    async fn test_existing_blocks_all_cached() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;

        let pack_a = PackRef::Chunk(0xAAAA);
        let pack_b = PackRef::Chunk(0xBBBB);
        cache.insert_entries(pack_a, &[make_entry(0), make_entry(1)]);
        cache.insert_entries(pack_b, &[make_entry(1), make_entry(2)]);

        // Newest wins: pack_b's entry at offset 1 overrides pack_a's.
        let map = cache.existing_blocks(&[pack_a, pack_b]).await;
        assert!(map.is_some(), "all packs cached → Some");
        let map = map.unwrap();
        assert_eq!(map.len(), 3); // offsets 0, 1, 2
        // Offset 1: pack_b's hash (newest wins)
        assert_eq!(map[&1].0, make_entry(1).hash);
    }

    #[tokio::test]
    async fn test_existing_blocks_missing_pack_returns_none() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;

        let pack_a = PackRef::Chunk(0xAAAA);
        let pack_missing = PackRef::Chunk(0xDEAD);
        cache.insert_entries(pack_a, &[make_entry(0)]);
        // pack_missing is NOT in the cache.

        let map = cache.existing_blocks(&[pack_a, pack_missing]).await;
        assert!(map.is_none(), "missing pack → None (dedup unsafe)");
    }

    #[tokio::test]
    async fn test_existing_blocks_empty_input() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;

        let map = cache.existing_blocks(&[]).await;
        assert!(map.is_some(), "empty input → Some(empty map)");
        assert!(map.unwrap().is_empty());
    }

    fn tombstone(chunk_offset: u32) -> PackIndexEntry {
        PackIndexEntry { comp_length: 0, ..make_entry(chunk_offset) }
    }

    /// `live_blocks_after` over index entries applied oldest -> newest must
    /// equal a from-scratch "newest entry per offset, comp_length > 0" count.
    #[tokio::test]
    async fn test_live_blocks_after_overwrite_zero_and_unzero() {
        let tmp = TempDir::new().unwrap();
        let cache = open_test_cache(tmp.path()).await;
        cache.insert_entries(PackRef::Chunk(0xA), &[make_entry(0), make_entry(1), make_entry(2)]);
        let existing = cache.existing_blocks(&[PackRef::Chunk(0xA)]).await.unwrap();
        assert_eq!(live_blocks_after(&existing, []), Some(3));
        // overwrite 1 with new data: still 3
        assert_eq!(live_blocks_after(&existing, [(1, true)]), Some(3));
        // zero 1 (data -> zero): 2
        assert_eq!(live_blocks_after(&existing, [(1, false)]), Some(2));
        // new block 5: 4
        assert_eq!(live_blocks_after(&existing, [(5, true)]), Some(4));
        // zero a block that was never written: unchanged
        assert_eq!(live_blocks_after(&existing, [(9, false)]), Some(3));

        // zero -> data: tombstone at 1 in a newer pack, then written again.
        cache.insert_entries(PackRef::Chunk(0xB), &[tombstone(1)]);
        let existing = cache.existing_blocks(&[PackRef::Chunk(0xA), PackRef::Chunk(0xB)]).await.unwrap();
        assert_eq!(live_blocks_after(&existing, []), Some(2));
        assert_eq!(live_blocks_after(&existing, [(1, true)]), Some(3));
        // zeroing the tombstone again: unchanged
        assert_eq!(live_blocks_after(&existing, [(1, false)]), Some(2));
    }

    /// `live_after`: a block `new` zeroes twice is counted once (origin subtracted it twice and wrapped to a huge `u32`).
    #[test]
    fn a_block_zeroed_twice_is_counted_once() {
        let existing: ExistingBlocks = [(1u32, (Blake3Hash([1u8; 16]), 10u32)), (2u32, (Blake3Hash([2u8; 16]), 10u32))].into_iter().collect();
        assert_eq!(live_blocks_after(&existing, [(1, false), (1, false)]), Some(1));
        assert_eq!(live_blocks_after(&existing, [(1, false), (1, true)]), Some(2));
        assert_eq!(live_blocks_after(&existing, [(7, true), (7, true)]), Some(3));
    }

    /// A read error of the disk tier is served as a miss and counted, on both read paths (a call site that drops the error is red).
    #[tokio::test]
    async fn a_failing_read_is_a_counted_miss_on_both_read_paths() {
        use crate::failloud::{Leak, count};
        let dir = TempDir::new().unwrap();
        let cache = open_test_cache(dir.path()).await;
        let pack = new_pack_id();
        cache.insert_entries(pack, &[make_entry(1)]);
        let before = count(Leak::PackIndexCache);
        assert!(cache.get_entries(pack).await.is_some() && cache.lookup_block(pack, 1).await.is_some());
        assert_eq!(count(Leak::PackIndexCache), before, "a healthy read is not a leak");
        cache.read_fails.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(cache.get_entries(pack).await.is_none());
        assert_eq!(count(Leak::PackIndexCache), before + 1, "get_entries counts");
        assert!(cache.lookup_block(pack, 1).await.is_none());
        assert_eq!(count(Leak::PackIndexCache), before + 2, "lookup_block counts");
    }
}
