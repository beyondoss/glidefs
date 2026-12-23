//! Integration tests for GlideFS NBD cache.
//!
//! These tests verify the key architectural claims:
//! 1. Wake from any node - read-through cache fetches from S3
//! 2. Instant snapshot - flush() is local SSD only
//! 3. Failure recovery - graceful handling of S3/network failures
//! 4. Crash recovery - dirty blocks survive process crashes

mod attach_heal;
mod boot_replay;
mod chunk_prefetch;
mod interleaving;
mod interleaving_read_flush;
mod crash_recovery;
mod crash_under_load;
mod data_safety;
mod flush_ordering;
mod failure_injection;
mod fsck;
mod flush_safety;
mod fork_recovery;
mod gc;
mod property_tests;
mod snapshots;
mod read_ahead;
mod s3_degraded;
mod ssd_pressure;
mod stored_bytes;
mod superseded_export;
mod transport_stress;
mod trim;
mod wake_any_node;

use std::sync::{Arc, LazyLock};

use object_store::ObjectStore;
use tempfile::TempDir;

use glidefs::block::cache::{BlockCache, SimpleBlockCache};
use glidefs::block::content_store::ContentStore;
use glidefs::block::metrics::ExportMetrics;
use glidefs::block::pack_index_cache::PackIndexCache;
use glidefs::block::state::Active;
use glidefs::block::volume_manifest::VolumeManifest;
use glidefs::block::write_cache::{WriteCache, WriteCacheConfig};

const BLOCK_SIZE: usize = 128 * 1024; // 128KB
const DEVICE_SIZE: u64 = 256 * 1024 * 1024; // 256MB (enough for multi-pack tests at 500 blocks/pack)

/// Process-global shared PackIndexCache.
///
/// Foyer's SSD tier doesn't release file descriptors on drop. Creating one per
/// test exhausts the FD limit and causes SIGSEGV on CI. A single shared cache
/// avoids this — entries are keyed by PackId so tests don't interfere.
static SHARED_PACK_INDEX_CACHE: LazyLock<Arc<PackIndexCache>> = LazyLock::new(|| {
    // LazyLock is initialized inside a #[tokio::test] runtime, so we can't call
    // Runtime::new() (panics with "cannot start a runtime from within a runtime").
    // Spawn a std thread to create and leak a dedicated runtime for foyer's background tasks.
    let cache = std::thread::spawn(|| {
        let rt = tokio::runtime::Runtime::new()
            .expect("failed to create runtime for pack index cache");
        let dir = TempDir::new().expect("failed to create temp dir for shared pack index cache");
        let dir = Box::leak(Box::new(dir));
        let cache = rt.block_on(PackIndexCache::open(dir.path()))
            .expect("failed to open pack index cache");
        // Leak the runtime so foyer's background tasks keep running.
        std::mem::forget(rt);
        cache
    })
    .join()
    .expect("failed to initialize shared pack index cache");
    Arc::new(cache)
});

/// A volume's manifest is its head's (DESIGN-v5.1 s2): the stored bytes and version, as `ContentStore::get_manifest` answers for a base.
pub trait StoredVolumeManifest {
    async fn volume_manifest(&self, name: &str) -> Result<Option<(Vec<u8>, Option<String>)>, glidefs::head::Error>;
}

impl StoredVolumeManifest for ContentStore {
    async fn volume_manifest(&self, name: &str) -> Result<Option<(Vec<u8>, Option<String>)>, glidefs::head::Error> {
        let heads = self.heads().expect("the test store has a head register");
        Ok(heads.read(name).await?.map(|r| (r.body.manifest.to_vec(), Some(r.etag))))
    }
}

/// The incarnation a volume's head holds: a volume's snapshots and owner markers are keyed by it (`snap_inc`, DESIGN-v5.2 P7b).
pub async fn head_inc(content_store: &ContentStore, name: &str) -> u128 {
    let heads = content_store.heads().unwrap();
    heads.read(name).await.unwrap().expect("the volume has a head").head().inc
}

/// Whether a pack a manifest names is on S3: a volume's packs are `p/` objects named by their `PackRef` (layout v5.1), not `chunks/` ones.
pub async fn pack_on_s3(content_store: &ContentStore, pack: &glidefs::block::pack_ref::PackRef, chunk_idx: u32) -> bool {
    let key = object_store::path::Path::from(pack.key(content_store.base_path(), chunk_idx));
    content_store.object_store().head(&key).await.is_ok()
}

/// Hold the volume's head (V_own and V_a, DESIGN-v5.1 s2.3) as the lib harness does: a flush names its packs at the head's next slot and
/// fails loudly (`NoPackSlot`) with none. The head is created blank at token 0, or attached at token 0 when the volume already has one.
pub async fn hold_head(
    cache: &WriteCache<Active>,
    content_store: &ContentStore,
    name: &str,
    volume_manifest: &parking_lot::RwLock<VolumeManifest>,
) {
    let heads = content_store.heads().unwrap();
    let blank = volume_manifest.read().serialize().unwrap();
    let handle = match heads
        .create_unheld(name, 0, glidefs::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), blank.into())
        .await
        .unwrap()
    {
        glidefs::head::Created::Created(handle, _) => handle,
        _ => heads.attach(name, 0).await.unwrap(),
    };
    cache.set_head(Arc::new(handle)).await;
}

/// Shared test harness: creates a WriteCache with ContentStore + PackIndexCache + VolumeManifest + SimpleBlockCache.
///
/// Returns all components needed for the flush/read API.
#[allow(clippy::type_complexity)]
pub async fn create_test_cache(
    temp_dir: &TempDir,
    name: &str,
    s3: Arc<dyn ObjectStore>,
) -> (
    Arc<WriteCache<Active>>,
    ContentStore,
    Arc<PackIndexCache>,
    Arc<parking_lot::RwLock<VolumeManifest>>,
    Arc<dyn BlockCache>,
    Arc<ExportMetrics>,
) {
    let config = WriteCacheConfig {
        cache_dir: temp_dir.path().to_path_buf(),
        device_name: name.to_string(),
        device_size: DEVICE_SIZE,
        block_size: BLOCK_SIZE,
    };

    let metrics = Arc::new(ExportMetrics::new());
    let content_store = ContentStore::new_for_test(s3, "test");
    let pack_index_cache = Arc::clone(&*SHARED_PACK_INDEX_CACHE);
    let volume_manifest = Arc::new(parking_lot::RwLock::new(
        VolumeManifest::new(DEVICE_SIZE, BLOCK_SIZE as u32),
    ));
    let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));

    let cache = WriteCache::open(config).expect("Failed to open cache");
    let cache = cache.skip_recovery_for_test();
    hold_head(&cache, &content_store, name, &volume_manifest).await;

    (
        Arc::new(cache),
        content_store,
        pack_index_cache,
        volume_manifest,
        clean_cache,
        metrics,
    )
}

/// Cold reader: creates a WriteCache whose reads go through VolumeManifest + PackIndexCache + S3.
///
/// After a writer calls `flush_to_s3`, the VolumeManifest in S3 contains pack IDs.
/// This helper downloads the VolumeManifest, opens a fresh WriteCache (local SSD starts
/// empty), and `read` resolves blocks through VolumeManifest -> PackIndexCache -> S3.
pub async fn create_cold_reader(
    temp_dir: &TempDir,
    name: &str,
    s3: Arc<dyn ObjectStore>,
) -> (
    Arc<WriteCache<Active>>,
    ContentStore,
    Arc<PackIndexCache>,
    Arc<parking_lot::RwLock<VolumeManifest>>,
    Arc<dyn BlockCache>,
    Arc<ExportMetrics>,
) {
    let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test");

    // Fetch VolumeManifest from S3
    let volume_manifest = match content_store.volume_manifest(name).await {
        Ok(Some((data, _etag))) => Arc::new(parking_lot::RwLock::new(
            VolumeManifest::deserialize(&data).expect("failed to deserialize volume manifest"),
        )),
        Ok(None) => panic!("volume manifest should exist in S3 for cold reader"),
        Err(e) => panic!("failed to fetch volume manifest: {}", e),
    };

    let pack_index_cache = Arc::clone(&*SHARED_PACK_INDEX_CACHE);

    let config = WriteCacheConfig {
        cache_dir: temp_dir.path().to_path_buf(),
        device_name: name.to_string(),
        device_size: DEVICE_SIZE,
        block_size: BLOCK_SIZE,
    };

    let metrics = Arc::new(ExportMetrics::new());
    let clean_cache: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));

    let cache = WriteCache::open_fresh_active(config)
        .expect("Failed to open fresh cache for cold reader");

    (
        Arc::new(cache),
        content_store,
        pack_index_cache,
        volume_manifest,
        clean_cache,
        metrics,
    )
}

/// What a snapshot delete and the collector's removal of its object leave: the snapshot's tomb, no object, no owner markers. Production deletes
/// only the tomb and the markers (`ExportRouter::delete_export_snapshot`); the collector removes the object (`gc_pass`).
pub async fn delete_snapshot_and_object(cs: &ContentStore, s3: &Arc<dyn ObjectStore>, name: &str, inc: u128, sequence: u64) {
    cs.put_snapshot_tomb(name, inc, sequence).await.unwrap();
    let key = glidefs::block::manifest::snapshot_s3_key(name, inc, sequence);
    s3.delete(&object_store::path::Path::from(format!("test/{key}"))).await.unwrap();
    cs.delete_snapshot(name, inc, sequence, glidefs_kernels::snapshot_delete::step_go(glidefs_kernels::snapshot_delete::Del { phase: glidefs_kernels::snapshot_delete::Phase::Entry }, glidefs_kernels::snapshot_delete::Obs::Ok, inc, sequence).1.unwrap()).await.unwrap();
}
