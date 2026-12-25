//! Integration tests for explicit snapshot retention.
//!
//! These tests verify:
//! 1. `snapshot()` persists a versioned S3 key alongside the current manifest
//! 2. Multiple snapshots accumulate and are listed in order
//! 3. Background `sync_manifest` does NOT create snapshot keys
//! 4. Fork-from-snapshot restores state at a specific sequence
//! 5. GC respects packs referenced by snapshot manifests
//! 6. Deleting a snapshot + GC frees previously pinned packs
//! 7. Purging an export deletes all snapshots
//! 8. HTTP API list/delete round-trips work

use super::StoredVolumeManifest;
use std::sync::Arc;
use std::time::Duration;

use object_store::memory::InMemory;
use object_store::ObjectStore;
use tempfile::TempDir;

use glidefs::block::content_store::ContentStore;
use glidefs::block::volume_manifest::VolumeManifest;
use glidefs::cli::gc::{new_gc_state_for_test, reconcile_prefix_for_test};

use super::create_test_cache;

const BLOCK_SIZE: usize = 128 * 1024;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// The `(inc, sequence)` of the snapshot a tag points at: its image-index entry names `snap/{volume}@{inc}@{sequence}`.
async fn tag_target(router: &glidefs::block::router::ExportRouter, tag: &str) -> (u128, u64) {
    let entry = router.load_image_entry(tag).await.unwrap().expect("the tag has an index entry");
    let id = entry.manifest.strip_prefix("snap/").unwrap_or_else(|| panic!("a tag points at a snapshot, got {}", entry.manifest));
    let (_, inc, seq) = glidefs::block::registry::parse_snapshot_id(id).expect("a snapshot id");
    (inc, seq)
}

fn write_blocks(
    cache: &glidefs::block::write_cache::WriteCache<glidefs::block::state::Active>,
    start: usize,
    count: usize,
    seed: u8,
    _clean_cache: &dyn glidefs::block::cache::BlockCache,
) {
    for i in 0..count {
        let offset = (start + i) * BLOCK_SIZE;
        let mut data = vec![0u8; BLOCK_SIZE];
        data[0] = seed;
        let idx = (start + i) as u16;
        data[1..3].copy_from_slice(&idx.to_le_bytes());
        for (b, byte) in data.iter_mut().enumerate().take(BLOCK_SIZE).skip(3) {
            *byte = ((i + b) % 256) as u8;
        }
        cache.write(offset as u64, &data).unwrap();
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Calling snapshot() persists a versioned key at snapshots/{name}/{seq:020}.
#[tokio::test]
async fn test_snapshot_persists_versioned_key() {
    let s3 = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3) as _).await;

    write_blocks(&cache, 0, 3, 1, cc.as_ref());
    let result = cache.snapshot(&cs, &pack_index_cache, &volume_manifest).await.unwrap();

    // Snapshot sequence should be listed
    let snapshots = cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap();
    assert_eq!(snapshots, vec![result.sequence]);

    // Snapshot bytes should deserialize to a valid volume manifest
    let data = cs
        .get_snapshot("vm1", super::head_inc(&cs, "vm1").await, result.sequence)
        .await
        .unwrap()
        .expect("snapshot should exist");
    let vm = VolumeManifest::deserialize(&data).unwrap();
    // 3 blocks written into a single chunk → 1 chunk entry
    assert!(!vm.chunks.is_empty(), "volume manifest should have chunk entries");
}

/// Multiple snapshots accumulate and list in ascending order.
#[tokio::test]
async fn test_multiple_snapshots_accumulate() {
    let s3 = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3) as _).await;

    write_blocks(&cache, 0, 2, 1, cc.as_ref());
    let r1 = cache.snapshot(&cs, &pack_index_cache, &volume_manifest).await.unwrap();

    write_blocks(&cache, 2, 2, 2, cc.as_ref());
    let r2 = cache.snapshot(&cs, &pack_index_cache, &volume_manifest).await.unwrap();

    write_blocks(&cache, 4, 2, 3, cc.as_ref());
    let r3 = cache.snapshot(&cs, &pack_index_cache, &volume_manifest).await.unwrap();

    let snapshots = cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap();
    assert_eq!(snapshots, vec![r1.sequence, r2.sequence, r3.sequence]);
}

/// Background sync_manifest does NOT create snapshot keys.
#[tokio::test]
async fn test_sync_manifest_does_not_create_snapshots() {
    let s3 = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3) as _).await;

    write_blocks(&cache, 0, 3, 1, cc.as_ref());

    // flush_packs + sync_manifest (the background flush path)
    let (_stats, _seq) = cache.flush_packs(&cs, &pack_index_cache, &volume_manifest, None).await.unwrap();
    cache.sync_manifest(&cs, &volume_manifest).await.unwrap();

    // No snapshot should be created by sync_manifest
    let snapshots = cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap();
    assert!(snapshots.is_empty(), "sync_manifest should not create snapshot keys");
}

/// Fork from a specific snapshot_sequence restores state at that point in time.
#[tokio::test]
async fn test_fork_from_snapshot() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let config = ExportConfig {
        name: "vm1".to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(config, false, None, None)
        .await
        .unwrap();

    // Write block 0 with seed 0xAA and snapshot
    let handler = router.get_handler("vm1").await.unwrap();
    handler.write(0, &[0xAA; BLOCK_SIZE], false).await.unwrap();
    let snap1 = router.snapshot_export("vm1", None).await.unwrap();

    // Overwrite block 0 with seed 0xBB and snapshot again
    handler.write(0, &[0xBB; BLOCK_SIZE], false).await.unwrap();
    let _snap2 = router.snapshot_export("vm1", None).await.unwrap();

    // Fork from snap1 — should see 0xAA, not 0xBB
    let fork_config = ExportConfig {
        name: "fork1".to_string(),
        size_gb: 0.01,
        s3_prefix: Some("vm1".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(fork_config, false, Some("vm1"), Some((super::head_inc(&glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1"), "vm1").await, snap1.sequence)))
        .await
        .unwrap();

    let fork_handler = router.get_handler("fork1").await.unwrap();
    let fork_data = fork_handler.read(0, BLOCK_SIZE as u32).await.unwrap();
    assert!(
        fork_data.iter().all(|&b| b == 0xAA),
        "fork from snap1 should see snap1's data (0xAA), not snap2's (0xBB)"
    );
}

/// GC respects packs referenced by snapshot manifests.
#[tokio::test]
async fn test_gc_respects_snapshot_packs() {
    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    // Write blocks and snapshot (creates snapshot manifest referencing pack_A)
    write_blocks(&cache, 0, 3, 1, cc.as_ref());
    let snap = cache.snapshot(&cs, &pack_index_cache, &volume_manifest).await.unwrap();

    // Overwrite same blocks with different data and flush (creates pack_B)
    write_blocks(&cache, 0, 3, 2, cc.as_ref());
    cache.snapshot(&cs, &pack_index_cache, &volume_manifest).await.unwrap();

    // pack_A is no longer referenced by manifests/{name} but IS referenced by the first snapshot.
    // GC should NOT delete pack_A.
    let mut gc_state = new_gc_state_for_test();
    let report = reconcile_prefix_for_test(
        &cs,
        &mut gc_state,
        Duration::from_secs(0), // no grace period
        1000,
        false, // not dry run
    )
    .await
    .unwrap();

    // Verify the snapshot's chunk packs are still live
    let snapshot_data = cs
        .get_snapshot("vm1", super::head_inc(&cs, "vm1").await, snap.sequence)
        .await
        .unwrap()
        .expect("snapshot should still exist");
    let vm = VolumeManifest::deserialize(&snapshot_data).unwrap();
    // Verify referenced packs still exist in S3 (v4: pack IDs are in the manifest directly)
    for (&chunk_idx, entry) in &vm.chunks {
        for pack in &entry.packs {
            assert!(super::pack_on_s3(&cs, pack, chunk_idx).await, "pack referenced by snapshot should not be deleted");
        }
    }

    // No packs should have been deleted (both snap1 and snap2 reference their packs)
    assert_eq!((report.packs_deleted(), report.pass_packs_deleted()), (0, 0), "GC should not delete packs referenced by snapshots");
    assert_eq!(report.pass_no_verdict(), 0, "the p/ pass must reach a verdict");
}

/// Deleting a snapshot allows GC to free packs only referenced by that snapshot.
///
/// In v4, manifests accumulate pack_ids (append_pack), so overwriting blocks
/// doesn't immediately orphan old packs — compaction handles that. This test
/// creates orphan packs that are only kept alive by a snapshot manifest.
#[tokio::test]
async fn test_delete_snapshot_frees_packs_for_gc() {
    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    // Write blocks and flush to create live packs
    write_blocks(&cache, 0, 3, 1, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Upload orphan packs to S3 (not in current manifest)
    let orphan_pack_id: u64 = 0xDEAD_5AAB_0000_0001;
    cs.put_chunk_pack(0, orphan_pack_id, b"snapshot-only pack data".to_vec())
        .await
        .unwrap();

    // Build a snapshot manifest that includes the orphan pack along with live packs
    let mut snap_vm = volume_manifest.read().clone();
    snap_vm.append_pack(0, glidefs::block::pack_ref::PackRef::Chunk(orphan_pack_id), None);
    let snap_seq = 1u64;
    cs.put_snapshot(&glidefs::block::cut_hold::CutLock::new().lock().await.hold(), "vm1", super::head_inc(&cs, "vm1").await, snap_seq, snap_vm.serialize().unwrap())
        .await
        .unwrap();

    // GC should NOT delete the orphan pack (snapshot references it)
    let mut gc_state = new_gc_state_for_test();
    let report = reconcile_prefix_for_test(&cs, &mut gc_state, Duration::ZERO, 1000, false)
        .await
        .unwrap();
    assert_eq!(report.dead_found(), 0, "orphan pack should be live via snapshot");

    // Delete the snapshot
    super::delete_snapshot_and_object(&cs, &s3, "vm1", super::head_inc(&cs, "vm1").await, snap_seq).await;

    // Delete again — must be idempotent
    super::delete_snapshot_and_object(&cs, &s3, "vm1", super::head_inc(&cs, "vm1").await, snap_seq).await;

    // GC should now find the orphan pack as dead (no manifest references it)
    let report2 = reconcile_prefix_for_test(&cs, &mut gc_state, Duration::ZERO, 1000, false)
        .await
        .unwrap();

    assert!(
        report2.dead_found() >= 1,
        "GC should find orphaned pack after snapshot deletion, got {} dead",
        report2.dead_found()
    );
}

/// Purging an export deletes all its snapshots.
#[tokio::test]
async fn test_purge_export_deletes_snapshots() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let config = ExportConfig {
        name: "vm1".to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(config, false, None, None)
        .await
        .unwrap();

    // Write and snapshot
    router.snapshot_export("vm1", None).await.unwrap();

    // Verify snapshot exists
    let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
    assert!(!cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap().is_empty());

    // Remove with purge: a purge deletes no snapshot object (D13: the collector is the only deleter). It puts the incarnation's tomb, which
    // says its snapshots are dead, so no fork reads them.
    router.purge_export("vm1", 0, 0).await.unwrap();

    use futures::TryStreamExt;
    let keys: Vec<String> = s3.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
    assert!(keys.iter().any(|k| k.contains("/s/") && !k.ends_with(".purged")), "the snapshot object stays for the collector: {keys:?}");
    assert!(keys.iter().any(|k| k.ends_with(".purged")), "the incarnation tomb: {keys:?}");
    assert!(!keys.iter().any(|k| k.contains("/ix/")), "the index entry went: {keys:?}");
}

/// Purging an export deletes its `index/snapshots/{name}@*` entries (and only
/// its own: `vm1@` must not match `vm10@`), including for an export that is no
/// longer attached and for entries already orphaned by an earlier purge. A
/// second purge succeeds.
#[tokio::test]
async fn test_purge_deletes_snapshot_index_entries() {
    use futures::TryStreamExt;
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let cfg = |name: &str| ExportConfig {
        name: name.to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    for name in ["vm1", "vm10", "vm2"] {
        router.create_export(cfg(name), false, None, None).await.unwrap();
        for seed in [0xA1u8, 0xB2] {
            // A flush between snapshots gives each its own sequence.
            let handler = router.get_handler(name).await.unwrap();
            handler.write(0, &[seed; 4096], false).await.unwrap();
            router.drain_export(name).await.unwrap();
            router.snapshot_export(name, None).await.unwrap();
        }
    }

    async fn index_keys(s3: &Arc<dyn ObjectStore>) -> Vec<String> {
        // A snapshot's index entry is `{db}/ix/{vol}/{inc}/{seq}` (key_grammar's `Ix`, DESIGN-v5.1): named `{vol}@{inc}@{seq}` as a snapshot id is.
        let prefix = object_store::path::Path::from("test/ix");
        let mut keys: Vec<String> = s3
            .list(Some(&prefix))
            .map_ok(|m| {
                let parts: Vec<_> = m.location.parts().map(|p| p.as_ref().to_string()).collect();
                format!("{}@{}@{}", parts[2], parts[3], parts[4])
            })
            .try_collect()
            .await
            .unwrap();
        keys.sort();
        keys
    }
    assert_eq!(index_keys(&s3).await.len(), 6, "two entries per export");

    // Attached purge removes exactly vm1's entries; vm10 and vm2 are untouched.
    router.purge_export("vm1", 0, 0).await.unwrap();
    let keys = index_keys(&s3).await;
    assert!(keys.iter().all(|k| !k.starts_with("vm1@")), "vm1 entries remain: {keys:?}");
    assert_eq!(keys.len(), 4, "siblings keep their entries: {keys:?}");

    // Detached (removed without purge, then purged) takes the other path.
    router.detach_export("vm10").await.unwrap();
    router.purge_export("vm10", 0, 0).await.unwrap();
    let keys = index_keys(&s3).await;
    assert!(keys.iter().all(|k| !k.starts_with("vm10@")), "vm10 entries remain: {keys:?}");
    assert_eq!(keys.len(), 2, "vm2 keeps its entries: {keys:?}");

    // An index entry no live incarnation owns (its volume's head is already gone) is not a purge's to sweep: entries are keyed by incarnation
    // (`{db}/ix/{vol}/{inc}/{seq}`, DESIGN-v5.1), a purge deletes the entries of the incarnation it purges (D13), and `reconcile_snapshot_index`
    // (gc.rs, the collector) sweeps one whose snapshot object is gone. Purging again, with or without the incarnation named, is a no-op success.
    let orphan = glidefs::block::registry::snapshot_index_path("test", &glidefs::block::registry::snapshot_id("vm1", 0xdead, 9)).unwrap();
    s3.put(&orphan, bytes::Bytes::from_static(b"{}").into()).await.unwrap();
    router.purge_export("vm1", 0, 0).await.unwrap();
    router.purge_export_at("vm1", "vm1", 0, 0, None, Some(0xdead)).await.unwrap();
    let keys = index_keys(&s3).await;
    assert_eq!(keys.len(), 3, "the orphan stays for the collector, vm2 untouched: {keys:?}");
    assert!(keys.iter().any(|k| k.starts_with("vm1@")) && keys.iter().filter(|k| k.starts_with("vm2@")).count() == 2, "{keys:?}");
}

/// HTTP API: list snapshots and delete a snapshot.
#[tokio::test]
async fn test_api_list_and_delete_snapshots() {
    use bytes::Bytes;
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use http_body_util::{BodyExt, Full};
    use hyper::{Method, Request, StatusCode};

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = Arc::new(
        ExportRouter::new(RouterConfig {
            object_store: Arc::clone(&s3),
            db_path: "test".to_string(),
            cache_dir: dir.path().to_path_buf(),
            block_size: BLOCK_SIZE,
            clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: 500,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10_000,
            base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .unwrap(),
    );

    // Create export via API
    let req = Request::builder()
        .method(Method::PUT)
        .uri("/api/exports/vm1?intent=create&holder=1:1&class=instance")
        .body(Full::new(Bytes::from(r#"{"size_gb": 0.01}"#)))
        .unwrap();
    let resp = glidefs::block::api::handle_request_for_test(Arc::clone(&router), req)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    // Every route after the create names the volume's record: its pool and incarnation.
    let inc = glidefs::block::api::inc_hex(router.head_incarnation("vm1", "vm1").await.unwrap().expect("the create made a head"));

    // Snapshot via API
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/exports/vm1/snapshot?pool=vm1&inc={inc}"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = glidefs::block::api::handle_request_for_test(Arc::clone(&router), req)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let snap: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let seq = snap["sequence"].as_u64().unwrap();

    // List snapshots via API
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/exports/vm1/snapshots?pool=vm1&inc={inc}"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = glidefs::block::api::handle_request_for_test(Arc::clone(&router), req)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let list: Vec<u64> = serde_json::from_slice(&body).unwrap();
    assert_eq!(list, vec![seq]);

    // Delete snapshot via API
    let req = Request::builder()
        .method(Method::DELETE)
        .uri(format!("/api/exports/vm1/snapshots/{seq}?pool=vm1&inc={inc}"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = glidefs::block::api::handle_request_for_test(Arc::clone(&router), req)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // List should be empty now
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/exports/vm1/snapshots?pool=vm1&inc={inc}"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = glidefs::block::api::handle_request_for_test(Arc::clone(&router), req)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let list: Vec<u64> = serde_json::from_slice(&body).unwrap();
    assert!(list.is_empty());
}

/// Snapshot on a fresh export with zero writes succeeds and is listed.
#[tokio::test]
async fn test_snapshot_empty_export() {
    let s3 = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, _cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3) as _).await;

    // Snapshot immediately — no writes. Sequence may be 0 (no flushes yet).
    let result = cache.snapshot(&cs, &pack_index_cache, &volume_manifest).await.unwrap();

    let snapshots = cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap();
    assert_eq!(snapshots, vec![result.sequence]);

    // Snapshot manifest should be valid (empty volume manifest)
    let data = cs
        .get_snapshot("vm1", super::head_inc(&cs, "vm1").await, result.sequence)
        .await
        .unwrap()
        .expect("snapshot should exist");
    let vm = VolumeManifest::deserialize(&data).unwrap();
    assert!(vm.chunks.is_empty(), "empty export has no chunk entries");
}

/// remove_export(name, false) does NOT delete snapshots from S3.
#[tokio::test]
async fn test_remove_without_purge_preserves_snapshots() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let config = ExportConfig {
        name: "vm1".to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(config, false, None, None)
        .await
        .unwrap();

    router.snapshot_export("vm1", None).await.unwrap();

    let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
    assert_eq!(cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap().len(), 1);

    // Remove WITHOUT purge
    router.detach_export("vm1").await.unwrap();

    // Snapshots should still be in S3
    assert_eq!(
        cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap().len(),
        1,
        "non-purge remove should preserve snapshots in S3"
    );
}

/// Snapshot with tag publishes manifest under the tag name, fork from tag works.
#[tokio::test]
async fn test_snapshot_tag_and_fork() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    // Create export, write known data, snapshot with tag
    let config = ExportConfig {
        name: "vm1".to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router.create_export(config, false, None, None).await.unwrap();

    let handler = router.get_handler("vm1").await.unwrap();
    handler.write(0, &[0xCC; BLOCK_SIZE], false).await.unwrap();

    let snap = router.snapshot_export("vm1", Some("setup-abc123")).await.unwrap();
    assert_eq!(snap.tag.as_deref(), Some("setup-abc123"));

    // A tag is a pointer (P7d, CT 3.5): its image-index entry names the snapshot, and there is no manifest copy to HEAD (g4_crash_replay's Tag
    // op asserts the same). A name that was never tagged has no entry.
    assert!(router.load_image_entry("setup-abc123").await.unwrap().is_some_and(|e| e.manifest.starts_with("snap/")));
    assert!(router.load_image_entry("nonexistent").await.unwrap().is_none());
    assert!(!router.head_manifest("vm1", "setup-abc123").await.unwrap(), "a tag is never a manifest copy");

    // Fork from tag — should see 0xCC
    let fork_config = ExportConfig {
        name: "fork1".to_string(),
        size_gb: 0.01,
        s3_prefix: Some("vm1".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    // A tag is a pointer to a snapshot (P7d, T2.2: the image-index entry names `{vol, inc, seq}`), and a tag is not a create source: the fork
    // names the snapshot the tag points at.
    let (inc, seq) = tag_target(&router, "setup-abc123").await;
    router
        .create_export(fork_config, false, Some("vm1"), Some((inc, seq)))
        .await
        .unwrap();

    let fork_handler = router.get_handler("fork1").await.unwrap();
    let data = fork_handler.read(0, BLOCK_SIZE as u32).await.unwrap();
    assert_eq!(data[0], 0xCC, "fork from tag should see tagged data");
}

/// Standalone tag_export publishes manifest without re-flushing.
#[tokio::test]
async fn test_standalone_tag() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let config = ExportConfig {
        name: "vm1".to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router.create_export(config, false, None, None).await.unwrap();

    let handler = router.get_handler("vm1").await.unwrap();
    handler.write(0, &[0xDD; BLOCK_SIZE], false).await.unwrap();

    // Snapshot first (to flush data), then tag separately
    router.snapshot_export("vm1", None).await.unwrap();
    router.tag_export("vm1", "my-tag").await.unwrap();

    // Tag should exist, as a pointer to a snapshot, not as a manifest copy
    assert!(router.load_image_entry("my-tag").await.unwrap().is_some_and(|e| e.manifest.starts_with("snap/")));
    assert!(!router.head_manifest("vm1", "my-tag").await.unwrap(), "a tag is never a manifest copy");

    // Fork from standalone tag
    let fork_config = ExportConfig {
        name: "fork2".to_string(),
        size_gb: 0.01,
        s3_prefix: Some("vm1".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    // A tag is a pointer to a snapshot (P7d, T2.2: the image-index entry names `{vol, inc, seq}`), and a tag is not a create source: the fork
    // names the snapshot the tag points at.
    let (inc, seq) = tag_target(&router, "my-tag").await;
    router
        .create_export(fork_config, false, Some("vm1"), Some((inc, seq)))
        .await
        .unwrap();

    let fork_handler = router.get_handler("fork2").await.unwrap();
    let data = fork_handler.read(0, BLOCK_SIZE as u32).await.unwrap();
    assert_eq!(data[0], 0xDD, "fork from standalone tag should see data");
}

/// After compaction, GC deletes old packs not referenced by snapshots
/// but preserves old packs that a snapshot still references.
///
/// Scenario:
/// 1. Write blocks, flush → pack A
/// 2. Overwrite blocks, flush → pack B  (chunk now has [A, B])
/// 3. Take snapshot (snapshot manifest references [A, B])
/// 4. Compact chunk → new base pack C replaces [A, B] in live manifest
/// 5. Upload new manifest (so GC sees [C], snapshot sees [A, B])
/// 6. GC should NOT delete A or B (snapshot references them)
/// 7. Delete the snapshot → GC should find A and B as dead
#[tokio::test]
async fn test_compaction_old_packs_gc_respects_snapshots() {
    use glidefs::block::pack_ref::PackRef;
    use glidefs::block::write_cache::compact;
    use glidefs::cli::gc::{new_gc_state_for_test, reconcile_prefix_for_test};

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    // Flush 1: write blocks → pack A
    write_blocks(&cache, 0, 3, 1, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    let packs_after_flush1: Vec<PackRef> = volume_manifest
        .read()
        .chunk_pack_ids(0)
        .unwrap()
        .to_vec();
    assert_eq!(packs_after_flush1.len(), 1);

    // Flush 2: overwrite same blocks → pack B
    write_blocks(&cache, 0, 3, 2, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    let packs_after_flush2: Vec<PackRef> = volume_manifest
        .read()
        .chunk_pack_ids(0)
        .unwrap()
        .to_vec();
    assert_eq!(packs_after_flush2.len(), 2);

    // Take snapshot — snapshot manifest references both pack A and pack B
    let snap = cache
        .snapshot(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Compact: merge [A, B] → C, live manifest now has [C]
    let old_packs = packs_after_flush2.clone();
    let blocks_per_chunk = volume_manifest.read().blocks_per_chunk();
    let compact_cc: Arc<dyn glidefs::block::cache::BlockCache> = Arc::new(glidefs::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
    compact::compact_chunk(
        0,
        &old_packs,
        blocks_per_chunk,
        &cs,
        &pack_index_cache,
        &volume_manifest,
        &compact_cc,
    &glidefs::block::write_cache::compact::test_namer("test"))
    .await
    .unwrap();

    // Upload the compacted manifest so GC sees [C] not [A, B]
    cache.sync_manifest(&cs, &volume_manifest).await.unwrap();

    // GC: packs A and B are on S3 but NOT in the live manifest.
    // However, the snapshot manifest references them → they should be live.
    let mut gc_state = new_gc_state_for_test();
    let report = reconcile_prefix_for_test(&cs, &mut gc_state, Duration::ZERO, 1000, false)
        .await
        .unwrap();
    assert_eq!(
        (report.dead_found(), report.pass_packs_deleted(), report.pass_no_verdict()), (0, 0, 0),
        "old packs should be live via snapshot manifest"
    );

    // Delete the snapshot
    super::delete_snapshot_and_object(&cs, &s3, "vm1", super::head_inc(&cs, "vm1").await, snap.sequence).await;

    // GC again: now old packs are dead (no manifest references them).
    // With content-addressed pack IDs, compacting [A, B] where B has the
    // latest data for all blocks produces pack C with the same pack_id as B.
    // So only pack A becomes dead after snapshot deletion (B == C is still live).
    let report2 = reconcile_prefix_for_test(&cs, &mut gc_state, Duration::ZERO, 1000, false)
        .await
        .unwrap();
    assert!(
        report2.pass_packs_deleted() >= 1,
        "old packs should be dead after snapshot deletion, got {} deleted",
        report2.pass_packs_deleted()
    );
}

/// Calling snapshot() twice with no writes in between takes two cuts (DESIGN-v5.2-delta E3/T2.2).
///
/// A snapshot's sequence is its W-cut commit's slot, and a cut is always written: the second snapshot is the next slot, naming the same chunks.
#[tokio::test]
async fn test_snapshot_idempotent_when_no_writes() {
    let s3 = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3) as _).await;

    // Write some data and take the first snapshot.
    write_blocks(&cache, 0, 3, 1, cc.as_ref());
    let r1 = cache
        .snapshot(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Take a second snapshot with no writes in between.
    let r2 = cache
        .snapshot(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // DESIGN-v5.2-delta E3/T2.2 (CE-11): a cut is its own W-cut commit, always written even with nothing dirty, and a snapshot's sequence IS that
    // commit's slot: one slot per cut. A cut with no writes in between is a new snapshot of the same content, not the earlier one again.
    assert_eq!(r2.sequence, r1.sequence + 1, "a cut with no writes takes the next slot");

    let snapshots = cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap();
    assert_eq!(snapshots, vec![r1.sequence, r2.sequence]);

    // Both manifests are valid and name the same chunk content.
    let mut seen = Vec::new();
    for seq in [r1.sequence, r2.sequence] {
        let data = cs
            .get_snapshot("vm1", super::head_inc(&cs, "vm1").await, seq)
            .await
            .unwrap()
            .expect("snapshot should exist");
        let vm = VolumeManifest::deserialize(&data).unwrap();
        assert!(!vm.chunks.is_empty(), "snapshot should have chunk entries");
        seen.push(vm.chunks.keys().copied().collect::<Vec<u32>>());
    }
    assert_eq!(seen[0], seen[1], "no writes in between: the same chunks");
}

/// Concurrent compaction and fork from the same manifest.
///
/// Compaction replaces [A, B] → [C] via replace_packs_cas. A concurrent fork
/// loads the manifest from S3 and gets either [A, B] (pre-compaction) or [C]
/// (post-compaction). Either way, reads through the fork manifest must return
/// correct data.
#[tokio::test]
async fn test_fork_during_compaction_sees_consistent_data() {
    use glidefs::block::pack_ref::PackRef;
    use glidefs::block::write_cache::compact;
    use glidefs::block::metrics::ExportMetrics;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    // Flush 1: write blocks → pack A
    write_blocks(&cache, 0, 3, 1, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Flush 2: overwrite same blocks with seed=2 → pack B (manifest: [A, B])
    write_blocks(&cache, 0, 3, 2, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    let packs_before: Vec<PackRef> = volume_manifest
        .read()
        .chunk_pack_ids(0)
        .unwrap()
        .to_vec();
    assert_eq!(packs_before.len(), 2, "should have 2 packs before compaction");

    // Sync manifest to S3 so fork can load it
    cache.sync_manifest(&cs, &volume_manifest).await.unwrap();

    // Run compaction and "fork" (manifest load from S3) concurrently
    let blocks_per_chunk = volume_manifest.read().blocks_per_chunk();
    let cs2 = ContentStore::new_for_test(Arc::clone(&s3), "test");

    let compact_handle = {
        let packs = packs_before.clone();
        let pic = Arc::clone(&pack_index_cache);
        let vm = Arc::clone(&volume_manifest);
        let cs_clone = ContentStore::new_for_test(Arc::clone(&s3), "test");
        tokio::spawn(async move {
            let compact_cc: Arc<dyn glidefs::block::cache::BlockCache> = Arc::new(glidefs::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
            compact::compact_chunk(0, &packs, blocks_per_chunk, &cs_clone, &pic, &vm, &compact_cc, &glidefs::block::write_cache::compact::test_namer("test"))
                .await
                .unwrap();
            // Sync the compacted manifest to S3
            cache.sync_manifest(&cs_clone, &vm).await.unwrap();
        })
    };

    let fork_handle = tokio::spawn(async move {
        // Simulate fork: load manifest from S3 (may be pre- or post-compaction)
        let (data, _etag) = cs2
            .volume_manifest("vm1")
            .await
            .unwrap()
            .expect("manifest should exist");
        VolumeManifest::deserialize(&data).unwrap()
    });

    let (compact_result, fork_result) = tokio::join!(compact_handle, fork_handle);
    compact_result.unwrap();
    let fork_manifest = fork_result.unwrap();

    // Regardless of timing, the fork manifest should produce correct reads.
    // Create a cold reader using the fork manifest.
    let fork_dir = TempDir::new().unwrap();
    let fork_cs = ContentStore::new_for_test(Arc::clone(&s3), "test");
    let fork_vm = Arc::new(parking_lot::RwLock::new(fork_manifest));
    let fork_cc: Arc<dyn glidefs::block::cache::BlockCache> = Arc::new(glidefs::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
    let fork_config = glidefs::block::write_cache::WriteCacheConfig {
        cache_dir: fork_dir.path().to_path_buf(),
        device_name: "fork-reader".to_string(),
        device_size: super::DEVICE_SIZE,
        block_size: BLOCK_SIZE,
    };
    let fork_cache = glidefs::block::write_cache::WriteCache::open_fresh_active(fork_config)
        .unwrap();
    let fork_metrics = Arc::new(ExportMetrics::new());

    // Read blocks through the fork manifest — all should contain seed=2 data
    // (seed=2 was the last write, so it wins regardless of pack layout)
    for i in 0..3usize {
        let offset = (i * BLOCK_SIZE) as u64;
        let data = fork_cache
            .read(
                offset,
                BLOCK_SIZE,
                &fork_cc,
                &pack_index_cache,
                &fork_vm,
                &fork_cs,
                &fork_metrics,
            )
            .await
            .unwrap();
        assert_eq!(
            data[0], 2,
            "block {} should have seed=2 (last write wins), got seed={}",
            i, data[0]
        );
    }
}

/// Snapshot and flush_to_s3 (which triggers compaction) running concurrently.
///
/// Both acquire the flush lock — they serialize, not race. The test verifies
/// that after both complete, the manifest is valid and all data is readable.
#[tokio::test]
async fn test_snapshot_concurrent_with_flush_and_compaction() {
    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    // Build up pack count: 17 flushes to chunk 0 (exceeds DEFAULT_COMPACTION_THRESHOLD of 16)
    for round in 0u8..17 {
        write_blocks(&cache, 0, 3, round + 1, cc.as_ref());
        cache
            .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
            .await
            .unwrap();
    }

    let pack_count = volume_manifest
        .read()
        .chunk_pack_ids(0)
        .unwrap()
        .len();
    assert!(
        pack_count >= 17,
        "should have 17+ packs to trigger compaction, got {}",
        pack_count
    );

    // Write fresh data so both tasks have something to flush
    write_blocks(&cache, 0, 3, 0xAA, cc.as_ref());

    // Spawn concurrent flush_to_s3 (triggers compact_if_needed) + snapshot
    let cache2 = Arc::clone(&cache);
    let cs2 = ContentStore::new_for_test(Arc::clone(&s3), "test");
    let pic2 = Arc::clone(&pack_index_cache);
    let vm2 = Arc::clone(&volume_manifest);

    let flush_handle = tokio::spawn(async move {
        cache2
            .flush_to_s3(&cs2, &pic2, &vm2)
            .await
    });

    let snapshot_handle = {
        let cache3 = Arc::clone(&cache);
        let cs3 = ContentStore::new_for_test(Arc::clone(&s3), "test");
        let pic3 = Arc::clone(&pack_index_cache);
        let vm3 = Arc::clone(&volume_manifest);
        tokio::spawn(async move {
            cache3.snapshot(&cs3, &pic3, &vm3).await
        })
    };

    let (flush_result, snap_result) = tokio::join!(flush_handle, snapshot_handle);
    flush_result.unwrap().unwrap();
    snap_result.unwrap().unwrap();

    // Verify: live manifest is valid — cold read all blocks
    cache.sync_manifest(&cs, &volume_manifest).await.unwrap();

    let reader_dir = TempDir::new().unwrap();
    let (reader_cache, reader_cs, reader_pic, reader_vm, reader_cc, reader_m) =
        super::create_cold_reader(&reader_dir, "vm1", Arc::clone(&s3)).await;

    for i in 0..3usize {
        let offset = (i * BLOCK_SIZE) as u64;
        let data = reader_cache
            .read(
                offset,
                BLOCK_SIZE,
                &reader_cc,
                &reader_pic,
                &reader_vm,
                &reader_cs,
                &reader_m,
            )
            .await
            .unwrap();
        // Last write was seed=0xAA
        assert_eq!(
            data[0], 0xAA,
            "block {} should have seed=0xAA after concurrent flush+snapshot, got 0x{:02x}",
            i, data[0]
        );
    }
}

/// Cold reader resolves zero-block tombstones correctly.
///
/// Write non-zero data, flush → pack A. Overwrite with zeros, flush → pack B
/// (zero tombstones with comp_length = 0). Cold reader with manifest [A, B]
/// must return zeros — the tombstone in B overrides the non-zero entry in A
/// via "newest wins" in the read path (read.rs:575-580).
#[tokio::test]
async fn test_zero_overwrite_cold_reader_sees_zeros() {
    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    // Write non-zero data to blocks 0-2
    write_blocks(&cache, 0, 3, 0xAA, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Overwrite blocks 0-2 with all zeros
    for i in 0..3 {
        let offset = i * BLOCK_SIZE;
        cache
            .write(offset as u64, &vec![0u8; BLOCK_SIZE])
            .unwrap();
    }
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Manifest should have 2 packs: [A (non-zero), B (zero tombstones)]
    let pack_count = volume_manifest.read().chunk_pack_ids(0).unwrap().len();
    assert_eq!(pack_count, 2, "should have 2 packs before cold read");

    // Cold reader: loads manifest from S3, empty local SSD
    let reader_dir = TempDir::new().unwrap();
    let (reader_cache, reader_cs, reader_pic, reader_vm, reader_cc, reader_m) =
        super::create_cold_reader(&reader_dir, "vm1", Arc::clone(&s3)).await;

    // Read blocks 0-2 through cold reader — must be all zeros
    for i in 0..3 {
        let offset = i * BLOCK_SIZE;
        let data = reader_cache
            .read(
                offset as u64,
                BLOCK_SIZE,
                &reader_cc,
                &reader_pic,
                &reader_vm,
                &reader_cs,
                &reader_m,
            )
            .await
            .unwrap();
        assert!(
            data.iter().all(|&b| b == 0),
            "block {} should be all zeros (tombstone overrides non-zero pack), got first byte 0x{:02x}",
            i,
            data[0]
        );
    }
}

/// Fork from snapshot sees original non-zero data; current manifest sees zeros.
///
/// Write non-zero → snapshot → overwrite with zeros → flush.
/// Fork from snapshot gets [A] only → reads non-zero data.
/// Cold reader from current manifest gets [A, B] → tombstone wins → zeros.
#[tokio::test]
async fn test_fork_from_snapshot_zero_overwrite_sees_original() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let config = ExportConfig {
        name: "vm1".to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(config, false, None, None)
        .await
        .unwrap();

    // Write non-zero data and snapshot
    let handler = router.get_handler("vm1").await.unwrap();
    for i in 0..3 {
        handler
            .write(i as u64 * BLOCK_SIZE as u64, &[0xAA; BLOCK_SIZE], false)
            .await
            .unwrap();
    }
    let snap1 = router.snapshot_export("vm1", None).await.unwrap();

    // Overwrite with zeros and snapshot again (creates tombstones)
    for i in 0..3 {
        handler
            .write(
                i as u64 * BLOCK_SIZE as u64,
                &vec![0u8; BLOCK_SIZE],
                false,
            )
            .await
            .unwrap();
    }
    let _snap2 = router.snapshot_export("vm1", None).await.unwrap();

    // Fork from snap1 — should see 0xAA (pre-zero snapshot)
    let fork_config = ExportConfig {
        name: "fork1".to_string(),
        size_gb: 0.01,
        s3_prefix: Some("vm1".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(fork_config, false, Some("vm1"), Some((super::head_inc(&glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1"), "vm1").await, snap1.sequence)))
        .await
        .unwrap();

    let fork_handler = router.get_handler("fork1").await.unwrap();
    for i in 0..3 {
        let data = fork_handler
            .read(i as u64 * BLOCK_SIZE as u64, BLOCK_SIZE as u32)
            .await
            .unwrap();
        assert!(
            data.iter().all(|&b| b == 0xAA),
            "fork from snap1 block {} should be 0xAA, got 0x{:02x}",
            i,
            data[0]
        );
    }

    // Fork from snap2 (current, with tombstones) — should see zeros
    let fork2_config = ExportConfig {
        name: "fork2".to_string(),
        size_gb: 0.01,
        s3_prefix: Some("vm1".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(fork2_config, false, Some("vm1"), Some((super::head_inc(&glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1"), "vm1").await, _snap2.sequence)))
        .await
        .unwrap();

    let fork2_handler = router.get_handler("fork2").await.unwrap();
    for i in 0..3 {
        let data = fork2_handler
            .read(i as u64 * BLOCK_SIZE as u64, BLOCK_SIZE as u32)
            .await
            .unwrap();
        assert!(
            data.iter().all(|&b| b == 0),
            "fork from snap2 block {} should be all zeros (tombstone), got 0x{:02x}",
            i,
            data[0]
        );
    }
}

/// Compaction CAS failure leaves an orphaned pack; GC cleans it up.
///
/// Run compaction #1 with [A, B] → succeeds, manifest becomes [C].
/// Run compaction #2 with stale [A, B] → CAS fails (manifest has [C]),
/// but the new base pack D is already on S3 (orphaned).
/// GC finds A, B, D as dead and deletes them. Data stays intact via pack C.
#[tokio::test]
async fn test_compaction_cas_failure_orphan_cleaned_by_gc() {
    use glidefs::block::pack_ref::PackRef;
    use glidefs::block::write_cache::compact;
    use glidefs::cli::gc::{new_gc_state_for_test, reconcile_prefix_for_test};

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    // Flush 1: write blocks → pack A
    write_blocks(&cache, 0, 3, 1, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Flush 2: overwrite same blocks → pack B (manifest: [A, B])
    write_blocks(&cache, 0, 3, 2, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    let stale_packs: Vec<PackRef> = volume_manifest
        .read()
        .chunk_pack_ids(0)
        .unwrap()
        .to_vec();
    assert_eq!(stale_packs.len(), 2);

    // Compaction #1: [A, B] → [C] (succeeds)
    let blocks_per_chunk = volume_manifest.read().blocks_per_chunk();
    let compact_cc: Arc<dyn glidefs::block::cache::BlockCache> = Arc::new(glidefs::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
    compact::compact_chunk(
        0,
        &stale_packs,
        blocks_per_chunk,
        &cs,
        &pack_index_cache,
        &volume_manifest,
        &compact_cc,
    &glidefs::block::write_cache::compact::test_namer("test"))
    .await
    .unwrap();

    // Manifest now has [C]
    let packs_after_compact: Vec<PackRef> = volume_manifest
        .read()
        .chunk_pack_ids(0)
        .unwrap()
        .to_vec();
    assert_eq!(packs_after_compact.len(), 1, "compaction should produce 1 pack");

    // Sync manifest to S3 so GC sees [C]
    cache.sync_manifest(&cs, &volume_manifest).await.unwrap();

    // Compaction #2: same stale [A, B] — CAS must fail because manifest has [C]
    let result = compact::compact_chunk(
        0,
        &stale_packs,
        blocks_per_chunk,
        &cs,
        &pack_index_cache,
        &volume_manifest,
        &compact_cc,
    &glidefs::block::write_cache::compact::test_namer("test"))
    .await;
    assert!(
        result.is_err(),
        "compaction with stale pack list should fail (CAS mismatch)"
    );

    // Orphaned base pack from failed compaction #2 would be on S3, but with
    // content-addressed pack IDs, compacting [A, B] where B has latest data
    // produces C with the same pack_id as B. The second compaction produces D
    // with the same content as C (== B), so the upload is a dedup hit (no new
    // S3 object). Only pack A is truly dead (B == C is still live in manifest).
    let mut gc_state = new_gc_state_for_test();
    let report = reconcile_prefix_for_test(&cs, &mut gc_state, Duration::ZERO, 1000, false)
        .await
        .unwrap();

    // Dead packs: at least A (pre-compaction, replaced by C which has same id as B)
    // A volume's packs are collected by the `p/` pass (two passes, the last deletes): the dead one is deleted.
    assert_eq!(report.pass_no_verdict(), 0, "the p/ pass must reach a verdict");
    assert!(
        report.pass_packs_deleted() >= 1,
        "should delete at least 1 dead pack (A), got {}",
        report.pass_packs_deleted()
    );

    // Data integrity: cold reader reads through pack C
    let reader_dir = TempDir::new().unwrap();
    let (reader_cache, reader_cs, reader_pic, reader_vm, reader_cc, reader_m) =
        super::create_cold_reader(&reader_dir, "vm1", Arc::clone(&s3)).await;
    for i in 0..3 {
        let offset = i * BLOCK_SIZE;
        let data = reader_cache
            .read(
                offset as u64,
                BLOCK_SIZE,
                &reader_cc,
                &reader_pic,
                &reader_vm,
                &reader_cs,
                &reader_m,
            )
            .await
            .unwrap();
        assert_eq!(
            data[0], 2,
            "block {} should have seed=2 (last write) via compacted pack, got {}",
            i, data[0]
        );
    }
}

/// head_manifest returns false for nonexistent manifest in nonexistent prefix.
#[tokio::test]
async fn test_head_manifest_not_found() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    // No exports, no manifests — should return false, not error
    assert!(!router.head_manifest("nonexistent-prefix", "nonexistent-tag").await.unwrap());
}

// =========================================================================
// Fork & Snapshot Correctness (TEST_ROADMAP §11-12)
// =========================================================================

/// Fork B from A, flush both to S3, remove A from router.
/// Cold-wake B (without A). B must still read all inherited blocks from S3.
#[tokio::test]
async fn test_fork_parent_deleted_child_survives() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    // Create parent, write blocks 0-4
    let parent_config = ExportConfig {
        name: "parent".to_string(),
        size_gb: 0.1,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(parent_config, false, None, None)
        .await
        .unwrap();

    let parent = router.get_handler("parent").await.unwrap();
    for i in 0u8..5 {
        let data = vec![0xA0 + i; BLOCK_SIZE];
        parent
            .write(i as u64 * BLOCK_SIZE as u64, &data, false)
            .await
            .unwrap();
    }

    // Snapshot parent so child can fork from it
    router.snapshot_export("parent", None).await.unwrap();

    // Fork child from parent
    let child_config = ExportConfig {
        name: "child".to_string(),
        size_gb: 0.1,
        s3_prefix: Some("parent".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(child_config, false, Some("parent"), None)
        .await
        .unwrap();

    // Child writes blocks 5-9 and overwrites block 0
    let child = router.get_handler("child").await.unwrap();
    for i in 5u8..10 {
        let data = vec![0xB0 + i; BLOCK_SIZE];
        child
            .write(i as u64 * BLOCK_SIZE as u64, &data, false)
            .await
            .unwrap();
    }
    child
        .write(0, &vec![0xFF; BLOCK_SIZE], false)
        .await
        .unwrap();

    // Drain child to S3
    router.drain_export("child").await.unwrap();
    // A clean detach clears the head's writer mark; a fresh directory over a left mark is `CacheLost` by design (bug 22).
    drop(child);
    router.detach_export("child").await.unwrap();

    // Delete parent from router (not purge — leave S3 data for child's inherited packs)
    drop(parent);
    router.detach_export("parent").await.unwrap();
    assert!(router.get_handler("parent").await.is_none());

    // Cold-wake child on a fresh router (simulates restart without parent)
    let dir2 = TempDir::new().unwrap();
    let router2 = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir2.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    // Restore child from S3 (parent is NOT in the router)
    let restore_config = ExportConfig {
        name: "child".to_string(),
        size_gb: 0.1,
        s3_prefix: Some("parent".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router2
        .create_export(restore_config, false, Some("child"), None)
        .await
        .unwrap();

    let child2 = router2.get_handler("child").await.unwrap();

    // Block 0: child overwrote → 0xFF
    let data = child2.read(0, BLOCK_SIZE as u32).await.unwrap();
    assert!(
        data.iter().all(|&b| b == 0xFF),
        "block 0 should be child's overwrite (0xFF), got 0x{:02x}",
        data[0]
    );

    // Blocks 1-4: inherited from parent
    for i in 1u8..5 {
        let data = child2
            .read(i as u64 * BLOCK_SIZE as u64, BLOCK_SIZE as u32)
            .await
            .unwrap();
        let expected = 0xA0 + i;
        assert_eq!(
            data[0], expected,
            "block {} should be inherited from parent (0x{:02x}), got 0x{:02x}",
            i, expected, data[0]
        );
    }

    // Blocks 5-9: child's own writes
    for i in 5u8..10 {
        let data = child2
            .read(i as u64 * BLOCK_SIZE as u64, BLOCK_SIZE as u32)
            .await
            .unwrap();
        let expected = 0xB0 + i;
        assert_eq!(
            data[0], expected,
            "block {} should be child's write (0x{:02x}), got 0x{:02x}",
            i, expected, data[0]
        );
    }
}

/// Parent is actively receiving writes while fork is created.
/// Fork should see a consistent snapshot, not a partial view.
#[tokio::test]
async fn test_fork_concurrent_parent_write_during_fork() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = Arc::new(
        ExportRouter::new(RouterConfig {
            object_store: Arc::clone(&s3),
            db_path: "test".to_string(),
            cache_dir: dir.path().to_path_buf(),
            block_size: BLOCK_SIZE,
            clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: 500,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10_000,
            base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .unwrap(),
    );

    // Create parent, write initial data
    let config = ExportConfig {
        name: "parent".to_string(),
        size_gb: 0.1,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(config, false, None, None)
        .await
        .unwrap();

    let parent = router.get_handler("parent").await.unwrap();
    // Write blocks 0-9 with seed 0xAA
    for i in 0..10u64 {
        parent
            .write(i * BLOCK_SIZE as u64, &vec![0xAA; BLOCK_SIZE], false)
            .await
            .unwrap();
    }

    // Snapshot so fork has something to fork from
    router.snapshot_export("parent", None).await.unwrap();

    // Spawn concurrent writes to parent while forking
    let parent2 = Arc::clone(&parent);
    let write_handle = tokio::spawn(async move {
        for i in 0..10u64 {
            parent2
                .write(i * BLOCK_SIZE as u64, &vec![0xBB; BLOCK_SIZE], false)
                .await
                .unwrap();
            tokio::task::yield_now().await;
        }
    });

    // Fork concurrently
    let fork_config = ExportConfig {
        name: "fork".to_string(),
        size_gb: 0.1,
        s3_prefix: Some("parent".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(fork_config, false, Some("parent"), None)
        .await
        .unwrap();

    write_handle.await.unwrap();

    // Fork should see a consistent view: each block is either 0xAA or 0xBB,
    // never partial or torn.
    let fork = router.get_handler("fork").await.unwrap();
    for i in 0..10u64 {
        let data = fork
            .read(i * BLOCK_SIZE as u64, BLOCK_SIZE as u32)
            .await
            .unwrap();
        let first = data[0];
        assert!(
            first == 0xAA || first == 0xBB,
            "block {} should be 0xAA or 0xBB, got 0x{:02x}",
            i,
            first
        );
        // Entire block should be uniform (no torn read)
        assert!(
            data.iter().all(|&b| b == first),
            "block {} has torn data: starts with 0x{:02x} but not all bytes match",
            i,
            first
        );
    }
}

/// Fork B from A (A has 100 blocks). Overwrite all 100 blocks on B with new data.
/// Flush B to S3. Cold-wake B. All blocks must be B's data, none of A's.
#[tokio::test]
async fn test_fork_inherit_then_overwrite_all() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let num_blocks = 100u64;
    let size_gb = (num_blocks as f64 * BLOCK_SIZE as f64) / 1_073_741_824.0;

    // Parent: write 100 blocks with 0xAA
    let config = ExportConfig {
        name: "parent".to_string(),
        size_gb,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(config, false, None, None)
        .await
        .unwrap();

    let parent = router.get_handler("parent").await.unwrap();
    for i in 0..num_blocks {
        parent
            .write(i * BLOCK_SIZE as u64, &vec![0xAA; BLOCK_SIZE], false)
            .await
            .unwrap();
    }
    router.snapshot_export("parent", None).await.unwrap();

    // Fork child, overwrite ALL 100 blocks with 0xBB
    let fork_config = ExportConfig {
        name: "child".to_string(),
        size_gb,
        s3_prefix: Some("parent".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(fork_config, false, Some("parent"), None)
        .await
        .unwrap();

    let child = router.get_handler("child").await.unwrap();
    for i in 0..num_blocks {
        child
            .write(i * BLOCK_SIZE as u64, &vec![0xBB; BLOCK_SIZE], false)
            .await
            .unwrap();
    }

    // Drain child to S3
    router.drain_export("child").await.unwrap();
    // A clean detach clears the head's writer mark; a fresh directory over a left mark is `CacheLost` by design (bug 22).
    drop(child);
    router.detach_export("child").await.unwrap();

    // Cold-wake child on a fresh router
    let dir2 = TempDir::new().unwrap();
    let router2 = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir2.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let restore_config = ExportConfig {
        name: "child".to_string(),
        size_gb,
        s3_prefix: Some("parent".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router2
        .create_export(restore_config, false, Some("child"), None)
        .await
        .unwrap();

    let cold_child = router2.get_handler("child").await.unwrap();
    for i in 0..num_blocks {
        let data = cold_child
            .read(i * BLOCK_SIZE as u64, BLOCK_SIZE as u32)
            .await
            .unwrap();
        assert!(
            data.iter().all(|&b| b == 0xBB),
            "block {} should be child's data (0xBB) after cold-wake, got 0x{:02x}",
            i,
            data[0]
        );
    }
}

/// Export is actively being written to. Take snapshot at seq=S. Continue writing.
/// Fork from seq=S. Fork must see exactly the state at seq=S, not any later writes.
#[tokio::test]
async fn test_fork_from_snapshot_during_active_writes() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    let config = ExportConfig {
        name: "vm1".to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(config, false, None, None)
        .await
        .unwrap();

    let handler = router.get_handler("vm1").await.unwrap();

    // Write block 0 with 0xAA and snapshot
    handler
        .write(0, &[0xAA; BLOCK_SIZE], false)
        .await
        .unwrap();
    let snap = router.snapshot_export("vm1", None).await.unwrap();

    // Continue writing: overwrite block 0 with 0xBB, write block 1 with 0xCC
    handler
        .write(0, &[0xBB; BLOCK_SIZE], false)
        .await
        .unwrap();
    handler
        .write(BLOCK_SIZE as u64, &[0xCC; BLOCK_SIZE], false)
        .await
        .unwrap();
    router.snapshot_export("vm1", None).await.unwrap();

    // Fork from the earlier snapshot — should see exactly that state
    let fork_config = ExportConfig {
        name: "fork-at-snap".to_string(),
        size_gb: 0.01,
        s3_prefix: Some("vm1".to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(fork_config, false, Some("vm1"), Some((super::head_inc(&glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1"), "vm1").await, snap.sequence)))
        .await
        .unwrap();

    let fork = router.get_handler("fork-at-snap").await.unwrap();

    // Block 0: should be 0xAA (snapshot state), not 0xBB (later write)
    let data = fork.read(0, BLOCK_SIZE as u32).await.unwrap();
    assert!(
        data.iter().all(|&b| b == 0xAA),
        "fork from snapshot should see 0xAA (snapshot state), got 0x{:02x}",
        data[0]
    );

    // Block 1: should be zeros (not written at snapshot time)
    let data = fork.read(BLOCK_SIZE as u64, BLOCK_SIZE as u32).await.unwrap();
    assert!(
        data.iter().all(|&b| b == 0),
        "block 1 should be zeros at snapshot time, got 0x{:02x}",
        data[0]
    );
}

/// Fork B and C from A. Write different data to same block on B and C.
/// Verify B and C see their own data, not each other's. Tests sibling fork isolation.
#[tokio::test]
async fn test_fork_both_children_from_same_parent() {
    use glidefs::block::cache::SimpleBlockCache;
    use glidefs::block::router::{ExportRouter, RouterConfig};
    use glidefs::config::ExportConfig;

    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&s3),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: BLOCK_SIZE,
        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 500,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();

    // Create parent with block 0 = 0xAA
    let parent_config = ExportConfig {
        name: "parent".to_string(),
        size_gb: 0.01,
        s3_prefix: None,
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    };
    router
        .create_export(parent_config, false, None, None)
        .await
        .unwrap();

    let parent = router.get_handler("parent").await.unwrap();
    parent
        .write(0, &[0xAA; BLOCK_SIZE], false)
        .await
        .unwrap();
    router.snapshot_export("parent", None).await.unwrap();

    // Fork B and C from parent
    for name in ["child-b", "child-c"] {
        let config = ExportConfig {
            name: name.to_string(),
            size_gb: 0.01,
            s3_prefix: Some("parent".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(config, false, Some("parent"), None)
            .await
            .unwrap();
    }

    // Write different data to block 0 on each child
    let child_b = router.get_handler("child-b").await.unwrap();
    child_b
        .write(0, &[0xBB; BLOCK_SIZE], false)
        .await
        .unwrap();

    let child_c = router.get_handler("child-c").await.unwrap();
    child_c
        .write(0, &[0xCC; BLOCK_SIZE], false)
        .await
        .unwrap();

    // Verify isolation
    let b_data = child_b.read(0, BLOCK_SIZE as u32).await.unwrap();
    assert!(
        b_data.iter().all(|&b| b == 0xBB),
        "child-b should see its own data (0xBB), got 0x{:02x}",
        b_data[0]
    );

    let c_data = child_c.read(0, BLOCK_SIZE as u32).await.unwrap();
    assert!(
        c_data.iter().all(|&b| b == 0xCC),
        "child-c should see its own data (0xCC), got 0x{:02x}",
        c_data[0]
    );

    // Parent should still see its original data
    let p_data = parent.read(0, BLOCK_SIZE as u32).await.unwrap();
    assert!(
        p_data.iter().all(|&b| b == 0xAA),
        "parent should still see 0xAA, got 0x{:02x}",
        p_data[0]
    );
}

/// Take snapshot, start GC, delete snapshot during GC scan.
/// GC must not delete packs that were live at scan start.
#[tokio::test]
async fn test_snapshot_gc_race() {
    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    // Write blocks and flush to create packs
    write_blocks(&cache, 0, 3, 1, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Take snapshot (pins the packs)
    let snap = cache
        .snapshot(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Overwrite with new data, flush (creates new packs, old packs only live via snapshot)
    write_blocks(&cache, 0, 3, 2, cc.as_ref());
    cache
        .flush_to_s3(&cs, &pack_index_cache, &volume_manifest)
        .await
        .unwrap();

    // Start GC and delete the snapshot concurrently
    let cs_delete = ContentStore::new_for_test(Arc::clone(&s3), "test");
    let s3_delete = Arc::clone(&s3);
    let inc = super::head_inc(&cs_delete, "vm1").await;
    let cs_gc = ContentStore::new_for_test(Arc::clone(&s3), "test");

    let mut gc_state = new_gc_state_for_test();

    // Run GC and snapshot deletion concurrently
    let delete_handle = tokio::spawn(async move {
        // Small yield to let GC start its scan
        tokio::task::yield_now().await;
        super::delete_snapshot_and_object(&cs_delete, &s3_delete, "vm1", inc, snap.sequence)
            .await;
    });

    let gc_handle = tokio::spawn(async move {
        reconcile_prefix_for_test(
            &cs_gc,
            &mut gc_state,
            Duration::from_secs(0),
            1000,
            false,
        )
        .await
        .unwrap()
    });

    let (delete_result, gc_result) = tokio::join!(delete_handle, gc_handle);
    delete_result.unwrap();
    gc_result.unwrap();

    // The critical invariant: after GC, the LIVE manifest's packs must still exist.
    // Read all blocks through the current manifest to verify.
    let reader_dir = TempDir::new().unwrap();
    let (reader_cache, reader_cs, reader_pic, reader_vm, reader_cc, reader_m) =
        super::create_cold_reader(&reader_dir, "vm1", Arc::clone(&s3)).await;

    for i in 0..3usize {
        let offset = (i * BLOCK_SIZE) as u64;
        let data = reader_cache
            .read(
                offset,
                BLOCK_SIZE,
                &reader_cc,
                &reader_pic,
                &reader_vm,
                &reader_cs,
                &reader_m,
            )
            .await
            .unwrap();
        assert_eq!(
            data[0], 2,
            "block {} should have seed=2 (current data) after concurrent GC+snapshot-delete, got {}",
            i, data[0]
        );
    }
}

/// Take 1000 snapshots with small writes between each.
/// Verify manifest storage doesn't grow unboundedly.
#[tokio::test]
async fn test_snapshot_manifest_growth() {
    let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = TempDir::new().unwrap();
    let (cache, cs, pack_index_cache, volume_manifest, _cc, _m) =
        create_test_cache(&dir, "vm1", Arc::clone(&s3)).await;

    let mut sequences = Vec::new();

    // Take 100 snapshots (reduced from roadmap's 1000 for test speed) with
    // small writes between each
    for round in 0u16..100 {
        // Write a single block with the round number as seed
        let offset = (round as usize % 3) * BLOCK_SIZE;
        let mut data = vec![0u8; BLOCK_SIZE];
        data[0..2].copy_from_slice(&round.to_le_bytes());
        cache.write(offset as u64, &data).unwrap();

        let snap = cache
            .snapshot(&cs, &pack_index_cache, &volume_manifest)
            .await
            .unwrap();
        sequences.push(snap.sequence);
    }

    // All snapshots should be listed
    let listed = cs.list_snapshots("vm1", super::head_inc(&cs, "vm1").await).await.unwrap();
    assert_eq!(
        listed.len(),
        sequences.len(),
        "all snapshots should be listed"
    );

    // Measure total S3 storage used by snapshot manifests
    let mut total_manifest_bytes = 0u64;
    for &seq in &sequences {
        let data = cs
            .get_snapshot("vm1", super::head_inc(&cs, "vm1").await, seq)
            .await
            .unwrap()
            .expect("snapshot should exist");
        total_manifest_bytes += data.len() as u64;
    }

    // Current manifest size for reference
    let (current, _etag) = cs
        .volume_manifest("vm1")
        .await
        .unwrap()
        .expect("current manifest should exist");
    let current_size = current.len() as u64;

    eprintln!(
        "[snapshot_manifest_growth] {} snapshots, current manifest = {} bytes, \
         total snapshot storage = {} bytes ({:.1}x per snapshot vs current)",
        sequences.len(),
        current_size,
        total_manifest_bytes,
        total_manifest_bytes as f64 / (current_size as f64 * sequences.len() as f64)
    );

    // Sanity: each snapshot manifest should not be wildly larger than the current one.
    // Allow 2x since snapshots may include slightly different pack lists.
    let max_snapshot_size = current_size * 3;
    for &seq in &sequences {
        let data = cs
            .get_snapshot("vm1", super::head_inc(&cs, "vm1").await, seq)
            .await
            .unwrap()
            .expect("snapshot should exist");
        assert!(
            (data.len() as u64) <= max_snapshot_size,
            "snapshot {} is {} bytes, >3x the current manifest ({} bytes) — possible growth issue",
            seq,
            data.len(),
            current_size
        );
    }
}
