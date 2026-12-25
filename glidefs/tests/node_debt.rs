//! What a node still owes for a volume (unpublished blocks, or a writer mark) is read from its cache directory and the volume's head, never from
//! memory: a detach, a boot, a rollback and an attach of the same name ask it, after a restart as before one.

#![cfg(feature = "test-utils")]

use std::sync::Arc;

use object_store::ObjectStore;
use object_store::memory::InMemory;
use tempfile::TempDir;

use glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES;
use glidefs::block::cache::SimpleBlockCache;
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::config::ExportConfig;
use glidefs::handoff::HandoffCoordinator;

const BLOCK: usize = 128 * 1024;

fn bucket() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

async fn router(dir: &TempDir, s3: &Arc<dyn ObjectStore>) -> Arc<ExportRouter> {
    Arc::new(
        ExportRouter::new(RouterConfig {
            object_store: Arc::clone(s3),
            db_path: "test".to_string(),
            cache_dir: dir.path().to_path_buf(),
            block_size: BLOCK,
            clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: 500,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 100,
            base_cache_bytes: DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .unwrap(),
    )
}

fn volume(pool: &str) -> ExportConfig {
    ExportConfig {
        name: "vol".to_string(),
        size_gb: 0.01,
        s3_prefix: Some(pool.to_string()),
        block_size: None,
        flush_threshold: None,
        flush_mode: Some("manual".to_string()),
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    }
}

/// The daemon dies: nothing is drained, and what it held in memory is gone.
async fn dies(node: Arc<ExportRouter>) {
    node.stop_flush_schedulers().await;
    drop(node);
}

async fn write(node: &ExportRouter, byte: u8) -> bool {
    node.get_handler("vol").await.unwrap().write(0, &[byte; 4096], true).await.is_ok()
}

async fn read(node: &ExportRouter) -> u8 {
    node.get_handler("vol").await.unwrap().read(0, 4096).await.unwrap()[0]
}

/// A node holding one acknowledged, unpublished write of `vol`, then dead.
async fn died_owing(dir: &TempDir, s3: &Arc<dyn ObjectStore>, pool: &str, byte: u8) {
    let node = router(dir, s3).await;
    node.create_export(volume(pool), false, None, None).await.unwrap();
    assert!(write(&node, byte).await);
    dies(node).await;
}

/// A node that lost nothing: it attaches `vol` of `pool` on an empty disk, which the head refuses while a writer mark stands.
async fn reads_elsewhere(s3: &Arc<dyn ObjectStore>, pool: &str) -> u8 {
    let dir = TempDir::new().unwrap();
    let node = router(&dir, s3).await;
    node.create_export(volume(pool), false, None, None).await.expect("a detach answered Ok: no writer mark stands");
    read(&node).await
}

/// F1. The daemon died with the volume out of the device map and the teardown not done. A repeated detach on the next process must publish and
/// clear before it answers Ok.
#[tokio::test]
async fn a_detach_after_a_restart_publishes_what_the_node_owes() {
    let (s3, dir) = (bucket(), TempDir::new().unwrap());
    died_owing(&dir, &s3, "pa", 0xA1).await;
    let node = router(&dir, &s3).await;
    node.detach_export("vol").await.expect("the store answers, so the detach can be finished");
    assert_eq!(reads_elsewhere(&s3, "pa").await, 0xA1);
}

/// F1. A boot takes up what no device map names any more.
#[tokio::test]
async fn a_boot_takes_up_a_volume_the_node_still_owes() {
    let (s3, dir) = (bucket(), TempDir::new().unwrap());
    died_owing(&dir, &s3, "pa", 0xA2).await;
    let node = router(&dir, &s3).await;
    let local = node.discover_local_exports().await.unwrap();
    assert_eq!(local.configs.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(), ["vol"]);
}

/// A planned upgrade: the predecessor's snapshot lists only what it serves, so a volume it was still detaching is not in it. The successor
/// takes it up from the directory, and the repeated detach publishes before it answers Ok.
#[tokio::test]
async fn a_handoff_successor_takes_up_what_the_snapshot_does_not_list() {
    let (s3, dir) = (bucket(), TempDir::new().unwrap());
    died_owing(&dir, &s3, "pa", 0xA7).await;
    // The predecessor: the volume is on its disk and out of its export map, as a stranded or closing detach leaves it.
    let pred = HandoffCoordinator::new(router(&dir, &s3).await);
    let snapshot = pred.snapshot().await;
    assert!(snapshot.is_empty());
    pred.freeze_all().await.unwrap();

    let new = router(&dir, &s3).await;
    let succ = HandoffCoordinator::new(Arc::clone(&new));
    assert!(succ.adopt_snapshot(&snapshot).await.is_empty());
    succ.takeover_exports(&snapshot).await.unwrap();
    let _held = succ.hold_gates();
    let go = succ.release_gates(true).expect("COMMIT arrived");
    succ.reopen_caches_after_commit(&go).await;

    assert_eq!(new.list_exports().await.len(), 1, "the successor knows the volume the node owes");
    new.detach_export("vol").await.unwrap();
    assert_eq!(reads_elsewhere(&s3, "pa").await, 0xA7);
}

/// A volume the predecessor withheld does not keep the node from being upgraded: the successor finds it on the disk and withholds it itself,
/// and serves it once its store answers for it.
#[tokio::test]
async fn a_handoff_successor_withholds_what_the_predecessor_withheld() {
    let (s3, wrong, dir) = (bucket(), bucket(), TempDir::new().unwrap());
    died_owing(&dir, &s3, "pa", 0xA8).await;
    std::fs::write(dir.path().join("nbd_devices.json"), glidefs::block::local_record::seal(br#"{"vol":0}"#)).unwrap();
    // The successor over a store with no head of it: the volume cannot be opened.
    let new = router(&dir, &wrong).await;
    let succ = HandoffCoordinator::new(Arc::clone(&new));
    let _held = succ.hold_gates();
    let go = succ.release_gates(true).expect("COMMIT arrived");
    succ.reopen_caches_after_commit(&go).await;
    assert!(new.list_exports().await.is_empty());
    let (_, message) = new.withheld_answer("vol").expect("withheld, never forgotten");
    assert!(message.starts_with("head_absent:"), "{message}");
    dies(new).await;

    // The next one finds the store that holds it, and the write is there.
    let next = router(&dir, &s3).await;
    let succ = HandoffCoordinator::new(Arc::clone(&next));
    let _held = succ.hold_gates();
    let go = succ.release_gates(true).expect("COMMIT arrived");
    succ.reopen_caches_after_commit(&go).await;
    assert_eq!(read(&next).await, 0xA8);
}

/// A detach that finished leaves nothing for a boot to take up, and nothing for a repeat to do.
#[tokio::test]
async fn a_finished_detach_is_not_taken_up_again() {
    let (s3, dir) = (bucket(), TempDir::new().unwrap());
    let node = router(&dir, &s3).await;
    node.create_export(volume("pa"), false, None, None).await.unwrap();
    assert!(write(&node, 0xA3).await);
    node.detach_export("vol").await.unwrap();
    dies(node).await;
    let node = router(&dir, &s3).await;
    assert!(node.discover_local_exports().await.unwrap().configs.is_empty());
    node.detach_export("vol").await.unwrap();
}

/// F5. A rollback on the node that still holds the unpublished writes is refused.
#[tokio::test]
async fn a_rollback_on_the_node_that_owes_is_refused() {
    let (s3, dir, other) = (bucket(), TempDir::new().unwrap(), TempDir::new().unwrap());
    died_owing(&dir, &s3, "pa", 0xA4).await;
    // The refusal another node gives names the writer.
    let b = router(&other, &s3).await;
    let err = b.create_export(volume("pa"), false, None, None).await.unwrap_err().to_string();
    assert!(err.contains("cache lost"), "{err}");
    let node = router(&dir, &s3).await;
    let answer = node.rollback_standing_for_test("vol", "pa").await;
    assert!(answer.is_err(), "the writes are here and can be published: {answer:?}");
    node.detach_export("vol").await.unwrap();
    assert_eq!(reads_elsewhere(&s3, "pa").await, 0xA4);
}

/// F2. The directory of pool A's `vol` is not opened, replayed or removed by an attach of pool B's `vol` while it owes. Pool B's volume was
/// last held elsewhere, so its head would call these files superseded.
#[tokio::test]
async fn a_directory_that_owes_is_not_opened_as_another_volume() {
    let (s3, dir, other) = (bucket(), TempDir::new().unwrap(), TempDir::new().unwrap());
    let b = router(&other, &s3).await;
    b.create_export(volume("pb"), false, None, None).await.unwrap();
    b.detach_export("vol").await.unwrap();
    died_owing(&dir, &s3, "pa", 0xA5).await;
    let node = router(&dir, &s3).await;
    let attached = node.create_export(volume("pb"), false, None, None).await;
    assert!(attached.is_err(), "pool B's volume over pool A's unpublished writes: {attached:?}");
    node.detach_export("vol").await.unwrap();
    assert_eq!(reads_elsewhere(&s3, "pa").await, 0xA5);
}

/// F2. A directory that owes nothing is dropped, never read as another volume's: pool B's volume was last held here, pool A's was then held
/// here, and B's comes back.
#[tokio::test]
async fn a_clean_directory_is_not_read_as_another_volume() {
    let (s3, dir, other) = (bucket(), TempDir::new().unwrap(), TempDir::new().unwrap());
    let node = router(&dir, &s3).await;
    node.create_export(volume("pb"), false, None, None).await.unwrap();
    assert!(write(&node, 0xB6).await);
    node.detach_export("vol").await.unwrap();

    let elsewhere = router(&other, &s3).await;
    elsewhere.create_export(volume("pa"), false, None, None).await.unwrap();
    elsewhere.detach_export("vol").await.unwrap();
    node.create_export(volume("pa"), false, None, None).await.unwrap();
    assert!(write(&node, 0xA6).await);
    node.detach_export("vol").await.unwrap();

    node.create_export(volume("pb"), false, None, None).await.unwrap();
    assert_eq!(read(&node).await, 0xB6, "pool B's volume reads pool B's bytes");
}

/// F3. A read-only export is read-only after a restart, and a promoted one stays writable.
#[tokio::test]
async fn read_only_survives_a_restart() {
    let (s3, dir) = (bucket(), TempDir::new().unwrap());
    let node = router(&dir, &s3).await;
    node.create_export(volume("pa"), true, None, None).await.unwrap();
    assert!(!write(&node, 1).await);
    dies(node).await;
    let node = router(&dir, &s3).await;
    node.boot_recover(volume("pa")).await;
    assert!(!write(&node, 2).await, "read-only was forgotten");
    node.promote_export("vol", 0, 0).await.unwrap();
    dies(node).await;
    let node = router(&dir, &s3).await;
    node.boot_recover(volume("pa")).await;
    assert!(write(&node, 3).await, "the promote was forgotten");
}
