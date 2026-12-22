//! A node that gets a volume back must never serve the copy it kept (`cache_loss::superseded`): another node attached since, so the map,
//! the cached blocks and the dirty blocks it holds are not this volume's any more. Driven through the API as two nodes of one bucket, each
//! naming its own holder.
//!
//! Run with: `cargo test --features test-utils --test integration superseded_export`

use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use tempfile::TempDir;

use glidefs::block::api::handle_request_for_test;
use glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES;
use glidefs::block::cache::SimpleBlockCache;
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::handoff::HandoffCoordinator;
use glidefs::handoff::protocol::ExportSnapshot;

const BLOCK: u64 = 128 * 1024;
const SIZE_GB: f64 = 0.01;

struct Node {
    id: u64,
    dir: Arc<TempDir>,
    router: Arc<ExportRouter>,
}

/// The volume's record, as the orchestrator holds it.
#[derive(Clone)]
struct Record {
    pool: String,
    inc: String,
}

async fn router(dir: &TempDir, s3: &Arc<dyn ObjectStore>) -> Arc<ExportRouter> {
    Arc::new(
        ExportRouter::new(RouterConfig {
            object_store: Arc::clone(s3),
            db_path: "test".to_string(),
            cache_dir: dir.path().to_path_buf(),
            block_size: BLOCK as usize,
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

async fn node(id: u64, s3: &Arc<dyn ObjectStore>) -> Node {
    let dir = Arc::new(TempDir::new().unwrap());
    let router = router(&dir, s3).await;
    Node { id, dir, router }
}

impl Node {
    /// The daemon dies (nothing is drained) and starts again over the same cache directory.
    async fn restart(self, s3: &Arc<dyn ObjectStore>) -> Node {
        self.router.stop_flush_schedulers().await;
        drop(self.router);
        let router = router(&self.dir, s3).await;
        Node { id: self.id, dir: self.dir, router }
    }

    async fn request(&self, method: Method, uri: String, body: String) -> (StatusCode, serde_json::Value) {
        let req = Request::builder().method(method).uri(uri).body(Full::new(Bytes::from(body))).unwrap();
        let resp = handle_request_for_test(Arc::clone(&self.router), req).await.unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null))
    }

    async fn put(&self, intent: &str, record: Option<&Record>, generation: u64) -> (StatusCode, serde_json::Value) {
        let record = record.map_or_else(String::new, |r| format!("&pool={}&inc={}", r.pool, r.inc));
        let uri = format!("/api/exports/vol?intent={intent}&holder={}:1&class=instance{record}", self.id);
        let body = format!(r#"{{"size_gb": {SIZE_GB}, "generation": {generation}, "flush_mode": "manual"}}"#);
        self.request(Method::PUT, uri, body).await
    }

    async fn create(&self, generation: u64) -> Record {
        let (status, body) = self.put("create", None, generation).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        Record { pool: body["pool"].as_str().unwrap().to_string(), inc: body["inc"].as_str().unwrap().to_string() }
    }

    async fn attach(&self, r: &Record, generation: u64) {
        let (status, body) = self.put("attach", Some(r), generation).await;
        assert!(status.is_success(), "attach on node {}: {status} {body}", self.id);
    }

    async fn call(&self, method: Method, r: &Record, suffix: &str, extra: &str) -> (StatusCode, serde_json::Value) {
        self.request(method, format!("/api/exports/vol{suffix}?pool={}&inc={}{extra}", r.pool, r.inc), String::new()).await
    }

    async fn drain(&self, r: &Record) -> (StatusCode, serde_json::Value) {
        self.call(Method::POST, r, "/drain", "").await
    }

    /// instd's detach: a drain, then the DELETE that keeps the volume.
    async fn detach(&self, r: &Record) {
        let (status, body) = self.drain(r).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = self.call(Method::DELETE, r, "", "").await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    /// Take the volume over from a holder that never drained: accept its loss, then attach.
    async fn take_over(&self, r: &Record, generation: u64) {
        let (status, body) = self.call(Method::POST, r, "/rollback", "").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        self.attach(r, generation).await;
    }

    async fn write(&self, block: u64, byte: u8) {
        self.router.get_handler("vol").await.unwrap().write(block * BLOCK, &[byte; 4096], true).await.unwrap();
    }

    async fn read(&self, block: u64) -> u8 {
        let data = self.router.get_handler("vol").await.unwrap().read(block * BLOCK, 4096).await.unwrap();
        assert!(data.iter().all(|b| *b == data[0]), "a torn page");
        data[0]
    }
}

fn bucket() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

/// The head, as bytes: what a test compares to say "nobody wrote the volume".
async fn head(s3: &Arc<dyn ObjectStore>, r: &Record) -> Bytes {
    let path = object_store::path::Path::from(format!("test/exports/{}/{}", r.pool, glidefs::head::key_of("vol")));
    s3.get(&path).await.unwrap().bytes().await.unwrap()
}

/// node0 keeps its export across a takeover; node1 writes, drains and detaches; node0 gets the volume back. node0 must read node1's write,
/// and what node0 publishes afterwards must keep it in the store. On main node0 answered the attach from its old map: the read was zeros, and its
/// next publish named that map over node1's, so node2 read zeros too.
#[tokio::test]
async fn a_node_taken_back_does_not_serve_the_copy_it_kept() {
    let s3 = bucket();
    let (n0, n1, n2) = (node(1, &s3).await, node(2, &s3).await, node(3, &s3).await);
    let vol = n0.create(1).await;
    n0.write(0, 0xA0).await;
    assert_eq!(n0.drain(&vol).await.0, StatusCode::OK);
    assert_eq!(n0.read(5).await, 0);

    n1.take_over(&vol, 2).await;
    n1.write(5, 0xB5).await;
    n1.detach(&vol).await;

    n0.attach(&vol, 3).await;
    assert_eq!(n0.read(5).await, 0xB5, "node1's acknowledged, drained write");
    assert_eq!(n0.read(0).await, 0xA0);
    n0.write(7, 0xA7).await;
    n0.detach(&vol).await;

    n2.attach(&vol, 4).await;
    assert_eq!((n2.read(0).await, n2.read(5).await, n2.read(7).await), (0xA0, 0xB5, 0xA7), "the store holds every node's writes");
}

/// The writes a superseded node took are gone for good: they do not come back when it gets the volume again.
#[tokio::test]
async fn a_superseded_nodes_writes_do_not_come_back() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n1.take_over(&vol, 2).await;
    // node0 was not told: it still takes a write.
    n0.write(2, 0xA2).await;
    n1.detach(&vol).await;

    n0.attach(&vol, 3).await;
    assert_eq!(n0.read(2).await, 0, "a write taken after node0 was superseded");
    assert_eq!(n0.router.superseded_dropped_blocks(), 1, "and the drop is counted");
}

/// instd's detach of a superseded export: the drain answers `409 superseded:`, and the DELETE releases it and says what it dropped. The
/// new owner's head is untouched.
#[tokio::test]
async fn a_superseded_dirty_export_is_released_and_says_what_it_dropped() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    n1.take_over(&vol, 2).await;
    let owner = head(&s3, &vol).await;

    let (status, body) = n0.drain(&vol).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("superseded:"), "{body}");
    let (status, body) = n0.call(Method::DELETE, &vol, "", "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["dropped_blocks"], 1, "{body}");
    assert!(n0.router.get_export_info("vol").await.is_none());
    assert!(!n0.dir.path().join("vol.cache").exists() && !n0.dir.path().join("vol.wal").exists(), "its files are gone");
    assert_eq!(head(&s3, &vol).await, owner, "the old node wrote nothing");
}

/// A dirty export nobody else attached still refuses to be released, whatever fenced it, and a re-attach on the same node keeps its writes.
#[tokio::test]
async fn a_dirty_export_that_is_not_superseded_is_not_released() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let (status, body) = n1.call(Method::POST, &vol, "/rollback", "").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    assert_eq!(n0.drain(&vol).await.0, StatusCode::CONFLICT, "the rollback's token fences the drain");
    let (status, body) = n0.call(Method::DELETE, &vol, "", "").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(n0.router.superseded_dropped_blocks(), 0);

    n0.attach(&vol, 2).await;
    // No detach after it: the drain of a write that was staged before the rollback is refused `OutsideSlot` (the same before this change).
    assert_eq!(n0.read(1).await, 0xA1, "a rollback with nobody in between keeps the cache");
}

#[tokio::test]
async fn a_re_attach_on_the_same_node_keeps_its_export() {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let before = n0.router.get_handler("vol").await.unwrap();
    for generation in [1, 2] {
        n0.attach(&vol, generation).await;
        assert!(Arc::ptr_eq(&before, &n0.router.get_handler("vol").await.unwrap()), "generation {generation} reopened the export");
    }
    assert_eq!(n0.read(1).await, 0xA1);
}

/// A takeover back to a node that still holds a superseded export, over a third node that never drained, is the typed `409 cache_lost:`
/// every other attach answers, so the caller rolls back. On main it was an untyped 500 for as long as the export stayed resident.
#[tokio::test]
async fn a_resident_superseded_export_answers_cache_lost_typed() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n1.take_over(&vol, 2).await;

    let (status, body) = n0.put("attach", Some(&vol), 3).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("cache_lost:"), "{body}");
    n0.take_over(&vol, 4).await;
}

/// A resident export of an incarnation that was purged and created again is superseded: the current record is not stale.
#[tokio::test]
async fn a_resident_export_of_an_older_incarnation_is_superseded() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let old = n0.create(1).await;
    let (status, body) = n1.call(Method::DELETE, &old, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let new = n1.create(10).await;
    n1.write(5, 0xB5).await;
    n1.detach(&new).await;

    n0.attach(&new, 11).await;
    assert_eq!(n0.read(5).await, 0xB5);
}

/// A resident export of a volume that was purged elsewhere answers as a node that never had it: `lineage_lost`, not a 500.
#[tokio::test]
async fn a_resident_export_of_a_purged_volume_is_closed() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = n0.put("attach", Some(&vol), 10).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("lineage_lost:"), "{body}");
    assert!(n0.router.get_export_info("vol").await.is_none());
}

/// The same, after a restart: the directory node0 reopens holds dirty blocks of a volume node1 has attached since.
#[tokio::test]
async fn a_restart_does_not_reopen_a_superseded_directory() {
    let s3 = bucket();
    let (n0, n1, n2) = (node(1, &s3).await, node(2, &s3).await, node(3, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    n1.take_over(&vol, 2).await;
    n1.write(5, 0xB5).await;
    n1.detach(&vol).await;

    let n0 = n0.restart(&s3).await;
    n0.attach(&vol, 3).await;
    assert_eq!((n0.read(2).await, n0.read(5).await), (0, 0xB5));
    n0.detach(&vol).await;
    n2.attach(&vol, 4).await;
    assert_eq!((n2.read(2).await, n2.read(5).await), (0, 0xB5));
}

#[tokio::test]
async fn a_restart_keeps_the_writes_of_a_directory_nobody_superseded() {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    let n0 = n0.restart(&s3).await;
    n0.attach(&vol, 1).await;
    assert_eq!(n0.read(2).await, 0xA2);
}

/// A handoff successor adopting an export that is superseded before the takeover leaves it fenced and takes over the rest.
#[tokio::test]
async fn a_handoff_successor_leaves_a_superseded_export_fenced() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    let n0 = n0.restart(&s3).await;
    let listed = [ExportSnapshot {
        name: "vol".to_string(),
        pool: vol.pool.clone(),
        size_bytes: (SIZE_GB * 1_073_741_824.0) as u64,
        readonly: false,
        last_wal_seq: 0,
        ublk_dev_id: None,
        // The stored manifest's token, which the successor adopts: a volume that never synced holds (0, 0).
        generation: 0,
        lease_revision: 0,
    }];
    let successor = HandoffCoordinator::new(Arc::clone(&n0.router));
    assert!(successor.adopt_snapshot(&listed).await.is_empty());
    n1.take_over(&vol, 2).await;
    n1.write(5, 0xB5).await;
    n1.detach(&vol).await;
    let owner = head(&s3, &vol).await;

    successor.takeover_exports(&listed).await.expect("one superseded export does not fail the takeover");
    let write = n0.router.get_handler("vol").await.unwrap().write(0, &[1; 4096], false).await;
    assert!(write.is_err(), "fenced");
    assert_eq!(head(&s3, &vol).await, owner, "the successor wrote nothing");
    n0.attach(&vol, 3).await;
    assert_eq!(n0.read(5).await, 0xB5);
}
