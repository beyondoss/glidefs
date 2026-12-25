//! A node that gets a volume back must never serve the copy it kept (`cache_loss::superseded`): another node attached since, so the map,
//! the cached blocks and the dirty blocks it holds are not this volume's any more. Driven through the API as two nodes of one bucket, each
//! naming its own holder.
//!
//! Run with: `cargo test --features test-utils --test integration superseded_export`

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::stream::BoxStream;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tempfile::TempDir;
use tokio::sync::Notify;

use glidefs::block::api::handle_request_for_test;
use glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES;
use glidefs::block::cache::SimpleBlockCache;
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::config::ExportConfig;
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

/// Stops the next conditional update of the head until released: the window between an attach's read and its CAS.
#[derive(Debug)]
struct PausedStore {
    inner: Arc<dyn ObjectStore>,
    armed: AtomicBool,
    /// Every write is refused while set.
    failing: AtomicBool,
    /// A purge's incarnation tomb is refused while set, which leaves its head claimed.
    failing_tombs: AtomicBool,
    /// Packs do not arrive while set: a link that carries nothing big.
    clogged: AtomicBool,
    /// A pack's PUT was sent.
    pack_sent: Notify,
    reached: Notify,
    release: Notify,
}

impl std::fmt::Display for PausedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PausedStore({})", self.inner)
    }
}

impl PausedStore {
    fn over(inner: &Arc<dyn ObjectStore>) -> Arc<PausedStore> {
        Arc::new(PausedStore { inner: Arc::clone(inner), armed: AtomicBool::new(false), failing: AtomicBool::new(false), failing_tombs: AtomicBool::new(false), clogged: AtomicBool::new(false), pack_sent: Notify::new(), reached: Notify::new(), release: Notify::new() })
    }
}

#[async_trait::async_trait]
impl ObjectStore for PausedStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        if self.failing.load(Ordering::SeqCst) || (self.failing_tombs.load(Ordering::SeqCst) && location.as_ref().ends_with(".purged")) {
            return Err(object_store::Error::Generic { store: "PausedStore", source: "the store refuses writes".into() });
        }
        if self.clogged.load(Ordering::SeqCst) && payload.content_length() >= BLOCK as usize {
            self.pack_sent.notify_one();
            std::future::pending::<()>().await;
        }
        let head = location.as_ref().ends_with(&glidefs::head::key_of("vol"));
        if head && matches!(opts.mode, PutMode::Update(_)) && self.armed.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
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

    /// The operator's rollback of the writer attach the head names now (with none, the name is all zeros: nothing to accept).
    async fn rollback(&self, s3: &Arc<dyn ObjectStore>, r: &Record) -> (StatusCode, serde_json::Value) {
        let h = glidefs::head::decode(&glidefs::head::key_of("vol"), &head(s3, r).await).unwrap().0;
        self.call(Method::POST, r, "/rollback", &format!("&mark={:032x}&since={}", h.head().mark, h.head().mark_since)).await
    }

    /// Take the volume over from a holder that never drained: accept its loss, then attach.
    async fn take_over(&self, s3: &Arc<dyn ObjectStore>, r: &Record, generation: u64) {
        let (status, body) = self.rollback(s3, r).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        self.attach(r, generation).await;
    }

    fn files_kept(&self) -> bool {
        self.dir.path().join("vol.cache").exists() && self.dir.path().join("vol.wal").exists()
    }

    /// The purge `DELETE`: the explicit release of a volume's files, which answers how many unpublished blocks went with them.
    async fn purge(&self, r: &Record, generation: u64, dropped: u64) {
        let (status, body) = self.call(Method::DELETE, r, "", &format!("&purge=true&generation={generation}")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["dropped_blocks"].as_u64().unwrap_or(0), dropped, "{body}");
        assert!(!self.dir.path().join("vol.cache").exists() && !self.dir.path().join("vol.wal").exists(), "its files are gone");
    }

    async fn config(&self, r: &Record) -> ExportConfig {
        self.router.read_definition("vol", &r.pool).await.unwrap().expect("a definition")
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

/// A flush is uploading over a link that carries nothing when the volume is attached again, as a sandbox that wakes is: the attach is answered,
/// the drain that was uploading is told to come again, and nothing the guest wrote is lost, on this node or in the store. On v0.12.1 the attach
/// waited for the upload, 148 s on the lab.
#[tokio::test]
async fn an_attach_does_not_wait_for_an_upload() {
    let s3 = bucket();
    let slow = PausedStore::over(&s3);
    let n0 = node(1, &(Arc::clone(&slow) as Arc<dyn ObjectStore>)).await;
    let vol = n0.create(1).await;
    // Does not compress, so that the pack is big.
    let noise: Vec<u8> = (0..4 * BLOCK / 32).flat_map(|n| *blake3::hash(&n.to_le_bytes()).as_bytes()).collect();
    n0.router.get_handler("vol").await.unwrap().write(0, &noise, true).await.unwrap();

    slow.clogged.store(true, Ordering::SeqCst);
    let within = std::time::Duration::from_secs(20);
    let drain = n0.drain(&vol);
    tokio::pin!(drain);
    tokio::select! {
        _ = &mut drain => panic!("the drain ended before its pack arrived"),
        sent = tokio::time::timeout(within, slow.pack_sent.notified()) => sent.expect("the drain uploads a pack"),
    }
    let attach = tokio::time::timeout(within, n0.attach(&vol, 2));
    let (drained, attached) = tokio::join!(tokio::time::timeout(within, &mut drain), attach);
    attached.expect("the attach is answered while the link carries nothing");
    let (status, body) = drained.expect("the drain is answered");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    let kept = n0.router.get_handler("vol").await.unwrap().read(0, noise.len() as u32).await.unwrap();
    assert!(kept[..] == noise[..], "the node still has what the guest wrote");
    slow.clogged.store(false, Ordering::SeqCst);
    n0.detach(&vol).await;
    let n1 = node(2, &s3).await;
    n1.attach(&vol, 3).await;
    let stored = n1.router.get_handler("vol").await.unwrap().read(0, noise.len() as u32).await.unwrap();
    assert!(stored[..] == noise[..], "the store has it after the next drain");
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

    n1.take_over(&s3, &vol, 2).await;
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
    n1.take_over(&s3, &vol, 2).await;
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
    n1.take_over(&s3, &vol, 2).await;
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

/// A dirty export nobody superseded still refuses to be released, and a re-attach on the same node keeps its writes. The clock is paused: the
/// drain's backoff is what it would otherwise wait out.
#[tokio::test(start_paused = true)]
async fn a_dirty_export_that_is_not_superseded_is_not_released() {
    let s3 = bucket();
    let paused = PausedStore::over(&s3);
    let as_store: Arc<dyn ObjectStore> = paused.clone();
    let n0 = node(1, &as_store).await;
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;

    paused.failing.store(true, Ordering::SeqCst);
    let (status, body) = n0.call(Method::DELETE, &vol, "", "").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(n0.router.superseded_dropped_blocks(), 0);
    paused.failing.store(false, Ordering::SeqCst);

    n0.attach(&vol, 2).await;
    assert_eq!(n0.read(1).await, 0xA1);
}

/// The operator accepted the loss of node0's unpublished writes and the rollback answered Ok, but node1's attach never completed, so node0 is
/// still the head's holder. node0 gets the volume back: the rollback stands. On the branch before, node0 served its old cache.
#[tokio::test]
async fn a_rollback_is_not_undone_by_the_node_it_rolled_back() {
    let s3 = bucket();
    let (n0, n1, n2) = (node(1, &s3).await, node(2, &s3).await, node(3, &s3).await);
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let (status, body) = n1.put("attach", Some(&vol), 2).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = n1.rollback(&s3, &vol).await;
    assert_eq!((status, &body["rollbacks"]), (StatusCode::OK, &serde_json::json!(1)), "{body}");

    n0.attach(&vol, 3).await;
    assert_eq!(n0.read(1).await, 0, "a write the rollback gave up");
    n0.write(2, 0xA2).await;
    // The dirty block the rollback left behind never drained (`OutsideSlot`); nothing of it is left.
    n0.detach(&vol).await;
    n2.attach(&vol, 4).await;
    assert_eq!((n2.read(1).await, n2.read(2).await), (0, 0xA2));
}

/// The same across a restart, and a released export says what the rollback cost.
#[tokio::test]
async fn a_rollback_is_not_undone_by_a_restart_and_the_delete_releases_the_export() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let (status, body) = n1.rollback(&s3, &vol).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(n0.drain(&vol).await.0, StatusCode::CONFLICT, "the rollback's token fences the drain");
    let (status, body) = n0.call(Method::DELETE, &vol, "", "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["dropped_blocks"], 1, "{body}");

    n0.attach(&vol, 3).await;
    n0.write(2, 0xA2).await;
    let (status, body) = n1.rollback(&s3, &vol).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let n0 = n0.restart(&s3).await;
    n0.attach(&vol, 5).await;
    assert_eq!((n0.read(1).await, n0.read(2).await), (0, 0));
}

/// Nothing was owed, so the rollback writes nothing and supersedes nothing.
#[tokio::test]
async fn a_rollback_that_cleared_nothing_supersedes_nothing() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    n0.detach(&vol).await;
    let owner = head(&s3, &vol).await;
    let (status, body) = n1.rollback(&s3, &vol).await;
    assert_eq!((status, &body["rollbacks"]), (StatusCode::OK, &serde_json::json!(0)), "{body}");
    assert_eq!(head(&s3, &vol).await, owner, "nothing written");
    n0.attach(&vol, 1).await;
    assert_eq!(n0.read(1).await, 0xA1);
    assert_eq!(n0.router.superseded_dropped_blocks(), 0);
}

/// The same node's next session after a clean detach: a higher token, then another detach. Nothing is superseded and nothing is owed.
#[tokio::test(start_paused = true)]
async fn a_second_session_on_the_same_node_detaches_clean() {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    n0.detach(&vol).await;
    n0.attach(&vol, 2).await;
    n0.detach(&vol).await;
}

/// A directory written before `.node-holder` existed: a takeover that raised the token still supersedes it at the restart.
#[tokio::test]
async fn a_restart_without_a_recorded_node_holder_does_not_reopen_a_directory_taken_over() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    let config = n0.config(&vol).await;
    n1.take_over(&s3, &vol, 2).await;
    n1.write(5, 0xB5).await;
    n1.detach(&vol).await;

    std::fs::remove_file(n0.dir.path().join(".node-holder")).unwrap();
    let n0 = n0.restart(&s3).await;
    n0.router.boot_recover(config).await;
    assert_eq!((n0.read(2).await, n0.read(5).await), (0, 0xB5));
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
    n1.take_over(&s3, &vol, 2).await;

    let (status, body) = n0.put("attach", Some(&vol), 3).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("cache_lost:"), "{body}");
    n0.take_over(&s3, &vol, 4).await;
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

/// A resident export of a volume that was purged elsewhere answers `lineage_lost`, not a 500, and removes nothing: a head that is not there
/// says nothing about who wrote. The purge `DELETE` is what releases the files, and it says what it dropped.
#[tokio::test]
async fn a_resident_export_of_a_purged_volume_keeps_its_files_until_a_purge() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = n0.put("attach", Some(&vol), 10).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("lineage_lost:"), "{body}");
    assert!(n0.files_kept(), "an absent head costs no file");
    n0.purge(&vol, 11, 1).await;
}

/// The same, after a restart: the directory node0 reopens holds dirty blocks of a volume node1 has attached since.
#[tokio::test]
async fn a_restart_does_not_reopen_a_superseded_directory() {
    let s3 = bucket();
    let (n0, n1, n2) = (node(1, &s3).await, node(2, &s3).await, node(3, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    n1.take_over(&s3, &vol, 2).await;
    n1.write(5, 0xB5).await;
    n1.detach(&vol).await;

    let n0 = n0.restart(&s3).await;
    n0.attach(&vol, 3).await;
    assert_eq!((n0.read(2).await, n0.read(5).await), (0, 0xB5));
    n0.detach(&vol).await;
    n2.attach(&vol, 4).await;
    assert_eq!((n2.read(2).await, n2.read(5).await), (0, 0xB5));
}

/// node0 crashes, restarts and recovers its export; node1 takes the volume over; then a late repeat of node0's attach arrives, with the token
/// it had before the crash. It is refused: granted from the head the boot read, a guest would run on node0 and lose every write it is told is
/// safe (simulator seeds 931763 and 931918).
#[tokio::test]
async fn a_late_attach_after_a_restart_does_not_get_past_a_newer_owner() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let config = n0.config(&vol).await;
    let n0 = n0.restart(&s3).await;
    n0.router.boot_recover(config).await;
    assert_eq!(n0.read(1).await, 0xA1, "recovered and served");

    n1.take_over(&s3, &vol, 2).await;
    let (status, body) = n0.put("attach", Some(&vol), 1).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    // By the attach itself: `SIZE_GB` is a little more than the volume's whole blocks, so a granted attach goes on to a resize, which is refused too.
    assert!(body["error"].as_str().unwrap().starts_with("cache_lost:"), "{body}");
    n1.write(5, 0xB5).await;
    n1.detach(&vol).await;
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
    n1.take_over(&s3, &vol, 2).await;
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

/// A node restarted with a wrong bucket, prefix or pool reads no head for a volume whose acknowledged writes are only on its disk. Absence is
/// not evidence: no file goes, no head is made, and the export is withheld until the store that holds it is back.
#[tokio::test]
async fn a_restart_over_a_store_with_no_head_touches_nothing_and_creates_nothing() {
    let (s3, wrong) = (bucket(), bucket());
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    let config = n0.config(&vol).await;

    let n0 = n0.restart(&wrong).await;
    n0.router.boot_recover(config.clone()).await;
    assert!(n0.router.get_export_info("vol").await.is_none(), "no blank disk is served under the volume's name");
    let (_, message) = n0.router.withheld_answer("vol").expect("withheld");
    assert!(message.starts_with("head_absent:"), "{message}");
    n0.router.retry_withheld().await;
    assert_eq!(n0.router.withheld_count(), 1);
    // An attach, and a create of the name, find no head either.
    let (status, body) = n0.put("attach", Some(&vol), 2).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = n0.put("create", None, 2).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("head_absent:"), "{body}");
    assert!(n0.files_kept());
    assert!(wrong.list_with_delimiter(Some(&Path::from("test/exports"))).await.unwrap().common_prefixes.is_empty(), "nothing was created");

    let n0 = n0.restart(&s3).await;
    n0.router.boot_recover(config).await;
    assert_eq!(n0.read(2).await, 0xA2, "the acknowledged write");
}

/// The boot's own list (the device map) finds no head: withheld with the same message, not skipped as purged.
#[tokio::test]
async fn a_device_map_entry_with_no_head_is_withheld() {
    let (s3, wrong) = (bucket(), bucket());
    let n0 = node(1, &s3).await;
    n0.create(1).await;
    std::fs::write(n0.dir.path().join("nbd_devices.json"), glidefs::block::local_record::seal(br#"{"vol":0}"#)).unwrap();

    let n0 = n0.restart(&wrong).await;
    let local = n0.router.discover_local_exports().await.unwrap();
    assert!(local.configs.is_empty());
    assert_eq!(local.load_failed.len(), 1, "{:?}", local.load_failed);
    assert!(local.load_failed[0].1.starts_with("head_absent:"), "{:?}", local.load_failed);
}

/// A volume purged on another node: its files here are kept until the purge `DELETE`, which says what it drops and ends the withholding.
/// After it the name is free again.
#[tokio::test]
async fn a_purge_releases_the_files_of_a_volume_purged_elsewhere() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    let config = n0.config(&vol).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let n0 = n0.restart(&s3).await;
    n0.router.boot_recover(config).await;
    assert_eq!(n0.router.withheld_count(), 1);
    // The retaining DELETE (instd's detach) keeps the files.
    let (status, body) = n0.call(Method::DELETE, &vol, "", "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(n0.files_kept());

    n0.purge(&vol, 10, 1).await;
    assert_eq!(n0.router.withheld_count(), 0);
    n0.router.retry_withheld().await;
    let new = n0.create(11).await;
    assert_ne!(new.inc, vol.inc);
    assert_eq!(n0.read(2).await, 0, "none of the purged volume's blocks");
}

/// An attach whose CAS loses to another node's attach reads again, and that head is judged too: its cache was opened from the older one. The
/// attach fails visibly, and the next one opens the other node's writes.
#[tokio::test]
async fn an_attach_that_loses_its_cas_to_a_writer_does_not_seize_over_it() {
    let s3 = bucket();
    let paused = PausedStore::over(&s3);
    let as_store: Arc<dyn ObjectStore> = paused.clone();
    let (na, n0, n1) = (node(1, &s3).await, node(2, &as_store).await, node(3, &s3).await);
    let vol = na.create(1).await;
    na.detach(&vol).await;

    paused.armed.store(true, Ordering::SeqCst);
    let ((status, body), ()) = tokio::join!(n0.put("attach", Some(&vol), 10), async {
        tokio::time::timeout(Duration::from_secs(60), paused.reached.notified()).await.expect("the attach reaches its CAS");
        n1.attach(&vol, 3).await;
        n1.write(5, 0xB5).await;
        n1.detach(&vol).await;
        paused.release.notify_one();
    });
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{status} {body}");
    assert!(body["error"].as_str().unwrap().starts_with("retry_later:"), "{body}");

    n0.attach(&vol, 10).await;
    assert_eq!(n0.read(5).await, 0xB5, "node1's acknowledged, drained write");
}

/// The same window on a restart's open, where the directory is the older head's: nothing is seized, the export is withheld, and the retry
/// judges it against the head as it then is.
#[tokio::test]
async fn a_boot_that_loses_its_cas_to_a_writer_does_not_seize_over_it() {
    let s3 = bucket();
    let paused = PausedStore::over(&s3);
    let as_store: Arc<dyn ObjectStore> = paused.clone();
    let (n0, n1) = (node(1, &as_store).await, node(2, &s3).await);
    let vol = n0.create(5).await;
    n0.write(0, 0xA0).await;
    let config = n0.config(&vol).await;
    n0.router.shutdown().await.unwrap();
    let n0 = n0.restart(&as_store).await;

    paused.armed.store(true, Ordering::SeqCst);
    tokio::join!(n0.router.boot_recover(config), async {
        tokio::time::timeout(Duration::from_secs(60), paused.reached.notified()).await.expect("the attach reaches its CAS");
        n1.attach(&vol, 5).await;
        n1.write(5, 0xB5).await;
        n1.detach(&vol).await;
        paused.release.notify_one();
    });
    assert!(n0.router.get_export_info("vol").await.is_none(), "not served from the older head's map");

    n0.router.retry_withheld().await;
    assert_eq!((n0.read(0).await, n0.read(5).await), (0xA0, 0xB5));
}

/// Every file of the directory with its bytes: what "untouched" compares.
fn files(dir: &TempDir) -> std::collections::BTreeMap<std::ffi::OsString, Vec<u8>> {
    std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap()).filter(|e| e.path().is_file()).map(|e| (e.file_name(), std::fs::read(e.path()).unwrap())).collect()
}

/// A volume that left this node cleanly and was purged elsewhere owes it nothing: an explicit create of the name makes a blank volume here, as it
/// would on any other node.
#[tokio::test]
async fn a_create_over_a_clean_leftover_of_a_volume_purged_elsewhere_is_blank() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    n0.detach(&vol).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let new = n0.create(11).await;
    assert_ne!(new.inc, vol.inc);
    assert_eq!(n0.read(2).await, 0, "none of the purged volume's blocks");
}

/// The same for a create from a source: the leftover does not stand in the fork's way.
#[tokio::test]
async fn a_fork_over_a_clean_leftover_of_a_volume_purged_elsewhere_is_made() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    n0.detach(&vol).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let body = format!(r#"{{"size_gb": {SIZE_GB}, "generation": 1, "flush_mode": "manual"}}"#);
    let (status, src) = n0.request(Method::PUT, "/api/exports/src?intent=create&holder=1:1&class=instance".into(), body).await;
    assert_eq!(status, StatusCode::CREATED, "{src}");
    let (pool, inc) = (src["pool"].as_str().unwrap(), src["inc"].as_str().unwrap());
    let body = format!(r#"{{"size_gb": {SIZE_GB}, "generation": 11, "flush_mode": "manual", "from": "volume:src"}}"#);
    let uri = format!("/api/exports/vol?intent=create&holder=1:1&class=instance&from_pool={pool}&from_inc={inc}");
    let (status, body) = n0.request(Method::PUT, uri, body).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(n0.read(2).await, 0, "the source's bytes, not the purged volume's");
}

/// Acknowledged writes that are only here are not the next volume's to remove: the create is refused and the directory is left as it was.
#[tokio::test]
async fn a_create_over_a_leftover_with_unpublished_writes_is_refused_and_touches_nothing() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    let n0 = n0.restart(&s3).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let before = files(&n0.dir);
    let (status, body) = n0.put("create", None, 11).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("head_absent:"), "{body}");
    assert_eq!(files(&n0.dir), before);
}

/// Metadata that cannot be read says nothing about what is owed: refused.
#[tokio::test]
async fn a_create_over_a_leftover_that_cannot_be_read_is_refused() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    n0.detach(&vol).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    std::fs::write(n0.dir.path().join("vol.meta"), b"not a metadata file, and long enough to read a header from").unwrap();

    let before = files(&n0.dir);
    let (status, body) = n0.put("create", None, 11).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(files(&n0.dir), before);
}

/// A purge whose answer was lost and that was sent again leaves nothing on the node that answered it, and nothing on another node's clean copy
/// that stands in the next create's way.
#[tokio::test]
async fn a_purge_answered_twice_then_a_create() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.detach(&vol).await;
    n0.purge(&vol, 9, 0).await;
    n0.purge(&vol, 9, 0).await;
    let vol = n0.create(11).await;
    n0.detach(&vol).await;

    n1.purge(&vol, 19, 0).await;
    n1.purge(&vol, 19, 0).await;
    n0.create(21).await;
}

/// Boot over a leftover that owes nothing still makes nothing and removes nothing: no head is what a wrong bucket reads too. Only an explicit
/// create may.
#[tokio::test]
async fn a_boot_over_a_clean_leftover_with_no_head_touches_nothing() {
    let (s3, wrong) = (bucket(), bucket());
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    assert_eq!(n0.drain(&vol).await.0, StatusCode::OK);
    let config = n0.config(&vol).await;

    let n0 = n0.restart(&wrong).await;
    let before = files(&n0.dir);
    n0.router.boot_recover(config).await;
    n0.router.retry_withheld().await;
    let (status, body) = n0.put("attach", Some(&vol), 2).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(n0.router.get_export_info("vol").await.is_none());
    assert_eq!(n0.router.withheld_count(), 1);
    assert_eq!(files(&n0.dir), before);
}

/// A torn record after a failed sync refuses the open until the machine restarts. The way out on this node: the operator accepts the loss
/// (`/rollback`), and the attach at the new token removes the directory (`cache_loss::superseded`) and opens the volume. No file is removed by hand.
#[tokio::test]
async fn a_rollback_gets_a_volume_out_of_the_refusal_a_torn_record_after_a_failed_sync_makes() {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    n0.router.stop_flush_schedulers().await;
    drop(n0.router);

    let boot_record = n0.dir.path().join("vol.boot");
    let mut record = std::fs::read(&boot_record).unwrap();
    record.truncate(40); // the first slot: the boot opened in, sealed
    record.extend_from_within(..); // a sync failed in the boot the cache was opened in
    std::fs::write(&boot_record, record).unwrap();
    let wal = std::fs::OpenOptions::new().append(true).open(n0.dir.path().join("vol.wal")).unwrap();
    std::io::Write::write_all(&mut &wal, &[0xFF; 10]).unwrap();

    let n0 = Node { id: n0.id, router: router(&n0.dir, &s3).await, dir: n0.dir };
    let (status, body) = n0.put("attach", Some(&vol), 1).await;
    assert!(!status.is_success() && body.to_string().contains("refusing to open"), "{status} {body}");

    let (status, body) = n0.rollback(&s3, &vol).await;
    assert_eq!((status, &body["rollbacks"]), (StatusCode::OK, &serde_json::json!(1)), "{body}");
    n0.attach(&vol, 2).await;
    assert_eq!(n0.read(2).await, 0, "the write the rollback gave up");
    n0.write(3, 0xA3).await;
    n0.drain(&vol).await;
    assert_eq!(n0.read(3).await, 0xA3);
}

/// node0 was down while node1 took the volume over. Its restart finds a writer mark that is not its own: it was replaced, which is `superseded`
/// (the holder releases it), not `cache_lost` (an operator would be told to roll back a volume another node owns), and so again after a second
/// restart over the directory the first one removed.
#[tokio::test]
async fn a_node_replaced_while_down_answers_superseded() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    let config = n0.config(&vol).await;
    n1.take_over(&s3, &vol, 2).await;

    let mut n0 = n0;
    for _ in 0..2 {
        n0 = n0.restart(&s3).await;
        n0.router.boot_recover(config.clone()).await;
        let (status, body) = n0.call(Method::GET, &vol, "", "").await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body["error"].as_str().unwrap().starts_with("superseded:"), "{body}");
    }
    let (status, body) = n0.call(Method::DELETE, &vol, "", "&generation=1&lease_revision=0").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(n0.router.withheld_answer("vol").is_none(), "the node holds nothing of it");
}

/// A damaged `.node-holder` matters only where the answer turns on it: a head above the held token and marked by another writer already says
/// superseded.
#[tokio::test]
async fn a_damaged_node_holder_does_not_hide_a_takeover() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    let config = n0.config(&vol).await;
    n1.take_over(&s3, &vol, 2).await;
    let holder = n0.dir.path().join(".node-holder");
    let mut bytes = std::fs::read(&holder).unwrap();
    bytes[0] ^= 1;
    std::fs::write(&holder, bytes).unwrap();

    let n0 = n0.restart(&s3).await;
    n0.router.boot_recover(config).await;
    let (status, body) = n0.call(Method::GET, &vol, "", "").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("superseded:"), "{body}");
}

/// Another node's purge claimed the volume while node0 still served it with unpublished writes. Nothing node0 holds can ever be published: its
/// tag says `superseded`, and its detach releases the export and says what it dropped.
#[tokio::test]
async fn a_purged_volumes_holder_is_answered_superseded_and_released() {
    let s3 = bucket();
    let paused = PausedStore::over(&s3);
    let claiming: Arc<dyn ObjectStore> = paused.clone();
    let (n0, n1) = (node(1, &s3).await, node(2, &claiming).await);
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let (status, body) = n0.call(Method::POST, &vol, "/snapshot", "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    n0.write(2, 0xA2).await;
    paused.failing_tombs.store(true, Ordering::SeqCst);
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert!(!status.is_success(), "{status} {body}");

    let (status, body) = n0.request(Method::POST, format!("/api/exports/vol/tag?pool={}&inc={}", vol.pool, vol.inc), r#"{"tag": "t"}"#.to_string()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("superseded:"), "{body}");

    let (status, body) = n0.call(Method::DELETE, &vol, "", "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["dropped_blocks"].as_u64(), Some(1), "{body}");
    assert!(n0.router.get_handler("vol").await.is_none());
}

/// A purge that finished left no head: the holder's tag still says `superseded`.
#[tokio::test]
async fn a_tag_of_a_purged_volume_answers_superseded() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = n0.request(Method::POST, format!("/api/exports/vol/tag?pool={}&inc={}", vol.pool, vol.inc), r#"{"tag": "t"}"#.to_string()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("superseded:"), "{body}");
}

impl Node {
    /// `vol` as it is here becomes the base `golden`.
    async fn promote_to_golden(&self, r: &Record) {
        let (status, body) = self.call(Method::POST, r, "/snapshot", "").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let uri = format!("/api/exports/vol/promote-base?pool={}&inc={}", r.pool, r.inc);
        let (status, body) = self.request(Method::POST, uri, format!(r#"{{"sequence": {}, "base_name": "golden"}}"#, body["sequence"])).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    /// A create of `vol` as a fork of the base `golden`.
    async fn create_from_golden(&self, generation: u64) -> (StatusCode, serde_json::Value) {
        let uri = format!("/api/exports/vol?intent=create&holder={}:1&class=instance", self.id);
        let body = format!(r#"{{"size_gb": {SIZE_GB}, "generation": {generation}, "flush_mode": "manual", "from": "image:golden"}}"#);
        self.request(Method::PUT, uri, body).await
    }
}

/// node0 served `vol`; node1 took it over, so node0's restart cannot recover it and keeps retrying. node1 then purges it. The retry is a
/// recovery: it opens the head that is there and never makes one. On main it made a blank head from the definition it had kept, served it, and
/// the next create of the name on node0 answered Ok with that blank disk.
#[tokio::test]
async fn a_retried_recovery_does_not_bring_back_a_purged_volume() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    let config = n0.config(&vol).await;
    n1.take_over(&s3, &vol, 2).await;
    let n0 = n0.restart(&s3).await;
    n0.router.boot_recover(config).await;
    assert_eq!(n0.router.withheld_count(), 1, "node1 is writing it");
    n1.write(5, 0xB5).await;
    n1.promote_to_golden(&vol).await;
    n1.detach(&vol).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=2").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    n0.router.retry_withheld().await;
    assert!(n0.router.get_export_info("vol").await.is_none(), "a purged volume is served again");
    let path = Path::from(format!("test/exports/{}/{}", vol.pool, glidefs::head::key_of("vol")));
    assert!(s3.get(&path).await.is_err(), "a recovery made a head");

    let (status, body) = n0.create_from_golden(3).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(n0.read(5).await, 0xB5, "the new volume holds what its source holds");
}

/// node0 still serves `vol` when another node takes it over and purges it. A create of the name on node0 is a new volume: the export it kept
/// answers nothing and is closed, whatever token the create carries.
#[tokio::test]
async fn a_create_is_not_answered_by_an_export_of_a_purged_volume() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n1.take_over(&s3, &vol, 2).await;
    n1.write(5, 0xB5).await;
    n1.promote_to_golden(&vol).await;
    n1.detach(&vol).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=2").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = n0.create_from_golden(3).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_ne!(body["inc"], vol.inc.as_str(), "the old export answered the create");
    assert_eq!(n0.read(5).await, 0xB5, "the new volume holds what its source holds");
}

/// The same with a write node0 never published: it may be the only copy (a wrong bucket reads no head too), so the create is refused and the
/// export and its files stay until a purge releases them.
#[tokio::test]
async fn a_create_over_a_resident_export_that_owes_writes_and_has_no_head_is_refused() {
    let s3 = bucket();
    let (n0, n1) = (node(1, &s3).await, node(2, &s3).await);
    let vol = n0.create(1).await;
    n0.write(2, 0xA2).await;
    let (status, body) = n1.call(Method::DELETE, &vol, "", "&purge=true&generation=9").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = n0.put("create", None, 10).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("head_absent:"), "{body}");
    assert!(n0.files_kept());
    assert_eq!(n0.read(2).await, 0xA2);

    n0.purge(&vol, 10, 1).await;
    let new = n0.create(11).await;
    assert_ne!(new.inc, vol.inc);
}
