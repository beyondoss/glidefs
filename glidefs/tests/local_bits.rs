//! One flipped bit in a small file GlideFS wrote for itself is refused or repaired from the store, never read as "nothing was written".
//! Every test makes the file with production code and then flips one bit of it.

#![cfg(feature = "test-utils")]

use std::path::Path;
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
use glidefs::block::state::Initializing;
use glidefs::block::write_cache::{WriteCache, WriteCacheConfig};
use glidefs::config::ExportConfig;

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

    /// The operator's rollback of the writer attach the head names now (with none, the name is all zeros: nothing to accept).
    async fn rollback(&self, s3: &Arc<dyn ObjectStore>, r: &Record) -> (StatusCode, serde_json::Value) {
        let h = glidefs::head::decode(&glidefs::head::key_of("vol"), &head(s3, r).await).unwrap().0;
        self.call(Method::POST, r, "/rollback", &format!("&mark={:032x}&since={}", h.head().mark, h.head().mark_since)).await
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

/// The head, as bytes: what a test compares to say "nobody wrote the volume".
async fn head(s3: &Arc<dyn ObjectStore>, r: &Record) -> Bytes {
    let path = object_store::path::Path::from(format!("test/exports/{}/{}", r.pool, glidefs::head::key_of("vol")));
    s3.get(&path).await.unwrap().bytes().await.unwrap()
}

/// A device map as the daemon writes it.
fn write_device_map(path: &Path) {
    std::fs::write(path, glidefs::block::local_record::seal(br#"{"vol":0}"#)).unwrap();
}

/// Flip the lowest bit of byte `at` of `path`, a file production code wrote.
fn flip(path: &Path, at: usize) {
    let mut bytes = std::fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    bytes[at] ^= 1;
    std::fs::write(path, bytes).unwrap();
}

fn cache_config(dir: &TempDir) -> WriteCacheConfig {
    WriteCacheConfig { cache_dir: dir.path().to_path_buf(), device_name: "v".to_string(), device_size: 1024 * 1024, block_size: 4096 }
}

/// A flushed write, the daemon gone, then one bit of `{v}.{ext}` flipped at `at` (from the end when negative): the next open refuses.
async fn an_open_over_a_flipped(ext: &str, at: isize) {
    let dir = TempDir::new().unwrap();
    {
        let cache = WriteCache::<Initializing>::open(cache_config(&dir)).unwrap().finish_recovery().await.unwrap();
        cache.write(0, &[0xAA; 4096]).unwrap();
        cache.flush().unwrap();
    }
    let path = dir.path().join(format!("v.{ext}"));
    let len = std::fs::metadata(&path).unwrap().len() as isize;
    flip(&path, usize::try_from(if at < 0 { len + at } else { at }).unwrap());
    let opened = WriteCache::<Initializing>::open(cache_config(&dir));
    let err = opened.err().unwrap_or_else(|| panic!("the cache opened over a flipped bit of .{ext}"));
    assert!(err.to_string().starts_with("local_file_damaged:"), "{err}");
    assert!(err.to_string().contains("rollback"), "{err}");
}

#[tokio::test]
async fn a_flipped_wal_header_is_refused() {
    an_open_over_a_flipped("wal", 0).await;
}

/// The last record of the last completed FLUSH (its marker): no later record witnesses it, but the machine has kept running.
#[tokio::test]
async fn a_flipped_last_wal_record_is_refused_after_a_restart() {
    an_open_over_a_flipped("wal", -20).await;
}

/// A previous release's records have no checksum: an 8-byte rotation boundary, and a WAL with no header whose first record is block 0
/// (`[block u64][sequence u64][crc u32]`). Neither is a record a crash left unwritten.
#[tokio::test]
async fn an_older_releases_files_are_damaged() {
    let mut v1_wal = vec![0u8; 8];
    v1_wal.extend_from_slice(&7u64.to_le_bytes());
    v1_wal.extend_from_slice(&[0x5a; 4]);
    for (file, old) in [("v.rotation", 9u64.to_le_bytes().to_vec()), ("v.wal", v1_wal)] {
        let dir = TempDir::new().unwrap();
        drop(WriteCache::<Initializing>::open(cache_config(&dir)).unwrap().finish_recovery().await.unwrap());
        std::fs::write(dir.path().join(file), &old).unwrap();
        if file == "v.rotation" {
            // The boundary is read by the recovery of a flush that did not finish.
            std::fs::write(dir.path().join("v.flushing"), []).unwrap();
        }
        let opened = WriteCache::<Initializing>::open(cache_config(&dir));
        let err = opened.err().unwrap_or_else(|| panic!("the cache opened over an older release's {file}"));
        assert!(err.to_string().starts_with("local_file_damaged:"), "{err}");
        assert_eq!(std::fs::read(dir.path().join(file)).unwrap(), old, "{file} was overwritten");
    }
}

#[tokio::test]
async fn a_flipped_boot_record_is_refused() {
    an_open_over_a_flipped("boot", 3).await;
}

/// A byte of `file` whose flip changes what it says: in the token, one that raises the generation.
fn flipped_at(file: &str) -> usize {
    usize::from(file.ends_with(".token"))
}

/// node1 created `vol` and wrote block 1; `ext` is flipped with the daemon down. The writer mark stands, so the attach is `409 cache_lost:`
/// naming the damage, and the rollback (the operator accepts the loss) lets the next attach serve from the store.
async fn an_attach_over_a_damaged_file_of_an_undrained_volume(file: &str) {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let path = n0.dir.path().join(file);
    n0.router.stop_flush_schedulers().await;
    let (dir, id) = (Arc::clone(&n0.dir), n0.id);
    drop(n0);
    flip(&path, flipped_at(file));
    let n0 = Node { id, router: router(&dir, &s3).await, dir };

    let (status, body) = n0.put("attach", Some(&vol), 1).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().starts_with("cache_lost:"), "{body}");
    // The directory may hold the only copy of acknowledged writes: the refusal removes nothing.
    assert!(path.exists() && n0.dir.path().join("vol.cache").exists(), "kept for the operator");
    let (status, body) = n0.rollback(&s3, &vol).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    n0.attach(&vol, 2).await;
    n0.write(2, 0xA2).await;
    assert_eq!(n0.read(2).await, 0xA2);
}

#[tokio::test]
async fn a_flipped_token_over_an_undrained_volume_is_a_lost_cache_not_fenced() {
    an_attach_over_a_damaged_file_of_an_undrained_volume("vol.token").await;
}

#[tokio::test]
async fn a_flipped_attach_id_over_an_undrained_volume_is_a_lost_cache() {
    an_attach_over_a_damaged_file_of_an_undrained_volume("vol.attach").await;
}

#[tokio::test]
async fn a_flipped_wal_header_over_an_undrained_volume_is_a_lost_cache() {
    an_attach_over_a_damaged_file_of_an_undrained_volume("vol.wal").await;
}

/// Drained and detached: the head holds no mark, so the store has every write. The damaged directory is dropped, counted, and served from
/// the store.
async fn an_attach_over_a_damaged_file_of_a_drained_volume(file: &str) {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    n0.detach(&vol).await;
    flip(&n0.dir.path().join(file), flipped_at(file));
    let n0 = n0.restart(&s3).await;

    n0.attach(&vol, 1).await;
    assert_eq!(n0.read(1).await, 0xA1);
}

#[tokio::test]
async fn a_flipped_token_of_a_drained_volume_is_dropped_with_the_directory() {
    an_attach_over_a_damaged_file_of_a_drained_volume("vol.token").await;
}

#[tokio::test]
async fn a_flipped_metadata_file_of_a_drained_volume_is_dropped_with_the_directory() {
    an_attach_over_a_damaged_file_of_a_drained_volume("vol.meta").await;
}

/// node1 created `vol`, wrote block 1 and stopped cleanly (no writer mark); `ext` is flipped with the daemon down. Returns the restarted
/// daemon and the volume's definition: nobody else ever attached the volume.
async fn a_clean_stop_then_a_flipped(file: &str, s3: &Arc<dyn ObjectStore>) -> (Node, Record, ExportConfig) {
    let n0 = node(1, s3).await;
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let config = n0.config(&vol).await;
    n0.router.shutdown().await.unwrap();
    flip(&n0.dir.path().join(file), flipped_at(file));
    let n0 = n0.restart(s3).await;
    (n0, vol, config)
}

/// The drop of a damaged directory keeps the token the node was granted: its only owner serves and writes the volume after the restart, and
/// is never told `superseded` (seed 95903).
#[tokio::test]
async fn a_boot_over_a_dropped_wal_keeps_the_grant() {
    let s3 = bucket();
    let (n0, vol, config) = a_clean_stop_then_a_flipped("vol.wal", &s3).await;
    n0.router.boot_recover(config).await;
    n0.write(2, 0xA2).await;
    assert_eq!((n0.read(1).await, n0.read(2).await), (0xA1, 0xA2));
    let (status, body) = n0.drain(&vol).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// The token file is what is damaged: a boot brings no other, so it drops nothing and withholds the volume, and the attach that brings one
/// drops the directory and serves it.
#[tokio::test]
async fn a_boot_over_a_damaged_token_waits_for_an_attach() {
    let s3 = bucket();
    let (n0, vol, config) = a_clean_stop_then_a_flipped("vol.token", &s3).await;
    n0.router.boot_recover(config).await;
    let (_, message) = n0.router.withheld_answer("vol").expect("withheld until an attach brings a token");
    assert!(message.contains("local_file_damaged:"), "{message}");
    let (status, body) = n0.drain(&vol).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "never superseded: {body}");
    n0.attach(&vol, 1).await;
    n0.write(2, 0xA2).await;
    assert_eq!((n0.read(1).await, n0.read(2).await), (0xA1, 0xA2));
}

/// A flipped `.node-holder` must not make the node read itself as another one (`409 superseded:`, which drops unpublished blocks).
#[tokio::test]
async fn a_flipped_node_holder_does_not_answer_superseded() {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    n0.write(1, 0xA1).await;
    let config = n0.config(&vol).await;
    flip(&n0.dir.path().join(".node-holder"), 0);
    let n0 = n0.restart(&s3).await;
    n0.router.boot_recover(config).await;
    let (_, message) = n0.router.withheld_answer("vol").expect("withheld while the node holder is damaged");
    assert!(message.contains("local_file_damaged:"), "{message}");
    assert!(message.contains("an attach that names the holder writes it again") && !message.contains("rollback"), "{message}");

    // An attach names the holder, which writes the record again.
    n0.attach(&vol, 1).await;
    assert_eq!(n0.read(1).await, 0xA1);
    assert_eq!(n0.drain(&vol).await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_flipped_pool_record_withholds_the_volume_with_the_damage_named() {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let vol = n0.create(1).await;
    let map = n0.dir.path().join("nbd_devices.json");
    n0.router.stop_flush_schedulers().await;
    write_device_map(&map);
    flip(&n0.dir.path().join("vol.pool"), 0);
    let n0 = n0.restart(&s3).await;

    let local = n0.router.discover_local_exports().await.unwrap();
    assert!(local.configs.is_empty());
    assert!(local.load_failed[0].1.contains("local_file_damaged:"), "{:?}", local.load_failed);
    let why = &local.load_failed[0].1;
    assert!(why.contains("an attach that names the pool writes it again") && !why.contains("rollback"), "{why}");
    // The attach names the pool, which writes the record again.
    n0.attach(&vol, 1).await;
}

/// A device map that exists and does not check names an unknown set of volumes: the boot fails, and the file stays where it is.
#[tokio::test]
async fn a_damaged_device_map_fails_the_boot() {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let map = n0.dir.path().join("nbd_devices.json");
    write_device_map(&map);
    flip(&map, 2);
    let err = n0.router.discover_local_exports().await.err().expect("the boot fails");
    assert!(err.to_string().contains("nbd_devices.json"), "{err}");
    assert!(err.to_string().contains("move it aside") && !err.to_string().contains("rollback"), "{err}");
    assert!(map.exists(), "left for the operator");
}

/// A create cut short before it wrote the head left a WAL whose header then rotted. No head and no pool record: the volume never served, so the
/// retried create drops the directory rather than refuse for ever.
#[tokio::test]
async fn a_create_over_a_damaged_directory_that_never_served_succeeds() {
    let s3 = bucket();
    let n0 = node(1, &s3).await;
    let leftover = WriteCacheConfig { device_name: "vol".to_string(), block_size: BLOCK as usize, device_size: (SIZE_GB * 1e9) as u64, ..cache_config(&n0.dir) };
    drop(WriteCache::<Initializing>::open(leftover).unwrap().finish_recovery().await.unwrap());
    flip(&n0.dir.path().join("vol.wal"), 0);

    let (status, body) = n0.put("create", None, 1).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}
