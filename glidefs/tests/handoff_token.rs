//! A graceful handoff of volumes attached with a fence token, as instd attaches every volume, through the real
//! [`HandoffCoordinator`]: a predecessor and a successor router over one store. The successor gets the token from one place, the head in the store
//! (`fence_kernel::adopt_seed`).
//!
//! The successor opens a copy of the predecessor's cache directory, taken after the freeze: in one process it cannot share the directory (the WAL
//! lock admits a warm open only beside its parent process). `tests/handoff_durability.rs` runs the two real processes over one directory.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use futures::stream::BoxStream;
use glidefs::block::cache::SimpleBlockCache;
use glidefs::block::router::{ExportRouter, RouterConfig, RouterError};
use glidefs::block::write_cache::{CacheError, set_successor_passive};
use glidefs::config::ExportConfig;
use glidefs::handoff::HandoffCoordinator;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult};
use tempfile::TempDir;

const BLOCK: usize = 128 * 1024;
const TOKEN: (u64, u64) = (3, 7);

/// A store whose reads fail (`silent`) or never answer (`hung`).
#[derive(Debug, Default)]
struct Store {
    mem: InMemory,
    silent: AtomicBool,
    hung: AtomicBool,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Store")
    }
}

#[async_trait]
impl ObjectStore for Store {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.mem.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.mem.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if self.hung.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.silent.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic { store: "Store", source: "no answer".into() });
        }
        self.mem.get_opts(location, options).await
    }
    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        self.mem.delete(location).await
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.mem.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.mem.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.mem.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.mem.copy_if_not_exists(from, to).await
    }
}

async fn node(store: &Arc<Store>, dir: &TempDir) -> Arc<ExportRouter> {
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(store) as Arc<dyn ObjectStore>,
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
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap();
    Arc::new(router)
}

/// One handoff at a time: that a process is a successor is said process-wide.
struct Handoff(#[allow(dead_code)] tokio::sync::MutexGuard<'static, ()>);

impl Handoff {
    async fn alone() -> Self {
        static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        Self(ONE.lock().await)
    }

    /// The successor's router over the directory it inherits. As in `run_server_as_successor`, every cache it opens is born with its flush gate
    /// frozen; COMMIT ends that.
    async fn successor(&self, store: &Arc<Store>, dir: &TempDir) -> Arc<ExportRouter> {
        set_successor_passive(true);
        node(store, dir).await
    }
}

impl Drop for Handoff {
    fn drop(&mut self) {
        set_successor_passive(false);
    }
}

/// Create and attach at [`TOKEN`], as instd's `PUT` does.
async fn attach(router: &ExportRouter, name: &str) {
    let config = ExportConfig {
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
    router.create_export(config, false, None, None).await.unwrap();
    router.enforce_attach_fence(name, TOKEN.0, TOKEN.1, None).await.unwrap();
}

async fn write(router: &ExportRouter, name: &str, block: u64, byte: u8) -> bool {
    router.get_handler(name).await.unwrap().write(block * BLOCK as u64, &vec![byte; BLOCK], false).await.is_ok()
}

async fn read(router: &ExportRouter, name: &str, block: u64) -> u8 {
    let data = router.get_handler(name).await.unwrap().read(block * BLOCK as u64, BLOCK as u32).await.unwrap();
    assert!(data.iter().all(|b| *b == data[0]), "a torn block");
    data[0]
}

/// The predecessor's cache directory as the successor finds it.
fn inherit(dir: &TempDir) -> TempDir {
    let copy = TempDir::new().unwrap();
    let out = std::process::Command::new("cp").arg("-a").arg(dir.path().join(".")).arg(copy.path()).output().unwrap();
    assert!(out.status.success(), "copy the cache directory: {}", String::from_utf8_lossy(&out.stderr));
    copy
}

/// The successor's takeover and COMMIT.
async fn take_over(succ: &HandoffCoordinator, snapshot: &[glidefs::handoff::protocol::ExportSnapshot]) {
    succ.takeover_exports(snapshot).await.unwrap();
    let _held = succ.hold_gates();
    let go = succ.release_gates(true).expect("COMMIT arrived");
    succ.reopen_caches_after_commit(&go).await;
}

#[tokio::test]
async fn a_handoff_takes_over_a_fenced_volume() {
    let handoff = Handoff::alone().await;
    let (store, dir) = (Arc::new(Store::default()), TempDir::new().unwrap());
    let old = node(&store, &dir).await;
    attach(&old, "vol").await;
    assert!(write(&old, "vol", 0, 1).await);
    old.drain_export("vol").await.unwrap();
    assert!(write(&old, "vol", 1, 2).await, "an unpublished write, carried by the WAL");
    let pred = HandoffCoordinator::new(Arc::clone(&old));
    let snapshot = pred.snapshot().await;
    assert_eq!((snapshot[0].generation, snapshot[0].lease_revision), TOKEN);

    pred.freeze_all().await.unwrap();
    let inherited = inherit(&dir);
    let new = handoff.successor(&store, &inherited).await;
    let succ = HandoffCoordinator::new(Arc::clone(&new));
    assert!(succ.adopt_snapshot(&snapshot).await.is_empty(), "the successor adopts a volume attached with a token");
    take_over(&succ, &snapshot).await;

    assert_eq!((read(&new, "vol", 0).await, read(&new, "vol", 1).await), (1, 2));
    assert!(write(&new, "vol", 2, 3).await);
    new.drain_export("vol").await.expect("the successor commits at the token it holds");
    let listed = new.list_exports().await;
    assert_eq!((listed[0].generation, listed[0].lease_revision), TOKEN, "the list reports the token held");
}

/// Another node takes "taken" (an accepted cache loss raises the head's token) before the successor adopts, or between adoption and takeover:
/// "taken" is served fenced and "kept" is taken over. The predecessor's rotated file may be left behind; the close ends all the same.
#[tokio::test]
async fn a_volume_a_newer_holder_took_is_served_fenced() {
    let handoff = Handoff::alone().await;
    for (taken_after_adoption, cut_mid_upload) in [(false, false), (false, true), (true, false), (true, true)] {
        let (store, dir, other_dir) = (Arc::new(Store::default()), TempDir::new().unwrap(), TempDir::new().unwrap());
        let old = node(&store, &dir).await;
        for name in ["taken", "kept"] {
            attach(&old, name).await;
            assert!(write(&old, name, 0, 1).await);
            old.drain_export(name).await.unwrap();
        }
        // Acknowledged and not yet published: the newer holder's head can never carry it.
        assert!(write(&old, "taken", 2, 5).await);
        let pred = HandoffCoordinator::new(Arc::clone(&old));
        let snapshot = pred.snapshot().await;
        let other = node(&store, &other_dir).await;
        if !taken_after_adoption {
            assert_eq!(other.rollback_standing_for_test("taken", "taken").await.unwrap(), 1);
        }

        pred.freeze_all().await.unwrap();
        let inherited = inherit(&dir);
        if cut_mid_upload {
            // The predecessor went before its upload ended: the rotated file is still there.
            std::fs::copy(inherited.path().join("taken.cache"), inherited.path().join("taken.flushing")).unwrap();
        }
        let new = handoff.successor(&store, &inherited).await;
        let succ = HandoffCoordinator::new(Arc::clone(&new));
        assert!(succ.adopt_snapshot(&snapshot).await.is_empty(), "a superseded volume does not stop the handoff");
        if taken_after_adoption {
            assert_eq!(other.rollback_standing_for_test("taken", "taken").await.unwrap(), 1);
        }
        take_over(&succ, &snapshot).await;

        assert_eq!(new.superseded_dropped_blocks(), 1, "after_adoption={taken_after_adoption} mid_upload={cut_mid_upload}: the unpublished write is counted as lost");
        assert!(!write(&new, "taken", 1, 9).await, "after_adoption={taken_after_adoption} mid_upload={cut_mid_upload}: a superseded volume takes no write");
        assert_eq!(read(&new, "taken", 0).await, 1, "it still reads");
        assert!(write(&new, "kept", 1, 2).await);
        new.drain_export("kept").await.expect("the other volume is the successor's");
        tokio::time::timeout(std::time::Duration::from_secs(20), new.detach_export("taken")).await.expect("the close ends").expect("a superseded volume closes");
        assert_eq!(new.superseded_dropped_blocks(), 1, "the close does not count the same blocks again");
    }
}

#[tokio::test]
async fn a_head_the_successor_cannot_read_leaves_the_predecessor_serving() {
    let handoff = Handoff::alone().await;
    let (store, dir) = (Arc::new(Store::default()), TempDir::new().unwrap());
    let old = node(&store, &dir).await;
    attach(&old, "vol").await;
    let pred = HandoffCoordinator::new(Arc::clone(&old));
    let snapshot = pred.snapshot().await;

    let inherited = inherit(&dir);
    let new = handoff.successor(&store, &inherited).await;
    let succ = HandoffCoordinator::new(Arc::clone(&new));
    assert!(succ.adopt_snapshot(&snapshot).await.is_empty());
    // The export is warm; now the store stops answering.
    store.silent.store(true, Ordering::SeqCst);
    let refused = format!("{:?}", succ.adopt_snapshot(&snapshot).await);
    assert!(refused.contains("vol") && refused.contains("head could not be read") && refused.contains("no answer"), "the volume and the cause: {refused}");
    store.silent.store(false, Ordering::SeqCst);
    assert!(write(&old, "vol", 0, 1).await, "the predecessor keeps serving");
    old.drain_export("vol").await.unwrap();
}

/// A read that never answers is given up inside the predecessor's waits, naming the volume, before the cut and after it.
#[tokio::test]
async fn a_head_read_that_never_answers_is_given_up_by_name() {
    let handoff = Handoff::alone().await;
    let (store, dir) = (Arc::new(Store::default()), TempDir::new().unwrap());
    let old = node(&store, &dir).await;
    attach(&old, "vol").await;
    let snapshot = HandoffCoordinator::new(Arc::clone(&old)).snapshot().await;

    let inherited = inherit(&dir);
    let new = handoff.successor(&store, &inherited).await;
    let succ = HandoffCoordinator::new(Arc::clone(&new));
    assert!(succ.adopt_snapshot(&snapshot).await.is_empty());
    store.hung.store(true, Ordering::SeqCst);
    let bound = std::time::Duration::from_secs(30);
    let refused = tokio::time::timeout(bound, succ.adopt_snapshot(&snapshot)).await.expect("the adoption's head read is unbounded");
    let refused = format!("{refused:?}");
    assert!(refused.contains("vol") && refused.contains("did not answer within"), "{refused}");
    let taken = tokio::time::timeout(bound, succ.takeover_exports(&snapshot)).await.expect("the takeover's head read is unbounded");
    assert!(taken.unwrap_err().to_string().contains("'vol'"));
}

#[tokio::test]
async fn a_token_above_the_heads_is_refused() {
    let handoff = Handoff::alone().await;
    let (store, dir) = (Arc::new(Store::default()), TempDir::new().unwrap());
    let old = node(&store, &dir).await;
    attach(&old, "vol").await;
    let mut snapshot = HandoffCoordinator::new(Arc::clone(&old)).snapshot().await;
    snapshot[0].generation += 1;

    let inherited = inherit(&dir);
    let new = handoff.successor(&store, &inherited).await;
    let refused = format!("{:?}", HandoffCoordinator::new(new).adopt_snapshot(&snapshot).await);
    assert!(refused.contains("vol"), "{refused}");
}

/// Red under `mut_unheld_is_not_fenced` (the simulator's seed 61898): a successor adopts an export a newer holder took and never reads its head,
/// so it holds no pack slot. Every call that needs one says the volume has a newer owner, which releases it, never "no pack slot".
#[tokio::test]
async fn a_superseded_export_a_successor_adopted_answers_fenced_to_every_call() {
    let handoff = Handoff::alone().await;
    let (store, dir, other_dir) = (Arc::new(Store::default()), TempDir::new().unwrap(), TempDir::new().unwrap());
    let old = node(&store, &dir).await;
    attach(&old, "taken").await;
    assert!(write(&old, "taken", 0, 1).await);
    old.drain_export("taken").await.unwrap();
    assert!(write(&old, "taken", 2, 5).await);
    let other = node(&store, &other_dir).await;
    other.rollback_standing_for_test("taken", "taken").await.unwrap();

    let pred = HandoffCoordinator::new(Arc::clone(&old));
    let snapshot = pred.snapshot().await;
    pred.freeze_all().await.unwrap();
    let inherited = inherit(&dir);
    let new = handoff.successor(&store, &inherited).await;
    let succ = HandoffCoordinator::new(Arc::clone(&new));
    assert!(succ.adopt_snapshot(&snapshot).await.is_empty());
    take_over(&succ, &snapshot).await;

    let superseded = |call: &str, e: Result<(), RouterError>| {
        assert!(matches!(e, Err(RouterError::Cache(CacheError::Fenced { newer_owner: true, .. }))), "{call}: {e:?}");
    };
    superseded("snapshot", new.snapshot_export("taken", None).await.map(drop));
    superseded("owned snapshot", new.snapshot_export_owned("taken", None, Some("o1")).await.map(drop));
    superseded("close owner", new.close_snapshot_owner("taken", "o1").await);
    superseded("tag", new.tag_export("taken", "t1").await);
    superseded("self tag", new.tag_export("taken", "taken").await);
    superseded("drain", new.drain_export("taken").await);
    new.detach_export("taken").await.expect("a superseded export is released");
}
