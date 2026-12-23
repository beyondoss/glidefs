//! The chunks/ collector's scan order and pass record against the real collector (`kernels/src/gc_scan.rs`; DESIGN-RULES 5.5). The second scan
//! reads the heads, then the snapshots, then the manifests, with the pass record (the `gc_pass` family) standing from before the heads are
//! listed until after the deletes. A record that cannot be written, or is gone when the scan ends, keeps every pack.
//!
//! The loss the old order allowed (a cut landing between the snapshot scan and the head read, its source head then dropping the pack) has no
//! schedule under this order; its red evidence is `gc_scan::thm_no_named_pack_is_collected` under `mut_scan_heads_last` (Verus), the kernels'
//! explorer `kernels/tests/gc_scan.rs`, and `models/tests/gc_scan_chain.rs`. These tests pin the wiring.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result as ObjectStoreResult,
};

use super::{new_gc_state_for_test, reconcile_prefix_for_test};
use crate::block::content_store::ContentStore;
use crate::block::pack::PackId;
use crate::block::volume_manifest::VolumeManifest;

/// A write the world makes just before a given GET is served.
#[derive(Clone)]
pub(super) enum Hop {
    /// Anything the test wants to happen at that instant.
    Run(Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>),
    /// Delete every object whose key contains the string.
    DeleteMatching(String),
}

/// An in-memory store that applies scheduled writes just before the `skip`th-then-next GET of a key that contains a string, logs every PUT,
/// DELETE and head or record GET, and can fail the PUT of a key.
pub(super) struct HopStore {
    inner: InMemory,
    before_get: Mutex<Vec<(String, usize, Vec<Hop>)>>,
    fail_put: Mutex<Option<String>>,
    log: Mutex<Vec<String>>,
}

impl std::fmt::Debug for HopStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HopStore")
    }
}

impl HopStore {
    pub(super) fn new() -> Self {
        Self { inner: InMemory::new(), before_get: Mutex::new(Vec::new()), fail_put: Mutex::new(None), log: Mutex::new(Vec::new()) }
    }
    /// Before the GET of a key containing `key`, after `skip` earlier such GETs.
    pub(super) fn before_get(&self, key: &str, skip: usize, hops: Vec<Hop>) {
        self.before_get.lock().unwrap().push((key.to_string(), skip, hops));
    }
    fn position(&self, line: &str) -> Option<usize> {
        self.log.lock().unwrap().iter().position(|l| l.contains(line))
    }
    fn count(&self, line: &str) -> usize {
        self.log.lock().unwrap().iter().filter(|l| l.contains(line)).count()
    }
    async fn keys(&self, containing: &str) -> Vec<String> {
        let all: Vec<ObjectMeta> = futures::TryStreamExt::try_collect(self.inner.list(None)).await.unwrap();
        all.into_iter().map(|m| m.location.to_string()).filter(|k| k.contains(containing)).collect()
    }
}

impl std::fmt::Display for HopStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HopStore")
    }
}

#[async_trait]
impl ObjectStore for HopStore {
    async fn put_opts(&self, location: &ObjectPath, payload: PutPayload, opts: PutOptions) -> ObjectStoreResult<PutResult> {
        let key = location.as_ref();
        if is_chunks_record(key) {
            self.log.lock().unwrap().push(format!("PUT {key}"));
        }
        if self.fail_put.lock().unwrap().as_deref().is_some_and(|f| key.contains(f)) {
            return Err(object_store::Error::Generic { store: "HopStore", source: Box::new(std::io::Error::other("503: the PUT failed")) });
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(&self, location: &ObjectPath, opts: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> ObjectStoreResult<GetResult> {
        let key = location.as_ref();
        if key.contains("/h/") || is_chunks_record(key) {
            self.log.lock().unwrap().push(format!("GET {key}"));
        }
        let hops = {
            let mut v = self.before_get.lock().unwrap();
            match v.iter().position(|(k, _, _)| key.contains(k.as_str())) {
                Some(i) if v[i].1 > 0 => {
                    v[i].1 -= 1;
                    None
                }
                Some(i) => Some(v.remove(i).2),
                None => None,
            }
        };
        for hop in hops.into_iter().flatten() {
            match hop {
                Hop::Run(f) => f().await,
                Hop::DeleteMatching(needle) => {
                    for k in self.keys(&needle).await {
                        self.inner.delete(&ObjectPath::from(k)).await?;
                    }
                }
            }
        }
        self.inner.get_opts(location, options).await
    }
    async fn delete(&self, location: &ObjectPath) -> ObjectStoreResult<()> {
        if is_chunks_record(location.as_ref()) {
            self.log.lock().unwrap().push(format!("DELETE {}", location.as_ref()));
        }
        self.inner.delete(location).await
    }
    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> ObjectStoreResult<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &ObjectPath, to: &ObjectPath) -> ObjectStoreResult<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// The chunks collector's record: a `gc.pass` key whose pass number has the top bit set (the `p/` pass's numbers are 1, 2, ...).
fn is_chunks_record(key: &str) -> bool {
    key.contains("gc.pass") && key.rsplit('/').next().and_then(|n| n.parse::<u64>().ok()).is_some_and(|n| n >= 1 << 63)
}

const BASE: &str = "test/exports/pool";
const CHUNK: u32 = 0;
const P: PackId = 0x1111_1111_1111_1111;
const ORPHAN: PackId = 0x2222_2222_2222_2222;
const INC: u128 = 0x7e57;

fn manifest(names: &[PackId]) -> Vec<u8> {
    let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
    for &p in names {
        vm.append_pack(CHUNK, crate::block::pack_ref::PackRef::Chunk(p), None);
    }
    vm.serialize().unwrap()
}

fn tok() -> u128 {
    crate::block::fence::compose_token(1, 0)
}

/// A pool with the packs `P` and `ORPHAN` stored, and a head `V` naming `P`.
async fn pool(store: &Arc<HopStore>) -> (ContentStore, crate::head::HeadHandle) {
    let cs = ContentStore::new_for_test(Arc::clone(store) as Arc<dyn ObjectStore>, BASE);
    cs.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs.put_chunk_pack(CHUNK, ORPHAN, vec![0u8; 100]).await.unwrap();
    let handle = match cs.heads().unwrap().create_unheld("V", tok(), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), manifest(&[P]).into()).await.unwrap() {
        crate::head::Created::Created(h, _) => h,
        _ => panic!("a fresh head"),
    };
    (cs, handle)
}

async fn pass(cs: &ContentStore) -> super::GcTestReport {
    let mut state = new_gc_state_for_test();
    reconcile_prefix_for_test(cs, &mut state, Duration::ZERO, 100, false).await.unwrap()
}

async fn stored(cs: &ContentStore) -> HashSet<(u32, PackId)> {
    super::list_all_packs(cs).await.unwrap().into_iter().collect()
}

/// A pass that claims a pack writes its record before the second scan lists the heads, and deletes it after the deletes: the orphan goes, the
/// named pack stays, and no record is left.
#[tokio::test]
async fn a_pass_that_claims_holds_its_record_from_before_the_heads_to_after_the_deletes() {
    let store = Arc::new(HopStore::new());
    let (cs, _head) = pool(&store).await;
    let report = pass(&cs).await;
    let left = stored(&cs).await;
    assert!(!left.contains(&(CHUNK, ORPHAN)) && left.contains(&(CHUNK, P)), "{left:?}");
    let put = store.position("PUT ").expect("the pass wrote its record");
    let back = store.position("GET test/exports/pool/gc.pass").expect("the pass read its record back");
    let del = store.position("DELETE ").expect("the pass deleted its record");
    let heads_between = store.log.lock().unwrap()[put..back].iter().filter(|l| l.contains("/h/")).count();
    assert!(put < back && back < del && heads_between >= 1, "record PUT {put}, read back {back}, DELETE {del}, head reads between {heads_between}: {:?}", store.log.lock().unwrap());
    assert!(store.keys("gc.pass").await.is_empty(), "the record is gone");
    assert_eq!((report.chunks_record_not_begun(), report.chunks_record_lost(), report.chunks_record_undeleted()), (0, 0, 0));
}

/// Nothing to claim, nothing to scan, no record: the steady state pays no request for it.
#[tokio::test]
async fn a_pass_that_claims_nothing_writes_no_record() {
    let store = Arc::new(HopStore::new());
    let (cs, _head) = pool(&store).await;
    cs.delete_decided_packs(&[glidefs_kernels::gc_liveness::PackVerdict::decide(CHUNK, ORPHAN, true, false, false, false, true)]).await;
    pass(&cs).await;
    assert_eq!(store.count("PUT "), 0, "{:?}", store.log.lock().unwrap());
    assert_eq!(store.count("DELETE "), 0);
}

/// A record that cannot be written did not begin the pass: no second scan stands on it, every claimed pack is kept.
#[tokio::test]
async fn a_record_that_cannot_be_written_keeps_every_pack() {
    let store = Arc::new(HopStore::new());
    let (cs, _head) = pool(&store).await;
    *store.fail_put.lock().unwrap() = Some("gc.pass".to_string());
    let report = pass(&cs).await;
    assert!(stored(&cs).await.contains(&(CHUNK, ORPHAN)), "a pack was deleted without a record");
    assert_eq!(report.chunks_record_not_begun(), 1);
}

/// A record gone when the second scan ends (deleted, or unreadable) keeps every pack: the scan stood on nothing.
#[tokio::test]
async fn a_record_that_vanishes_during_the_scan_keeps_every_pack() {
    let store = Arc::new(HopStore::new());
    let (cs, _head) = pool(&store).await;
    // The record is read back after the second scan: gone by then.
    store.before_get("gc.pass", 0, vec![Hop::DeleteMatching("gc.pass".to_string())]);
    let report = pass(&cs).await;
    assert!(stored(&cs).await.contains(&(CHUNK, ORPHAN)), "a pack was deleted though the record was gone");
    assert_eq!(report.chunks_record_lost(), 1);
}

/// A cut lands a snapshot between the heads' LIST and the read of the head it copied, and the head then drops the pack: the pack stays.
#[tokio::test]
async fn a_cut_between_the_head_list_and_its_read_keeps_the_pack() {
    let store = Arc::new(HopStore::new());
    let (cs, head) = pool(&store).await;
    let cs2 = Arc::new(ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE));
    let head = Arc::new(head);
    let hop = Hop::Run(Arc::new(move || {
        let (cs, head) = (Arc::clone(&cs2), Arc::clone(&head));
        Box::pin(async move {
            cs.put_snapshot(&crate::block::cut_hold::CutLock::new().lock().await.hold(), "V", INC, 1, manifest(&[P])).await.unwrap();
            let commit = crate::head::Commit { manifest: manifest(&[]).into(), held: tok(), cut: false, keys: vec![], ahead_of_disk: false };
            head.commit(commit).await.unwrap();
        })
    }));
    store.before_get("/h/", 0, vec![hop]);
    pass(&cs).await;
    assert!(stored(&cs).await.contains(&(CHUNK, P)), "the pack a landed snapshot names was deleted");
}
