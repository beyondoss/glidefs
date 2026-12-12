//! The copy-hop chain against the real collector (`gfs-gc-hop-chain`, Theorem H in `kernels/src/gc_hop.rs`). The collector LISTs a root class
//! and then GETs each object over time; a fork, cut or tag that lands after the LIST is not read, and the source it copied from may drop
//! the pack before the collector GETs it. Each hop lands inside one scan, between its LIST and its GET of the source: the schedule of
//! V4-REVIEW section 2, grace 0.
//!
//!   1. LIST manifests = {V}; before the GET of V: fork V -> C1 (a new manifest naming P), then V flushes without P. GET V: no P.
//!   2. P is unnamed, so the pass claims it. Second scan LISTs {V, C1}; before the GET of C1: fork C1 -> C2, then C1 flushes without P.
//!   3. GET C1: no P. A collector that trusts the scan deletes P; C2 names a deleted pack.
//!
//! A fork moves the pool's copy epoch after its child lands (`ContentStore::note_copy`); the collector reads the epoch before its second
//! scan and keeps every pack if it moved. The first test is the schedule with forks that do the bump: the pack stays. The second is the
//! hole the bump closes (a copy that lands without it): it is the loss of today's collector, and it is what `mut_hop_today` restores.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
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
#[derive(Debug, Clone)]
pub(super) enum Hop {
    Put(String, Vec<u8>),
    Delete(String),
}

/// An in-memory store that applies scheduled writes just before the first GET of a key whose path contains a string: a copy or a drop that
/// lands while a collector is between its LIST and its GET.
#[derive(Debug)]
pub(super) struct HopStore {
    inner: InMemory,
    before_get: Mutex<Vec<(String, Vec<Hop>)>>,
}

impl HopStore {
    pub(super) fn new() -> Self {
        Self { inner: InMemory::new(), before_get: Mutex::new(Vec::new()) }
    }
    pub(super) fn before_first_get(&self, key: &str, hops: Vec<Hop>) {
        self.before_get.lock().unwrap().push((key.to_string(), hops));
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
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(&self, location: &ObjectPath, opts: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> ObjectStoreResult<GetResult> {
        let hops = {
            let mut v = self.before_get.lock().unwrap();
            v.iter().position(|(k, _)| location.as_ref().contains(k.as_str())).map(|i| v.remove(i).1)
        };
        for hop in hops.into_iter().flatten() {
            match hop {
                Hop::Put(key, bytes) => {
                    self.inner.put(&ObjectPath::from(key), bytes.into()).await?;
                }
                Hop::Delete(key) => self.inner.delete(&ObjectPath::from(key)).await?,
            }
        }
        self.inner.get_opts(location, options).await
    }
    async fn delete(&self, location: &ObjectPath) -> ObjectStoreResult<()> {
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

const BASE: &str = "test/exports/pool";
const CHUNK: u32 = 0;
const P: PackId = 0x1111_1111_1111_1111;

fn manifest(names: &[PackId]) -> Vec<u8> {
    let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
    for &p in names {
        vm.append_pack(CHUNK, p, None);
    }
    vm.serialize().unwrap()
}

fn names(bytes: &[u8]) -> HashSet<(u32, PackId)> {
    VolumeManifest::deserialize(bytes).unwrap().all_pack_ids().into_iter().collect()
}

fn head_key(name: &str) -> String {
    format!("{BASE}/manifests/{name}")
}

/// A fork as the router makes it: the child lands, then the epoch moves.
fn fork(child: &str, epoch: u64) -> Vec<Hop> {
    vec![Hop::Put(head_key(child), manifest(&[P])), Hop::Put(format!("{BASE}/copy.epoch"), epoch.to_le_bytes().to_vec())]
}

/// V names P. A fork V -> C1 and V's flush land in scan 1; a fork C1 -> C2 and C1's flush land in scan 2.
async fn run_chain(forks_bump: bool) -> (Arc<HopStore>, ContentStore, usize) {
    let store = Arc::new(HopStore::new());
    let cs = ContentStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs.put_manifest("V", manifest(&[P]), None).await.unwrap();
    let hop = |child: &str, source: &str, epoch: u64| {
        let mut hops = if forks_bump { fork(child, epoch) } else { vec![Hop::Put(head_key(child), manifest(&[P]))] };
        hops.push(Hop::Put(head_key(source), manifest(&[])));
        hops
    };
    store.before_first_get(&head_key("V"), hop("C1", "V", 7));
    store.before_first_get(&head_key("C1"), hop("C2", "C1", 8));
    let mut state = new_gc_state_for_test();
    let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
    (store, cs, report.copy_epoch_moved())
}

async fn names_p(store: &HopStore, child: &str) -> bool {
    let bytes = store.inner.get(&ObjectPath::from(head_key(child))).await.unwrap().bytes().await.unwrap();
    names(&bytes).contains(&(CHUNK, P))
}

/// The schedule above with forks that move the epoch: the pass sees the epoch move during its second scan and keeps P, which C2 names.
#[tokio::test]
async fn a_fork_chain_never_loses_a_named_pack() {
    let (store, cs, moved) = run_chain(true).await;
    assert!(names_p(&store, "C2").await, "C2 names P");
    assert!(cs.head_chunk_pack(CHUNK, P).await.unwrap(), "the pack C2 names is still there");
    assert_eq!(moved, 1, "the pass saw the epoch move and said so");
}

/// THE BUG, as it stood: a copy that lands without moving the epoch. Each hop is one fork that commits and one flush that drops, each
/// landing inside a scan; the collector deletes P while manifests/C2 names it. (Red-trace test of the first commit of this change.)
#[tokio::test]
async fn gfs_gc_hop_chain_a_copy_that_skips_the_epoch_loses_the_pack_the_last_child_names() {
    let (store, cs, moved) = run_chain(false).await;
    assert!(names_p(&store, "C2").await, "C2 names P");
    assert!(!cs.head_chunk_pack(CHUNK, P).await.unwrap(), "the pack C2 names is gone");
    assert_eq!(moved, 0);
}

/// Liveness: a pass no copy touched reclaims the pack nobody names.
#[tokio::test]
async fn a_pass_no_copy_touched_reclaims_an_unnamed_pack() {
    let store = Arc::new(HopStore::new());
    let cs = ContentStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs.put_manifest("V", manifest(&[]), None).await.unwrap();
    let mut state = new_gc_state_for_test();
    let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
    assert!(!cs.head_chunk_pack(CHUNK, P).await.unwrap(), "an unnamed pack goes");
    assert_eq!(report.copy_epoch_moved(), 0);
}

/// A copy that landed during the FIRST scan only (before the pass read the epoch) is read by the second: the pack stays and the pass is
/// not refused.
#[tokio::test]
async fn a_copy_that_landed_before_the_second_scan_is_read_by_it() {
    let store = Arc::new(HopStore::new());
    let cs = ContentStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs.put_manifest("V", manifest(&[P]), None).await.unwrap();
    let mut hops = fork("C1", 7);
    hops.push(Hop::Put(head_key("V"), manifest(&[])));
    store.before_first_get(&head_key("V"), hops);
    let mut state = new_gc_state_for_test();
    let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
    assert!(cs.head_chunk_pack(CHUNK, P).await.unwrap(), "C1 names P");
    assert_eq!(report.copy_epoch_moved(), 0);
}
