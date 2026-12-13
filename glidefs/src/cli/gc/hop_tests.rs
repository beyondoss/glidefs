//! The copy-hop chain against the real collector (`gfs-gc-hop-chain`, Theorem H in `kernels/src/gc_hop.rs`). The collector LISTs a root class
//! and then GETs each object over time; a fork, cut or tag that lands after the LIST is not read, and the source it copied from may drop
//! the pack before the collector GETs it. Each hop lands inside one scan, between its LIST and its GET of the source: the schedule of
//! V4-REVIEW section 2, grace 0.
//!
//!   1. LIST manifests = {V}; before the GET of V: fork V -> C1 (a new manifest naming P), then V flushes without P. GET V: no P.
//!   2. P is unnamed, so the pass claims it. Second scan LISTs {V, C1}; before the GET of C1: fork C1 -> C2, then C1 flushes without P.
//!   3. GET C1: no P. A collector that trusts the scan deletes P; C2 names a deleted pack.
//!
//! Forks write nothing for the collector: the collector LISTs the manifests again after its last read and reads what it has not read at the
//! listed version (`gc_hop::relist_next`, `needs_reread`), so C2 is read and P stays (`a_fork_chain_never_loses_a_named_pack`; red under
//! `mut_hop_no_relist`, which restores today's collector). A manifest overwritten after it was read (`a_manifest_overwritten_after_it_was_read`;
//! red under `mut_hop_relist_keys_only`) is read again too. A cut lands a snapshot, which the manifests' re-LIST cannot see: the cut moves the
//! pool's copy epoch (`ContentStore::note_copy`) and a pass whose epoch moved keeps every pack (`a_cut_that_lands_during_the_second_scan_...`;
//! red under `mut_hop_today` and `mut_hop_epoch_late`).

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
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
        Self {
            inner: InMemory::new(),
            before_get: Mutex::new(Vec::new()),
        }
    }
    pub(super) fn before_first_get(&self, key: &str, hops: Vec<Hop>) {
        self.before_get
            .lock()
            .unwrap()
            .push((key.to_string(), hops));
    }
}

impl std::fmt::Display for HopStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HopStore")
    }
}

#[async_trait]
impl ObjectStore for HopStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> ObjectStoreResult<GetResult> {
        let hops = {
            let mut v = self.before_get.lock().unwrap();
            v.iter()
                .position(|(k, _)| location.as_ref().contains(k.as_str()))
                .map(|i| v.remove(i).1)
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
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> ObjectStoreResult<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
    ) -> ObjectStoreResult<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

const BASE: &str = "test/exports/pool";
const CHUNK: u32 = 0;
const P: PackId = 0x1111_1111_1111_1111;

fn manifest(names: &[PackId]) -> Vec<u8> {
    let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
    for &p in names {
        vm.append_pack(CHUNK, crate::block::pack_ref::PackRef::Chunk(p), None);
    }
    vm.serialize().unwrap()
}

fn names(bytes: &[u8]) -> HashSet<(u32, PackId)> {
    VolumeManifest::deserialize(bytes)
        .unwrap()
        .chunk_packs()
        .into_iter()
        .collect()
}

fn head_key(name: &str) -> String {
    format!("{BASE}/manifests/{name}")
}

fn snapshot_key(name: &str, sequence: u64) -> String {
    format!(
        "{BASE}/{}",
        crate::block::manifest::snapshot_s3_key(name, 0x7e57u128, sequence)
    )
}

fn epoch_key() -> String {
    format!("{BASE}/copy.epoch")
}

async fn pass(store: &Arc<HopStore>) -> (ContentStore, super::GcTestReport) {
    let cs = ContentStore::new_for_test(Arc::clone(store) as Arc<dyn ObjectStore>, BASE);
    let mut state = new_gc_state_for_test();
    let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false)
        .await
        .unwrap();
    (cs, report)
}

async fn names_p(store: &HopStore, key: &str) -> bool {
    let bytes = store
        .inner
        .get(&ObjectPath::from(key.to_string()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    names(&bytes).contains(&(CHUNK, P))
}

/// V names P. A fork V -> C1 and V's flush land in scan 1; a fork C1 -> C2 and C1's flush land in scan 2. Neither fork writes anything but
/// its child.
#[tokio::test]
async fn a_fork_chain_never_loses_a_named_pack() {
    let store = Arc::new(HopStore::new());
    let cs0 = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs0.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs0.put_manifest("V", manifest(&[P]), None).await.unwrap();
    let hop = |child: &str, source: &str| {
        vec![
            Hop::Put(head_key(child), manifest(&[P])),
            Hop::Put(head_key(source), manifest(&[])),
        ]
    };
    store.before_first_get(&head_key("V"), hop("C1", "V"));
    store.before_first_get(&head_key("C1"), hop("C2", "C1"));
    let (cs, report) = pass(&store).await;
    assert!(names_p(&store, &head_key("C2")).await, "C2 names P");
    assert!(
        cs.head_chunk_pack(CHUNK, crate::block::pack_ref::PackRef::Chunk(P))
            .await
            .unwrap(),
        "the pack C2 names is still there"
    );
    assert!(
        report.manifests_reread() >= 1,
        "the re-LIST found the child the scan had not read"
    );
    assert_eq!(
        report.copy_epoch_moved(),
        0,
        "a fork moves nothing the collector reads: it is found by the re-LIST"
    );
    assert_eq!(report.relist_gave_up(), 0);
}

/// A manifest read, then overwritten with a copy of a root that drops the pack: the re-LIST shows another version and the manifest is read
/// again. Scan 1: A (a tag, read first) is empty; a fork Z lands and V drops P, so scan 1 says P is unnamed. Scan 2: A is read (empty), and
/// before Z is read A is overwritten with a copy of Z and Z drops P.
#[tokio::test]
async fn a_manifest_overwritten_after_it_was_read_is_read_again() {
    let store = Arc::new(HopStore::new());
    let cs0 = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs0.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs0.put_manifest("A", manifest(&[]), None).await.unwrap();
    cs0.put_manifest("V", manifest(&[P]), None).await.unwrap();
    store.before_first_get(
        &head_key("V"),
        vec![
            Hop::Put(head_key("Z"), manifest(&[P])),
            Hop::Put(head_key("V"), manifest(&[])),
        ],
    );
    store.before_first_get(
        &head_key("Z"),
        vec![
            Hop::Put(head_key("A"), manifest(&[P])),
            Hop::Put(head_key("Z"), manifest(&[])),
        ],
    );
    let (cs, report) = pass(&store).await;
    assert!(names_p(&store, &head_key("A")).await, "A names P");
    assert!(
        cs.head_chunk_pack(CHUNK, crate::block::pack_ref::PackRef::Chunk(P))
            .await
            .unwrap(),
        "the pack A names is still there"
    );
    assert!(report.manifests_reread() >= 1);
}

/// A cut lands a snapshot during the second scan, after the snapshots were LISTed, and the head it cut drops the pack before the scan
/// reads it. Only the epoch shows it (`ContentStore::note_copy`, written by the cut): the pass keeps every pack. The head is a fork C1
/// of V that lands in scan 1.
#[tokio::test]
async fn a_cut_that_lands_during_the_second_scan_keeps_the_pack_the_cut_names() {
    let store = Arc::new(HopStore::new());
    let cs0 = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs0.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs0.put_manifest("V", manifest(&[P]), None).await.unwrap();
    store.before_first_get(
        &head_key("V"),
        vec![
            Hop::Put(head_key("C1"), manifest(&[P])),
            Hop::Put(head_key("V"), manifest(&[])),
        ],
    );
    // The cut: the snapshot lands, the epoch moves, then the head flushes without P.
    store.before_first_get(
        &head_key("C1"),
        vec![
            Hop::Put(snapshot_key("C1", 2), manifest(&[P])),
            Hop::Put(epoch_key(), 8u64.to_le_bytes().to_vec()),
            Hop::Put(head_key("C1"), manifest(&[])),
        ],
    );
    let (cs, report) = pass(&store).await;
    assert!(
        names_p(&store, &snapshot_key("C1", 2)).await,
        "the cut names P"
    );
    assert!(
        cs.head_chunk_pack(CHUNK, crate::block::pack_ref::PackRef::Chunk(P))
            .await
            .unwrap(),
        "the pack the cut names is still there"
    );
    assert_eq!(
        report.copy_epoch_moved(),
        1,
        "the pass saw the epoch move and said so"
    );
}

/// Liveness: a pass no copy touched reclaims the pack nobody names.
#[tokio::test]
async fn a_pass_no_copy_touched_reclaims_an_unnamed_pack() {
    let store = Arc::new(HopStore::new());
    let cs = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs.put_manifest("V", manifest(&[]), None).await.unwrap();
    let (cs, report) = pass(&store).await;
    assert!(
        !cs.head_chunk_pack(CHUNK, crate::block::pack_ref::PackRef::Chunk(P))
            .await
            .unwrap(),
        "an unnamed pack goes"
    );
    assert_eq!(report.copy_epoch_moved(), 0);
    assert_eq!(report.manifests_reread(), 0);
}

/// Liveness under forks: a batch of children lands during each round of the pass, each batch half the one before; none names the pack. The
/// pass reads them all, is verified, and reclaims the pack nobody names (the epoch never moved: forks do not move it).
#[tokio::test]
async fn a_pass_under_forks_that_keep_landing_is_verified_and_reclaims() {
    let store = Arc::new(HopStore::new());
    let cs0 = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs0.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs0.put_manifest("V", manifest(&[]), None).await.unwrap();
    // Batch b has 32 >> b children `f{b}_{i}`; the first read of f{b}_0 lands batch b+1.
    let mut sizes = vec![];
    let mut n = 32usize;
    while n > 0 {
        sizes.push(n);
        n /= 2;
    }
    let batch = |b: usize| -> Vec<Hop> {
        (0..sizes[b])
            .map(|i| Hop::Put(head_key(&format!("f{b}_{i:02}")), manifest(&[])))
            .collect()
    };
    store.before_first_get(&head_key("V"), batch(0));
    for b in 0..sizes.len() - 1 {
        store.before_first_get(&head_key(&format!("f{b}_00")), batch(b + 1));
    }
    let (cs, report) = pass(&store).await;
    assert!(
        !cs.head_chunk_pack(CHUNK, crate::block::pack_ref::PackRef::Chunk(P))
            .await
            .unwrap(),
        "nothing names the pack: it is reclaimed though forks kept landing"
    );
    // The batches that landed after scan 2's LIST were read again (how many the scan itself read depends on where its LIST fell), and the
    // pass was verified (no give-up): the reclaim above is the proof that every child was read.
    assert!(
        report.manifests_reread() >= 1,
        "the children that landed during the scan were read again"
    );
    assert_eq!(report.relist_gave_up(), 0);
    assert_eq!(report.copy_epoch_moved(), 0);
}

/// Forks that land faster than they are read exhaust the rounds: the pass gives up and keeps every pack, and says so.
#[tokio::test]
async fn a_pass_that_forks_outrun_gives_up_and_keeps_every_pack() {
    let store = Arc::new(HopStore::new());
    let cs0 = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, BASE);
    cs0.put_chunk_pack(CHUNK, P, vec![0u8; 100]).await.unwrap();
    cs0.put_manifest("V", manifest(&[]), None).await.unwrap();
    let rounds = glidefs_kernels::gc_hop::MAX_RELIST_ROUNDS as usize + 2;
    let child = |b: usize| head_key(&format!("g{b:02}"));
    store.before_first_get(&head_key("V"), vec![Hop::Put(child(0), manifest(&[]))]);
    for b in 0..rounds {
        store.before_first_get(&child(b), vec![Hop::Put(child(b + 1), manifest(&[]))]);
    }
    let (cs, report) = pass(&store).await;
    assert!(
        cs.head_chunk_pack(CHUNK, crate::block::pack_ref::PackRef::Chunk(P))
            .await
            .unwrap(),
        "the pass gave up: nothing is deleted"
    );
    assert_eq!(report.relist_gave_up(), 1);
}
