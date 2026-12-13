//! The `p/` pass through the production path (`reconcile_prefix`, `pass::collect`): the kernel's `gc_pass::Gc` driven by `pass::Io` over an in-memory
//! object store and the daemon's head register. Each test names the mutant it is red under (`scripts/gates/mutants.tsv`).

use std::collections::HashSet;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
};

use super::pass::{Collector, PASSES_PER_RUN};
use super::{GcStats, GcTestReport, new_gc_state_for_test, reconcile_prefix_bare_for_test};
use crate::block::content_store::ContentStore;
use crate::block::pack_ref::{PackRef, vol_h};
use crate::block::volume_manifest::VolumeManifest;
use glidefs_kernels::key_grammar::{Fam, KeyArgs, build};

const BASE: &str = "test/exports/pool";
const DB: &str = "test";

/// An in-memory store that can fail a LIST or a GET of a key containing a string, and logs every key a LIST of `p/` answered.
#[derive(Debug, Default)]
struct Store {
    inner: InMemory,
    fail_list: Mutex<Vec<String>>,
    fail_get: Mutex<Vec<String>>,
    /// Keys each LIST of `.../p/` answered, one entry per LIST.
    p_lists: Mutex<Vec<HashSet<String>>>,
    /// Every GET (key), in order.
    gets: Mutex<Vec<String>>,
    /// The size of every bulk DELETE request, in order.
    bulk_deletes: Mutex<Vec<usize>>,
    /// Single-key DELETEs.
    single_deletes: AtomicUsize,
    /// After the next GET of this key answers, the object is overwritten with this body (a writer racing the collector between two passes).
    rewrite_after_get: Mutex<Option<(String, Vec<u8>)>>,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Store")
    }
}

fn boom(what: &str) -> object_store::Error {
    object_store::Error::Generic { store: "Store", source: Box::new(std::io::Error::other(what.to_string())) }
}

#[async_trait]
impl ObjectStore for Store {
    async fn put_opts(&self, location: &ObjectPath, payload: PutPayload, opts: PutOptions) -> ObjectStoreResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(&self, location: &ObjectPath, opts: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> ObjectStoreResult<GetResult> {
        if self.fail_get.lock().unwrap().iter().any(|f| location.as_ref().contains(f.as_str())) {
            return Err(boom("get"));
        }
        if !options.head {
            self.gets.lock().unwrap().push(location.to_string());
        }
        let r = self.inner.get_opts(location, options).await;
        let rewrite = {
            let mut g = self.rewrite_after_get.lock().unwrap();
            if g.as_ref().is_some_and(|(k, _)| k == location.as_ref()) { g.take() } else { None }
        };
        if let Some((k, body)) = rewrite {
            self.inner.put(&ObjectPath::from(k), body.into()).await.unwrap();
        }
        r
    }
    async fn delete(&self, location: &ObjectPath) -> ObjectStoreResult<()> {
        self.single_deletes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.delete(location).await
    }
    /// S3 multi-delete: one request for the whole input (the store under test has no 1000-key cap to model; the pass's kernel sends at most 1000).
    fn delete_stream<'a>(&'a self, locations: BoxStream<'a, ObjectStoreResult<ObjectPath>>) -> BoxStream<'a, ObjectStoreResult<ObjectPath>> {
        use futures::StreamExt;
        Box::pin(futures::stream::once(async move {
            let ks: Vec<_> = locations.collect().await;
            self.bulk_deletes.lock().unwrap().push(ks.len());
            let mut out = Vec::new();
            for k in ks {
                out.push(match k {
                    Ok(p) => self.inner.delete(&p).await.map(|()| p),
                    Err(e) => Err(e),
                });
            }
            futures::stream::iter(out)
        })
        .flatten())
    }
    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        if let Some(p) = prefix {
            if self.fail_list.lock().unwrap().iter().any(|f| p.as_ref().contains(f.as_str())) {
                return Box::pin(futures::stream::once(async { Err(boom("list")) }));
            }
            if p.as_ref() == format!("{BASE}/p") {
                // Log what this LIST answers, at the time it is made.
                let keys: HashSet<String> = futures::executor::block_on(async {
                    use futures::StreamExt;
                    self.inner.list(Some(p)).filter_map(|m| async { m.ok().map(|m| m.location.to_string()) }).collect().await
                });
                self.p_lists.lock().unwrap().push(keys);
            }
        }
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

struct World {
    store: Arc<Store>,
    cs: ContentStore,
}

impl World {
    fn new() -> Self {
        let store = Arc::new(Store::default());
        let s3: Arc<dyn ObjectStore> = Arc::clone(&store) as _;
        // The register is the daemon's metadata store, outside the pool's prefix.
        let register: Arc<dyn crate::metastore::MetaStore> = Arc::new(crate::metastore::objects::ObjectMetaStore::new(
            Arc::clone(&s3),
            Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&s3))),
            ObjectPath::from("register"),
        ));
        let cs = ContentStore::new(s3, BASE).with_metastore(Some(register));
        Self { store, cs }
    }

    /// A live head `vol` whose manifest names `names`.
    async fn head(&self, vol: &str, names: &[PackRef]) {
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        for n in names {
            vm.append_pack(0, *n, None);
        }
        self.cs
            .heads()
            .unwrap()
            .create(vol, crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into())
            .await
            .unwrap();
    }

    async fn put(&self, key: &str, body: Vec<u8>) {
        self.store.inner.put(&ObjectPath::from(key), body.into()).await.unwrap();
    }

    /// A pack object of a volume nobody has a head for (so no slot is pending): `p/{h}/{vol}/{inc}/1/{seq}.{cid}`.
    async fn pack(&self, r: PackRef) -> String {
        let key = r.key(BASE, 0);
        self.put(&key, b"pack bytes".to_vec()).await;
        key
    }

    async fn present(&self, key: &str) -> bool {
        self.store.inner.head(&ObjectPath::from(key)).await.is_ok()
    }

    async fn run(&self, dry_run: bool, budget: usize) -> GcStats {
        let collector = Collector::new("c1", Vec::new()).unwrap();
        self.run_with(&collector, dry_run, budget).await
    }

    async fn run_with(&self, collector: &Collector, dry_run: bool, budget: usize) -> GcStats {
        let budget = AtomicUsize::new(budget);
        let mut stats = GcStats::default();
        super::pass::collect(&self.cs, collector, &budget, dry_run, false, &mut stats).await;
        stats
    }

    async fn records(&self) -> Vec<String> {
        use futures::StreamExt;
        self.store.inner.list(Some(&ObjectPath::from(format!("{BASE}/gc.pass")))).map(|m| m.unwrap().location.to_string()).collect().await
    }
}

fn vol_pack(vol: &str, seq: u64) -> PackRef {
    PackRef::vol(vol, 7, 1, seq, 0xc1d)
}

fn manifest_naming(names: &[PackRef]) -> Vec<u8> {
    let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
    for n in names {
        vm.append_pack(0, *n, None);
    }
    vm.serialize().unwrap()
}

/// DESIGN-v5.1 s5.2 and s9.2 through production: a pack no root names, whose volume has no head, is deleted by the pass of a run that finds it dead
/// twice (the margin), and a pack a head names stays. Red under `mut_gc_pass_dry_run_deletes` (dry run) and `mut_pass_margin_ignored`.
#[tokio::test]
async fn a_pack_no_root_names_is_deleted_and_a_named_one_stays() {
    let w = World::new();
    let named = w.pack(vol_pack("src", 5)).await;
    let orphan = w.pack(vol_pack("orphan", 1)).await;
    w.head("child", &[vol_pack("src", 5)]).await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (PASSES_PER_RUN, 0));
    assert!(w.present(&named).await, "a head names it");
    assert!(!w.present(&orphan).await, "nothing names it");
    assert_eq!(stats.pass_packs_deleted, 1);
    assert!(w.records().await.is_empty(), "every pass deleted its own record");
}

/// The margin (s5.2): the first pass of a run only finds the pack dead; the second deletes it. The pack is listed by both passes. Red under
/// `mut_gc_pass_margin_off` (the collector does not turn the margin on: the first pass deletes) and `mut_pass_margin_ignored`.
#[tokio::test]
async fn the_first_pass_of_a_run_deletes_nothing() {
    let w = World::new();
    let orphan = w.pack(vol_pack("orphan", 1)).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 100).await;
    assert_eq!(stats.pass_packs_deleted, 1);
    let lists = w.store.p_lists.lock().unwrap().clone();
    assert_eq!(lists.len(), PASSES_PER_RUN, "one p/ LIST per pass");
    assert!(lists.iter().all(|l| l.contains(&orphan)), "the pack was still there when the second pass listed it: the first pass deleted nothing");
}

/// A dry run sends no data DELETE. Red under `mut_gc_pass_dry_run_deletes`.
#[tokio::test]
async fn a_dry_run_deletes_no_pack() {
    let w = World::new();
    let orphan = w.pack(vol_pack("orphan", 1)).await;
    w.head("child", &[]).await;
    let stats = w.run(true, 100).await;
    assert!(w.present(&orphan).await);
    assert_eq!(stats.pass_no_verdict, 0);
    assert!(w.records().await.is_empty(), "a dry run still ends its passes");
}

/// `--max-deletes` caps the keys a DELETE sends; the rest are counted, kept and left for the next run. Red under `mut_gc_pass_budget_ignored`.
#[tokio::test]
async fn the_delete_budget_caps_what_a_run_sends() {
    let w = World::new();
    let a = w.pack(vol_pack("orphan", 1)).await;
    let b = w.pack(vol_pack("orphan", 2)).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 1).await;
    let left = u32::from(w.present(&a).await) + u32::from(w.present(&b).await);
    assert_eq!(left, 1, "one DELETE was sent");
    assert_eq!((stats.pass_packs_deleted, stats.pass_budget_denied, stats.pass_deletes_failed), (1, 1, 1));
}

/// A base (`manifests/`) is a root: a pack only it names stays (s9.1). Red under `mut_pass_ignores_snapshots`-style loss of a root class, and under
/// `mut_gc_pass_base_unread` (the performer answers a base GET as naming nothing).
#[tokio::test]
async fn a_pack_a_base_names_stays() {
    let w = World::new();
    let only_base = w.pack(vol_pack("src", 9)).await;
    w.put(&format!("{BASE}/manifests/base1"), manifest_naming(&[vol_pack("src", 9)])).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 100).await;
    assert_eq!(stats.pass_no_verdict, 0);
    assert!(w.present(&only_base).await, "a base names it");
}

/// A `.boot-set` sidecar under `manifests/` names nothing and does not stop the pass.
#[tokio::test]
async fn a_sidecar_under_manifests_is_not_a_root_and_not_an_error() {
    let w = World::new();
    w.put(&format!("{BASE}/manifests/base1.boot-set"), b"not a manifest".to_vec()).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (PASSES_PER_RUN, 0));
}

/// An `s/` snapshot object is a root (s9.1): a pack only it names stays.
#[tokio::test]
async fn a_pack_a_snapshot_names_stays() {
    let w = World::new();
    let only_snap = w.pack(vol_pack("src", 4)).await;
    let skey = String::from_utf8(build(BASE.as_bytes(), DB.as_bytes(), &KeyArgs { fam: Fam::Snap, h: vol_h("src"), vol: b"src", inc: 7, tok: 0, seq: 1, cid: 0, x: b"" })).unwrap();
    w.put(&skey, manifest_naming(&[vol_pack("src", 4)])).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 100).await;
    assert_eq!(stats.pass_no_verdict, 0);
    assert!(w.present(&only_snap).await, "a snapshot names it");
}

/// A pool that still holds an old-layout snapshot (`snapshots/{name}/{seq}`) has a root class the pass cannot read: no verdict, nothing deleted, the
/// pass's record removed. Red under `mut_gc_pass_legacy_snapshots_unchecked`.
#[tokio::test]
async fn an_old_layout_snapshot_in_the_pool_means_no_verdict() {
    let w = World::new();
    let only_old_snapshot = w.pack(vol_pack("src", 3)).await;
    w.put(&format!("{BASE}/snapshots/src/00000000000000000001"), manifest_naming(&[vol_pack("src", 3)])).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict, stats.pass_legacy_snapshots_refused), (0, 1, 1));
    assert!(w.present(&only_old_snapshot).await, "the old snapshot names it");
    assert!(w.records().await.is_empty(), "a pass with no verdict deletes its own record");
}

/// A LIST that fails decides nothing (s5.2): the pack stays, the run reports it. Red under `mut_gc_pass_list_error_is_empty` (the performer answers a
/// failed LIST with an empty page).
#[tokio::test]
async fn a_failed_listing_is_no_verdict_never_an_empty_page() {
    for failing in ["/manifests", "/s"] {
        let w = World::new();
        let orphan = w.pack(vol_pack("orphan", 1)).await;
        w.head("child", &[]).await;
        w.store.fail_list.lock().unwrap().push(format!("{BASE}{failing}"));
        let stats = w.run(false, 100).await;
        assert_eq!((stats.passes_done, stats.pass_no_verdict), (0, 1), "{failing}");
        assert!(w.present(&orphan).await, "{failing}");
        assert!(w.records().await.is_empty(), "{failing}");
    }
}

/// A root that cannot be read decides nothing; a root the operator quarantined holds its volume's packs and the pass goes on (s5.4).
#[tokio::test]
async fn an_unreadable_root_decides_nothing_until_the_operator_quarantines_it() {
    let w = World::new();
    let held = w.pack(PackRef::vol("bad", 7, 1, 1, 0xc1d)).await;
    let orphan = w.pack(vol_pack("orphan", 1)).await;
    w.head("child", &[]).await;
    w.base_garbage("base-bad").await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (0, 1));
    assert!(w.present(&orphan).await && w.present(&held).await);
    let bad_key = format!("{BASE}/manifests/base-bad");
    let collector = Collector::new("c1", vec![bad_key]).unwrap();
    let stats = w.run_with(&collector, false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (PASSES_PER_RUN, 0));
    assert!(!w.present(&orphan).await, "the rest of the pool is collected");
}

impl World {
    /// An object under `manifests/` no decoder reads.
    async fn base_garbage(&self, name: &str) {
        self.put(&format!("{BASE}/manifests/{name}"), b"garbage".to_vec()).await;
    }
}

/// No head listed, yet a `p/` pack: the kernel's total-wipe guard (`gc_pass::total_wipe`) is the pass's own, behind `reconcile_prefix`'s (which counts
/// `chunks/` packs and old snapshots): no verdict, nothing deleted.
#[tokio::test]
async fn a_pool_with_a_p_pack_and_no_head_has_no_verdict() {
    let w = World::new();
    let orphan = w.pack(vol_pack("orphan", 1)).await;
    let mut state = new_gc_state_for_test();
    let r: GcTestReport = reconcile_prefix_bare_for_test(&w.cs, &mut state, Duration::ZERO, 100, false, false).await.unwrap();
    assert_eq!(r.total_wipe_refused(), 0, "reconcile_prefix's guard counts chunks/ and snapshots/ only; this pack is under p/");
    assert!(w.present(&orphan).await, "no head: the pass has no verdict (gc_pass::total_wipe)");
    assert_eq!(r.pass_no_verdict(), 1);
}

/// The record names its pass: `P/gc.pass/{id}/{boot}/{pass}`, and a second run's start deletes a crashed earlier boot's record (s5.1, F5).
#[tokio::test]
async fn a_new_boot_deletes_the_records_an_earlier_boot_left() {
    let w = World::new();
    w.head("child", &[]).await;
    w.put(&format!("{BASE}/gc.pass/c1/00000000000000000000000000000001/00000000000000000001"), b"stale".to_vec()).await;
    let theirs = format!("{BASE}/gc.pass/c2/00000000000000000000000000000001/00000000000000000001");
    w.put(&theirs, b"another collector's".to_vec()).await;
    let stats = w.run(false, 100).await;
    assert_eq!(stats.pass_no_verdict, 0);
    assert_eq!(w.records().await, vec![theirs], "only this id's earlier records go");
}

/// The cost of a run, as a formula (ARCHITECTURE.md, "p/ pass in production"): per pass, the LISTs, one GET per head and per `s/`/`manifests/` object
/// whose LIST ETag changed since the last GET, and bulk DELETEs of at most 1000 keys. Two orphan packs go in one bulk request; an unchanged base
/// is read once in the run, not once per pass. Red under `mut_gc_pass_delete_one_by_one` and `mut_gc_pass_memo_off`.
#[tokio::test]
async fn a_run_costs_the_lists_the_changed_gets_and_one_bulk_delete_per_thousand_keys() {
    use std::sync::atomic::Ordering::Relaxed;
    let w = World::new();
    w.pack(vol_pack("orphan", 1)).await;
    w.pack(vol_pack("orphan", 2)).await;
    w.pack(vol_pack("src", 9)).await;
    let base = format!("{BASE}/manifests/base1");
    w.put(&base, manifest_naming(&[vol_pack("src", 9)])).await;
    let skey = String::from_utf8(build(BASE.as_bytes(), DB.as_bytes(), &KeyArgs { fam: Fam::Snap, h: vol_h("src"), vol: b"src", inc: 7, tok: 0, seq: 1, cid: 0, x: b"" })).unwrap();
    w.put(&skey, manifest_naming(&[vol_pack("src", 9)])).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_packs_deleted), (PASSES_PER_RUN, 2));
    let gets = w.store.gets.lock().unwrap().clone();
    let n = |k: &str| gets.iter().filter(|g| g.as_str() == k).count();
    assert_eq!((n(&base), n(&skey)), (1, 1), "an object whose ETag did not change is read once in the run, not once per pass");
    let bulk = w.store.bulk_deletes.lock().unwrap().clone();
    assert_eq!(bulk.iter().filter(|&&k| k == 2).count(), 1, "the two orphan packs are one bulk request: {bulk:?}");
    assert_eq!(w.store.single_deletes.load(Relaxed), 0, "no data key is deleted one request at a time");
}

/// A base rewritten between two passes is read again (its ETag changed): the memo never serves a stale decoding. Red under
/// `mut_gc_pass_memo_ignores_etag`.
#[tokio::test]
async fn a_changed_object_is_read_again() {
    let w = World::new();
    let p = w.pack(vol_pack("src", 9)).await;
    let base = format!("{BASE}/manifests/base1");
    w.put(&base, manifest_naming(&[]).to_vec()).await;
    w.head("child", &[]).await;
    // The first pass reads the base (naming nothing); a writer then makes it name the pack; the second pass must read it again.
    *w.store.rewrite_after_get.lock().unwrap() = Some((base.clone(), manifest_naming(&[vol_pack("src", 9)])));
    let stats = w.run(false, 100).await;
    assert_eq!(stats.pass_no_verdict, 0);
    assert!(w.present(&p).await, "the rewritten base names it");
}
