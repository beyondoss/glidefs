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

#[allow(unused_imports)]
use crate::metastore::dynamo::DdbApi; // mem_ddb.rs names the trait through its parent
use crate::metastore::dynamo_tests::mem_ddb;

const BASE: &str = "test/exports/pool";
const DB: &str = "test";

/// An in-memory store that can fail a LIST or a GET of a key containing a string, and logs every key a LIST of `p/` answered.
#[derive(Debug, Default)]
struct Store {
    inner: InMemory,
    hold_next: std::sync::atomic::AtomicBool,
    held: Mutex<Option<(ObjectPath, PutPayload, PutOptions)>>,
    age_seconds: std::sync::atomic::AtomicI64,
    fail_list: Mutex<Vec<String>>,
    fail_get: Mutex<Vec<String>>,
    /// Keys each LIST of `.../p/` answered, one entry per LIST.
    p_lists: Mutex<Vec<HashSet<String>>>,
    /// Every request the pool's own keys (`BASE/...`) saw, in order: `LIST key`, `GET key`, `PUT key`, `DELETE key`, and `BULK n` per `DeleteObjects` request.
    log: Mutex<Vec<String>>,
}

impl Store {
    fn note(&self, what: &str, key: &str) {
        if key.starts_with(BASE) {
            self.log.lock().unwrap().push(format!("{what} {key}"));
        }
    }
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
        self.note("PUT", location.as_ref());
        if self.hold_next.swap(false, std::sync::atomic::Ordering::Relaxed) {
            *self.held.lock().unwrap() = Some((location.clone(), payload, opts));
            return Err(boom("response lost before apply"));
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(&self, location: &ObjectPath, opts: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> ObjectStoreResult<GetResult> {
        self.note(if options.head { "HEAD" } else { "GET" }, location.as_ref());
        if self.fail_get.lock().unwrap().iter().any(|f| location.as_ref().contains(f.as_str())) {
            return Err(boom("get"));
        }
        self.inner.get_opts(location, options).await
    }
    async fn delete(&self, location: &ObjectPath) -> ObjectStoreResult<()> {
        self.note("DELETE", location.as_ref());
        self.inner.delete(location).await
    }
    /// S3's `DeleteObjects` takes 1000 keys: one request per chunk of 1000, counted as `BULK n`.
    fn delete_stream<'a>(&'a self, locations: BoxStream<'a, ObjectStoreResult<ObjectPath>>) -> BoxStream<'a, ObjectStoreResult<ObjectPath>> {
        use futures::StreamExt;
        locations
            .chunks(1000)
            .flat_map(move |chunk| {
                let paths: Vec<ObjectStoreResult<ObjectPath>> = chunk;
                if let Some(Ok(first)) = paths.first() {
                    if first.as_ref().starts_with(BASE) {
                        self.log.lock().unwrap().push(format!("BULK {} {}", paths.len(), first.as_ref()));
                    }
                }
                futures::stream::iter(paths).then(move |p| async move {
                    let p = p?;
                    self.inner.delete(&p).await?;
                    Ok(p)
                })
            })
            .boxed()
    }
    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        if let Some(p) = prefix {
            self.note("LIST", p.as_ref());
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
        let age = self.age_seconds.load(std::sync::atomic::Ordering::Relaxed);
        use futures::TryStreamExt;
        Box::pin(self.inner.list(prefix).map_ok(move |mut m| {
            m.last_modified -= chrono::Duration::seconds(age);
            m
        }))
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
        let register = Self::s3_register(&store, "register");
        Self::with_register(store, register)
    }

    /// The register is the daemon's metadata store, outside the pool's prefix.
    fn s3_register(store: &Arc<Store>, root: &str) -> Arc<dyn crate::metastore::MetaStore> {
        let s3: Arc<dyn ObjectStore> = Arc::clone(store) as _;
        Arc::new(crate::metastore::objects::ObjectMetaStore::new(Arc::clone(&s3), Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&s3))), ObjectPath::from(root)))
    }

    fn with_register(store: Arc<Store>, register: Arc<dyn crate::metastore::MetaStore>) -> Self {
        let s3: Arc<dyn ObjectStore> = Arc::clone(&store) as _;
        let cs = ContentStore::new_for_test(s3, BASE).with_metastore(Some(register));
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
            .create_unheld(vol, crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into())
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
        super::pass::collect(&self.cs, collector, &budget, dry_run, false, &mut stats, None).await;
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
/// twice (the margin), and a pack a head names stays. The final state is the same with or without the margin, so `mut_pass_margin_ignored` is `the_first_pass_of_a_run_deletes_nothing`'s (it reads the pass-1 LIST), not this test's; the dry run is `a_dry_run_deletes_no_pack`'s.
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

/// The margin (s5.2): the first pass of a run only finds the pack dead; the second deletes it. The pack is listed by both passes. red under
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

/// A base (`manifests/`) is a root: a pack only it names stays (s9.1). Red under `mut_gc_pass_base_unread` (the performer answers a base GET as
/// naming nothing).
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

/// A pool that holds a key of no family this build knows (a newer build's root, or an old layout's) is not collected: no phase runs, nothing is
/// deleted, and the run is not green. The families it knows do not stop it. Red under `mut_gc_unknown_keys_unchecked`.
#[tokio::test]
async fn a_pool_with_a_key_of_no_known_family_is_not_collected() {
    for unknown in ["snapshots/src/00000000000000000001", "p0/x", "zz", "a.new/root"] {
        let w = World::new();
        let named_by_it = w.pack(vol_pack("src", 3)).await;
        let key = format!("{BASE}/{unknown}");
        w.put(&key, manifest_naming(&[vol_pack("src", 3)])).await;
        for known in ["chunks/0000/x", "gc.lease", "gc.oci.lease", "gc.pass/x", "h/0/x", "m/x", "oci/x", "so/x", "store.pair"] {
            w.put(&format!("{BASE}/{known}"), b"{}".to_vec()).await;
        }
        w.head("child", &[]).await;
        assert_eq!(super::unknown_family(&*w.store, BASE).await.unwrap().as_deref(), unknown.split('/').next());
        let stats = reconcile_prefix_bare_for_test(&w.cs, &mut new_gc_state_for_test(), Duration::ZERO, 100, false, false).await.unwrap().stats;
        assert_eq!((stats.passes_done, stats.pass_no_verdict, stats.unknown_keys_refused), (0, 0, 1), "{unknown}");
        assert!(!stats.verdict().1, "{unknown}: the run is not green");
        assert!(w.present(&named_by_it).await, "{unknown}: it names the pack");
        w.store.inner.delete(&ObjectPath::from(key)).await.unwrap();
        assert_eq!(super::unknown_family(&*w.store, BASE).await.unwrap(), None);
    }
}

/// The pass asks again after it read the heads: a key that came after `reconcile_prefix` asked still leaves it without a verdict.
#[tokio::test]
async fn a_key_of_no_known_family_that_comes_during_a_run_means_no_verdict() {
    let w = World::new();
    let named_by_it = w.pack(vol_pack("src", 3)).await;
    w.put(&format!("{BASE}/snapshots/src/00000000000000000001"), manifest_naming(&[vol_pack("src", 3)])).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict, stats.unknown_keys_refused), (0, 1, 1));
    assert!(w.present(&named_by_it).await);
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

/// A DynamoDB pool starts every pass with the pairing check (s10): paired, the pass collects; the table restored under the same name (a new TableId),
/// it has no verdict and deletes nothing. Red under `mut_gc_pass_pair_is_paired` (the performer answers every PairCheck Paired).
#[tokio::test]
async fn a_dynamodb_pool_is_collected_only_while_its_table_is_the_paired_one() {
    let store = Arc::new(Store::default());
    let api = Arc::new(mem_ddb::MemDdb::clean(9));
    let sentinel = World::s3_register(&store, "sentinel");
    let ddb = Arc::new(crate::metastore::dynamo::DdbMetaStore::with_api(api.clone(), "t", "pool", sentinel));
    ddb.pair().await.unwrap();
    let w = World::with_register(store, ddb);
    let orphan = w.pack(vol_pack("orphan", 1)).await;
    w.head("child", &[]).await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (PASSES_PER_RUN, 0), "paired");
    assert!(!w.present(&orphan).await);

    let orphan2 = w.pack(vol_pack("orphan", 2)).await;
    api.restore_same_name("22222222-2222-4222-8222-222222222222");
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (0, 1), "a restored table");
    assert!(w.present(&orphan2).await, "nothing is deleted");
    assert!(w.records().await.is_empty());
}

/// The pool-request log split into passes: a pass begins at its own record's PUT (what the process-start stage did before it belongs to the first).
fn passes(w: &World) -> Vec<Vec<String>> {
    let mut out: Vec<Vec<String>> = vec![Vec::new()];
    for e in w.store.log.lock().unwrap().iter() {
        if e.starts_with(&format!("PUT {BASE}/gc.pass/")) && !out.last().unwrap().is_empty() && out.last().unwrap().iter().any(|x| x.starts_with("PUT ")) {
            out.push(Vec::new());
        }
        out.last_mut().unwrap().push(e.clone());
    }
    out
}

fn count(pass: &[String], verb: &str, sub: &str) -> usize {
    pass.iter().filter(|e| e.starts_with(&format!("{verb} ")) && e.contains(sub)).count()
}

/// The request count of one `p/` pass over the pool's own keys (the register's are outside it), as a formula:
///
/// `LIST pages (6, +1 in a process's first pass) + GETs of changed roots + 1 own-record GET + 1 own-record PUT + sum over delete stages of ceil(keys / 1000)`
///
/// where a LIST is one page here (the in-memory store has no continuation; S3 adds one per 1000 keys listed), a changed root is an `s/` or
/// `manifests/` object whose LIST ETag is not the memo's (the first pass: every one; a pass after it with no change: none), and every delete stage
/// is one bulk request per 1000 keys, the pass's own record included. Two passes over a pool that did not change: the second makes 0 root GETs.
/// Red under `mut_gc_pass_memo_off` (the second pass reads every root again).
#[tokio::test]
async fn a_second_pass_over_an_unchanged_pool_reads_no_root_it_read_before() {
    let w = World::new();
    w.head("child", &[]).await;
    w.put(&format!("{BASE}/manifests/base1"), manifest_naming(&[vol_pack("src", 9)])).await;
    w.put(&format!("{BASE}/manifests/base1.boot-set"), b"sidecar".to_vec()).await;
    let skey = String::from_utf8(build(BASE.as_bytes(), DB.as_bytes(), &KeyArgs { fam: Fam::Snap, h: vol_h("src"), vol: b"src", inc: 7, tok: 0, seq: 1, cid: 0, x: b"" })).unwrap();
    w.put(&skey, manifest_naming(&[vol_pack("src", 4)])).await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (PASSES_PER_RUN, 0));
    let ps = passes(&w);
    assert_eq!(ps.len(), PASSES_PER_RUN, "{ps:#?}");
    let roots = |p: &[String]| count(p, "GET", "/s/") + count(p, "GET", "/manifests/");
    assert_eq!(roots(&ps[0]), 3, "the first pass reads the snapshot, the base and the sidecar: {:#?}", ps[0]);
    assert_eq!(roots(&ps[1]), 0, "the second reads none of them: {:#?}", ps[1]);
    // 5 LISTs a pass over the pool's keys (`p/`, `s/`, `manifests/`, `gc.pass/` at the decision, `gc.pass/` for the open records) and one per key family
    // present and one more (`unknown_family`; here `gc.pass`, `manifests`, `s`); the first pass of a process makes one more at its start (the own
    // records of earlier boots).
    assert_eq!((count(&ps[0], "LIST", ""), count(&ps[1], "LIST", "")), (10, 9), "{ps:#?}");
    for (i, p) in ps.iter().enumerate() {
        assert_eq!(count(p, "GET", "/gc.pass/"), 1, "pass {i}: the own record is read once (the recheck)");
        assert_eq!(count(p, "PUT", ""), 1, "pass {i}: one create-only PUT, the own record");
        let deletes: usize = p.iter().filter(|e| e.starts_with("BULK ")).map(|e| e.split(' ').nth(1).unwrap().parse::<usize>().unwrap().div_ceil(1000)).sum();
        assert_eq!(deletes, 1, "pass {i}: only the own record is deleted, in one request: {p:#?}");
        assert_eq!(count(p, "DELETE", ""), 0, "pass {i}: no per-key DELETE");
    }
}

/// A root whose ETag changed between two passes of a run is read again and its new names are used (never the memo's old ones). Red under
/// `mut_gc_pass_memo_ignores_change` (a hit whatever the ETag).
#[tokio::test]
async fn a_root_that_changed_between_passes_is_read_again() {
    use super::pass::{Io, Memo, run_pass};
    use glidefs_kernels::gc_pass::Gc;
    let w = World::new();
    let orphan = w.pack(vol_pack("src", 4)).await;
    w.head("child", &[]).await;
    let skey = String::from_utf8(build(BASE.as_bytes(), DB.as_bytes(), &KeyArgs { fam: Fam::Snap, h: vol_h("src"), vol: b"src", inc: 7, tok: 0, seq: 1, cid: 0, x: b"" })).unwrap();
    w.put(&skey, manifest_naming(&[vol_pack("src", 4)])).await;
    let heads = w.cs.heads().unwrap();
    let mut gc = Gc::new(BASE.as_bytes(), DB.as_bytes(), b"c1", 1);
    let memo = Memo::default();
    let budget = AtomicUsize::new(100);
    let mut roots = Vec::new();
    for n in 0..3 {
        if n == 1 {
            // The snapshot object now names nothing.
            w.put(&skey, manifest_naming(&[])).await;
        }
        let before = w.store.log.lock().unwrap().len();
        let io = Io { cs: &w.cs, heads: &heads, base: BASE, dry_run: false, budget: &budget, counts: Default::default(), memo: &memo, listed: Default::default(), sizes: Default::default(), meter: None };
        run_pass(&mut gc, &io, vec![], false, 4096, false).await;
        memo.lock().unwrap().retain(|k, _| io.listed.lock().unwrap().contains_key(k));
        let log = w.store.log.lock().unwrap()[before..].to_vec();
        roots.push(count(&log, "GET", "/s/"));
    }
    assert_eq!(roots, vec![1, 1, 0], "read, read again (it changed), memoed");
    assert!(!w.present(&orphan).await, "dead in the passes after the change, so deleted in the last");
}

/// A pass deletes in bulk: 2500 packs are three requests (1000, 1000, 500), never one per key (s5.2: at most 1000 per request). Red under a per-key
/// DELETE (`BULK` lines absent, `DELETE` lines present).
#[tokio::test]
async fn packs_are_deleted_in_bulk_requests_of_at_most_a_thousand() {
    let w = World::new();
    w.head("child", &[]).await;
    for seq in 0..2500u64 {
        w.pack(vol_pack("orphan", seq)).await;
    }
    let stats = w.run(false, 100_000).await;
    assert_eq!((stats.pass_no_verdict, stats.pass_packs_deleted), (0, 2500));
    let log = w.store.log.lock().unwrap().clone();
    let mut sizes: Vec<usize> = log.iter().filter(|e| e.starts_with("BULK ") && e.contains("/p/")).map(|e| e.split(' ').nth(1).unwrap().parse().unwrap()).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, vec![500, 1000, 1000], "ceil(2500 / 1000) requests");
    assert_eq!(log.iter().filter(|e| e.starts_with("DELETE ") && e.contains("/p/")).count(), 0, "no per-key DELETE of a pack");
}

/// A DynamoDB pool: the daemon's metadata store is the in-memory table, the pool's objects are the in-memory object store.
async fn ddb_world() -> World {
    let store = Arc::new(Store::default());
    let api = Arc::new(mem_ddb::MemDdb::clean(9));
    let sentinel = World::s3_register(&store, "sentinel");
    let ddb = Arc::new(crate::metastore::dynamo::DdbMetaStore::with_api(api, "t", "pool", sentinel));
    ddb.pair().await.unwrap();
    World::with_register(store, ddb)
}

/// A manifest of `n` packs of volume `src`, big enough to spill (over 8 KB).
fn big_manifest(n: u64) -> Vec<u8> {
    let names: Vec<PackRef> = (1..=n).map(|s| vol_pack("src", s)).collect();
    let bytes = manifest_naming(&names);
    assert!(bytes.len() > glidefs_kernels::ddb_meta::INLINE_MAX as usize, "{} bytes is not a spill", bytes.len());
    bytes
}

fn spill_key_of(vol: &str, inc: u128, seq: u64) -> String {
    String::from_utf8(build(BASE.as_bytes(), DB.as_bytes(), &KeyArgs { fam: Fam::Spill, h: vol_h(vol), vol: vol.as_bytes(), inc, tok: 1, seq, cid: 0xabc, x: b"" })).unwrap()
}

/// Row 1.22 through the collector: the packs a DynamoDB head names only through its spilled manifest stay, the `m/` the head names stays (a root, named at
/// once), and what nothing names (an orphan pack, an orphan `m/` of a lost CAS) is deleted by the same rule. red under `mut_dead_ignores_named`.
#[tokio::test]
async fn a_spilled_manifests_packs_and_m_stay_and_an_orphan_m_goes() {
    let w = ddb_world().await;
    let named = w.pack(vol_pack("src", 3)).await;
    let orphan = w.pack(vol_pack("orphan", 1)).await;
    let orphan_m = spill_key_of("orphan", 7, 1);
    w.put(&orphan_m, manifest_naming(&[vol_pack("src", 3)])).await;
    w.head("child", &[]).await;
    // The head's spill: a commit over 8 KB names an `m/`.
    let heads = w.cs.heads().unwrap();
    let read = heads.read("child").await.unwrap().unwrap();
    let h = heads.attach("child", crate::block::fence::compose_token(1, 0)).await.unwrap();
    assert_eq!(read.head().life, crate::head::HeadLife::Live);
    h.commit(crate::head::Commit { manifest: big_manifest(2000).into(), held: crate::block::fence::compose_token(1, 0), cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
    let m = crate::head::HeadRegister::spill_key(&heads.read_raw("child").await.unwrap().unwrap()).expect("the head names an m/");
    assert!(w.present(&m).await);
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (PASSES_PER_RUN, 0));
    assert!(w.present(&named).await, "the spilled manifest names it");
    assert!(w.present(&m).await, "the m/ the head names is a root");
    assert!(!w.present(&orphan).await, "nothing names it");
    assert!(!w.present(&orphan_m).await, "an m/ no head names is collected like a pack");
}

/// Row 5.9 through the collector: an `m/` the head still names that answers 404 is `after_404`'s Lost: the pass has no verdict and deletes nothing
/// (s5.4). The head still names the `m/` (`HeadNow::NamesSame`), a verdict every mutant of `after_404` leaves Lost and a verdict-less pass reaches without the `dead`/`named` test, so no `mut_` feature fails this test; the `after_404` re-read arms (`mut_m404_is_lineage_lost`) are the kernel's and the model's (`models/tests/gc_pass_v51.rs`), and `mut_dead_ignores_named` belongs to the spilled-manifest test above.
#[tokio::test]
async fn an_m_that_is_gone_under_its_head_is_no_verdict_and_deletes_nothing() {
    let w = ddb_world().await;
    let orphan = w.pack(vol_pack("orphan", 1)).await;
    w.head("child", &[]).await;
    let heads = w.cs.heads().unwrap();
    let h = heads.attach("child", crate::block::fence::compose_token(1, 0)).await.unwrap();
    h.commit(crate::head::Commit { manifest: big_manifest(2000).into(), held: crate::block::fence::compose_token(1, 0), cut: false, keys: vec![], ahead_of_disk: false }).await.unwrap();
    let m = crate::head::HeadRegister::spill_key(&heads.read_raw("child").await.unwrap().unwrap()).unwrap();
    w.store.inner.delete(&ObjectPath::from(m.as_str())).await.unwrap();
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (0, 1), "the head names a spill nothing can read");
    assert!(w.present(&orphan).await, "nothing is deleted");
    assert!(w.records().await.is_empty());
}

/// Row 2.8: the pass counts the packs no root names that it did not delete (a pack at the slot after its head's `published` is pending under its holder),
/// with their sizes, and not the ones it deleted or the ones a root names.
#[tokio::test]
async fn the_pass_counts_what_is_unnamed_and_pending() {
    let w = World::new();
    let named = vol_pack("src", 5);
    w.pack(named).await;
    w.pack(vol_pack("orphan", 1)).await;
    w.head("child", &[named]).await;
    let heads = w.cs.heads().unwrap();
    let inc = heads.read("child").await.unwrap().unwrap().head().inc;
    // A flush's pack the head does not name yet: slot published + 1 of the head's own incarnation and token.
    let pending = PackRef::vol("child", inc, crate::block::fence::compose_token(1, 0), 1, 0xc1d);
    w.put(&pending.key(BASE, 0), vec![7u8; 123]).await;
    let stats = w.run(false, 100).await;
    assert_eq!((stats.passes_done, stats.pass_no_verdict), (PASSES_PER_RUN, 0));
    assert!(w.present(&pending.key(BASE, 0)).await, "pending under its holder: kept");
    assert_eq!((stats.pass_pending_unnamed, stats.pass_pending_unnamed_bytes), (1, 123), "only the pending pack, with its size: the named pack and the deleted orphan are not pending");
}

/// O1 of `gc_scan` (DESIGN-RULES 5.5): the `chunks/` collector's pass record is one the `p/` pass reads as open. A tombed snapshot first seen
/// while it stands is not removed while it stands (counted waiting), and is removed by the next run once it ended. red under
/// `mut_snapshot_removed_while_record_open` (the kernel's `A(S)`); the record's key and body are `PassRecord`'s, not a copy of them.
#[tokio::test]
async fn a_snapshot_waits_for_a_chunks_pass_record() {
    let w = World::new();
    w.head("child", &[]).await;
    let snap = format!("{BASE}/{}", crate::block::manifest::snapshot_s3_key("src", 7, 1));
    w.put(&snap, manifest_naming(&[])).await;
    w.put(&format!("{BASE}/{}", crate::block::manifest::snapshot_tomb_s3_key("src", 7, 1)), Vec::new()).await;
    w.store.age_seconds.store(3600, std::sync::atomic::Ordering::Relaxed);
    // Another collector's chunks pass: the `p/` pass reaps only its own id's records at its start.
    let other = Collector::new("c2", Vec::new()).unwrap();
    let record = super::PassRecord::begin(&w.cs, &other, 5, DB).await.expect("the chunks record begins");
    let collector = Collector::new("c1", Vec::new()).unwrap();
    let stats = w.run_with(&collector, false, 100).await;
    assert_eq!(stats.pass_no_verdict, 0);
    assert_eq!(stats.pass_snapshots_removed, 0, "the snapshot waits on the open record");
    assert!(stats.pass_snapshots_waiting >= 1, "and is counted waiting");
    assert!(w.present(&snap).await, "a tombed snapshot was removed while a chunks pass record stood");
    assert!(record.end(&w.cs).await);
    let stats = w.run_with(&collector, false, 100).await;
    assert_eq!(stats.pass_snapshots_removed, 1, "the record ended: the snapshot goes");
    assert!(!w.present(&snap).await);
}

/// Delay a real content-store PUT through a successful deletion and both passes. The same request
/// can arrive after a retry has succeeded. A healthy cut in the same listing must survive throughout.
#[tokio::test]
async fn a_delayed_cut_cannot_outlive_its_deletion() {
    use crate::block::cut_hold::CutLock;
    use glidefs_kernels::purge_plan::markers_swept;
    use glidefs_kernels::snapshot_delete::{Obs, start_go, step_go};
    use std::sync::atomic::Ordering::Relaxed;

    let mut failed = Vec::new();
    for case in ["manifest", "duplicate", "purged", "marker"] {
        let w = World::new();
        w.head("live", &[]).await;
        let lock = CutLock::new();
        let guard = lock.lock().await;
        let hold = guard.hold();
        let tag = || markers_swept(2).unwrap();
        let pack = vol_pack("base", 5);
        let data = || manifest_naming(&[pack]);
        // Leave the purged incarnation empty. Even one unrelated live
        // manifest there would prevent the old collector dropping its tomb.
        if case != "purged" {
            w.cs.put_snapshot_owner(&hold, tag(), "src", 7, "kept", 1).await.unwrap();
            w.cs.put_snapshot(&hold, "src", 7, 1, manifest_naming(&[])).await.unwrap();
        }
        if case == "marker" {
            w.store.hold_next.store(true, Relaxed);
            assert!(w.cs.put_snapshot_owner(&hold, tag(), "src", 7, "lost", 2).await.is_err());
        } else {
            w.cs.put_snapshot_owner(&hold, tag(), "src", 7, "lost", 2).await.unwrap();
            w.store.hold_next.store(true, Relaxed);
            assert!(w.cs.put_snapshot(&hold, "src", 7, 2, data()).await.is_err());
            if case == "duplicate" {
                w.cs.put_snapshot(&hold, "src", 7, 2, data()).await.unwrap();
            }
        }
        w.cs.put_owner_closed(&hold, tag(), "src", 7, "lost").await.unwrap();
        if case == "purged" {
            w.cs.put_inc_tomb("src", 7, None).await.unwrap();
            w.cs.delete_all_snapshots(DB, &w.cs.owner_markers_prefix("src", 7)).await.unwrap();
        } else if case != "marker" {
            w.cs.put_snapshot_tomb("src", 7, 2).await.unwrap();
            let ((d, _), _) = start_go(7, 2);
            let ((d, _), _) = step_go(d, Obs::Ok, 7, 2);
            let (_, go) = step_go(d, Obs::Ok, 7, 2);
            w.cs.delete_snapshot("src", 7, 2, go.unwrap()).await.unwrap();
        }
        let lost = || w.cs.list_snapshots_owned("src", 7, "lost");
        assert!(lost().await.unwrap().is_empty());
        assert!(lost().await.unwrap().is_empty());
        assert_eq!(w.run(false, 100).await.pass_no_verdict, 0);
        let (key, body, options) = w.store.held.lock().unwrap().take().unwrap();
        let result = w.store.inner.put_opts(&key, body, options).await;
        assert!(matches!(result, Ok(_) | Err(object_store::Error::AlreadyExists { .. })));
        let listed = w.cs.list_snapshots("src", 7).await.unwrap();
        let leaked = w.pack(pack).await;
        // The existing per-volume close path sees any numeric marker that
        // arrived late. Preserve a different closed owner's live manifest.
        let bound = glidefs_kernels::snapshot_owner::CLOSED_MARKER_KEEP_SECS;
        if case == "marker" {
            w.cs.put_owner_closed(&hold, tag(), "src", 7, "kept").await.unwrap();
            w.cs.put_owner_closed(&hold, tag(), "src", 7, "other").await.unwrap();
            w.store.age_seconds.store(bound as i64 - 2, Relaxed);
            assert_eq!(w.cs.gc_closed_owners(&hold, DB, "src", 7).await.unwrap(), 0);
            assert_eq!(lost().await.unwrap(), [2]);
        }
        w.store.age_seconds.store(3600, Relaxed);
        if case == "marker" {
            w.store.fail_get.lock().unwrap().push(format!("{:020}", 2));
            // An unreadable manifest must keep its own closure without
            // delaying another old owner. The next closure tries again.
            assert_eq!(w.cs.gc_closed_owners(&hold, DB, "src", 7).await.unwrap(), 1);
            assert!(w.cs.owner_closed("src", 7, "lost").await.unwrap());
            assert_eq!(lost().await.unwrap(), [2]);
            w.store.fail_get.lock().unwrap().clear();
            let id = crate::block::registry::snapshot_id("src", 7, 2);
            let ix = crate::block::registry::snapshot_index_path(DB, &id).unwrap();
            w.store.inner.put(&ix, PutPayload::default()).await.unwrap();
            assert_eq!(w.cs.gc_closed_owners(&hold, DB, "src", 7).await.unwrap(), 0);
            assert_eq!(lost().await.unwrap(), [2], "the index still needs a delete retry");
            w.store.inner.delete(&ix).await.unwrap();
            assert_eq!(w.cs.gc_closed_owners(&hold, DB, "src", 7).await.unwrap(), 1);
        }
        for _ in 0..3 {
            assert_eq!(w.run(false, 100).await.pass_no_verdict, 0);
        }
        if case != "purged" {
            assert_eq!(w.cs.list_snapshots_owned("src", 7, "kept").await.unwrap(), [1]);
            assert!(w.cs.list_snapshots("src", 7).await.unwrap().contains(&1));
        }
        let left = (w.present(key.as_ref()).await, w.present(&leaked).await, lost().await.unwrap());
        if left.0 || left.1 || !left.2.is_empty() || (case != "purged" && listed.contains(&2)) {
            failed.push((case, listed, left));
        }
    }
    assert!(failed.is_empty(), "case, visible after delivery, (key remains, pack pinned, owner listing): {failed:?}");
}
