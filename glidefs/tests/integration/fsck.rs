//! `glidefs::fsck` against what the production writers leave, and against that store damaged by hand.
//!
//! One pool made with every writer (flush, compaction, snapshot, owned cut, tag, promote, fork, resize, snapshot delete, purge, a blessed image, a
//! layered image, an OCI publish) must show nothing wrong, and after the collector nothing at all. Then each object something needs is deleted,
//! truncated and has a byte flipped: the finding names the object and the name that needs it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt;
use glidefs::block::block_map::COMPRESSION_BLESS;
use glidefs::block::cache::SimpleBlockCache;
use glidefs::block::content_store::{ContentStore, PublishOwner};
use glidefs::block::registry::{ImageEntry, index_image_entry};
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::block::volume_manifest::VolumeManifest;
use glidefs::fsck::{Depth, Findings, Severity, check};
use glidefs::head::{HeadLife, HeadRegister};
use glidefs::metastore::{Cas, CondDelete, Created, MemMetaStore, MetaStore, Result as MetaResult, Scoped, StoreCondDelete, Versioned};
use glidefs::oci::layer_store::{ImageDescriptor, ensure_layer_stored, put_image_descriptor};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const DB: &str = "db";
const BLOCK: usize = 128 * 1024;

/// A metadata store that can call itself DynamoDB (so a head spills its manifest) and can lose a key right after it was read once.
#[derive(Default)]
struct Meta {
    mem: MemMetaStore,
    dynamo: bool,
    vanish: parking_lot::Mutex<Option<String>>,
    vanished: AtomicBool,
}

#[async_trait::async_trait]
impl MetaStore for Meta {
    async fn create(&self, key: &str, value: Bytes) -> MetaResult<Created> {
        self.mem.create(key, value).await
    }
    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> MetaResult<Cas> {
        self.mem.put_if(key, etag, value).await
    }
    async fn delete_if(&self, key: &str, etag: &str) -> MetaResult<bool> {
        self.mem.delete_if(key, etag).await
    }
    async fn get(&self, key: &str) -> MetaResult<Option<Versioned>> {
        let got = self.mem.get(key).await?;
        let vanish = self.vanish.lock().take_if(|k| k == key);
        if let (Some(_), Some(v)) = (vanish, &got) {
            self.mem.delete_if(key, &v.etag).await?;
            self.vanished.store(true, Ordering::SeqCst);
        }
        Ok(got)
    }
    async fn list(&self, prefix: &str) -> MetaResult<Vec<String>> {
        self.mem.list(prefix).await
    }
    fn backend(&self) -> &'static str {
        if self.dynamo { glidefs::metastore::dynamo::BACKEND } else { "memory" }
    }
    fn max_value_bytes(&self) -> usize {
        self.mem.max_value_bytes()
    }
}

struct Pool {
    objects: Arc<dyn ObjectStore>,
    meta: Arc<dyn MetaStore>,
    cond: Arc<dyn CondDelete>,
    _cache: TempDir,
}

impl Pool {
    async fn fsck(&self, depth: Depth) -> Findings {
        check(&self.objects, &self.meta, DB, depth).await.unwrap()
    }

    async fn keys(&self) -> Vec<String> {
        let all: Vec<_> = self.objects.list(None).try_collect().await.unwrap();
        all.into_iter().map(|m| m.location.to_string()).collect()
    }

    /// Two collector runs with no grace, the operator naming every pool drained.
    async fn collect(&self) {
        let state = TempDir::new().unwrap();
        let pools = vec!["p".to_string(), "q".to_string(), "bases".to_string()];
        for _ in 0..3 {
            glidefs::cli::gc::gc_one_shot_for_test(&state.path().join("s.json"), &self.objects, DB, Duration::ZERO, &self.meta, &pools, &self.cond, "c")
                .await
                .unwrap();
        }
    }
}

async fn write(router: &ExportRouter, name: &str, block: usize, seed: u8) {
    let mut data = vec![seed; BLOCK];
    data[1] = block as u8;
    router.get_handler(name).await.unwrap().write((block * BLOCK) as u64, &data, false).await.unwrap();
}

fn def(name: &str, pool: &str) -> glidefs::config::ExportConfig {
    serde_json::from_value(serde_json::json!({ "name": name, "size_gb": 0.25, "s3_prefix": pool })).unwrap()
}

/// Every writer, once or more, on one database.
async fn populated() -> Pool {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> = Arc::new(Meta::default());
    let cond: Arc<dyn CondDelete> = Arc::new(StoreCondDelete(Arc::clone(&objects)));
    let cache = TempDir::new().unwrap();
    let router = ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&objects),
        db_path: DB.into(),
        cache_dir: cache.path().to_path_buf(),
        block_size: BLOCK,
        clean_cache: Arc::new(SimpleBlockCache::new(16 << 20)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: 1,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 100,
        base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .unwrap()
    .with_cond_delete(Some(Arc::clone(&cond)))
    .with_metastore(Arc::clone(&meta));
    let router = Arc::new(router);

    router.create_export(def("v1", "p"), false, None, None).await.unwrap();
    // Enough flushes of one chunk to compact it. Compaction runs only behind the flush scheduler, which every write wakes (threshold 1); what it
    // replaced then shows as packs nothing names.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    for n in 0u32.. {
        write(&router, "v1", n as usize % 4, (n % 250) as u8 + 1).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        if n >= 20 && check(&objects, &meta, DB, Depth::References).await.unwrap().findings.iter().any(|f| f.family == "pack") {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "nothing was compacted after {n} writes");
    }
    router.drain_export("v1").await.unwrap();
    let kept = router.snapshot_export("v1", None).await.unwrap();
    write(&router, "v1", 5, 40).await;
    let deleted = router.snapshot_export("v1", None).await.unwrap();
    router.delete_export_snapshot("v1", deleted.sequence).await.unwrap();
    router.tag_export("v1", "release").await.unwrap();

    // A volume that is promoted and then purged: only the base keeps its packs.
    router.create_export(def("v2", "p"), false, None, None).await.unwrap();
    write(&router, "v2", 0, 41).await;
    let cut = router.snapshot_export("v2", None).await.unwrap();
    router.promote_snapshot_to_base("v2", cut.sequence, "golden", None).await.unwrap();
    router.purge_export("v2", 0, 0).await.unwrap();
    // The same with nothing forked from it: the base alone keeps that pack.
    router.create_export(def("v3", "p"), false, None, None).await.unwrap();
    write(&router, "v3", 0, 43).await;
    let cut = router.snapshot_export("v3", None).await.unwrap();
    router.promote_snapshot_to_base("v3", cut.sequence, "lonely", None).await.unwrap();
    router.purge_export("v3", 0, 0).await.unwrap();
    router.create_export(def("fork", "p"), false, Some("bases/golden"), None).await.unwrap();
    write(&router, "fork", 1, 42).await;
    router.drain_export("fork").await.unwrap();
    router.resize_export("fork", 0.5).await.unwrap();
    assert!(kept.sequence > 0);

    // A blessed image: `chunks/` packs, a base, its index entry and a sidecar.
    let bases = Arc::new(ContentStore::new(Arc::clone(&objects), &format!("{DB}/exports/bases"), Arc::clone(&cond)));
    let image: Vec<u8> = (0..4 * BLOCK).map(|i| (i % 251) as u8).collect();
    let owner = PublishOwner::new("bases/img", 0, 0);
    let (vm, _) = glidefs::oci::ext4_store::store_ext4_stream(&bases, std::io::Cursor::new(image), 4 * BLOCK as u64, COMPRESSION_BLESS, &owner).await.unwrap();
    let bytes = vm.serialize().unwrap();
    bases.publish_base("bases/img", bytes.clone()).await.unwrap();
    index_image_entry(&objects, DB, &ImageEntry::with_base("img", "bases", "bases/img", bytes)).await.unwrap();
    bases.put_runspec("img", b"{}".to_vec()).await.unwrap();

    // A layered image.
    let digest = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let mut tar = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_path("a").unwrap();
    header.set_size(200_000);
    header.set_mode(0o644);
    header.set_entry_type(tar::EntryType::Regular);
    header.set_cksum();
    tar.append(&header, &vec![7u8; 200_000][..]).unwrap();
    ensure_layer_stored(&objects, DB, digest, std::io::Cursor::new(tar.into_inner().unwrap()), Arc::clone(&cond)).await.unwrap();
    let descriptor = ImageDescriptor { image_ref: "r".into(), config_digest: "sha256:0".into(), layers: vec![digest.into()], layer_sizes: vec![1] };
    put_image_descriptor(&objects, DB, "layered", &descriptor).await.unwrap();

    // An OCI publish, as `oci-distribution` lays it out.
    let oci = format!("{DB}/exports/p/oci");
    let hex = |b: &[u8]| Sha256::digest(b).iter().map(|b| format!("{b:02x}")).collect::<String>();
    let (config, layer) = (b"config".to_vec(), b"layer bytes".to_vec());
    for blob in [&config, &layer] {
        objects.put(&Path::from(format!("{oci}/blobs/sha256/{}", hex(blob))), PutPayload::from(blob.clone())).await.unwrap();
    }
    let manifest = serde_json::json!({ "config": { "digest": format!("sha256:{}", hex(&config)) }, "layers": [{ "digest": format!("sha256:{}", hex(&layer)) }] });
    objects.put(&Path::from(format!("{oci}/manifests/v1")), PutPayload::from(serde_json::to_vec(&manifest).unwrap())).await.unwrap();

    Pool { objects, meta, cond, _cache: cache }
}

fn damage(f: &Findings) -> Vec<String> {
    f.findings.iter().filter(|f| f.severity != Severity::Unreachable).map(|f| format!("{:?} {} {} {}", f.severity, f.family, f.key, f.via)).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn what_the_writers_leave_is_whole_and_the_collector_leaves_nothing_else() {
    let pool = populated().await;
    for depth in [Depth::References, Depth::Contents] {
        assert_eq!(damage(&pool.fsck(depth).await), Vec::<String>::new());
    }
    assert!(pool.fsck(Depth::References).await.findings.iter().any(|f| f.family == "pack"), "compaction left garbage to see");
    pool.collect().await;
    let after = pool.fsck(Depth::Contents).await;
    assert_eq!(after.findings, vec![], "live names are whole and nothing else is stored");
    assert!(after.roots >= 10, "{}", after.roots);
}

#[derive(Debug, Clone, Copy)]
enum Harm {
    Delete,
    Truncate,
    Flip,
}

fn harmed(bytes: &[u8], harm: Harm) -> Option<Vec<u8>> {
    let mut b = bytes.to_vec();
    match harm {
        Harm::Delete => return None,
        Harm::Truncate => b.truncate(b.len() / 2),
        // A JSON document's first byte, anything else's middle one.
        Harm::Flip => {
            let at = if b[0] == b'{' { 0 } else { b.len() / 2 };
            b[at] ^= 1;
        }
    }
    Some(b)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_or_damaged_object_is_named_with_what_needs_it() {
    let pool = populated().await;
    pool.collect().await;
    let keys = pool.keys().await;
    let find = |want: &[&str]| keys.iter().filter(|k| want.iter().all(|w| k.contains(w))).cloned().collect::<Vec<_>>();
    // (the objects, the name that must be in a finding about them)
    let targets: Vec<(Vec<String>, &str)> = vec![
        (find(&["/exports/p/p/", "/v1/"]), "volume:p/v1"),
        (find(&["/exports/p/p/", "/v2/"]), "base:p/golden"),
        (find(&["/exports/p/s/", "/v1/"]), "snapshot"),
        (find(&["/manifests/bases/golden"]), "golden"),
        (find(&["/exports/bases/chunks/"]), "base:bases/img"),
        (find(&["/layers/", "/manifests/layer"]), "image:layered"),
        (find(&["/layers/", "/chunks/"]), "image:layered"),
        (find(&["/oci/blobs/"]), "oci:p/v1"),
    ];
    for (objects, name) in targets {
        assert!(!objects.is_empty(), "nothing to harm for {name}: {keys:?}");
        for key in objects {
            let path = Path::from(key.as_str());
            let whole = pool.objects.get(&path).await.unwrap().bytes().await.unwrap();
            for harm in [Harm::Delete, Harm::Truncate, Harm::Flip] {
                match harmed(&whole, harm) {
                    None => pool.objects.delete(&path).await.unwrap(),
                    Some(b) => drop(pool.objects.put(&path, b.into()).await.unwrap()),
                }
                let found = pool.fsck(Depth::Contents).await;
                let severity = if matches!(harm, Harm::Delete) { Severity::Missing } else { Severity::Corrupt };
                // A deleted root is no longer listed: its index entry is what misses it.
                assert!(
                    found.findings.iter().any(|f| f.severity == severity && f.key == key && (f.name.contains(name) || f.via.contains(name) || key.contains(name))),
                    "{harm:?} {key} ({name}): {:?}",
                    damage(&found)
                );
                pool.objects.put(&path, whole.clone().into()).await.unwrap();
            }
        }
    }
    // JSON roots: nothing but their own bytes to damage.
    for key in find(&["/ix/"]).into_iter().chain(find(&["/index/images/img"])).chain(find(&["/images/layered"])).chain(find(&["/oci/manifests/"])) {
        let path = Path::from(key.as_str());
        let whole = pool.objects.get(&path).await.unwrap().bytes().await.unwrap();
        for harm in [Harm::Truncate, Harm::Flip] {
            pool.objects.put(&path, harmed(&whole, harm).unwrap().into()).await.unwrap();
            let found = pool.fsck(Depth::References).await;
            assert!(found.findings.iter().any(|f| f.severity == Severity::Corrupt && f.key == key), "{harm:?} {key}: {:?}", damage(&found));
        }
        pool.objects.put(&path, whole.into()).await.unwrap();
    }
    // A head is the name itself: damaged it is Corrupt.
    let head = pool.meta.list("").await.unwrap().into_iter().find(|k| k.ends_with("/v1")).unwrap();
    let was = pool.meta.get(&head).await.unwrap().unwrap();
    for harm in [Harm::Truncate, Harm::Flip] {
        let now = pool.meta.get(&head).await.unwrap().unwrap();
        pool.meta.put_if(&head, &now.etag, harmed(&was.value, harm).unwrap().into()).await.unwrap();
        let found = pool.fsck(Depth::References).await;
        assert!(found.findings.iter().any(|f| f.severity == Severity::Corrupt && f.name == "volume:p/v1"), "{harm:?}: {:?}", damage(&found));
    }
}

/// A head that names a spilled manifest, on a store that calls itself DynamoDB.
async fn spilled() -> Pool {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> = Arc::new(Meta { dynamo: true, ..Meta::default() });
    let cond: Arc<dyn CondDelete> = Arc::new(StoreCondDelete(Arc::clone(&objects)));
    let heads = HeadRegister::new(Arc::new(Scoped::new(Arc::clone(&meta), "exports/p"))).with_objects(Arc::clone(&objects), &format!("{DB}/exports/p"));
    let mut vm = VolumeManifest::new(1 << 40, BLOCK as u32);
    for chunk in 0..900 {
        vm.append_pack(chunk, glidefs::block::pack_ref::PackRef::Chunk(u64::from(chunk)), None);
    }
    let manifest = vm.serialize().unwrap();
    assert!(manifest.len() > 8 * 1024);
    heads.create_unheld("v", 1, HeadLife::Live, Bytes::from_static(b"{}"), manifest.into()).await.unwrap();
    Pool { objects, meta, cond, _cache: TempDir::new().unwrap() }
}

#[tokio::test]
async fn a_spilled_manifest_is_needed_by_its_head() {
    let pool = spilled().await;
    let spill = pool.keys().await.into_iter().find(|k| k.contains("/m/")).unwrap();
    let path = Path::from(spill.as_str());
    let whole = pool.objects.get(&path).await.unwrap().bytes().await.unwrap();
    let about = |f: &Findings| f.findings.iter().filter(|f| f.key == spill).map(|f| (f.severity, f.name.clone())).collect::<Vec<_>>();
    assert_eq!(about(&pool.fsck(Depth::References).await), vec![]);
    pool.objects.put(&path, harmed(&whole, Harm::Flip).unwrap().into()).await.unwrap();
    assert_eq!(about(&pool.fsck(Depth::References).await), vec![(Severity::Corrupt, "volume:p/v".into())]);
    pool.objects.delete(&path).await.unwrap();
    assert_eq!(about(&pool.fsck(Depth::References).await), vec![(Severity::Missing, "volume:p/v".into())]);
}

#[tokio::test]
async fn what_went_with_its_root_is_not_missing() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mem = Arc::new(Meta::default());
    let meta: Arc<dyn MetaStore> = mem.clone();
    let heads = HeadRegister::new(Arc::new(Scoped::new(Arc::clone(&meta), "exports/p")));
    let mut vm = VolumeManifest::new(1 << 30, BLOCK as u32);
    vm.append_pack(0, glidefs::block::pack_ref::PackRef::Chunk(7), None);
    heads.create_unheld("gone", 1, HeadLife::Live, Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
    let missing = check(&objects, &meta, DB, Depth::References).await.unwrap();
    assert_eq!(missing.findings.iter().map(|f| f.severity).collect::<Vec<_>>(), vec![Severity::Missing]);
    // The head is read once, then purged before the pack it names is found gone.
    *mem.vanish.lock() = mem.mem.keys().first().cloned();
    let after = check(&objects, &meta, DB, Depth::References).await.unwrap();
    assert!(mem.vanished.load(Ordering::SeqCst));
    assert_eq!(after.findings, vec![]);
}

#[tokio::test]
async fn a_key_the_layout_does_not_know_is_reported() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> = Arc::new(Meta::default());
    for key in ["db/exports/p/h/0000/v", "db/exports/p/snapshots/v/1", "db/what"] {
        objects.put(&Path::from(key), PutPayload::from_static(b"x")).await.unwrap();
    }
    let found = check(&objects, &meta, DB, Depth::References).await.unwrap();
    assert_eq!(found.findings.iter().map(|f| (f.severity, f.family.as_str())).collect::<Vec<_>>(), vec![(Severity::Unreachable, "unknown"); 3]);
}

/// A pack the volume's writer may still name is held, not garbage: the collector keeps it for as long as the head stands where it is.
#[tokio::test]
async fn a_pack_its_writer_may_still_name_is_told_from_garbage_and_so_is_a_creating_head() {
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> = Arc::new(Meta::default());
    let heads = HeadRegister::new(Arc::new(Scoped::new(Arc::clone(&meta), "exports/p")));
    let empty: Bytes = VolumeManifest::new(1 << 30, BLOCK as u32).serialize().unwrap().into();
    heads.create_unheld("v", 5, HeadLife::Live, Bytes::from_static(b"{}"), empty.clone()).await.unwrap();
    heads.create_unheld("half", 5, HeadLife::Creating, Bytes::from_static(b"{}"), empty).await.unwrap();
    let h = heads.read("v").await.unwrap().unwrap().head().clone();
    let pack = |inc: u128, tok: u128, seq: u64| glidefs::block::pack_ref::PackRef::vol("v", inc, tok, seq, 1).key("db/exports/p", 0);
    let held = [pack(h.inc, h.tok, h.published), pack(h.inc, h.tok + 1, 0)];
    let dead = [pack(h.inc, h.tok - 1, h.published + 9), pack(h.inc + 1, h.tok, h.published)];
    for key in held.iter().chain(&dead) {
        objects.put(&Path::from(key.as_str()), PutPayload::from_static(b"x")).await.unwrap();
    }
    let found = check(&objects, &meta, DB, Depth::References).await.unwrap().findings;
    let family = |key: &str| found.iter().find(|f| f.key.trim_start_matches('/') == key).map(|f| f.family.as_str());
    assert_eq!(held.each_ref().map(|k| family(k.trim_start_matches('/'))), [Some("pending-pack"); 2], "{found:?}");
    assert_eq!(dead.each_ref().map(|k| family(k.trim_start_matches('/'))), [Some("pack"); 2], "{found:?}");
    assert_eq!(found.iter().filter(|f| f.family == "creating-head").map(|f| f.name.as_str()).collect::<Vec<_>>(), ["volume:p/half"], "{found:?}");
}
