//! MEASUREMENT HARNESS (not product code): the S3 requests one `glidefs gc` pass and one purge/snapshot delete issue, counted per verb and per
//! key shape against an in-memory store, with a modelled round trip per request on tokio's paused clock (so a pass's duration is a function of
//! its request pattern, not of this machine). Run: `cargo test -p glidefs --lib --features test-utils gc_cost -- --nocapture --test-threads=1`.
#![allow(clippy::cast_possible_truncation, clippy::unreachable)]
use super::*;
use crate::block::content_store::ContentStore;
use crate::block::volume_manifest::VolumeManifest;
use futures::stream::{BoxStream, StreamExt};
use object_store::memory::InMemory;
use object_store::{
    GetOptions, GetResult, ListResult, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult,
};
use std::collections::BTreeMap;
use std::sync::Mutex;

// Modelled S3 Standard round trips (same-region): small GET/HEAD 20 ms, PUT 30 ms, DELETE 20 ms, one LIST page (<= 1000 keys) 60 ms.
const GET_MS: u64 = 20;
const PUT_MS: u64 = 30;
const DEL_MS: u64 = 20;
const LIST_MS: u64 = 60;

#[derive(Debug, Default)]
struct Counts {
    // (verb, shape) -> requests
    n: BTreeMap<(&'static str, &'static str), u64>,
}

#[derive(Debug)]
struct Counting {
    inner: Arc<InMemory>,
    c: Arc<Mutex<Counts>>,
}

impl std::fmt::Display for Counting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Counting")
    }
}

fn shape(k: &str) -> &'static str {
    if k.contains(".pack.claim.") {
        "pack-claim"
    } else if k.ends_with(".mk") {
        "pack-marker"
    } else if k.ends_with(".pack") {
        "pack"
    } else if k.contains("/manifests/") {
        "manifest"
    } else if k.contains("/snapshot-owners/") {
        "snap-owner"
    } else if k.contains("/snapshots/") {
        "snapshot"
    } else if k.contains("/index/snapshots/") {
        "snap-index"
    } else if k.ends_with("gc.lease") || k.ends_with("gc.oci.lease") {
        "lease"
    } else {
        "other"
    }
}

impl Counting {
    fn new(inner: Arc<InMemory>) -> Self {
        Self {
            inner,
            c: Arc::new(Mutex::new(Counts::default())),
        }
    }
    fn note(&self, verb: &'static str, key: &str, n: u64) {
        *self
            .c
            .lock()
            .unwrap()
            .n
            .entry((verb, shape(key)))
            .or_default() += n;
    }
    fn reset(&self) {
        self.c.lock().unwrap().n.clear();
    }
    fn verb(&self, v: &str) -> u64 {
        self.c
            .lock()
            .unwrap()
            .n
            .iter()
            .filter(|((vb, _), _)| *vb == v)
            .map(|(_, n)| n)
            .sum()
    }
    fn detail(&self) -> String {
        self.c
            .lock()
            .unwrap()
            .n
            .iter()
            .map(|((v, s), n)| format!("{v}:{s}={n}"))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

fn bump(c: &Mutex<Counts>, verb: &'static str, key: &str, n: u64) {
    *c.lock().unwrap().n.entry((verb, shape(key))).or_default() += n;
}

/// A lazy listing: a page (<= 1000 keys) is counted and charged when the consumer first reaches it, so a caller that stops after the first key
/// (`list_markers`) pays one page, as it does against S3.
fn pages(
    inner: Arc<InMemory>,
    c: Arc<Mutex<Counts>>,
    prefix: Option<ObjectPath>,
    offset: Option<ObjectPath>,
) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
    futures::stream::once(async move {
        let mut s = match &offset {
            Some(o) => inner.list_with_offset(prefix.as_ref(), o),
            None => inner.list(prefix.as_ref()),
        };
        let mut v = Vec::new();
        while let Some(x) = s.next().await {
            v.push(x);
        }
        let key = prefix
            .as_ref()
            .map(|p| p.as_ref().to_string())
            .unwrap_or_default();
        futures::stream::unfold((0usize, v, c, key), |(i, v, c, key)| async move {
            if i % 1000 == 0 && (i < v.len() || i == 0) {
                bump(&c, "LIST", &key, 1);
                tokio::time::sleep(Duration::from_millis(LIST_MS)).await;
            }
            if i >= v.len() {
                return None;
            }
            let item = match &v[i] {
                Ok(m) => Ok(m.clone()),
                Err(_) => unreachable!("InMemory list does not fail"),
            };
            Some((item, (i + 1, v, c, key)))
        })
    })
    .flatten()
    .boxed()
}

#[async_trait::async_trait]
impl ObjectStore for Counting {
    async fn put_opts(
        &self,
        l: &ObjectPath,
        p: PutPayload,
        o: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.note("PUT", l.as_ref(), 1);
        tokio::time::sleep(Duration::from_millis(PUT_MS)).await;
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &ObjectPath,
        o: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &ObjectPath, o: GetOptions) -> object_store::Result<GetResult> {
        self.note(if o.head { "HEAD" } else { "GET" }, l.as_ref(), 1);
        tokio::time::sleep(Duration::from_millis(GET_MS)).await;
        self.inner.get_opts(l, o).await
    }
    async fn delete(&self, l: &ObjectPath) -> object_store::Result<()> {
        self.note("DELETE", l.as_ref(), 1);
        tokio::time::sleep(Duration::from_millis(DEL_MS)).await;
        self.inner.delete(l).await
    }
    // S3 multi-delete: up to 1000 keys per request.
    fn delete_stream<'a>(
        &'a self,
        locations: BoxStream<'a, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'a, object_store::Result<ObjectPath>> {
        futures::stream::once(async move {
            let ks: Vec<_> = locations.collect().await;
            let mut out = Vec::new();
            for ch in ks.chunks(1000) {
                self.note(
                    "DELETE_BULK",
                    ch.first()
                        .and_then(|r| r.as_ref().ok())
                        .map(|p| p.as_ref())
                        .unwrap_or(""),
                    1,
                );
                tokio::time::sleep(Duration::from_millis(DEL_MS)).await;
            }
            for k in ks {
                out.push(match k {
                    Ok(p) => self.inner.delete(&p).await.map(|_| p),
                    Err(e) => Err(e),
                });
            }
            futures::stream::iter(out)
        })
        .flatten()
        .boxed()
    }
    fn list(&self, p: Option<&ObjectPath>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        pages(
            Arc::clone(&self.inner),
            Arc::clone(&self.c),
            p.cloned(),
            None,
        )
    }
    fn list_with_offset(
        &self,
        p: Option<&ObjectPath>,
        off: &ObjectPath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        pages(
            Arc::clone(&self.inner),
            Arc::clone(&self.c),
            p.cloned(),
            Some(off.clone()),
        )
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.note("LIST", p.map(|x| x.as_ref()).unwrap_or(""), 1);
        tokio::time::sleep(Duration::from_millis(LIST_MS)).await;
        self.inner.list_with_delimiter(p).await
    }
    async fn copy(&self, a: &ObjectPath, b: &ObjectPath) -> object_store::Result<()> {
        self.inner.copy(a, b).await
    }
    async fn copy_if_not_exists(&self, a: &ObjectPath, b: &ObjectPath) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(a, b).await
    }
}

const L: usize = 8; // live packs per volume
const POOL: &str = "db/exports/p";

/// V volumes of L live packs each, a snapshot on every `snap_every`th volume (naming the volume's packs), D dead packs.
async fn seed(inner: &Arc<InMemory>, v: usize, dead: usize, snap_every: usize) {
    let cs = ContentStore::new_for_test(Arc::clone(inner) as Arc<dyn ObjectStore>, POOL);
    for vol in 0..v {
        let mut vm = VolumeManifest::new(1 << 30, 131072);
        for i in 0..L {
            let id = 0x1000_0000u64 + (vol * L + i) as u64;
            cs.put_chunk_pack((i % 4) as u32, id, vec![0u8; 16])
                .await
                .unwrap();
            vm.append_pack(
                (i % 4) as u32,
                crate::block::pack_ref::PackRef::Chunk(id),
                None,
            );
        }
        let bytes = vm.serialize().unwrap();
        let made = cs
            .heads()
            .unwrap()
            .create_unheld(
                &format!("vol{vol}"),
                crate::block::fence::compose_token(1, 0),
                crate::head::HeadLife::Live,
                bytes::Bytes::from_static(b"{}"),
                bytes.clone().into(),
            )
            .await
            .unwrap();
        assert!(matches!(made, crate::head::Created::Created(_)));
        if snap_every > 0 && vol % snap_every == 0 {
            cs.put_snapshot(&format!("vol{vol}"), 0x7e57u128, 1, bytes)
                .await
                .unwrap();
        }
    }
    for k in 0..dead {
        cs.put_chunk_pack((k % 4) as u32, 0x9000_0000u64 + k as u64, vec![0u8; 16])
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn gc_cost_pass() {
    println!(
        "GCCOST model-ms get={GET_MS} put={PUT_MS} del={DEL_MS} list-page={LIST_MS} live-packs-per-volume={L}"
    );
    println!(
        "GCCOST vols dead snaps | pack_objs | LIST GET HEAD PUT DELETE BULK | per_dead_pack(LIST+PUT / GET / DELETE) | per_vol(req) | pass_s | detail"
    );
    for (v, dead, snap_every) in [
        (100, 0, 0),
        (1000, 0, 0),
        (4000, 0, 0),
        (1000, 0, 10),
        (1000, 100, 0),
        (1000, 800, 0),
        (1000, 8000, 0),
        (4000, 3200, 0),
        (100, 800, 0),
        (16000, 0, 0),
        (8000, 8000, 0),
    ] {
        let inner = Arc::new(InMemory::new());
        seed(&inner, v, dead, snap_every).await;
        let store = Arc::new(Counting::new(Arc::clone(&inner)));
        let dynstore: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut state = new_gc_state_for_test();
        store.reset();
        let t0 = tokio::time::Instant::now();
        let stats = gc_orchestrate(
            &dynstore,
            "db",
            &mut state,
            Duration::ZERO,
            10_000_000,
            false,
            None,
            None,
            &[],
            &crate::block::content_store::test_cond_delete(&dynstore),
            &test_collector(),
        )
        .await
        .unwrap();
        let secs = t0.elapsed().as_secs_f64();
        assert_eq!(
            stats.packs_deleted, dead,
            "every dead pack reclaimed in the pass (grace 0)"
        );
        let (list, get, head, put, del, bulk) = (
            store.verb("LIST"),
            store.verb("GET"),
            store.verb("HEAD"),
            store.verb("PUT"),
            store.verb("DELETE"),
            store.verb("DELETE_BULK"),
        );
        let objs = v * L + dead;
        let per = |x: u64| {
            if dead == 0 {
                "-".to_string()
            } else {
                format!("{:.2}", x as f64 / dead as f64)
            }
        };
        println!(
            "GCCOST {v} {dead} {snaps} | {objs} | {list} {get} {head} {put} {del} {bulk} | {} / {} / {} | {:.2} | {secs:.1} | {}",
            per(list + put),
            per(get),
            per(del),
            (list + get + head + put + del + bulk) as f64 / v as f64,
            store.detail(),
            snaps = if snap_every > 0 { v / snap_every } else { 0 },
        );
    }
}

/// A volume purge and a single snapshot delete: the requests each issues, by the number of owner markers and snapshots the volume has.
#[tokio::test(start_paused = true)]
async fn gc_cost_delete_path() {
    println!("GCCOST-DEL case | LIST GET HEAD PUT DELETE | detail");
    for (snaps, owners) in [(0usize, 0usize), (0, 1), (1, 1), (4, 2), (16, 4)] {
        let inner = Arc::new(InMemory::new());
        let store = Arc::new(Counting::new(Arc::clone(&inner)));
        let cs = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, POOL);
        let mut vm = VolumeManifest::new(1 << 30, 131072);
        vm.append_pack(0, crate::block::pack_ref::PackRef::Chunk(1), None);
        let bytes = vm.serialize().unwrap();
        cs.put_manifest("vol", bytes.clone(), None).await.unwrap();
        for s in 1..=snaps as u64 {
            cs.put_snapshot("vol", 0x7e57u128, s, bytes.clone())
                .await
                .unwrap();
            for o in 0..owners {
                cs.put_snapshot_owner("vol", 0x7e57u128, &format!("own{o}"), s)
                    .await
                    .unwrap();
            }
        }
        // (a) a volume purge: manifest + owner markers (snapshot objects and packs are the collector's) (the router adds the image-index entry and the definition: 2 more DELETEs)
        store.reset();
        let t0 = tokio::time::Instant::now();
        cs.delete_manifest("db", "vol").await.unwrap();
        cs.delete_all_snapshots("db", &cs.owner_markers_prefix("vol", 0x7e57u128))
            .await
            .unwrap(); // a purge deletes no snapshot object or pack (D13)
        let s = t0.elapsed().as_secs_f64();
        println!(
            "GCCOST-DEL purge snaps={snaps} owners/snap={owners} | {} {} {} {} {} | {s:.2}s | {}",
            store.verb("LIST"),
            store.verb("GET"),
            store.verb("HEAD"),
            store.verb("PUT"),
            store.verb("DELETE"),
            store.detail()
        );
        // (b) one snapshot delete on a volume that still has them
        if snaps > 0 {
            let inner = Arc::new(InMemory::new());
            let store = Arc::new(Counting::new(Arc::clone(&inner)));
            let cs = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, POOL);
            for s in 1..=snaps as u64 {
                cs.put_snapshot("vol", 0x7e57u128, s, bytes.clone())
                    .await
                    .unwrap();
                for o in 0..owners {
                    cs.put_snapshot_owner("vol", 0x7e57u128, &format!("own{o}"), s)
                        .await
                        .unwrap();
                }
            }
            store.reset();
            // What production sends for one snapshot delete, less the index entry (the router's): the tomb PUT and the owner markers; the collector removes the object.
            cs.put_snapshot_tomb("vol", 0x7e57u128, 1).await.unwrap();
            cs.delete_snapshot("vol", 0x7e57u128, 1).await.unwrap();
            println!(
                "GCCOST-DEL delete_snapshot_tomb_and_markers snaps={snaps} owners/snap={owners} | {} {} {} {} {} | {}",
                store.verb("LIST"),
                store.verb("GET"),
                store.verb("HEAD"),
                store.verb("PUT"),
                store.verb("DELETE"),
                store.detail()
            );
        }
    }
}

/// The writer's side of the protocol: N packs uploaded under one volume, then one publish that names them (the marker release).
#[tokio::test(start_paused = true)]
async fn gc_cost_writer() {
    println!("GCCOST-W packs | LIST GET HEAD PUT DELETE BULK | detail");
    for n in [1usize, 16, 64] {
        let inner = Arc::new(InMemory::new());
        let store = Arc::new(Counting::new(Arc::clone(&inner)));
        let cs = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, POOL);
        let owner = crate::block::content_store::PublishOwner::new("vol", 1, 0);
        let ticket_before = cs.begin_publish();
        drop(ticket_before);
        let mut named = Vec::new();
        for i in 0..n {
            let tag = (i % 250) as u8 + 1;
            let blocks = vec![(
                crate::block::block_map::Blake3Hash([tag; 16]),
                i as u32,
                bytes::Bytes::from(vec![tag; 64 + i]),
            )];
            let (id, _) = cs
                .stream_chunk_pack(
                    (i % 4) as u32,
                    0x5000_0000 + i as u64,
                    blocks,
                    131072,
                    &owner,
                )
                .await
                .unwrap();
            named.push(((i % 4) as u32, id));
        }
        let before = (store.verb("LIST"), store.verb("PUT"));
        let ticket = cs.begin_publish();
        cs.end_publish(
            ticket,
            &named
                .iter()
                .map(|&(c, id)| (c, crate::block::pack_ref::PackRef::Chunk(id)))
                .collect::<Vec<_>>(),
        )
        .await;
        println!(
            "GCCOST-W {n} | {} {} {} {} {} {} | before-publish LIST={} PUT(pack+marker)={} | {}",
            store.verb("LIST"),
            store.verb("GET"),
            store.verb("HEAD"),
            store.verb("PUT"),
            store.verb("DELETE"),
            store.verb("DELETE_BULK"),
            before.0,
            before.1,
            store.detail()
        );
    }
}
