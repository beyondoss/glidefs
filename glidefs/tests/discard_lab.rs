//! PROTOTYPE evidence for "free deleted space": replays recorded block streams, scale runs and a seeded model test. Run by hand.
#![cfg(feature = "test-utils")]
#![allow(clippy::all, clippy::pedantic, dead_code)]
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{stream::BoxStream, StreamExt};
use glidefs::block::cache::{BlockCache, SimpleBlockCache};
use glidefs::block::content_store::ContentStore;
use glidefs::block::handler::BlockHandler;
use glidefs::block::metrics::ExportMetrics;
use glidefs::block::pack_index_cache::PackIndexCache;
use glidefs::block::state::Active;
use glidefs::block::volume_manifest::VolumeManifest;
use glidefs::block::write_cache::compact::{compact_if_needed, DROP_EMPTY};
use glidefs::block::write_cache::{FlushStep, FlushSyncPoints, WriteCache, WriteCacheConfig};
use object_store::{memory::InMemory, path::Path, *};
use rand::{rngs::StdRng, Rng, SeedableRng};
use tempfile::TempDir;

const B: u64 = 128 * 1024;

#[derive(Debug, Default)]
struct N { puts: AtomicU64, put_bytes: AtomicU64, gets: AtomicU64, get_bytes: AtomicU64, heads_puts: AtomicU64, head_gets: AtomicU64, head_bytes: AtomicU64 }
impl N {
    fn take(&self) -> [u64; 7] {
        [&self.puts, &self.put_bytes, &self.gets, &self.get_bytes, &self.heads_puts, &self.head_gets, &self.head_bytes].map(|c| c.swap(0, Relaxed))
    }
}
#[derive(Debug)]
struct Store { m: InMemory, n: Arc<N> }
fn is_pack(p: &Path) -> bool { p.parts().any(|x| x.as_ref() == "p" || x.as_ref() == "chunks") }
impl std::fmt::Display for Store { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "lab") } }
#[derive(Debug)]
struct Up { u: Box<dyn MultipartUpload>, n: Arc<N> }
#[async_trait::async_trait]
impl MultipartUpload for Up {
    fn put_part(&mut self, d: PutPayload) -> UploadPart { self.n.puts.fetch_add(1, Relaxed); self.n.put_bytes.fetch_add(d.content_length() as u64, Relaxed); self.u.put_part(d) }
    async fn complete(&mut self) -> Result<PutResult> { self.n.puts.fetch_add(1, Relaxed); self.u.complete().await }
    async fn abort(&mut self) -> Result<()> { self.u.abort().await }
}
#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
        let b = p.content_length() as u64;
        if is_pack(l) { self.n.puts.fetch_add(1, Relaxed); self.n.put_bytes.fetch_add(b, Relaxed); } else { self.n.heads_puts.fetch_add(1, Relaxed); self.n.head_bytes.fetch_add(b, Relaxed); }
        self.m.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(&self, l: &Path, o: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.n.puts.fetch_add(1, Relaxed);
        Ok(Box::new(Up { u: self.m.put_multipart_opts(l, o).await?, n: self.n.clone() }))
    }
    async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
        let r = self.m.get_opts(l, o).await;
        let b = r.as_ref().map_or(0, |g| g.range.end - g.range.start);
        if is_pack(l) { self.n.gets.fetch_add(1, Relaxed); self.n.get_bytes.fetch_add(b, Relaxed); } else { self.n.head_gets.fetch_add(1, Relaxed); }
        r
    }
    async fn delete(&self, l: &Path) -> Result<()> { self.m.delete(l).await }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> { self.m.list(p) }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> { self.m.list_with_delimiter(p).await }
    async fn copy(&self, a: &Path, b: &Path) -> Result<()> { self.m.copy(a, b).await }
    async fn copy_if_not_exists(&self, a: &Path, b: &Path) -> Result<()> { self.m.copy_if_not_exists(a, b).await }
}

struct Lab { h: Arc<BlockHandler>, c: Arc<WriteCache<Active>>, cs: Arc<ContentStore>, pic: Arc<PackIndexCache>, vm: Arc<parking_lot::RwLock<VolumeManifest>>, cc: Arc<dyn BlockCache>, store: Arc<Store>, name: String }
#[derive(Clone, Copy, PartialEq)]
enum Open { Fresh, Recover }

impl Lab {
    /// `vm`: the manifest a volume with no head starts from (a blank one, or a fork's parent's).
    async fn open(dir: &std::path::Path, name: &str, store: &Arc<Store>, vm: VolumeManifest, pic: Arc<PackIndexCache>, how: Open) -> Lab {
        let size = vm.size;
        let cfg = WriteCacheConfig { cache_dir: dir.to_path_buf(), device_name: name.into(), device_size: size, block_size: B as usize };
        let mut tries = 0;
        let c = loop {
            let r = match how {
                Open::Fresh => WriteCache::open_fresh_active(cfg.clone()),
                Open::Recover => match WriteCache::open(cfg.clone()) { Ok(c) => c.finish_recovery().await, Err(e) => Err(e) },
            };
            match r { Ok(c) => break c, Err(e) => { tries += 1; assert!(tries < 250, "open: {e}"); tokio::time::sleep(Duration::from_millis(20)).await; } }
        };
        let s3: Arc<dyn ObjectStore> = store.clone();
        let cs = Arc::new(ContentStore::new_for_test(s3, "test"));
        let heads = cs.heads().unwrap();
        let (vm, handle) = match heads.read(name).await.unwrap() {
            Some(r) => (VolumeManifest::deserialize(&r.body.manifest).unwrap(), heads.attach(name, 0).await.unwrap()),
            None => match heads.create_unheld(name, 0, glidefs::head::HeadLife::Live, Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap() {
                glidefs::head::Created::Created(h, _) => (vm, h),
                _ => panic!("head exists"),
            },
        };
        c.set_head(Arc::new(handle)).await;
        let (c, vm) = (Arc::new(c), Arc::new(parking_lot::RwLock::new(vm)));
        let cc: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(256 << 20));
        let h = Arc::new(BlockHandler::new(c.clone(), cs.clone(), cc.clone(), pic.clone(), vm.clone(), size, false, Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())), Arc::new(tokio::sync::Notify::new()), 1024, None));
        Lab { h, c, cs, pic, vm, cc, store: store.clone(), name: name.into() }
    }
    async fn compact(&self, th: usize, dead: f32) -> usize {
        let r = compact_if_needed(th, dead, 0, &HashMap::new(), &self.cs, &self.pic, &self.vm, &self.cc, &|cid| self.c.name_pack(cid)).await.unwrap();
        if !r.is_empty() { self.c.sync_manifest(&self.cs, &self.vm).await.unwrap(); }
        r.len()
    }
    /// What the flush scheduler does when the dirty blocks reach the threshold: flush, then compact, then sync.
    async fn pass(&self) -> usize {
        let (s, _) = self.c.flush_packs(&self.cs, &self.pic, &self.vm, Some(&self.cc)).await.unwrap();
        let n = if s.packs_uploaded > 0 { self.compact(16, 0.5).await } else { 0 };
        n
    }
    /// The collector's work, to keep this process small (uncounted; the lab's one volume names every pack that stays).
    async fn collect(&self) {
        let named: HashSet<Path> = self.vm.read().all_pack_ids().into_iter().map(|(c, p)| Path::from(p.key(self.cs.base_path(), c))).collect();
        let all: Vec<Path> = self.store.m.list(None).map(|o| o.unwrap().location).collect().await;
        for p in all { if is_pack(&p) && !named.contains(&p) { self.store.m.delete(&p).await.unwrap(); } }
    }
    /// The bytes of the packs the manifest names: what the collector leaves in the bucket.
    async fn named_bytes(&self) -> u64 {
        let ids = self.vm.read().all_pack_ids();
        let mut sum = 0;
        for (c, p) in ids { sum += self.store.m.head(&Path::from(p.key(self.cs.base_path(), c))).await.unwrap().size; }
        sum
    }
    fn stored(&self) -> u64 { self.vm.read().stored_bytes().unwrap() }
}
fn store() -> Arc<Store> { Arc::new(Store { m: InMemory::new(), n: Arc::default() }) }
async fn pic(dir: &TempDir) -> Arc<PackIndexCache> { Arc::new(PackIndexCache::open(dir.path()).await.unwrap()) }
fn mb(b: u64) -> f64 { (b as f64 / 1048576.0 * 10.0).round() / 10.0 }

/// 512 bytes that name their sector and version; compresses about 4:1.
fn sector(buf: &mut [u8], sec: u64, ver: u32) {
    if ver == 0 { return buf.fill(0); }
    let mut x = sec.wrapping_mul(0x9E3779B97F4A7C15) ^ (u64::from(ver) << 32 | 0x5bd1);
    for w in buf[..128].chunks_mut(8) { x ^= x >> 30; x = x.wrapping_mul(0xBF58476D1CE4E5B9); x ^= x >> 27; x = x.wrapping_add(0x94D049BB133111EB); w.copy_from_slice(&(x | 1).to_le_bytes()); }
    buf[128..].fill(0x5a);
}
#[derive(Default)]
struct Model { v: HashMap<u64, Box<[u32; 256]>>, trimmed: HashSet<u64> }
impl Model {
    fn set(&mut self, sec: u64, n: u64, ver: u32) {
        for s in sec..sec + n {
            if ver == 0 { if let Some(b) = self.v.get_mut(&(s / 256)) { b[(s % 256) as usize] = 0; } }
            else { self.v.entry(s / 256).or_insert_with(|| Box::new([0; 256]))[(s % 256) as usize] = ver; }
        }
    }
    async fn check(&self, l: &Lab, every: usize, what: &str) -> usize {
        let mut n = 0;
        let mut want = vec![0u8; B as usize];
        for &b in self.v.keys().chain(self.trimmed.iter()) {
            if b as usize % every != 0 { continue; }
            match self.v.get(&b) { Some(vs) => for (i, &v) in vs.iter().enumerate() { sector(&mut want[i * 512..(i + 1) * 512], b * 256 + i as u64, v) }, None => want.fill(0) }
            let got = l.h.read(b * B, B as u32).await.unwrap();
            assert!(got[..] == want[..], "{what}: block {b} differs at {:?}", got.iter().zip(&want).position(|(a, b)| a != b));
            n += 1;
        }
        n
    }
}
#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind { Ignore, Rule, RuleDropEmpty, GuestZeros }

fn pct(v: &mut Vec<u64>) -> String {
    if v.is_empty() { return "-".into(); }
    v.sort_unstable();
    let q = |p: f64| v[((v.len() - 1) as f64 * p) as usize];
    format!("n={} p50={}us p99={}us max={}us sum={}ms", v.len(), q(0.5), q(0.99), v[v.len() - 1], v.iter().sum::<u64>() / 1000)
}

async fn replay(name: &str, text: &str, size: u64, kind: Kind) {
    DROP_EMPTY.store(kind == Kind::RuleDropEmpty, Relaxed);
    let (d, i) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let st = store();
    let l = Lab::open(d.path(), "v", &st, VolumeManifest::new(size, B as u32), pic(&i).await, Open::Fresh).await;
    let (mut m, mut ver, mut buf) = (Model::default(), 0u32, vec![0u8; 1 << 20]);
    let (mut lat, mut compactions, mut nd, mut db, mut wholeb, mut wb) = (Vec::new(), 0, 0u64, 0u64, 0u64, 0u64);
    let mut total = [0u64; 7];
    let t0 = Instant::now();
    for line in text.lines() {
        let mut f = line.split(' ');
        let op = f.next().unwrap();
        if op == "M" {
            let mark: Vec<&str> = f.skip(1).collect();
            if mark[0] == "umount" { continue; }
            { let n = l.pass().await; compactions += n; if n > 0 { l.collect().await; } }
            let n = st.n.take();
            if mark[0].starts_with("mkfs") {
                println!("LAB {name} {kind:?} {} stored={} named={} trims:[{}] {nd} discards {}MB", mark[0], mb(l.stored()), mb(l.named_bytes().await), pct(&mut lat), mb(db));
                (compactions, nd, db, wholeb, wb) = (0, 0, 0, 0, 0); lat.clear();
                continue;
            }
            for (t, x) in total.iter_mut().zip(n) { *t += x; }
            println!("LAB {name} {kind:?} {} | stored={} named={} | puts={} putMB={} gets={} getMB={} heads={} headKB={} compactions={compactions} | discards={nd} dMB={} wholeMB={} writtenMB={} | {}",
                mark.iter().map(|w| w.split_once('=').map_or(w.to_string(), |(k, v)| format!("{k}={}", v.parse::<u64>().map_or(v.into(), |v| mb(v).to_string())))).collect::<Vec<_>>().join(" "),
                mb(l.stored()), mb(l.named_bytes().await), total[0], mb(total[1]), total[2], mb(total[3]), total[4], total[6] / 1024, mb(db), mb(wholeb), mb(wb), pct(&mut lat.clone()));
            continue;
        }
        let _t = f.next();
        let sec: u64 = f.next().unwrap().parse().unwrap();
        let mut n: u64 = f.next().unwrap().parse().unwrap();
        n = n.min((size / 512).saturating_sub(sec));
        match op {
            "W" => {
                wb += n * 512; ver += 1; m.set(sec, n, ver);
                for k in 0..n { sector(&mut buf[(k * 512) as usize..((k + 1) * 512) as usize], sec + k, ver); }
                l.h.write(sec * 512, &buf[..(n * 512) as usize], false).await.unwrap();
            }
            "N" => { m.set_zero(sec, n); let (mut at, end) = (sec * 512, (sec + n) * 512); while at < end { let len = (end - at).min(16 << 20); l.h.write_zeroes(at, len as u32, false).await.unwrap(); at += len; if l.c.dirty_block_count() >= 1024 { l.pass().await; } } }
            "D" => {
                nd += 1; db += n * 512;
                let (a, z) = ((sec * 512).div_ceil(B), (sec + n) * 512 / B);
                wholeb += z.saturating_sub(a) * B;
                let t = Instant::now();
                match kind {
                    Kind::Ignore => {}
                    Kind::GuestZeros => { l.h.write_zeroes(sec * 512, (n * 512) as u32, false).await.unwrap(); m.set_zero(sec, n); }
                    _ => { l.h.trim(sec * 512, (n * 512) as u32, false).await.unwrap(); for b in a..z { if m.v.remove(&b).is_some() { m.trimmed.insert(b); } } }
                }
                lat.push(t.elapsed().as_micros() as u64);
            }
            _ => {}
        }
        if l.c.dirty_block_count() >= 1024 { { let n = l.pass().await; compactions += n; if n > 0 { l.collect().await; } } }
    }
    let warm = m.check(&l, 3, "warm").await;
    l.c.flush_to_s3(&l.cs, &l.pic, &l.vm).await.unwrap();
    let sum = l.stored();
    drop(l);
    let (d2, i2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let cold = Lab::open(d2.path(), "v", &st, VolumeManifest::new(size, B as u32), pic(&i2).await, Open::Fresh).await;
    let n = m.check(&cold, 5, "cold").await;
    println!("LAB {name} {kind:?} END stored={} verified warm={warm} cold={n} blocks, {:.1}s", mb(sum), t0.elapsed().as_secs_f64());
}
impl Model {
    fn set_zero(&mut self, sec: u64, n: u64) {
        let (a, z) = (sec, sec + n);
        let keys: Vec<u64> = if n / 256 > self.v.len() as u64 { self.v.keys().copied().filter(|b| b * 256 < z && (b + 1) * 256 > a).collect() } else { (a / 256..=(z.max(1) - 1) / 256).collect() };
        for b in keys { if let Some(v) = self.v.get_mut(&b) { for s in a.max(b * 256)..z.min((b + 1) * 256) { v[(s % 256) as usize] = 0; } } }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replay_all() {
    let dir = std::env::var("LAB_TRACES").unwrap();
    let only = std::env::var("LAB_ONLY").unwrap_or_default();
    let mut files: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|e| e == "txt")).collect();
    files.sort_by_key(|p| std::fs::metadata(p).unwrap().len());
    for p in files {
        let name = p.file_stem().unwrap().to_str().unwrap().to_string();
        if !only.is_empty() && !only.split(',').any(|o| name.starts_with(o)) { continue; }
        let text = std::fs::read_to_string(&p).unwrap();
        let size = if name.starts_with("scale1t") { 1 << 40 } else if name.starts_with("scale10g") { 10 << 30 } else { 16u64 << 30 };
        for kind in [Kind::Ignore, Kind::Rule, Kind::RuleDropEmpty, Kind::GuestZeros] {
            if std::env::var("LAB_KIND").is_ok_and(|k| k != format!("{kind:?}")) { continue; }
            if name.ends_with("fstrim") && kind != Kind::RuleDropEmpty { continue; }
            if name.starts_with("scale") && kind == Kind::GuestZeros { continue; } // it would fill the disk: the whole device
            replay(&name, &text, size, kind).await;
        }
    }
}

fn rss() -> u64 { std::fs::read_to_string("/proc/self/status").unwrap().lines().find(|l| l.starts_with("VmRSS")).unwrap().split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() / 1024 }
fn du(p: &std::path::Path) -> u64 { use std::os::unix::fs::MetadataExt; std::fs::read_dir(p).unwrap().map(|e| e.unwrap().metadata().unwrap().blocks() * 512).sum::<u64>() >> 20 }

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale() {
    DROP_EMPTY.store(true, Relaxed);
    let block = |b: u64, v: u32| { let mut x = vec![0u8; B as usize]; for k in 0..256 { sector(&mut x[k * 512..(k + 1) * 512], b * 256 + k as u64, v); } x };
    for step in [16u64 << 20, 128 << 20] { // an empty 1 TB volume, trimmed whole
        let (d, i) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let st = store();
        let l = Lab::open(d.path(), "v", &st, VolumeManifest::new(1 << 40, B as u32), pic(&i).await, Open::Fresh).await;
        st.n.take();
        let mut lat = Vec::new();
        for at in (0..1u64 << 40).step_by(step as usize) { let t = Instant::now(); l.h.trim(at, step as u32, false).await.unwrap(); lat.push(t.elapsed().as_micros() as u64); }
        println!("SCALE empty-1TB step={}MB dirty={} store={:?} {}", step >> 20, l.c.dirty_block_count(), st.n.take(), pct(&mut lat));
    }
    for gb in [1u64, 10] { // a full region of `gb` GB on a 1 TB volume, deleted in one go, with no flush between
        let (d, i) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let st = store();
        let l = Lab::open(d.path(), "v", &st, VolumeManifest::new(1 << 40, B as u32), pic(&i).await, Open::Fresh).await;
        for b in 0..gb * 8192 { l.h.write(b * B, &block(b, 1), false).await.unwrap(); if l.c.dirty_block_count() >= 1024 { l.pass().await; } }
        l.pass().await;
        println!("SCALE full-{gb}GB stored={} named={} write store={:?}", mb(l.stored()), mb(l.named_bytes().await), st.n.take());
        let (r0, mut lat) = (rss(), Vec::new());
        for c in 0..gb * 8 { let t = Instant::now(); l.h.trim(c << 27, 128 << 20, false).await.unwrap(); lat.push(t.elapsed().as_micros() as u64); }
        println!("SCALE full-{gb}GB trimmed dirty={} rss+{}MB cacheMB={} store in trim={:?} {}", l.c.dirty_block_count(), rss().saturating_sub(r0), du(d.path()), st.n.take(), pct(&mut lat));
        let t = Instant::now(); let n = l.pass().await;
        println!("SCALE full-{gb}GB flushed in {}ms compactions={n} stored={} named={} chunks={} store={:?}", t.elapsed().as_millis(), mb(l.stored()), mb(l.named_bytes().await), l.vm.read().chunks.len(), st.n.take());
        let mut lat = Vec::new();
        for c in 0..gb * 8 { let t = Instant::now(); l.h.trim(c << 27, 128 << 20, false).await.unwrap(); lat.push(t.elapsed().as_micros() as u64); }
        println!("SCALE full-{gb}GB trimmed again dirty={} {}", l.c.dirty_block_count(), pct(&mut lat));
    }
    { // a cold node: the pack indexes are not in memory; the chunk holds 100 blocks and all 1024 are named free
        let (d, i) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let st = store();
        let blank = || VolumeManifest::new(1 << 40, B as u32);
        let l = Lab::open(d.path(), "v", &st, blank(), pic(&i).await, Open::Fresh).await;
        for c in 0..8 { for b in 0..100 { l.h.write((c * 1024 + b) * B, &block(b, 1), false).await.unwrap(); } }
        l.pass().await; drop(l); st.n.take();
        for cold in [true, false] {
            let (d2, i2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
            let l = Lab::open(d2.path(), "v", &st, blank(), pic(&i2).await, Open::Fresh).await;
            st.n.take();
            if !cold { for c in 0..8 { l.h.read(c << 27, 4096).await.unwrap(); } println!("SCALE warm-up reads {:?}", st.n.take()); }
            let mut lat = Vec::new(); // free only blocks 50.. of each chunk, so that both runs find data
            let from = if cold { 50 } else { 25 };
            for c in 0..8 { let t = Instant::now(); l.h.trim((c * 1024 + from) * B, ((1024 - from) * B) as u32, false).await.unwrap(); lat.push(t.elapsed().as_micros() as u64); }
            println!("SCALE index-in-memory={} dirty={} of 8 x {} freed blocks, store in trim={:?} {}", !cold, l.c.dirty_block_count(), 1024 - from, st.n.take(), pct(&mut lat));
            l.pass().await;
            println!("SCALE index-in-memory={} flush store={:?} stored blocks={}", !cold, st.n.take(), l.stored() / B);
            assert_eq!(l.stored() / B, 8 * from);
        }
    }
    { // a fork deletes what it inherited
        let (d, i) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let st = store();
        let p = pic(&i).await;
        let l = Lab::open(d.path(), "base", &st, VolumeManifest::new(16 << 30, B as u32), p.clone(), Open::Fresh).await;
        for b in 0..2048 { l.h.write(b * B, &block(b, 1), false).await.unwrap(); }
        l.pass().await;
        let parent = l.vm.read().clone(); st.n.take();
        for (what, freed) in [("part", 0..700u64), ("whole", 0..1024)] {
            let (d2, name) = (TempDir::new().unwrap(), format!("fork-{what}"));
            let f = Lab::open(d2.path(), &name, &st, parent.clone(), p.clone(), Open::Fresh).await;
            assert_eq!(f.h.read(5 * B, B as u32).await.unwrap()[..], block(5, 1)[..]);
            st.n.take();
            f.h.trim(freed.start * B, ((freed.end - freed.start) * B) as u32, false).await.unwrap();
            let zero = vec![0u8; B as usize];
            let look = |f: Lab, at: &'static str| { let (zero, freed, want) = (zero.clone(), freed.clone(), block(1500, 1)); async move {
                for b in freed.step_by(37) { assert_eq!(f.h.read(b * B, B as u32).await.unwrap()[..], zero[..], "{at} {b}"); }
                assert_eq!(f.h.read(1500 * B, B as u32).await.unwrap()[..], want[..], "{at}"); f } };
            let f = look(f, "before the flush").await;
            st.n.take(); let n = f.pass().await;
            println!("SCALE fork-{what} flush+compaction({n}) store={:?} stored={} own+base named={}", st.n.take(), mb(f.stored()), mb(f.named_bytes().await));
            let f = look(f, "after the flush").await; drop(f);
            let f = look(Lab::open(d2.path(), &name, &st, parent.clone(), p.clone(), Open::Recover).await, "reopened").await; drop(f);
            let (d3, i3) = (TempDir::new().unwrap(), TempDir::new().unwrap());
            look(Lab::open(d3.path(), &name, &st, parent.clone(), pic(&i3).await, Open::Fresh).await, "another node").await;
        }
        for b in (0..2048).step_by(97) { assert_eq!(l.h.read(b * B, B as u32).await.unwrap()[..], block(b, 1)[..], "the base"); }
        println!("SCALE fork: zeros read before the flush, after it, after a reopen, on another node; the base is whole");
    }
}

// ---------------------------------------------------------------- the model test
const AREAS: [u64; 2] = [0, 1016]; // blocks 0..16, and 1016..1032 across the first chunk boundary
const AREA: usize = 16 * B as usize;
const DEV: u64 = 1088 * B;
type Mem = [Vec<u8>; 2];
struct Fz { l: Lab, m: Mem, dir: TempDir, st: Arc<Store>, p: Arc<PackIndexCache>, r: StdRng, n: u64, keep: Vec<(VolumeManifest, Mem)>, forks: u32, count: [u64; 16] }
impl Fz {
    fn range(&mut self, max: u64) -> (usize, u64, u64) {
        let a = self.r.gen_range(0..2);
        let len = if self.r.gen_bool(0.3) { self.r.gen_range(1..5) * B } else { self.r.gen_range(1..=max / 512) * 512 };
        let mut at = self.r.gen_range(0..=(AREA as u64 - len) / 512) * 512;
        if self.r.gen_bool(0.5) { at -= at % B; }
        (a, at, len)
    }
    async fn io(&mut self) {
        match self.r.gen_range(0..10) {
            0..=3 => {
                let (a, at, len) = self.range(300 * 1024);
                self.n += 1;
                let mut b = vec![0u8; len as usize];
                for (k, s) in b.chunks_mut(512).enumerate() { sector(s, k as u64, self.n as u32); }
                let fua = self.r.gen_bool(0.05);
                self.l.h.write(AREAS[a] * B + at, &b, fua).await.unwrap();
                self.m[a][at as usize..(at + len) as usize].copy_from_slice(&b); self.count[0] += 1;
            }
            4..=6 => {
                let (a, at, len) = self.range(1 << 20);
                self.l.h.trim(AREAS[a] * B + at, len as u32, false).await.unwrap();
                let (f, z) = (at.div_ceil(B) * B, (at + len) / B * B);
                if f < z { self.m[a][f as usize..z as usize].fill(0); self.count[1] += 1 } else { self.count[2] += 1 }
            }
            7 => { let (a, at, len) = self.range(200 * 1024); self.l.h.write_zeroes(AREAS[a] * B + at, len as u32, false).await.unwrap(); self.m[a][at as usize..(at + len) as usize].fill(0); self.count[3] += 1 }
            _ => { let (a, at, len) = self.range(400 * 1024); let g = self.l.h.read(AREAS[a] * B + at, len as u32).await.unwrap(); assert!(g[..] == self.m[a][at as usize..(at + len) as usize], "read"); self.count[4] += 1 }
        }
    }
    async fn check(l: &Lab, m: &Mem, what: &str) {
        for a in 0..2 { let g = l.h.read(AREAS[a] * B, AREA as u32).await.unwrap(); assert!(g[..] == m[a][..], "{what}: area {a} differs at {:?}", g.iter().zip(&m[a]).position(|(x, y)| x != y).map(|p| (p / B as usize, p % B as usize))); }
    }
    fn settled(&self) {
        let live = self.m.iter().flat_map(|a| a.chunks(B as usize)).filter(|b| b.iter().any(|&x| x != 0)).count() as u64;
        assert_eq!(self.l.stored(), live * B, "stored bytes are the blocks with data");
    }
    async fn crash(&mut self) {
        let name = self.l.name.clone();
        let vm = VolumeManifest::new(DEV, B as u32);
        let gone = Lab { ..std::mem::replace(&mut self.l, Lab::open(TempDir::new().unwrap().path(), &format!("tmp{}", self.r.r#gen::<u64>()), &store(), vm.clone(), self.p.clone(), Open::Fresh).await) };
        drop(gone);
        self.l = Lab::open(self.dir.path(), &name, &self.st, vm, self.p.clone(), Open::Recover).await;
        Self::check(&self.l, &self.m, "after a crash").await; self.count[5] += 1;
    }
}
static AT: parking_lot::Mutex<std::collections::BTreeMap<u64, (String, u128)>> = parking_lot::Mutex::new(std::collections::BTreeMap::new());
async fn fuzz(seed: u64, ops: usize, p: Arc<PackIndexCache>) -> [u64; 16] {
    let begun = Instant::now();
    let (dir, st) = (TempDir::new().unwrap(), store());
    let name = format!("f{seed}");
    let l = Lab::open(dir.path(), &name, &st, VolumeManifest::new(DEV, B as u32), p.clone(), Open::Fresh).await;
    let mut z = Fz { l, m: [vec![0; AREA], vec![0; AREA]], dir, st, p, r: StdRng::seed_from_u64(seed), n: 0, keep: vec![], forks: 0, count: [0; 16] };
    for op in 0..ops {
        let pick = z.r.gen_range(0..100);
        AT.lock().insert(seed, (format!("op {op} pick {pick} {:?}", z.count), begun.elapsed().as_millis()));
        match pick {
            0..=79 => z.io().await,
            80..=84 => { z.l.c.flush_to_s3(&z.l.cs, &z.l.pic, &z.l.vm).await.unwrap(); z.settled(); z.count[6] += 1; if z.r.gen_bool(0.5) { z.l.compact(2, 0.3).await; z.settled(); z.count[7] += 1; } }
            85..=92 => {
                // a pass held at one step while the guest goes on; then it ends, or the node dies in it
                let step = [FlushStep::BeforeRotation, FlushStep::AfterRotation, FlushStep::AfterCompute, FlushStep::BeforeEvict, FlushStep::AfterEvict][z.r.gen_range(0..5)];
                let (sp, mut ev, go) = FlushSyncPoints::new();
                z.l.c.set_flush_sync(Arc::new(sp)); // every step waits: let the ones before `step` go; a dropped `go` opens the rest
                let (c, cs, pic, vm) = (z.l.c.clone(), z.l.cs.clone(), z.l.pic.clone(), z.l.vm.clone());
                let mut t = tokio::spawn(async move { c.flush_to_s3(&cs, &pic, &vm).await.map(|_| ()) });
                let held = loop { tokio::select! { e = ev.recv() => match e { Some(e) if e.step == step => break true, Some(_) => go.send(()).unwrap(), None => {} }, r = &mut t => { r.unwrap().unwrap(); break false } } };
                if held {
                    AT.lock().insert(seed, (format!("op {op} held at {step:?} {:?}", z.count), begun.elapsed().as_millis()));
                    for _ in 0..z.r.gen_range(0..8) { z.io().await; }
                    if z.r.gen_bool(0.35) { t.abort(); let _ = t.await; drop(go); z.crash().await; z.count[8] += 1; }
                    else { drop(go); t.await.unwrap().unwrap(); z.count[9] += 1; }
                }
            }
            93..=94 => z.crash().await,
            95..=96 => { let packs = z.l.vm.read().all_pack_ids(); for (_, k) in packs { if z.r.gen_bool(0.7) { z.p.remove(k); } } z.count[10] += 1; }
            97..=98 => { z.l.c.snapshot(&z.l.cs, &z.l.pic, &z.l.vm).await.unwrap(); let vm = z.l.vm.read().clone(); z.keep.push((vm, z.m.clone())); z.count[11] += 1; }
            _ => if let Some((vm, m)) = z.keep.last().cloned() {
                // go on as a fork of a snapshot; the volume it leaves is checked as another node would read it
                z.l.c.flush_to_s3(&z.l.cs, &z.l.pic, &z.l.vm).await.unwrap(); let left = (z.l.vm.read().clone(), z.m.clone()); z.keep.push(left);
                z.forks += 1; let d = TempDir::new().unwrap();
                z.l = Lab::open(d.path(), &format!("f{seed}-{}", z.forks), &z.st, vm, z.p.clone(), Open::Fresh).await; z.dir = d; z.m = m; z.count[12] += 1;
            },
        }
    }
    Fz::check(&z.l, &z.m, "the end").await;
    z.l.c.flush_to_s3(&z.l.cs, &z.l.pic, &z.l.vm).await.unwrap(); z.settled();
    let last = z.l.vm.read().clone(); z.keep.push((last, z.m.clone()));
    for (k, (vm, m)) in z.keep.iter().enumerate() {
        let d = TempDir::new().unwrap();
        let c = Lab::open(d.path(), &format!("f{seed}-cold{k}"), &z.st, vm.clone(), z.p.clone(), Open::Fresh).await;
        Fz::check(&c, m, "a snapshot or the end, on another node").await;
    }
    z.count
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn model() {
    let _ = tracing_subscriber::fmt().with_env_filter(std::env::var("LAB_LOG").unwrap_or("error".into())).with_ansi(false).try_init();
    DROP_EMPTY.store(true, Relaxed);
    let i = TempDir::new().unwrap(); let p = pic(&i).await;
    let (secs, first): (u64, u64) = (std::env::var("LAB_SECS").unwrap_or("60".into()).parse().unwrap(), std::env::var("LAB_SEED").unwrap_or("1".into()).parse().unwrap());
    let (t0, mut sum, mut seed) = (Instant::now(), [0u64; 16], first);
    while t0.elapsed().as_secs() < secs {
        let hs: Vec<_> = (0..4).map(|k| { let p = p.clone(); (seed + k, tokio::spawn(async move { tokio::time::timeout(Duration::from_secs(120), fuzz(seed + k, 300, p)).await.unwrap_or_else(|_| panic!("stuck: {:?}", AT.lock().get(&(seed + k)))) })) }).collect();
        for (s, h) in hs { match h.await { Ok(c) => for (a, b) in sum.iter_mut().zip(c) { *a += b }, Err(e) => panic!("MODEL seed {s}: {e}") } }
        seed += 4;
    }
    println!("MODEL seeds={} writes={} trims-whole={} trims-partial={} zeroes={} reads={} crashes={} flushes={} compactions={} crash-in-pass={} ops-in-pass={} index-losses={} snapshots={} forks={}", seed - first, sum[0], sum[1], sum[2], sum[3], sum[4], sum[5], sum[6], sum[7], sum[8], sum[9], sum[10], sum[11], sum[12]);
}

/// A trim and a write of the same block at once, beside flushes: each written sector is the write's or zeros, and what the volume then
/// reads is what another node reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn race() {
    DROP_EMPTY.store(true, Relaxed);
    let (i, d, st) = (TempDir::new().unwrap(), TempDir::new().unwrap(), store());
    let p = pic(&i).await;
    let l = Arc::new(Lab::open(d.path(), "r", &st, VolumeManifest::new(DEV, B as u32), p.clone(), Open::Fresh).await);
    let mut r = StdRng::seed_from_u64(7);
    let (mut both_lost, mut old_left, mut write_won, mut trim_won) = (0, 0, 0, 0);
    for it in 0..4000u32 {
        let b = u64::from(it % 8);
        let mut old = vec![0u8; B as usize]; for k in 0..256 { sector(&mut old[k * 512..(k + 1) * 512], k as u64, 2 * it + 1); }
        l.h.write(b * B, &old, false).await.unwrap();
        if r.gen_bool(0.6) { l.c.flush_to_s3(&l.cs, &l.pic, &l.vm).await.unwrap(); }
        let (at, len) = if r.gen_bool(0.3) { (0, 256) } else { let a = r.gen_range(0..250usize); (a, r.gen_range(1..=256 - a)) };
        let mut new = vec![0u8; len * 512]; for k in 0..len { sector(&mut new[k * 512..(k + 1) * 512], k as u64, 2 * it + 2); }
        let (l1, l2, l3, n2) = (l.clone(), l.clone(), l.clone(), new.clone());
        let fl = r.gen_bool(0.5);
        let (a, w, f) = tokio::join!(tokio::spawn(async move { l1.h.trim(b * B, B as u32, false).await }), tokio::spawn(async move { l2.h.write(b * B + at as u64 * 512, &n2, false).await }),
            tokio::spawn(async move { if fl { l3.c.flush_to_s3(&l3.cs, &l3.pic, &l3.vm).await.map(|_| ()) } else { Ok(()) } }));
        a.unwrap().unwrap(); w.unwrap().unwrap(); f.unwrap().unwrap();
        let got = l.h.read(b * B, B as u32).await.unwrap();
        let (mut wr, mut ol) = (0, 0);
        for k in 0..256 {
            let s = &got[k * 512..(k + 1) * 512]; let zero = s.iter().all(|&x| x == 0);
            if (at..at + len).contains(&k) { if s == &new[(k - at) * 512..(k - at + 1) * 512] { wr += 1 } else { assert!(zero, "it {it}: sector {k} is neither the write nor zeros") } }
            else if !zero { assert!(s == &old[k * 512..(k + 1) * 512], "it {it}: sector {k} is torn"); ol += 1 }
        }
        if ol > 0 { old_left += 1 } else if wr == len { write_won += 1 } else if wr == 0 { trim_won += 1 } else { both_lost += 1 }
        if it % 50 == 49 {
            l.c.flush_to_s3(&l.cs, &l.pic, &l.vm).await.unwrap(); l.compact(2, 0.3).await;
            let vm = l.vm.read().clone(); let d2 = TempDir::new().unwrap();
            let c = Lab::open(d2.path(), &format!("rc{it}"), &st, vm, p.clone(), Open::Fresh).await;
            for b in 0..8 { assert!(c.h.read(b * B, B as u32).await.unwrap() == l.h.read(b * B, B as u32).await.unwrap(), "it {it}: another node reads block {b} otherwise"); }
        }
    }
    println!("RACE 4000 rounds: the write last {write_won}, the trim last {trim_won}, the write torn by the trim {both_lost}, old bytes beside the write {old_left}");
}

/// Eight guests' worth of tasks, each alone on its blocks, beside passes and compactions without pause; two more share blocks half and half.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stress() {
    DROP_EMPTY.store(true, Relaxed);
    let (i, d, st) = (TempDir::new().unwrap(), TempDir::new().unwrap(), store());
    let p = pic(&i).await;
    let l = Arc::new(Lab::open(d.path(), "s", &st, VolumeManifest::new(DEV, B as u32), p.clone(), Open::Fresh).await);
    let secs: u64 = std::env::var("LAB_SECS").unwrap_or("60".into()).parse().unwrap();
    let end = Instant::now() + Duration::from_secs(secs);
    let fl = { let l = l.clone(); tokio::spawn(async move { let mut n = 0; while Instant::now() < end { l.c.flush_to_s3(&l.cs, &l.pic, &l.vm).await.unwrap(); l.compact(2, 0.3).await; n += 1; tokio::time::sleep(Duration::from_millis(n % 5)).await; } n }) };
    let mut ts = vec![];
    for g in 0..10u64 {
        let l = l.clone();
        ts.push(tokio::spawn(async move {
            // 0..8 own four whole blocks each (across the chunk boundary); 8 and 9 own the two halves of the same four blocks
            let (first, own) = if g < 8 { (1008 + g * 4, 0..4 * 256usize) } else { (100, 0..4 * 256) };
            let mine = |s: usize| g < 8 || (s % 256 < 128) == (g == 8);
            let (mut m, mut r, mut n, mut ver) = (vec![0u32; own.end], StdRng::seed_from_u64(g), 0u64, 0u32);
            while Instant::now() < end {
                let (mut a, mut z) = (r.gen_range(0..own.end), 0); z = z.max(a + r.gen_range(1..=400)).min(own.end);
                if g >= 8 { a = a / 256 * 256 + if g == 8 { 0 } else { 128 } + a % 128; z = z.min(a / 128 * 128 + 128).max(a + 1); }
                else if r.gen_bool(0.4) { a = a / 256 * 256; z = (a + 256 * r.gen_range(1..=3)).min(own.end); }
                match r.gen_range(0..4) {
                    0 | 1 => { ver += 1; let mut b = vec![0u8; (z - a) * 512]; for s in a..z { sector(&mut b[(s - a) * 512..(s - a + 1) * 512], s as u64 + g * 7919, ver); m[s] = ver; } l.h.write(first * B + a as u64 * 512, &b, false).await.unwrap(); }
                    2 => { l.h.trim(first * B + a as u64 * 512, ((z - a) * 512) as u32, false).await.unwrap(); for b in a.div_ceil(256)..z / 256 { m[b * 256..(b + 1) * 256].fill(0); } }
                    _ => { let got = l.h.read(first * B + a as u64 * 512, ((z - a) * 512) as u32).await.unwrap(); let mut w = [0u8; 512]; for s in a..z { assert!(mine(s)); sector(&mut w, s as u64 + g * 7919, m[s]); assert!(got[(s - a) * 512..(s - a + 1) * 512] == w, "guest {g} sector {s} version {}", m[s]); } }
                }
                n += 1;
            }
            n
        }));
    }
    let mut n = 0; for t in ts { n += t.await.unwrap(); }
    println!("STRESS {secs}s: {n} guest requests, {} passes, no wrong byte", fl.await.unwrap());
    // snapshots beside trims: blocks 0..16 are freed one after the other; a snapshot holds the freed ones of some prefix
    let mut mid = 0;
    for round in 0..150u32 {
        let mut b0 = vec![0u8; B as usize]; for k in 0..256 { sector(&mut b0[k * 512..(k + 1) * 512], k as u64, round + 1); }
        for b in 0..16 { l.h.write(b * B, &b0, false).await.unwrap(); }
        if round % 2 == 0 { l.c.flush_to_s3(&l.cs, &l.pic, &l.vm).await.unwrap(); }
        let l1 = l.clone();
        let t = tokio::spawn(async move { for b in 0..16 { l1.h.trim(b * B, B as u32, false).await.unwrap(); tokio::time::sleep(Duration::from_millis(1)).await } });
        tokio::time::sleep(Duration::from_micros(u64::from(round % 25) * 1000)).await;
        l.c.snapshot(&l.cs, &l.pic, &l.vm).await.unwrap();
        let vm = l.vm.read().clone(); t.await.unwrap();
        let d2 = TempDir::new().unwrap(); let c = Lab::open(d2.path(), &format!("sn{round}"), &st, vm, p.clone(), Open::Fresh).await;
        let mut freed = Vec::new();
        for b in 0..16 { let g = c.h.read(b * B, B as u32).await.unwrap(); if g.iter().all(|&x| x == 0) { freed.push(true) } else { assert!(g[..] == b0[..]); freed.push(false) } }
        let k = freed.iter().take_while(|&&x| x).count(); assert!(freed[k..].iter().all(|&x| !x), "round {round}: not a prefix {freed:?}");
        if k > 0 && k < 16 { mid += 1; }
    }
    println!("STRESS snapshots beside trims: 150, each a prefix; {mid} cut in the middle");
}
