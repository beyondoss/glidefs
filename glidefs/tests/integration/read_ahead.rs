//! The read-ahead of a cold miss over a link that carries a window slowly (`block/read_window.rs`).

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, Result,
};
use tempfile::TempDir;

use glidefs::block::bounded_store::BoundedStore;

use super::BLOCK_SIZE;

const BLOCKS: usize = 8;

/// A store whose every reply longer than a block comes a block's bytes at a time, `pace` ms apart. After `breaks_after` pieces such a reply
/// ends in an error.
#[derive(Debug)]
struct Trickle {
    inner: InMemory,
    pace: AtomicU64,
    breaks_after: AtomicUsize,
    windows: AtomicUsize,
    single: AtomicUsize,
}

impl std::fmt::Display for Trickle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Trickle")
    }
}

#[async_trait]
impl ObjectStore for Trickle {
    async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(&self, l: &Path, o: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
        let Some(GetRange::Bounded(Range { start, end })) = o.range else { return self.inner.get_opts(l, o).await };
        let mut reply = self.inner.get_opts(l, o).await?;
        if end - start <= BLOCK_SIZE as u64 * 3 / 2 {
            self.single.fetch_add(1, Ordering::SeqCst);
            return Ok(reply);
        }
        self.windows.fetch_add(1, Ordering::SeqCst);
        let GetResultPayload::Stream(body) = reply.payload else { panic!("a reply in memory") };
        let whole: Vec<Bytes> = body.map(|b| b.unwrap()).collect().await;
        let whole = Bytes::from(whole.concat());
        let pace = Duration::from_millis(self.pace.load(Ordering::SeqCst));
        let breaks_after = self.breaks_after.load(Ordering::SeqCst);
        let pieces: Vec<Bytes> = (0..whole.len()).step_by(BLOCK_SIZE).map(|at| whole.slice(at..whole.len().min(at + BLOCK_SIZE))).collect();
        reply.payload = GetResultPayload::Stream(
            futures::stream::iter(pieces.into_iter().enumerate())
                .then(move |(n, piece)| async move {
                    tokio::time::sleep(pace).await;
                    if n < breaks_after { Ok(piece) } else { Err(object_store::Error::Generic { store: "trickle", source: "broken off".into() }) }
                })
                .boxed(),
        );
        Ok(reply)
    }
    async fn delete(&self, l: &Path) -> Result<()> {
        self.inner.delete(l).await
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy(&self, a: &Path, b: &Path) -> Result<()> {
        self.inner.copy(a, b).await
    }
    async fn copy_if_not_exists(&self, a: &Path, b: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(a, b).await
    }
}

/// Bytes that do not compress, so a block is as long in the pack as in the volume.
fn block(n: usize) -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ (n as u64 + 1);
    let mut out = Vec::with_capacity(BLOCK_SIZE);
    while out.len() < BLOCK_SIZE {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(BLOCK_SIZE);
    out
}

/// A volume of [`BLOCKS`] blocks in one pack, read cold over `Trickle`.
struct Cold {
    store: Arc<Trickle>,
    read: Box<dyn Fn(usize) -> futures::future::BoxFuture<'static, Vec<u8>> + Send + Sync>,
    _dirs: (TempDir, TempDir),
}

async fn cold(name: &'static str, pace: u64, breaks_after: usize) -> Cold {
    let store = Arc::new(Trickle {
        inner: InMemory::new(),
        pace: AtomicU64::new(pace),
        breaks_after: AtomicUsize::new(breaks_after),
        windows: AtomicUsize::new(0),
        single: AtomicUsize::new(0),
    });
    // As the daemon wraps it.
    let s3: Arc<dyn ObjectStore> = Arc::new(BoundedStore::new(Arc::clone(&store) as Arc<dyn ObjectStore>));
    let dirs = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let (cache, cs, pic, vm, _, _) = super::create_test_cache(&dirs.0, name, Arc::clone(&s3)).await;
    for n in 0..BLOCKS {
        cache.write((n * BLOCK_SIZE) as u64, &block(n)).unwrap();
    }
    cache.flush_to_s3(&cs, &pic, &vm).await.unwrap();
    let manifest = vm.read().serialize().unwrap();
    cs.seed_manifest(name, manifest).await.unwrap();
    let (cache, cs, pic, vm, clean, metrics) = super::create_cold_reader(&dirs.1, name, s3).await;
    let cs = Arc::new(cs);
    let read = move |n: usize| -> futures::future::BoxFuture<'static, Vec<u8>> {
        let (cache, cs, pic, vm, clean, metrics) = (cache.clone(), cs.clone(), pic.clone(), vm.clone(), clean.clone(), metrics.clone());
        Box::pin(async move { cache.read((n * BLOCK_SIZE) as u64, BLOCK_SIZE, &clean, &pic, &vm, &cs, &metrics).await.unwrap().to_vec() })
    };
    // The first read brings in the pack's index as well: a miss with no index is asked for by itself.
    store.single.store(0, Ordering::SeqCst);
    store.windows.store(0, Ordering::SeqCst);
    Cold { store, read: Box::new(read), _dirs: dirs }
}

impl Cold {
    fn asked(&self) -> (usize, usize) {
        (self.store.windows.load(Ordering::SeqCst), self.store.single.load(Ordering::SeqCst))
    }
}

/// The window takes 1.6 s; its first block is there after 0.2 s, and a read of a later one joins it.
#[tokio::test]
async fn a_read_waits_for_its_own_block_and_not_for_the_window() {
    let v = cold("read-ahead-own", 200, usize::MAX).await;
    let started = Instant::now();
    assert_eq!((v.read)(0).await, block(0));
    assert!(started.elapsed() < Duration::from_millis(900), "the first block was held back: {:?}", started.elapsed());
    let (third, fourth, again) = tokio::join!((v.read)(2), (v.read)(3), (v.read)(3));
    assert!(third == block(2) && fourth == block(3) && again == block(3));
    assert_eq!(v.asked(), (1, 0), "every read is served by the one window");
}

/// A piece every 3 s: the window's bytes for the last block are 24 s away.
#[tokio::test]
async fn a_read_asks_for_its_own_block_when_the_link_cannot_carry_the_window() {
    let v = cold("read-ahead-slow", 3_000, usize::MAX).await;
    let started = Instant::now();
    assert_eq!((v.read)(0).await, block(0));
    assert_eq!(v.asked(), (1, 1));
    // The window has shown what the link carries: nobody waits for it again, and no other opens.
    let lost_patience = Instant::now();
    for n in (1..BLOCKS).rev() {
        assert_eq!((v.read)(n).await, block(n));
    }
    assert!(lost_patience.elapsed() < Duration::from_millis(900), "waited for a slow window again: {:?}", lost_patience.elapsed());
    assert!(started.elapsed() < Duration::from_secs(4), "{:?}", started.elapsed());
    assert_eq!(v.asked(), (1, BLOCKS));
}

/// The download breaks off after two blocks and a part of the third: what waits for a later one asks for it by itself.
#[tokio::test]
async fn a_read_survives_a_window_that_breaks_off() {
    let v = cold("read-ahead-broken", 50, 3).await;
    let (first, fifth) = tokio::join!((v.read)(0), async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        (v.read)(4).await
    });
    assert!(first == block(0) && fifth == block(4));
    assert_eq!(v.asked(), (1, 1));
    assert_eq!((v.read)(1).await, block(1));
    assert_eq!(v.asked(), (1, 1), "what arrived before it broke off is cached");
}
