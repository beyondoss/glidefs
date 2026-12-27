//! Freed space, end to end over one node's real parts (handler, write cache, flush, compaction, head) and a store in memory: what a trim
//! empties and keeps, what the manifest names afterwards, and that every byte reads as in a plain copy of the volume, through flushes held at
//! each of their steps, compactions, process deaths, power losses, snapshots, forks and lost pack indexes.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult};
use rand::{Rng, SeedableRng, rngs::StdRng};
use tempfile::TempDir;

use super::cache::{BlockCache, SimpleBlockCache};
use super::content_store::ContentStore;
use super::handler::BlockHandler;
use super::metrics::ExportMetrics;
use super::pack_index_cache::PackIndexCache;
use super::state::Active;
use super::volume_manifest::VolumeManifest;
use super::write_cache::compact::{compact_chunk, compact_if_needed};
use super::write_cache::{FlushStep, FlushSyncPoints, WriteCache, WriteCacheConfig};

const B: u64 = 128 * 1024;
const SECTORS: usize = 256;
/// Two chunks: 1,024 blocks and 64.
const DEVICE: u64 = 1088 * B;

/// A store that counts what it is asked.
#[derive(Debug, Default)]
struct Store {
    inner: InMemory,
    asked: AtomicU64,
    packs_put: AtomicU64,
    /// Written by a test that holds back every answer to a read.
    reads: tokio::sync::RwLock<()>,
    /// Reads asked and not answered.
    reading: AtomicU64,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "counting store")
    }
}

fn is_pack(p: &Path) -> bool {
    p.parts().any(|x| x.as_ref() == "p" || x.as_ref() == "chunks")
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(&self, at: &Path, body: PutPayload, o: PutOptions) -> StoreResult<PutResult> {
        self.asked.fetch_add(1, Relaxed);
        self.packs_put.fetch_add(u64::from(is_pack(at)), Relaxed);
        self.inner.put_opts(at, body, o).await
    }
    async fn put_multipart_opts(&self, at: &Path, o: PutMultipartOptions) -> StoreResult<Box<dyn MultipartUpload>> {
        self.asked.fetch_add(1, Relaxed);
        self.packs_put.fetch_add(u64::from(is_pack(at)), Relaxed);
        self.inner.put_multipart_opts(at, o).await
    }
    async fn get_opts(&self, at: &Path, o: GetOptions) -> StoreResult<GetResult> {
        self.asked.fetch_add(1, Relaxed);
        self.reading.fetch_add(1, Relaxed);
        let _answered = self.reads.read().await;
        self.reading.fetch_sub(1, Relaxed);
        self.inner.get_opts(at, o).await
    }
    async fn delete(&self, at: &Path) -> StoreResult<()> {
        self.asked.fetch_add(1, Relaxed);
        self.inner.delete(at).await
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.asked.fetch_add(1, Relaxed);
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> StoreResult<ListResult> {
        self.asked.fetch_add(1, Relaxed);
        self.inner.list_with_delimiter(p).await
    }
    async fn copy(&self, a: &Path, b: &Path) -> StoreResult<()> {
        self.inner.copy(a, b).await
    }
    async fn copy_if_not_exists(&self, a: &Path, b: &Path) -> StoreResult<()> {
        self.inner.copy_if_not_exists(a, b).await
    }
}

/// One attached volume.
struct Node {
    h: Arc<BlockHandler>,
    cache: Arc<WriteCache<Active>>,
    cs: Arc<ContentStore>,
    indexes: Arc<PackIndexCache>,
    vm: Arc<parking_lot::RwLock<VolumeManifest>>,
    clean: Arc<dyn BlockCache>,
}

impl Node {
    fn config(dir: &TempDir, name: &str) -> WriteCacheConfig {
        WriteCacheConfig { cache_dir: dir.path().to_path_buf(), device_name: name.into(), device_size: DEVICE, block_size: B as usize }
    }

    /// Open the volume over whatever `dir` holds of it. One the store does not know starts from `from` (blank, or a snapshot's manifest).
    async fn open(dir: &TempDir, name: &str, store: &Arc<Store>, from: VolumeManifest, indexes: &Arc<PackIndexCache>) -> Node {
        let config = Self::config(dir, name);
        let known = config.data_path().exists();
        let began = Instant::now();
        let cache = loop {
            let opened = if known {
                match WriteCache::open(config.clone()) {
                    Ok(c) => c.finish_recovery().await,
                    Err(e) => Err(e),
                }
            } else {
                WriteCache::open_fresh_active(config.clone())
            };
            match opened {
                Ok(c) => break Arc::new(c),
                // A task of the node that died still holds its files.
                Err(e) => assert!(began.elapsed() < Duration::from_secs(5), "open {name}: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let cs = Arc::new(ContentStore::new_for_test(Arc::clone(store) as Arc<dyn ObjectStore>, "test"));
        let heads = cs.heads().unwrap();
        let (vm, head) = match heads.read(name).await.unwrap() {
            Some(r) => (VolumeManifest::deserialize(&r.body.manifest).unwrap(), heads.attach(name, 0).await.unwrap()),
            None => {
                let body = from.serialize().unwrap().into();
                match heads.create_unheld(name, 0, crate::head::HeadLife::Live, Bytes::from_static(b"{}"), body).await.unwrap() {
                    crate::head::Created::Created(h, _) => (from, h),
                    _ => panic!("{name}: the head exists"),
                }
            }
        };
        cache.set_head(Arc::new(head)).await;
        let vm = Arc::new(parking_lot::RwLock::new(vm));
        let clean: Arc<dyn BlockCache> = Arc::new(SimpleBlockCache::new(64 << 20));
        let h = Arc::new(BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&cs),
            Arc::clone(&clean),
            Arc::clone(indexes),
            Arc::clone(&vm),
            DEVICE,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(tokio::sync::Notify::new()),
            1024,
            None,
        ));
        Node { h, cache, cs, indexes: Arc::clone(indexes), vm, clean }
    }

    async fn upload(&self) {
        self.cache.flush_to_s3(&self.cs, &self.indexes, &self.vm).await.unwrap();
    }

    /// What the flush scheduler does after a pass that uploaded.
    async fn compact(&self, packs: usize, dead: f32) -> usize {
        let done = compact_if_needed(packs, dead, 0, &HashMap::new(), &self.cs, &self.indexes, &self.vm, &self.clean, &|cid| self.cache.name_pack(cid)).await.unwrap();
        if !done.is_empty() {
            self.cache.sync_manifest(&self.cs, &self.vm).await.unwrap();
        }
        done.len()
    }

    fn stored_blocks(&self) -> u64 {
        self.vm.read().stored_bytes().unwrap() / B
    }

    /// The figure the API answers, in blocks.
    async fn held(&self) -> u64 {
        crate::block::live_count::held_bytes_exact(&self.cache, &self.vm, &self.cs, &self.indexes).await.unwrap() / B
    }

    fn packs(&self) -> usize {
        self.vm.read().all_pack_ids().len()
    }

    async fn block(&self, b: u64) -> Bytes {
        self.h.read(b * B, B as u32).await.unwrap()
    }

    async fn trim(&self, blocks: Range<u64>) {
        self.h.trim(blocks.start * B, ((blocks.end - blocks.start) * B) as u32, false).await.unwrap();
    }
}

fn blank() -> VolumeManifest {
    VolumeManifest::new(DEVICE, B as u32)
}

struct World {
    dir: TempDir,
    store: Arc<Store>,
    indexes: Arc<PackIndexCache>,
    _index_dir: TempDir,
}

impl World {
    async fn new() -> World {
        let index_dir = TempDir::new().unwrap();
        let indexes = Arc::new(PackIndexCache::open(index_dir.path()).await.unwrap());
        World { dir: TempDir::new().unwrap(), store: Arc::default(), indexes, _index_dir: index_dir }
    }
    async fn open(&self) -> Node {
        Node::open(&self.dir, "v", &self.store, blank(), &self.indexes).await
    }
    /// The volume on a node that holds nothing of it, its pack indexes included. The node that had it is gone.
    async fn elsewhere(&self) -> (Node, [TempDir; 2]) {
        let (dir, index_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let indexes = Arc::new(PackIndexCache::open(index_dir.path()).await.unwrap());
        (Node::open(&dir, "v", &self.store, blank(), &indexes).await, [dir, index_dir])
    }
}

/// The next open is another boot's: it trusts what a FLUSH covered and no more.
fn lose_power(dir: &TempDir, name: &str) {
    std::fs::remove_file(Node::config(dir, name).boot_path()).unwrap();
}

/// 512 bytes that name their sector and version, never zero.
fn sector(out: &mut [u8], at: u64, version: u32) {
    let mut x = at.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (u64::from(version) << 32 | 0x5bd1);
    for word in out[..64].chunks_mut(8) {
        x = (x ^ x >> 30).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x ^= x >> 27;
        word.copy_from_slice(&(x | 1).to_le_bytes());
    }
    out[64..].fill(0x5a);
}

fn sectors(from: u64, n: usize, version: u32) -> Vec<u8> {
    let mut out = vec![0; n * 512];
    for (k, s) in out.chunks_mut(512).enumerate() {
        sector(s, from + k as u64, version);
    }
    out
}

fn data(b: u64, version: u32) -> Vec<u8> {
    sectors(b * SECTORS as u64, SECTORS, version)
}

fn is_empty(b: &[u8]) -> bool {
    b.iter().all(|x| *x == 0)
}

/// The room the volume's data file takes on the disk.
fn room(dir: &TempDir) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(Node::config(dir, "v").data_path()).unwrap().blocks() * 512
}

/// Red under `mut_trim_rounds_outward`.
#[tokio::test]
async fn a_trim_empties_whole_blocks_and_keeps_every_other_byte() {
    for uploaded in [false, true] {
        let w = World::new().await;
        let node = w.open().await;
        for b in 0..5 {
            node.h.write(b * B, &data(b, 1), false).await.unwrap();
        }
        if uploaded {
            node.upload().await;
        }
        // The last sector of block 0 to the first of block 4: 1, 2 and 3 are whole.
        node.h.trim(B - 512, (3 * B + 1024) as u32, false).await.unwrap();
        // Less than a block, inside one, to the end of one, and across a boundary.
        for (at, len) in [(4 * B + 512, 512), (5 * B - 512, 512), (B - 512, 1024), (0, 0)] {
            node.h.trim(at, len, false).await.unwrap();
        }
        for b in 0..5 {
            let got = node.block(b).await;
            assert!(if (1..4).contains(&b) { is_empty(&got) } else { got[..] == data(b, 1)[..] }, "block {b}, uploaded: {uploaded}");
        }
        node.upload().await;
        assert_eq!(node.stored_blocks(), 2);
    }
}

/// A node with none of the volume's pack indexes empties every block a pack may name, and asks the store nothing; the flush then settles which
/// ones held data. Red under `mut_trim_skips_an_unknown_index`.
#[tokio::test]
async fn a_trim_asks_the_store_for_nothing() {
    let w = World::new().await;
    let node = w.open().await;
    for b in 0..20 {
        node.h.write(b * B, &data(b, 1), false).await.unwrap();
    }
    node.upload().await;
    drop(node);
    let (cold, _dirs) = w.elsewhere().await;
    let before = w.store.asked.load(Relaxed);
    cold.h.trim(5 * B + 512, (1000 * B) as u32, false).await.unwrap();
    // The second chunk has no pack: nothing there is made dirty.
    cold.trim(1024..1088).await;
    assert_eq!(w.store.asked.load(Relaxed), before, "a trim asked the store");
    assert_eq!(cold.cache.dirty_block_count(), 999);
    for b in 0..20 {
        let got = cold.block(b).await;
        assert!(if b < 6 { got[..] == data(b, 1)[..] } else { is_empty(&got) }, "block {b}");
    }
    cold.upload().await;
    assert_eq!(cold.stored_blocks(), 6);
    // Every index is in memory now, and every other block known to be empty.
    cold.trim(0..1024).await;
    assert_eq!(cold.cache.dirty_block_count(), 6);
}

/// A trim that waits for a block being filled from the store holds up nothing but that block's piece: it has emptied the blocks before it, and they
/// take writes.
#[tokio::test]
async fn a_trim_behind_a_store_read_holds_up_no_other_write() {
    const COLD: u64 = 1000;
    let w = World::new().await;
    let node = w.open().await;
    for b in [0, 500, 990, COLD, 1023] {
        node.h.write(b * B, &data(b, 1), false).await.unwrap();
    }
    node.upload().await;
    drop(node);
    let (cold, _dirs) = w.elsewhere().await;
    let soon = Duration::from_secs(5);

    let answers = w.store.reads.write().await;
    let h = Arc::clone(&cold.h);
    let filling = tokio::spawn(async move { h.write(COLD * B + 512, &sectors(COLD * SECTORS as u64 + 1, 1, 2), false).await });
    tokio::time::timeout(soon, async {
        while w.store.reading.load(Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the write never asked the store for its block");
    let h = Arc::clone(&cold.h);
    let trim = tokio::spawn(async move { h.trim(0, (1024 * B) as u32, false).await });
    tokio::time::timeout(soon, async {
        while !is_empty_here(&cold, 990) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        for b in [0, 1, 500, 990, 1024, 1087] {
            cold.h.write(b * B, &data(b, 3), false).await.unwrap();
        }
    })
    .await
    .expect("blocks far from the one being filled waited for the store");
    assert!(!trim.is_finished() && !filling.is_finished());

    drop(answers);
    filling.await.unwrap().unwrap();
    trim.await.unwrap().unwrap();
    for b in [0, 1, 500, 990, 1024, 1087] {
        assert!(cold.block(b).await[..] == data(b, 3)[..], "block {b}");
    }
    for b in [2, 499, 991, COLD, 1023] {
        assert!(is_empty(&cold.block(b).await), "block {b}");
    }
}

/// Whether the node has emptied a block it held nothing of (asks the store nothing).
fn is_empty_here(node: &Node, b: u64) -> bool {
    node.cache.block_state(b as usize).has_local_data()
}

/// A block is uploaded and leaves the disk between a trim's look at the manifest and its decision: it is emptied all the same, because its local
/// state was read first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trim_empties_a_block_a_flush_evicts_under_it() {
    let w = World::new().await;
    let node = Arc::new(w.open().await);
    node.h.write(0, &data(0, 1), false).await.unwrap();
    let uploads = Arc::clone(&node);
    *node.h.trim_gap_hook.lock() = Some(Box::new(move || {
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(uploads.upload()));
        assert!(!uploads.cache.block_state(0).has_local_data(), "the block has left the disk");
    }));
    node.trim(0..4).await;
    assert!(node.h.trim_gap_hook.lock().is_none());
    assert!(is_empty(&node.block(0).await));
    node.upload().await;
    assert_eq!(node.stored_blocks(), 0);
}

/// The disk refuses the hole: the guest hears of it, its bytes are as they were, and the next trim works.
#[tokio::test]
async fn a_trim_the_disk_refuses_is_an_error() {
    let w = World::new().await;
    let node = w.open().await;
    for b in 0..40 {
        node.h.write(b * B, &data(b, 1), false).await.unwrap();
    }
    node.cache.fail_punches(true);
    assert!(node.h.trim(0, (40 * B) as u32, false).await.is_err());
    assert!(node.h.write_zeroes(0, B as u32, false).await.is_err());
    node.cache.fail_punches(false);
    for b in 0..40 {
        assert!(node.block(b).await[..] == data(b, 1)[..], "block {b}");
    }
    node.trim(0..20).await;
    node.upload().await;
    assert_eq!(node.stored_blocks(), 20);
    for b in 0..40 {
        let got = node.block(b).await;
        assert!(if b < 20 { is_empty(&got) } else { got[..] == data(b, 1)[..] }, "block {b}");
    }
}

/// Red under `mut_trim_skips_a_local_block`: a block only this node's disk holds is emptied.
#[tokio::test]
async fn a_trim_empties_a_block_not_uploaded_yet() {
    let w = World::new().await;
    let node = w.open().await;
    node.h.write(0, &data(0, 1), false).await.unwrap();
    node.trim(0..4).await;
    assert!(is_empty(&node.block(0).await));
    assert_eq!(node.cache.dirty_block_count(), 1, "the blocks never written are left alone");
    node.upload().await;
    assert_eq!((node.stored_blocks(), node.packs()), (0, 0));
}

/// Red under `mut_compaction_empty_chunk_uploads`, `mut_compaction_keeps_zero_entries` and `mut_flush_leaves_an_emptied_block_out`.
#[tokio::test]
async fn an_emptied_chunk_leaves_the_manifest() {
    for zeroes in [false, true] {
        let w = World::new().await;
        let node = w.open().await;
        for b in 0..10 {
            node.h.write(b * B, &data(b, 1), false).await.unwrap();
        }
        node.h.write(1030 * B, &data(1030, 1), false).await.unwrap();
        node.upload().await;
        // Ten written and nine emptied, in two packs: ten of nineteen entries are dead with the zero entries among them.
        if zeroes {
            node.h.write_zeroes(0, (9 * B) as u32, false).await.unwrap();
        } else {
            node.trim(0..9).await;
        }
        node.upload().await;
        assert_eq!((node.stored_blocks(), node.packs()), (2, 3));
        assert_eq!(node.compact(16, 0.5).await, 1);
        assert_eq!((node.stored_blocks(), node.packs()), (2, 2));
        assert!(node.block(9).await[..] == data(9, 1)[..]);
        let entries = {
            let (chunk, pack) = node.vm.read().all_pack_ids().into_iter().find(|(c, _)| *c == 0).unwrap();
            node.cs.get_pack_index(chunk, pack).await.unwrap()
        };
        assert_eq!(entries.iter().map(|e| e.chunk_offset).collect::<Vec<_>>(), [9], "the result names the one block with data");

        node.trim(9..10).await;
        node.upload().await;
        let packs = w.store.packs_put.load(Relaxed);
        assert_eq!(node.compact(16, 0.5).await, 1);
        assert_eq!(w.store.packs_put.load(Relaxed), packs, "an empty chunk uploads nothing");
        assert_eq!((node.stored_blocks(), node.packs()), (1, 1));
        assert!(!node.vm.read().chunks.contains_key(&0));
        assert_eq!(node.compact(16, 0.5).await, 0);
        drop(node);
        let (cold, _dirs) = w.elsewhere().await;
        for b in 0..10 {
            assert!(is_empty(&cold.block(b).await), "block {b}");
        }
        assert!(cold.block(1030).await[..] == data(1030, 1)[..]);
    }
}

/// Data, zeros, data: the compaction keeps the last. Red under `mut_compaction_zero_anywhere_drops`.
#[tokio::test]
async fn a_block_written_after_it_was_freed_survives_the_compaction() {
    let w = World::new().await;
    let node = w.open().await;
    for (b, version) in [(0, 1), (1, 1)] {
        node.h.write(b * B, &data(b, version), false).await.unwrap();
    }
    node.upload().await;
    node.trim(0..2).await;
    node.upload().await;
    node.h.write(0, &data(0, 2), false).await.unwrap();
    node.upload().await;
    assert_eq!(node.compact(2, 0.5).await, 1);
    assert!(node.block(0).await[..] == data(0, 2)[..]);
    assert!(is_empty(&node.block(1).await));
    assert_eq!(node.stored_blocks(), 1);
}

/// A pass that found a block's bytes named already leaves it out; the list it looked at is swapped before the block leaves the disk. Red under
/// `mut_compaction_swap_keeps_an_old_pack`.
#[tokio::test]
async fn a_flush_beside_a_compaction_loses_nothing() {
    let w = World::new().await;
    let node = Arc::new(w.open().await);
    for b in 0..4 {
        node.h.write(b * B, &data(b, 1), false).await.unwrap();
    }
    node.upload().await;
    node.trim(0..3).await;
    node.upload().await;
    // Zeros over zeros and the same bytes over themselves are left out of the pack; block 0 is written again and is in it.
    node.h.write_zeroes(B, B as u32, false).await.unwrap();
    node.h.write(3 * B, &data(3, 1), false).await.unwrap();
    node.h.write(0, &data(0, 2), false).await.unwrap();
    for (step, packs) in [(FlushStep::AfterCompute, 2), (FlushStep::BeforeEvict, 2)] {
        let (points, mut events, go) = FlushSyncPoints::new();
        node.cache.set_flush_sync(Arc::new(points));
        let pass = tokio::spawn({
            let node = Arc::clone(&node);
            async move { node.upload().await }
        });
        while events.recv().await.expect("the pass reaches the step").step != step {
            go.send(()).unwrap();
        }
        // The swap alone: its publish waits for the flush lock the pass holds.
        compact_if_needed(1, 0.5, 0, &HashMap::new(), &node.cs, &node.indexes, &node.vm, &node.clean, &|cid| node.cache.name_pack(cid)).await.unwrap();
        assert!(node.packs() <= packs, "swapped: the packs read are gone");
        drop(go);
        pass.await.unwrap();
        for (b, want) in [(0, data(0, 2)), (1, vec![0; B as usize]), (2, vec![0; B as usize]), (3, data(3, 1))] {
            assert!(node.block(b).await[..] == want[..], "{step:?}: block {b}");
        }
        node.h.write_zeroes(2 * B, B as u32, false).await.unwrap();
        node.h.write(3 * B, &data(3, 1), false).await.unwrap();
    }
    node.upload().await;
    node.cache.sync_manifest(&node.cs, &node.vm).await.unwrap();
    drop(node);
    let (cold, _dirs) = w.elsewhere().await;
    for (b, want) in [(0, data(0, 2)), (1, vec![0; B as usize]), (2, vec![0; B as usize]), (3, data(3, 1))] {
        assert!(cold.block(b).await[..] == want[..], "another node: block {b}");
    }
}

/// A whole pass while a compaction is between the list it read and its swap: the pack it adds stays named, over the compacted one. Red under
/// `mut_compaction_swap_drops_tail`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pack_added_while_a_compaction_runs_stays_named() {
    let w = World::new().await;
    let node = w.open().await;
    for b in 0..4 {
        node.h.write(b * B, &data(b, 1), false).await.unwrap();
    }
    node.upload().await;
    node.trim(0..2).await;
    node.upload().await;
    node.h.write(0, &data(0, 2), false).await.unwrap();
    node.trim(2..3).await;
    // The compaction asks for its pack's name once it has read the packs and before it uploads.
    let name = |cid| {
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(node.upload()));
        node.cache.name_pack(cid)
    };
    let done = compact_if_needed(1, 0.5, 0, &HashMap::new(), &node.cs, &node.indexes, &node.vm, &node.clean, &name).await.unwrap();
    assert_eq!((done.len(), node.packs()), (1, 2), "the compacted pack and the one added since");
    node.cache.sync_manifest(&node.cs, &node.vm).await.unwrap();
    let wanted = [(0, data(0, 2)), (1, vec![0; B as usize]), (2, vec![0; B as usize]), (3, data(3, 1))];
    for (b, want) in &wanted {
        assert!(node.block(*b).await[..] == want[..], "block {b}");
    }
    assert_eq!(node.stored_blocks(), 2);
    drop(node);
    let (cold, _dirs) = w.elsewhere().await;
    for (b, want) in &wanted {
        assert!(cold.block(*b).await[..] == want[..], "another node: block {b}");
    }
}

/// A chunk whose packs hold nothing any more is compacted from a list read before a flush added a pack: the added pack, the only copy of an
/// acknowledged write, stays named.
#[tokio::test]
async fn a_pack_added_to_a_chunk_being_emptied_stays_named() {
    let w = World::new().await;
    let node = w.open().await;
    node.h.write(0, &data(0, 1), false).await.unwrap();
    node.upload().await;
    node.trim(0..1).await;
    node.upload().await;
    let read = node.vm.read().chunk_pack_ids(0).unwrap().to_vec();
    assert_eq!(read.len(), 2);
    node.h.write(B, &data(1, 1), false).await.unwrap();
    node.upload().await;
    let done = compact_chunk(0, &read, 1024, &node.cs, &node.indexes, &node.vm, &node.clean, &|cid| node.cache.name_pack(cid)).await.unwrap();
    assert!(done.new_pack.is_none(), "nothing in the packs read is live");
    node.cache.sync_manifest(&node.cs, &node.vm).await.unwrap();
    assert_eq!((node.packs(), node.stored_blocks()), (1, 1));
    drop(node);
    let (cold, _dirs) = w.elsewhere().await;
    assert!(is_empty(&cold.block(0).await));
    assert!(cold.block(1).await[..] == data(1, 1)[..], "the write made while the chunk was emptied");
}

/// Zeroing and trimming give the disk its room back, and take none. Red under `mut_zeroes_take_room`.
#[tokio::test]
async fn a_zeroed_block_takes_no_room_on_the_disk() {
    let w = World::new().await;
    let node = w.open().await;
    let empty = room(&w.dir);
    node.h.write_zeroes(0, (64 * B) as u32, false).await.unwrap();
    assert_eq!(room(&w.dir), empty, "zeros over nothing");
    for b in 0..64 {
        node.h.write(b * B, &data(b, 1), false).await.unwrap();
    }
    let full = room(&w.dir);
    assert!(full >= empty + 64 * B);
    node.h.write_zeroes(0, (32 * B) as u32, false).await.unwrap();
    assert!(room(&w.dir) <= full - 32 * B, "zeroed blocks");
    node.trim(32..64).await;
    assert!(room(&w.dir) <= full - 64 * B, "trimmed blocks");
}

/// The disk has not one block left and the trimmed block is being uploaded: its copy out of the uploading file waits for the end of the
/// upload, which frees the room, and the guest sees no error.
#[tokio::test]
async fn a_trim_on_a_full_disk_waits_for_the_upload_that_frees_it() {
    let w = World::new().await;
    let node = Arc::new(w.open().await);
    node.h.write(0, &data(0, 1), false).await.unwrap();
    let (points, mut events, go) = FlushSyncPoints::new();
    node.cache.set_flush_sync(Arc::new(points));
    let pass = tokio::spawn({
        let node = Arc::clone(&node);
        async move { node.upload().await }
    });
    while events.recv().await.expect("the pass reaches the step").step != FlushStep::BeforeEvict {
        go.send(()).unwrap();
    }
    node.cache.fill_disk(true);
    let trim = tokio::spawn({
        let node = Arc::clone(&node);
        async move { node.h.trim(0, B as u32, false).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!trim.is_finished(), "refused, or answered over a copy that failed");
    drop(go);
    pass.await.unwrap();
    // The block has left the disk: a hole is all the trim needs, and the disk is still full.
    tokio::time::timeout(Duration::from_secs(20), trim).await.expect("the trim goes on").unwrap().unwrap();
    assert!(is_empty(&node.block(0).await));
}

/// A trim the guest saw flushed, or sent as FUA, holds after a power loss although the store has the old bytes; one it did not may be undone,
/// sector by sector, to what was flushed before.
#[tokio::test]
async fn a_power_loss_keeps_a_flushed_trim() {
    let w = World::new().await;
    let node = w.open().await;
    for b in 0..4 {
        node.h.write(b * B, &data(b, 1), false).await.unwrap();
    }
    node.upload().await;
    node.trim(0..1).await;
    node.h.flush().unwrap();
    node.h.trim(B, B as u32, true).await.unwrap();
    node.trim(2..3).await;
    drop(node);
    lose_power(&w.dir, "v");
    let back = w.open().await;
    assert!(is_empty(&back.block(0).await), "covered by a FLUSH");
    assert!(is_empty(&back.block(1).await), "FUA");
    let (got, old) = (back.block(2).await, data(2, 1));
    assert!(got.chunks(512).zip(old.chunks(512)).all(|(g, o)| g == o || is_empty(g)), "neither");
    assert!(back.block(3).await[..] == data(3, 1)[..]);
    back.upload().await;
    drop(back);
    let (cold, _dirs) = w.elsewhere().await;
    assert!(is_empty(&cold.block(0).await) && is_empty(&cold.block(1).await));
    assert!(cold.block(3).await[..] == data(3, 1)[..]);
}

/// A trim beside a write of the same block, copied or zero-copy, and a flush: every sector is the write's or empty, none of the old ones is left, and another node
/// reads what this one does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_beside_a_trim_is_whole_or_emptied() {
    let w = World::new().await;
    let node = Arc::new(w.open().await);
    let mut r = StdRng::seed_from_u64(7);
    let (mut write_last, mut trim_last) = (0, 0);
    for round in 0..1000u32 {
        let b = u64::from(round % 8);
        let old = data(b, 2 * round + 1);
        node.h.write(b * B, &old, false).await.unwrap();
        if r.gen_bool(0.6) {
            node.upload().await;
        }
        let at = if r.gen_bool(0.3) { 0 } else { r.gen_range(0..250usize) };
        let len = if at == 0 { SECTORS } else { r.gen_range(1..=SECTORS - at) };
        let new = sectors(b * SECTORS as u64 + at as u64, len, 2 * round + 2);
        let trim = tokio::spawn({
            let node = Arc::clone(&node);
            async move { node.h.trim(b * B, B as u32, false).await }
        });
        let write = tokio::spawn({
            let (node, new, late) = (Arc::clone(&node), new.clone(), r.gen_range(0..40));
            async move {
                for _ in 0..late {
                    tokio::task::yield_now().await;
                }
                let offset = b * B + at as u64 * 512;
                #[cfg(all(target_os = "linux", feature = "ublk"))]
                if round % 2 == 0 {
                    // As the zero-copy transport does it: the kernel's write is between the two, and takes no block lock.
                    let hold = node.h.zc_prepare_write(offset, new.len() as u64, false).await?;
                    hold.gate().write_all_at(&new, offset).unwrap();
                    let landed = hold.landed().unwrap();
                    return node.h.commit_after_zc_write_with(hold.gate(), landed, offset, new.len() as u64, false).map(|_| ());
                }
                node.h.write(offset, &new, false).await
            }
        });
        if r.gen_bool(0.5) {
            node.upload().await;
        }
        trim.await.unwrap().unwrap();
        write.await.unwrap().unwrap();
        let got = node.block(b).await;
        let (before, rest) = got.split_at(at * 512);
        let (written, after) = rest.split_at(len * 512);
        assert!(is_empty(before) && is_empty(after), "round {round}: an old byte is left");
        if written == &new[..] {
            write_last += 1;
        } else {
            assert!(is_empty(written), "round {round}: the write is torn");
            trim_last += 1;
        }
        if round % 100 == 99 {
            node.upload().await;
            node.compact(2, 0.3).await;
            let (dir, vm) = (TempDir::new().unwrap(), node.vm.read().clone());
            let other = Node::open(&dir, &format!("other-{round}"), &w.store, vm, &w.indexes).await;
            for b in 0..8 {
                assert!(other.block(b).await == node.block(b).await, "round {round}: another node reads block {b} otherwise");
            }
        }
    }
    println!("the write last {write_last}, the trim last {trim_last}");
}

/// Ten guests, eight alone on their blocks (across the chunk boundary) and two that share theirs half and half, beside flushes and compactions
/// without pause: each reads back what it wrote and emptied. A trim of a shared block would empty the other's half, so those two trim part of a
/// block only, which changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn guests_beside_flushes_and_compactions_read_their_own_bytes() {
    let w = World::new().await;
    let node = Arc::new(w.open().await);
    let done = Arc::new(AtomicBool::new(false));
    let passes = tokio::spawn({
        let (node, done, end) = (Arc::clone(&node), Arc::clone(&done), Instant::now() + Duration::from_secs(10));
        async move {
            let (mut n, mut compactions) = (0u64, 0);
            // A busy machine does less in the time: go on until enough was compacted.
            while Instant::now() < end || compactions < 10 {
                node.upload().await;
                compactions += node.compact(2, 0.3).await;
                n += 1;
                tokio::time::sleep(Duration::from_millis(n % 5)).await;
            }
            done.store(true, Relaxed);
            (n, compactions)
        }
    });
    let guests: Vec<_> = (0..10u64)
        .map(|g| {
            let (node, done) = (Arc::clone(&node), Arc::clone(&done));
            tokio::spawn(async move {
                const OWN: usize = 4 * SECTORS;
                let first = if g < 8 { 1008 + g * 4 } else { 100 };
                let (mut versions, mut r, mut version) = (vec![0u32; OWN], StdRng::seed_from_u64(g), 0);
                while !done.load(Relaxed) {
                    let mut at = r.gen_range(0..OWN);
                    let mut to = (at + r.gen_range(1..=400)).min(OWN);
                    if g >= 8 {
                        // This guest's half of the block.
                        at = at / SECTORS * SECTORS + at % 128 + if g == 8 { 0 } else { 128 };
                        to = to.min(at / 128 * 128 + 128).max(at + 1);
                    } else if r.gen_bool(0.4) {
                        at = at / SECTORS * SECTORS;
                        to = (at + SECTORS * r.gen_range(1..=3)).min(OWN);
                    }
                    let (offset, len) = (first * B + at as u64 * 512, (to - at) * 512);
                    let content = |versions: &[u32]| {
                        let mut out = vec![0; len];
                        for (k, s) in out.chunks_mut(512).enumerate().filter(|(k, _)| versions[at + k] != 0) {
                            sector(s, (at + k) as u64 + g * 7919, versions[at + k]);
                        }
                        out
                    };
                    match r.gen_range(0..4) {
                        0 | 1 => {
                            version += 1;
                            versions[at..to].fill(version);
                            node.h.write(offset, &content(&versions), false).await.unwrap();
                        }
                        2 => {
                            node.h.trim(offset, len as u32, false).await.unwrap();
                            let (from, to) = (at.div_ceil(SECTORS) * SECTORS, to / SECTORS * SECTORS);
                            if from < to {
                                versions[from..to].fill(0);
                            }
                        }
                        _ => assert!(node.h.read(offset, len as u32).await.unwrap()[..] == content(&versions)[..], "guest {g}: sectors {at}..{to}"),
                    }
                }
            })
        })
        .collect();
    for g in guests {
        g.await.unwrap();
    }
    let (n, compactions) = passes.await.unwrap();
    println!("{n} passes, {compactions} compactions");
}

/// Blocks are freed one after the other while a snapshot is cut: it holds the freed ones of some prefix, and every trim answered before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_beside_trims_holds_a_prefix_of_them() {
    let w = World::new().await;
    let node = Arc::new(w.open().await);
    let mut in_the_middle = 0;
    for round in 0..60u32 {
        for b in 0..16 {
            node.h.write(b * B, &data(b, round + 1), false).await.unwrap();
        }
        if round % 2 == 0 {
            node.upload().await;
        }
        let freed = Arc::new(AtomicU64::new(0));
        let trims = tokio::spawn({
            let (node, freed) = (Arc::clone(&node), Arc::clone(&freed));
            async move {
                for b in 0..16 {
                    node.trim(b..b + 1).await;
                    freed.fetch_add(1, Relaxed);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        });
        tokio::time::sleep(Duration::from_micros(u64::from(round % 20) * 1000)).await;
        let answered = freed.load(Relaxed);
        node.cache.snapshot(&node.cs, &node.indexes, &node.vm).await.unwrap();
        let vm = node.vm.read().clone();
        trims.await.unwrap();
        node.compact(2, 0.3).await;
        let dir = TempDir::new().unwrap();
        let fork = Node::open(&dir, &format!("fork-{round}"), &w.store, vm, &w.indexes).await;
        let mut held = Vec::new();
        for b in 0..16 {
            let got = fork.block(b).await;
            assert!(is_empty(&got) || got[..] == data(b, round + 1)[..], "round {round}: block {b}");
            held.push(is_empty(&got));
        }
        let prefix = held.iter().take_while(|e| **e).count();
        assert!(!held[prefix..].contains(&true), "round {round}: not a prefix: {held:?}");
        assert!(prefix as u64 >= answered, "round {round}: a trim answered before the cut is missing");
        in_the_middle += usize::from(prefix > 0 && prefix < 16);
    }
    println!("{in_the_middle} of 60 cut in the middle");
}

// ---- the volume against a plain copy ----

/// Blocks 0..16, and 1016..1032 across the chunk boundary.
const AREAS: [u64; 2] = [0, 1016];
const AREA: usize = 16 * SECTORS;

/// The version of each sector of the two areas; 0 is empty.
type Copy = Vec<u32>;

/// `n` sectors of the copy from `from` on, as bytes.
fn bytes_of(copy: &Copy, from: usize, n: usize) -> Vec<u8> {
    let mut out = vec![0; n * 512];
    for (k, s) in out.chunks_mut(512).enumerate().filter(|(k, _)| copy[from + k] != 0) {
        sector(s, (from + k) as u64, copy[from + k]);
    }
    out
}

struct Fuzz {
    node: Option<Node>,
    dir: TempDir,
    name: String,
    w: World,
    copy: Copy,
    /// What each sector written since the last FLUSH held at it and after it, the last apart: a power loss leaves one of these.
    unflushed: HashMap<usize, Vec<u32>>,
    /// The node's files as the last FLUSH left them.
    flushed: Option<TempDir>,
    r: StdRng,
    version: u32,
    /// Manifests cut, and what the volume held then.
    cuts: Vec<(VolumeManifest, Copy)>,
    seen: Seen,
}

/// How often each kind of step ran.
#[derive(Debug, Default)]
struct Seen {
    trims: u32,
    partial_trims: u32,
    compactions: usize,
    deaths: u32,
    deaths_in_a_pass: u32,
    power_losses: u32,
    undone: u32,
    held_passes: u32,
    snapshots: u32,
    forks: u32,
}

impl Fuzz {
    fn node(&self) -> &Node {
        self.node.as_ref().unwrap()
    }

    /// Where the sector `at` of the two areas is on the device, in bytes.
    fn offset(at: usize) -> u64 {
        AREAS[at / AREA] * B + (at % AREA) as u64 * 512
    }

    /// A range in one of the areas, in sectors: whole blocks a third of the time, starting on a block half of it.
    fn range(&mut self, max: usize) -> Range<usize> {
        let len = if self.r.gen_bool(0.3) { self.r.gen_range(1..5) * SECTORS } else { self.r.gen_range(1..=max) };
        let mut at = self.r.gen_range(0..=AREA - len);
        if self.r.gen_bool(0.5) {
            at -= at % SECTORS;
        }
        let area = self.r.gen_range(0..2) * AREA;
        area + at..area + at + len
    }

    fn change(&mut self, range: Range<usize>, version: u32, fua: bool) {
        for at in range {
            let old = std::mem::replace(&mut self.copy[at], version);
            if fua {
                self.unflushed.remove(&at);
            } else {
                self.unflushed.entry(at).or_default().push(old);
            }
        }
        if fua {
            self.flushed = Some(files_of(&self.dir));
        }
    }

    async fn guest(&mut self) {
        let kind = self.r.gen_range(0..20);
        let range = self.range(if kind < 8 { 600 } else { 2048 });
        let (offset, len, fua) = (Self::offset(range.start), range.len() * 512, self.r.gen_bool(0.05));
        let h = Arc::clone(&self.node().h);
        match kind {
            0..=7 => {
                self.version += 1;
                let mut new = vec![0; len];
                for (s, at) in new.chunks_mut(512).zip(range.clone()) {
                    sector(s, at as u64, self.version);
                }
                h.write(offset, &new, fua).await.unwrap();
                self.change(range, self.version, fua);
            }
            8..=12 => {
                h.trim(offset, len as u32, fua).await.unwrap();
                let whole = range.start.next_multiple_of(SECTORS)..range.end / SECTORS * SECTORS;
                if whole.is_empty() {
                    self.seen.partial_trims += 1;
                } else {
                    self.change(whole, 0, fua);
                    self.seen.trims += 1;
                }
            }
            13..=14 => {
                h.write_zeroes(offset, len as u32, fua).await.unwrap();
                self.change(range, 0, fua);
            }
            15 => {
                h.flush().unwrap();
                self.unflushed.clear();
                self.flushed = Some(files_of(&self.dir));
            }
            _ => assert!(h.read(offset, len as u32).await.unwrap()[..] == bytes_of(&self.copy, range.start, range.len()), "a read of sectors {range:?}"),
        }
    }

    async fn check(node: &Node, copy: &Copy, what: &str) {
        for area in [0, AREA] {
            let got = node.h.read(Self::offset(area), (AREA * 512) as u32).await.unwrap();
            let differs = got.iter().zip(&bytes_of(copy, area, AREA)).position(|(x, y)| x != y);
            assert!(differs.is_none(), "{what}: the area at sector {area} differs at byte {differs:?}");
        }
    }

    /// `stored_bytes` counts the blocks that hold data, no more and no fewer.
    fn counted(&self) {
        let live = self.copy.chunks(SECTORS).filter(|b| b.iter().any(|v| *v != 0)).count();
        assert_eq!(self.node().stored_blocks(), live as u64);
    }

    async fn reopen(&mut self) {
        self.node = Some(Node::open(&self.dir, &self.name, &self.w.store, blank(), &self.w.indexes).await);
    }

    /// The process dies; or, `power`, the machine does: every sector then holds what the last FLUSH covered or something written since, and
    /// that is what the volume holds from now on.
    async fn die(&mut self, power: bool) {
        drop(self.node.take());
        if !power {
            self.reopen().await;
            Self::check(self.node(), &self.copy, "after a death").await;
            self.seen.deaths += 1;
            return;
        }
        // The page cache reached the disk whole, or nothing since the FLUSH did.
        if self.r.gen_bool(0.5) && let Some(flushed) = self.flushed.take() {
            self.dir = flushed;
        }
        lose_power(&self.dir, &self.name);
        self.reopen().await;
        for area in [0, AREA] {
            let got = self.node().h.read(Self::offset(area), (AREA * 512) as u32).await.unwrap();
            for (at, got) in (area..area + AREA).zip(got.chunks(512)) {
                let last = self.copy[at];
                let held = self.unflushed.get(&at).into_iter().flatten().chain([&last]).rev().copied().find(|v| {
                    self.copy[at] = *v;
                    got == bytes_of(&self.copy, at, 1)
                });
                assert!(held.is_some(), "after a power loss: sector {at} holds neither what was flushed nor anything written since");
                self.seen.undone += u32::from(held != Some(last));
            }
        }
        self.unflushed.clear();
        self.node().h.flush().unwrap();
        self.flushed = Some(files_of(&self.dir));
        self.seen.power_losses += 1;
    }

    /// A pass held at one of its steps while the guest goes on; then it ends, or the process or the machine dies in it.
    async fn held_pass(&mut self) {
        let steps = [FlushStep::BeforeRotation, FlushStep::AfterRotation, FlushStep::AfterCompute, FlushStep::BeforeEvict, FlushStep::AfterEvict];
        let step = steps[self.r.gen_range(0..steps.len())];
        let (points, mut events, go) = FlushSyncPoints::new();
        let (cache, cs, indexes, vm) = {
            let n = self.node();
            (Arc::clone(&n.cache), Arc::clone(&n.cs), Arc::clone(&n.indexes), Arc::clone(&n.vm))
        };
        cache.set_flush_sync(Arc::new(points));
        let mut pass = tokio::spawn(async move { cache.flush_to_s3(&cs, &indexes, &vm).await.map(|_| ()) });
        loop {
            tokio::select! {
                Some(e) = events.recv() => if e.step == step { break } else { go.send(()).unwrap() },
                done = &mut pass => return done.unwrap().unwrap(),
            }
        }
        for _ in 0..self.r.gen_range(0..8) {
            self.guest().await;
        }
        if self.r.gen_bool(0.35) {
            pass.abort();
            assert!(pass.await.unwrap_err().is_cancelled());
            drop(go);
            let power = self.r.gen_bool(0.4);
            self.die(power).await;
            self.seen.deaths_in_a_pass += 1;
        } else {
            drop(go);
            pass.await.unwrap().unwrap();
            self.seen.held_passes += 1;
        }
    }

    async fn step(&mut self) {
        match self.r.gen_range(0..100) {
            0..=78 => self.guest().await,
            79..=83 => {
                self.node().upload().await;
                self.counted();
                if self.r.gen_bool(0.5) {
                    self.seen.compactions += self.node().compact(2, 0.3).await;
                    self.counted();
                }
            }
            84..=91 => self.held_pass().await,
            n @ 92..=94 => self.die(n == 94).await,
            95..=96 => {
                let packs = self.node().vm.read().all_pack_ids();
                for (_, pack) in packs {
                    if self.r.gen_bool(0.7) {
                        self.w.indexes.remove(pack);
                    }
                }
            }
            97..=98 => {
                let n = self.node();
                n.cache.snapshot(&n.cs, &n.indexes, &n.vm).await.unwrap();
                let vm = n.vm.read().clone();
                self.cuts.push((vm, self.copy.clone()));
                self.seen.snapshots += 1;
            }
            _ => {
                // Go on as a fork of the last snapshot; the volume left behind is checked with the snapshots.
                let Some((vm, copy)) = self.cuts.last().cloned() else { return };
                self.node().upload().await;
                let left = self.node().vm.read().clone();
                self.cuts.push((left, std::mem::replace(&mut self.copy, copy)));
                self.seen.forks += 1;
                self.name = format!("fork-{}", self.seen.forks);
                self.dir = TempDir::new().unwrap();
                self.unflushed.clear();
                self.flushed = None;
                self.node = Some(Node::open(&self.dir, &self.name, &self.w.store, vm, &self.w.indexes).await);
            }
        }
    }

    async fn run(seed: u64, steps: usize) -> Seen {
        let w = World::new().await;
        let dir = TempDir::new().unwrap();
        let node = Some(Node::open(&dir, "v", &w.store, blank(), &w.indexes).await);
        let mut f = Fuzz {
            node,
            dir,
            name: "v".into(),
            w,
            copy: vec![0; 2 * AREA],
            unflushed: HashMap::new(),
            flushed: None,
            r: StdRng::seed_from_u64(seed),
            version: 0,
            cuts: vec![],
            seen: Seen::default(),
        };
        for _ in 0..steps {
            f.step().await;
        }
        Self::check(f.node(), &f.copy, "the end").await;
        f.node().upload().await;
        f.counted();
        let last = f.node().vm.read().clone();
        f.cuts.push((last, f.copy.clone()));
        for (k, (vm, copy)) in f.cuts.iter().enumerate() {
            let dir = TempDir::new().unwrap();
            let elsewhere = Node::open(&dir, &format!("cut-{k}"), &f.w.store, vm.clone(), &f.w.indexes).await;
            Self::check(&elsewhere, copy, "a snapshot, or the volume at its end, on another node").await;
        }
        f.seen
    }
}

/// A copy of a node's files.
fn files_of(dir: &TempDir) -> TempDir {
    let out = TempDir::new().unwrap();
    for f in std::fs::read_dir(dir.path()).unwrap().map(Result::unwrap).filter(|f| f.file_type().unwrap().is_file()) {
        std::fs::copy(f.path(), out.path().join(f.file_name())).unwrap();
    }
    out
}

/// Seeded: a failure names its seed, and `Fuzz::run(seed, 300)` repeats it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_volume_reads_as_a_plain_copy_of_it() {
    let runs = futures::stream::iter(1..=8u64).map(|seed| async move { (seed, tokio::spawn(tokio::time::timeout(Duration::from_secs(60), Fuzz::run(seed, 300))).await) });
    let mut all = Seen::default();
    let mut runs = runs.buffer_unordered(4);
    while let Some((seed, run)) = runs.next().await {
        let seen = run.unwrap_or_else(|e| panic!("seed {seed}: {e}")).unwrap_or_else(|_| panic!("seed {seed} is stuck"));
        all.trims += seen.trims;
        all.partial_trims += seen.partial_trims;
        all.compactions += seen.compactions;
        all.deaths += seen.deaths;
        all.deaths_in_a_pass += seen.deaths_in_a_pass;
        all.power_losses += seen.power_losses;
        all.undone += seen.undone;
        all.held_passes += seen.held_passes;
        all.snapshots += seen.snapshots;
        all.forks += seen.forks;
    }
    println!("{all:?}");
    assert!(all.compactions > 20 && all.deaths_in_a_pass > 20 && all.power_losses > 20 && all.undone > 0 && all.forks > 10, "{all:?}");
}

/// The volume's size counts a written block at once, whatever its upload is doing, and each block once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_size_counts_what_is_not_uploaded_yet() {
    let w = World::new().await;
    let node = w.open().await;
    assert_eq!(node.held().await, 0);
    for b in [0, 1, 2, 1023, 1024, 1087] {
        node.h.write(b * B, &data(b, 1), false).await.unwrap();
    }
    // Part of a block is a block.
    node.h.write(700 * B + 4096, &sectors(0, 8, 1), false).await.unwrap();
    assert_eq!((node.held().await, node.stored_blocks()), (7, 0));
    // Trimmed before any upload: nothing. Emptying what was never written: nothing.
    node.trim(1..2).await;
    node.h.write_zeroes(40 * B, (3 * B) as u32, false).await.unwrap();
    assert_eq!(node.held().await, 6);
    node.upload().await;
    assert_eq!((node.held().await, node.stored_blocks()), (6, 6));
    // Written again over what the store has: still one block each. A new one adds.
    for b in [0, 2, 5] {
        node.h.write(b * B, &data(b, 2), false).await.unwrap();
    }
    assert_eq!((node.held().await, node.stored_blocks()), (7, 6));
    // The store holds a trimmed block until the upload says otherwise.
    node.trim(1023..1024).await;
    assert_eq!(node.held().await, 7);
    node.upload().await;
    assert_eq!((node.held().await, node.stored_blocks()), (6, 6));
    // On a node with no pack index in memory, with a change there too.
    drop(node);
    let (cold, _dirs) = w.elsewhere().await;
    cold.h.write(0, &data(0, 3), false).await.unwrap();
    cold.h.write(9 * B, &data(9, 3), false).await.unwrap();
    assert_eq!(cold.held().await, 7);
}

/// Uploads never move the size: every look during them answers the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_size_stands_still_while_blocks_upload() {
    let w = World::new().await;
    let node = Arc::new(w.open().await);
    for b in 0..200 {
        node.h.write(b * 5 * B, &data(b * 5, 1), false).await.unwrap();
    }
    let done = Arc::new(AtomicBool::new(false));
    let looker = {
        let (node, done) = (Arc::clone(&node), Arc::clone(&done));
        tokio::spawn(async move {
            let mut looks = 0;
            while !done.load(Relaxed) {
                assert_eq!(node.held().await, 200, "look {looks}");
                looks += 1;
            }
            looks
        })
    };
    for round in 2..12 {
        for b in 0..200 {
            node.h.write(b * 5 * B, &data(b * 5, round), false).await.unwrap();
        }
        node.upload().await;
    }
    done.store(true, Relaxed);
    let looks = looker.await.unwrap();
    assert!(looks >= 20, "only {looks} looks");
    assert_eq!((node.held().await, node.stored_blocks()), (200, 200));
}
