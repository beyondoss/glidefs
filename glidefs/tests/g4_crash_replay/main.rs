//! G4 crash replay for the GlideFS v5.1 layout (D23, `metastore/PROGRAM.md`).
//!
//! The existing crash-replay harness (`tests/crash_replay/`, python) crashes the real daemon at sampled points of a block workload, with
//! the S3 state at each point rebuilt from a journal of every S3 mutation. This target applies the same discipline, exhaustively, to the
//! v5.1 METADATA operations, through the production `ExportRouter`: the store journals every mutation an operation lands
//! ([`journal::JournalStore`]); for EVERY prefix k of that journal (k = 0..=N, so a crash before, between and after every mutation, and a
//! reply lost after any of them) a fresh node (a new process over the cache directory the crash left, see below) starts on the state at k,
//! checks what a reader may see, and RETRIES the operation as the caller would. The retry must complete (or be refused for the reason the
//! first run was refused), leave nothing owed, and a second retry must change nothing.
//!
//! The cache directory is part of every crash state (the process dies, the directory survives), so each prefix is replayed against both
//! states the directory can be in against the head's writer mark ([`Dir`]):
//! * `Owns`: the directory holds the id the head's mark names (the attach persisted it before the seize's CAS, and the CAS landed).
//! * `Ahead` ("dir ahead of head"): a detach had cleared the head's mark and the next attach persisted a fresh id (`WriteCache::persist_attach_id`)
//!   but died before the seize's CAS set it, so the directory holds an id the head never held. Recovery must proceed (no `CacheLost`: a clear
//!   mark means no unpublished writes), and must leave the directory and the head agreeing, so a LATER attach does not trip on a stale id
//!   ([`dir_and_head_agree`]). A directory with no id over a marked head is a lost cache, which the mark refuses (`CacheLost`, bug 22): the
//!   router's cache-loss tests cover that refusal, not this harness. The create's own window (id persisted, the create's CAS not landed) is
//!   not an operation here: the volume's create is the setup, before the journal begins.
//!
//! A crash between two await points that issue no mutation is the state of the last mutation before it, so replaying every prefix covers
//! every await point that can change what S3 holds. What this does not cover: a crash that tears a single PUT (S3 PUTs are atomic), the
//! node's local WAL and cache (the python harness's job), and two live processes at once (the Stateright harness's).
//!
//! `OPS` is the table. A WIRED op replays. A TODO op (its v5.1 path is not on this branch yet) is a test in `todo.rs`, built with
//! `--features g4-gate`, that FAILS with the lane that wires it; the wiring PR replaces the TODO with a replay in the same change.
//!
//! Run: `cargo test --features test-utils --test g4_crash_replay` (replays), `--features g4-gate` (also the TODO entries: red until wired).
mod journal;
#[cfg(feature = "g4-gate")]
mod todo;

use glidefs::block::cache::SimpleBlockCache;
use glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES;
use glidefs::block::router::{ExportRouter, RouterConfig, RouterError};
use glidefs::config::ExportConfig;
use glidefs::metastore::CondDelete;
use journal::JournalStore;
use object_store::ObjectStore;
use std::sync::Arc;
use tempfile::TempDir;

const VOL: &str = "composed";
const BASE: &str = "img";
const REQ: &str = "req-1";
const OLD: u8 = 0xDD;
const NEW: u8 = 0xEE;
const LEN: usize = 128 * 1024;

/// HEAD, compare the ETag, DELETE: the test stand-in for S3's `If-Match` DELETE (not atomic; one process drives each replay).
struct StoreCondDelete(Arc<dyn ObjectStore>);

#[async_trait::async_trait]
impl CondDelete for StoreCondDelete {
    async fn delete_if_match(&self, key: &object_store::path::Path, etag: &str) -> Result<bool, String> {
        match self.0.head(key).await {
            Err(object_store::Error::NotFound { .. }) => Ok(true),
            Err(e) => Err(e.to_string()),
            Ok(meta) if meta.e_tag.as_deref() == Some(etag) => match self.0.delete(key).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(true),
                Err(e) => Err(e.to_string()),
            },
            Ok(_) => Ok(false),
        }
    }
}

async fn node(dir: &TempDir, store: Arc<dyn ObjectStore>) -> ExportRouter {
    ExportRouter::new(RouterConfig {
        object_store: Arc::clone(&store),
        db_path: "test".to_string(),
        cache_dir: dir.path().to_path_buf(),
        block_size: LEN,
        clean_cache: Arc::new(SimpleBlockCache::new(256 * 1024 * 1024)),
        pack_index_cache: None,
        max_s3_uploads: 0,
        max_s3_downloads: 0,
        default_flush_threshold: glidefs::block::pack::DEFAULT_FLUSH_THRESHOLD,
        ublk_nr_queues: 1,
        ublk_max_devices: None,
        nbd_dead_conn_timeout: 0,
        max_exports: 10_000,
        base_cache_bytes: DEFAULT_BASE_CACHE_BYTES,
        profile: None,
    })
    .await
    .expect("router")
    .with_cond_delete(Some(Arc::new(StoreCondDelete(store))))
}

fn export(name: &str, prefix: Option<&str>) -> ExportConfig {
    ExportConfig {
        name: name.to_string(),
        size_gb: 0.01,
        s3_prefix: prefix.map(str::to_string),
        block_size: None,
        flush_threshold: None,
        flush_mode: None,
        transport: None,
        compaction_cooldown: None,
        source: None,
        kind: None,
        ublk_queues: None,
    }
}

type Check = Result<(), String>;

fn ensure(c: bool, what: impl FnOnce() -> String) -> Check {
    if c { Ok(()) } else { Err(what()) }
}

async fn fill(r: &ExportRouter, name: &str, byte: u8) {
    r.get_handler(name).await.expect("handler").write(0, &vec![byte; LEN], false).await.expect("write");
}

async fn reads(r: &ExportRouter, name: &str) -> Result<Vec<u8>, String> {
    let h = r.get_handler(name).await.ok_or_else(|| format!("{name}: no handler"))?;
    h.read(0, LEN as u32).await.map(|b| b.to_vec()).map_err(|e| format!("{name}: read: {e:?}"))
}

/// A fork of the base serves the promoted bytes: the base is whole, not just present.
async fn base_serves(r: &ExportRouter, child: &str, want: u8) -> Check {
    r.create_export(export(child, Some(VOL)), false, Some(&format!("bases/{BASE}")), None).await.map_err(|e| format!("fork of bases/{BASE}: {e}"))?;
    let got = reads(r, child).await?;
    ensure(got.iter().all(|b| *b == want), || format!("fork of bases/{BASE} reads other bytes than the promoted {want:#x}"))
}

/// The v5.1 metadata operations that run through production code on this branch. Each is replayed at every journal prefix.
#[derive(Clone, Copy, Debug)]
enum Op {
    /// W3 promote_plan: read, create-only PUT of the base (nonce trailer), recheck, index entry (create-only).
    Promote,
    /// W3 promote_plan rollback: the index name is held by another entry, so the promote deletes its own base (DELETE-if at its ETag) and answers 409.
    PromoteRefused,
    /// A cut: pack PUTs (pack_put), then the snapshot manifest, then the index entry. Owned, so a retry finds the first run's cut.
    Cut,
    /// A tag: the volume's manifest under the tag name, (no index entry: #320).
    Tag,
    /// Fork of a promoted base: the child's Creating head (create_kernel), its source recheck, then the promotion to Live. A retry finds its own head.
    ForkOfBase,
    /// W1 attach/seize: a newer token (2,0) takes the volume's head (`HeadRegister::attach`, `fence_kernel::attach_seize`).
    Attach,
    /// W1 flush commit: the volume's packs, then the head commit through `head_kernel::step_owned`.
    FlushCommit,
    /// W1 resize: the head's `def` and manifest size change in one commit.
    Resize,
    /// Delete of a snapshot (its object, then its index entry).
    DeleteSnapshot,
    /// W4 purge: the snapshots, the head's claim (`Purging`, token MAX) and its conditional delete, then the definition. A redelivered purge finishes it.
    Purge,
}

pub const OPS: [Op; 10] = [Op::Promote, Op::PromoteRefused, Op::Cut, Op::Tag, Op::ForkOfBase, Op::DeleteSnapshot, Op::Attach, Op::FlushCommit, Op::Resize, Op::Purge];

struct Fixture {
    snap: u64,
}

/// Everything before the recorded operation: the volume, 0xDD written, one snapshot cut, plus what the op needs already in place.
async fn setup(op: Op, a: &ExportRouter) -> Fixture {
    a.create_export(export(VOL, None), false, None, None).await.expect("create");
    fill(a, VOL, OLD).await;
    let snap = a.snapshot_export(VOL, None).await.expect("setup snapshot").sequence;
    match op {
        // The name is held by an index entry that is not this snapshot's base (a tag no longer writes one: #320, DESIGN-v5.2-delta E3).
        Op::PromoteRefused => a.save_image_entry(&glidefs::block::registry::ImageEntry::new(BASE, VOL, BASE)).await.expect("setup held entry"),
        Op::ForkOfBase => {
            assert!(a.promote_snapshot_to_base(VOL, snap, BASE, Some(REQ)).await.expect("setup promote"));
        }
        _ => {}
    }
    Fixture { snap }
}

/// The operation, once, on the node that will be crashed. Returns what the first run answered.
async fn drive(op: Op, a: &Arc<ExportRouter>, fx: &Fixture) -> Check {
    match op {
        Op::Promote => {
            let r = a.promote_snapshot_to_base(VOL, fx.snap, BASE, Some(REQ)).await.map_err(|e| format!("first promote: {e}"))?;
            ensure(r, || "first promote answered 'already there'".into())
        }
        Op::PromoteRefused => {
            let r = a.promote_snapshot_to_base(VOL, fx.snap, BASE, Some(REQ)).await;
            ensure(matches!(r, Err(RouterError::BaseConflict(_))), || format!("first promote of a held name: {r:?}"))
        }
        Op::Cut => {
            fill(a, VOL, NEW).await;
            a.snapshot_export_owned(VOL, None, Some("cap1")).await.map(|_| ()).map_err(|e| format!("first cut: {e}"))
        }
        Op::Tag => {
            fill(a, VOL, NEW).await;
            a.tag_export(VOL, "t1").await.map_err(|e| format!("first tag: {e}"))
        }
        Op::ForkOfBase => a
            .create_export(export("child", Some(VOL)), false, Some(&format!("bases/{BASE}")), None)
            .await
            .map_err(|e| format!("first fork: {e}")),
        Op::DeleteSnapshot => a.delete_export_snapshot(VOL, fx.snap).await.map_err(|e| format!("first delete: {e}")),
        Op::Attach => {
            let f = a.enforce_attach_fence(VOL, 2, 0, None).await.map_err(|e| format!("first attach: {e}"))?;
            ensure(f == glidefs::block::fence::Fence::Grant, || format!("first attach at (2,0): {f:?}"))
        }
        Op::FlushCommit => {
            fill(a, VOL, NEW).await;
            a.drain_export(VOL).await.map_err(|e| format!("first flush: {e}"))
        }
        Op::Resize => a.resize_export(VOL, 0.02).await.map_err(|e| format!("first resize: {e}")),
        Op::Purge => {
            let i = a.get_export_info(VOL).await.ok_or("the volume is not attached")?;
            a.purge_export(VOL, i.generation, i.lease_revision).await.map_err(|e| format!("first purge: {e}"))
        }
    }
}

/// A purge's recovery has no volume to attach first: the head is `Live`, claimed or gone, and a redelivered purge (the same incarnation, the
/// token the first run held) must end it. Whatever prefix the crash left, the head and the definition end absent and the name is creatable again.
async fn recover_purge(b: &Arc<ExportRouter>, store: &Arc<dyn ObjectStore>) -> Check {
    let cs = glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(store), &format!("test/exports/{VOL}"));
    let live = cs.heads().map_err(|e| e.to_string())?.read(VOL).await.map_err(|e| e.to_string())?.is_some();
    if live {
        // The purge is redelivered at the token the first run held ((1, 0): the volume's create).
        b.purge_export(VOL, 1, 0).await.map_err(|e| format!("retry purge: {e}"))?;
    }
    ensure(cs.heads().map_err(|e| e.to_string())?.read(VOL).await.map_err(|e| e.to_string())?.is_none(), || "the head stands after the purge".into())?;
    b.create_export(export(VOL, None), false, None, None).await.map_err(|e| format!("create after the purge: {e}"))?;
    let got = reads(b, VOL).await?;
    ensure(got.iter().all(|x| *x == 0), || "a volume created over a purged name reads the purged bytes".into())
}

/// What a node that finds the store at prefix k must see, and the retry. `k == n` is the finished operation.
async fn recover(op: Op, b: &Arc<ExportRouter>, store: &Arc<dyn ObjectStore>, fx: &Fixture, k: usize, n: usize) -> Check {
    if matches!(op, Op::Purge) {
        return recover_purge(b, store).await;
    }
    b.create_export(export(VOL, None), false, None, None).await.map_err(|e| format!("attach: {e}"))?;
    let before = reads(b, VOL).await?;
    ensure(before.iter().all(|x| *x == OLD) || before.iter().all(|x| *x == NEW), || "the volume reads torn bytes after the crash".into())?;
    match op {
        Op::Promote => {
            // An entry never runs ahead of its base.
            if let Some(e) = b.load_image_entry(BASE).await.map_err(|e| e.to_string())? {
                ensure(b.head_manifest(VOL, &format!("bases/{BASE}")).await.map_err(|e| e.to_string())?, || format!("index entry {e:?} names a base that is absent"))?;
            }
            let first = b.promote_snapshot_to_base(VOL, fx.snap, BASE, Some(REQ)).await.map_err(|e| format!("retry promote: {e}"))?;
            // `Ok(true)` is "newly promoted": a retry that only resumes an earlier run's base may answer either; the first run's own
            // answer (k == 0: nothing landed, k == n: everything landed) is fixed. What matters is the state below.
            ensure(k != 0 || first, || "a retry from nothing answered 'already there'".into())?;
            ensure(k != n || !first, || "a retry of a finished promote promoted again".into())?;
            let e = b.load_image_entry(BASE).await.map_err(|e| e.to_string())?.ok_or("no index entry after the retry")?;
            ensure(e.manifest == format!("bases/{BASE}"), || format!("entry names {}", e.manifest))?;
            base_serves(b, "kid", OLD).await?;
            let again = b.promote_snapshot_to_base(VOL, fx.snap, BASE, Some(REQ)).await.map_err(|e| format!("second retry: {e}"))?;
            ensure(!again, || "a second retry promoted again".into())
        }
        Op::PromoteRefused => {
            let r = b.promote_snapshot_to_base(VOL, fx.snap, BASE, Some(REQ)).await;
            ensure(matches!(r, Err(RouterError::BaseConflict(_))), || format!("retry of a held name: {r:?}"))?;
            ensure(!b.head_manifest(VOL, &format!("bases/{BASE}")).await.map_err(|e| e.to_string())?, || "the refused promote left its base behind".into())?;
            let e = b.load_image_entry(BASE).await.map_err(|e| e.to_string())?.ok_or("the holder's entry is gone")?;
            ensure(e.manifest == BASE, || format!("the holder's entry now names {}", e.manifest))
        }
        Op::Cut => {
            // The owned listing includes a cut that crashed after its marker and before its manifest (by design: the caller can find and
            // delete it), so a listed sequence need not have a manifest yet. A listed sequence WITH a manifest is the first run's cut and the
            // retry answers it. One WITHOUT is burned: a cut's sequence is its W-cut commit's slot (#331, DESIGN-v5.2-delta E3), so the retry
            // commits its own slot, above every marker, and the orphan marker stays listed for the caller to delete.
            let listed = b.list_export_snapshots_owned(VOL, Some("cap1")).await.map_err(|e| e.to_string())?;
            let cs = glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(store), &format!("test/exports/{VOL}"));
            let inc = cs.heads().map_err(|e| e.to_string())?.read(VOL).await.map_err(|e| e.to_string())?.ok_or("no head")?.head().inc;
            let r = b.snapshot_export_owned(VOL, None, Some("cap1")).await.map_err(|e| format!("retry cut: {e}"))?;
            let mut manifested = None;
            for s in &listed {
                if cs.get_snapshot(VOL, inc, *s).await.map_err(|e| e.to_string())?.is_some() {
                    manifested = Some(manifested.map_or(*s, |m: u64| m.max(*s)));
                }
            }
            match manifested {
                Some(s) => ensure(r.sequence == s, || format!("retry cut {} but the first run's cut {s} stands", r.sequence))?,
                None => ensure(listed.iter().all(|s| r.sequence > *s), || format!("retry cut {} reuses a burned marker slot in {listed:?}", r.sequence))?,
            }
            // The unflushed 0xEE died with node A, so a retry with nothing dirty may answer the setup snapshot: never below it.
            ensure(r.sequence >= fx.snap, || format!("cut {} below the setup snapshot {}", r.sequence, fx.snap))?;
            let inc = cs.heads().map_err(|e| e.to_string())?.read(VOL).await.map_err(|e| e.to_string())?.ok_or("no head")?.head().inc;
            ensure(cs.get_snapshot(VOL, inc, r.sequence).await.map_err(|e| e.to_string())?.is_some(), || format!("the answered cut {} has no manifest", r.sequence))?;
            let again = b.snapshot_export_owned(VOL, None, Some("cap1")).await.map_err(|e| format!("second retry: {e}"))?;
            ensure(again.sequence == r.sequence, || "a second retry cut again".into())
        }
        Op::Tag => {
            b.tag_export(VOL, "t1").await.map_err(|e| format!("retry tag: {e}"))?;
            // A tag is a pointer (CT 3.5): an image-index entry naming the snapshot its cut landed, never a manifest copy.
            let e = b.load_image_entry("t1").await.map_err(|e| e.to_string())?.ok_or("the tag's pointer is absent after the retry")?;
            ensure(e.manifest.starts_with("snap/"), || format!("the tag names {}, not a snapshot", e.manifest))?;
            ensure(!b.head_manifest(VOL, "t1").await.map_err(|e| e.to_string())?, || "the tag left a manifest copy".into())?;
            b.tag_export(VOL, "t1").await.map_err(|e| format!("second retry: {e}"))
        }
        Op::ForkOfBase => {
            if let Err(e) = b.create_export(export("child", Some(VOL)), false, Some(&format!("bases/{BASE}")), None).await {
                return Err(format!("retry fork: {e}"));
            }
            let got = reads(b, "child").await?;
            ensure(got.iter().all(|x| *x == OLD), || "the fork reads other bytes than the base".into())
        }
        Op::Attach => {
            // The retry finds the head either untouched (it seizes) or already at (2,0) (it adopts): both grant, and the old holder is fenced.
            for round in 0..2 {
                let f = b.enforce_attach_fence(VOL, 2, 0, None).await.map_err(|e| format!("retry attach {round}: {e}"))?;
                ensure(f == glidefs::block::fence::Fence::Grant, || format!("retry attach {round} at (2,0): {f:?}"))?;
            }
            let old = b.enforce_attach_fence(VOL, 1, 0, None).await.map_err(|e| format!("stale attach: {e}"))?;
            ensure(old == glidefs::block::fence::Fence::Reject, || format!("the stale holder (1,0) after a seize: {old:?}"))
        }
        Op::FlushCommit => {
            // A flush whose commit landed or not: the volume reads a whole write, and the retry commits it (idempotent on the head).
            fill(b, VOL, NEW).await;
            b.drain_export(VOL).await.map_err(|e| format!("retry flush: {e}"))?;
            let got = reads(b, VOL).await?;
            ensure(got.iter().all(|x| *x == NEW), || "the retried write does not read back".into())?;
            b.drain_export(VOL).await.map_err(|e| format!("second retry flush: {e}"))
        }
        Op::Resize => {
            b.resize_export(VOL, 0.02).await.map_err(|e| format!("retry resize: {e}"))?;
            let cs = glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(store), &format!("test/exports/{VOL}"));
            let r = cs.heads().map_err(|e| e.to_string())?.read(VOL).await.map_err(|e| e.to_string())?.ok_or("the resized volume has no head")?;
            let vm = glidefs::block::volume_manifest::VolumeManifest::deserialize(&r.body.manifest).map_err(|e| e.to_string())?;
            ensure(vm.size == (0.02 * 1_073_741_824.0) as u64, || format!("the head's manifest is {} bytes after the retried resize", vm.size))?;
            b.resize_export(VOL, 0.02).await.map_err(|e| format!("second retry resize: {e}"))
        }
        Op::Purge => unreachable!("handled above"),
        Op::DeleteSnapshot => {
            b.delete_export_snapshot(VOL, fx.snap).await.map_err(|e| format!("retry delete: {e}"))?;
            let left = b.list_export_snapshots(VOL).await.map_err(|e| e.to_string())?;
            ensure(!left.contains(&fx.snap), || "the snapshot is listed after its delete".into())?;
            b.delete_export_snapshot(VOL, fx.snap).await.map_err(|e| format!("second retry: {e}"))
        }
    }
}

/// How the cache directory stands against the head's writer mark when the process died (see the module doc).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dir {
    Owns,
    Ahead,
}

/// The attach id the dead process persisted without its seize landing: never the id the head held.
fn ahead_id(k: usize) -> u128 {
    0xA11E_AD00_0000_0000_0000_0000_0000_0000u128 | ((k as u128) << 1) | 1
}

/// Whether the head at this prefix is live and carries a writer mark: the only state a detach's `clear_mark` leaves behind. A head that is absent, unmarked
/// or held by a purge's claim (`Life::Purging`) has no such crash state, so none is replayed. A store error is the harness's, never "no such state".
async fn marked_live(state: &Arc<dyn ObjectStore>) -> Result<bool, String> {
    let cs = glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(state), &format!("test/exports/{VOL}"));
    let heads = cs.heads().map_err(|e| format!("heads: {e}"))?;
    let Some(r) = heads.read(VOL).await.map_err(|e| format!("read the head: {e}"))? else { return Ok(false) };
    Ok(r.head().mark != 0 && r.head().life == glidefs_kernels::head_kernel::Life::Live)
}

/// The store at prefix `k` with the head's writer mark cleared, as a detach (`HeadHandle::clear_mark`) leaves it. Every error is the harness's and fails
/// the test; the caller decides whether this prefix has the state at all ([`marked_live`]).
async fn with_mark_cleared(state: &Arc<dyn ObjectStore>) -> Result<(), String> {
    let cs = glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(state), &format!("test/exports/{VOL}"));
    let heads = cs.heads().map_err(|e| format!("heads: {e}"))?;
    let r = heads.read(VOL).await.map_err(|e| format!("read the head: {e}"))?.ok_or("the head vanished between the check and the clear")?;
    let tok = r.head().tok;
    // A seize that sets no mark: `Replay`'s go-ahead carries mark 0 (`cache_loss::mark_to_set`), the shape a detach's re-attach takes.
    let handle = heads.attach_on(VOL, tok, Some(r), None).await.map_err(|e| format!("attach to clear the mark: {e}"))?;
    handle.clear_mark(tok).await.map_err(|e| format!("clear the mark: {e}"))
}

/// After recovery the directory's attach id and the head's mark agree: the verdict a LATER attach reaches (`cache_loss::attach_verdict`) is never
/// `CacheLost`. A stale id left in the directory over a mark that is not it would refuse the volume's next attach.
async fn dir_and_head_agree(dir: &TempDir, state: &Arc<dyn ObjectStore>) -> Check {
    use glidefs_kernels::cache_loss::{Local, Verdict, attach_verdict};
    let cs = glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(state), &format!("test/exports/{VOL}"));
    let mark = match cs.heads().map_err(|e| e.to_string())?.read(VOL).await.map_err(|e| e.to_string())? {
        Some(r) => r.head().mark,
        None => return Ok(()),
    };
    let local = match std::fs::read(dir.path().join(format!("{VOL}.attach"))) {
        Ok(b) => Local::Attached(u128::from_le_bytes(b.get(..16).filter(|p| b == glidefs::block::local_record::seal(p)).and_then(|p| p.try_into().ok()).ok_or_else(|| "the attach file does not check".to_string())?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Local::Absent,
        Err(e) => return Err(e.to_string()),
    };
    ensure(attach_verdict(mark, local) != Verdict::CacheLost, || format!("a later attach is refused: the head's mark is {mark:#x}, the directory holds {local:?}"))
}

/// Replay `op` at every prefix of its journal. Returns the number of crash states checked.
async fn replay(op: Op) -> usize {
    let store = JournalStore::new();
    let dir_a = TempDir::new().unwrap();
    let a = Arc::new(node(&dir_a, store.clone()).await);
    let fx = setup(op, &a).await;
    store.begin().await;
    if let Err(e) = drive(op, &a, &fx).await {
        panic!("{op:?}: the uncrashed run failed: {e}");
    }
    let n = store.len().await;
    assert!(n > 0, "{op:?}: the operation landed no mutation: nothing to replay");
    let trail = store.trail().await;
    let mut bad = Vec::new();
    let (mut checked, mut ahead) = (0, 0);
    for k in 0..=n {
        for dir_state in [Dir::Owns, Dir::Ahead] {
            let state = store.state_at(k).await;
            let dir_b = TempDir::new().unwrap();
            // The crash is the process's, not the node's: the cache directory survives it. The attach id it holds is the head's writer mark whenever
            // the head has one, because the process persisted the id (fsync'd, renamed, directory synced) BEFORE the CAS that set it
            // (`WriteCache::persist_attach_id`, pinned by the router's `a_blank_create_births_a_head_with_the_writer_mark` and
            // `a_fresh_cache_over_an_undrained_head...`). A recovery on an EMPTY directory would be a lost cache, which the mark refuses
            // (`CacheLost`, bug 22): another crash, covered by the router's cache-loss tests. `Dir::Ahead` is the other window: see the module doc.
            let state: Arc<dyn ObjectStore> = state;
            let heads_at_k = glidefs::block::content_store::ContentStore::new_for_test(Arc::clone(&state), &format!("test/exports/{VOL}"));
            // The fork's child is born with its writer's mark (bug 26) and its id was persisted before that CAS, in either directory state.
            if let Some(r) = heads_at_k.heads().unwrap().read("child").await.unwrap().filter(|r| r.head().mark != 0) {
                std::fs::write(dir_b.path().join("child.attach"), glidefs::block::local_record::seal(&r.head().mark.to_le_bytes())).unwrap();
            }
            if dir_state == Dir::Ahead {
                // Red control (a harness break): `G4_SKIP_AHEAD_PREFIX=<k>` skips that prefix silently, as the old `continue` did; the count check below must go red.
                if std::env::var("G4_SKIP_AHEAD_PREFIX").ok().and_then(|v| v.parse::<usize>().ok()) == Some(k) {
                    continue;
                }
                if !marked_live(&state).await.unwrap_or_else(|e| panic!("{op:?}: prefix {k}/{n}: {e}")) {
                    continue; // no head, an unmarked or not-live one: no such crash state exists
                }
                with_mark_cleared(&state).await.unwrap_or_else(|e| panic!("{op:?}: prefix {k}/{n}: {e}"));
                // The detach that cleared the mark held the head's token, and a token is on disk before its grant is reported
                // (`WriteCache::install_held_token`): the directory holds it. Without it the directory is one another writer has passed.
                let tok = heads_at_k.heads().unwrap().read(VOL).await.unwrap().expect("a marked head").head().tok;
                let held = [((tok >> 64) as u64).to_le_bytes(), (tok as u64).to_le_bytes()].concat();
                std::fs::write(dir_b.path().join(format!("{VOL}.token")), glidefs::block::local_record::seal(&held)).unwrap();
                std::fs::write(dir_b.path().join(format!("{VOL}.attach")), glidefs::block::local_record::seal(&ahead_id(k).to_le_bytes())).unwrap();
                ahead += 1;
            } else if let Some(r) = heads_at_k.heads().unwrap().read(VOL).await.unwrap().filter(|r| r.head().mark != 0) {
                std::fs::write(dir_b.path().join(format!("{VOL}.attach")), glidefs::block::local_record::seal(&r.head().mark.to_le_bytes())).unwrap();
            }
            checked += 1;
            let b = Arc::new(node(&dir_b, Arc::clone(&state)).await);
            let result = match recover(op, &b, &state, &fx, k, n).await {
                Ok(()) => dir_and_head_agree(&dir_b, &state).await,
                e => e,
            };
            if let Err(e) = result {
                let after = if k == 0 { "before any mutation".to_string() } else { format!("after {}", trail[k - 1]) };
                bad.push(format!("  prefix {k}/{n} ({after}), directory {dir_state:?}: {e}"));
            }
        }
    }
    // The ahead state is replayed at EVERY prefix whose head is live and marked, not just some: the count equals the number of such prefixes, counted on
    // the store alone (a prefix the loop skipped silently makes them differ). An op that never has one (a purge's) replays none.
    let mut marked = 0;
    for k in 0..=n {
        if marked_live(&(store.state_at(k).await as Arc<dyn ObjectStore>)).await.unwrap_or_else(|e| panic!("{op:?}: prefix {k}/{n}: {e}")) {
            marked += 1;
        }
    }
    assert_eq!(ahead, marked, "{op:?}: the directory-ahead state was replayed at {ahead} prefixes, but {marked} have a live marked head");
    assert!(ahead > 0 || matches!(op, Op::Purge), "{op:?}: no prefix had a head whose mark could be cleared: the dir-ahead state was never replayed");
    assert!(bad.is_empty(), "{op:?}: {} of {} crash states failed:\n{}", bad.len(), checked, bad.join("\n"));
    eprintln!("{op:?}: {checked} states ({} prefixes; {ahead} with the directory ahead of the head)", n + 1);
    checked
}

macro_rules! replays {
    ($($name:ident: $op:expr,)*) => { $(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() { let n = replay($op).await; eprintln!("{}: {n} crash states replayed", stringify!($name)); }
    )* };
}

replays! {
    promote_replays_at_every_prefix: Op::Promote,
    refused_promote_replays_at_every_prefix: Op::PromoteRefused,
    cut_replays_at_every_prefix: Op::Cut,
    tag_replays_at_every_prefix: Op::Tag,
    fork_of_base_replays_at_every_prefix: Op::ForkOfBase,
    delete_snapshot_replays_at_every_prefix: Op::DeleteSnapshot,
    attach_replays_at_every_prefix: Op::Attach,
    flush_commit_replays_at_every_prefix: Op::FlushCommit,
    resize_replays_at_every_prefix: Op::Resize,
    purge_replays_at_every_prefix: Op::Purge,
}

/// The directory-ahead-of-head state ([`Dir::Ahead`]) on its own, over the attach op's whole journal: recovery proceeds with no `CacheLost` and leaves the
/// directory and the head in agreement. Red under `mut_attach_dir_ahead_refused` (a directory ahead of a clear mark is refused as a lost cache) and
/// `mut_attach_mark_not_persisted` (the seize sets a mark the directory never gets, so the next attach trips on the stale id). Every `replays!` test
/// above runs the same state; this one names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_directory_ahead_of_the_head_recovers_and_agrees() {
    let n = replay(Op::Attach).await;
    eprintln!("a_directory_ahead_of_the_head_recovers_and_agrees: {n} crash states replayed");
}

/// The table covers every op: adding an `Op` without a replay is a compile error in `drive`/`recover`; this keeps the count honest.
#[test]
fn every_wired_op_has_a_replay() {
    assert_eq!(OPS.len(), 10);
}
