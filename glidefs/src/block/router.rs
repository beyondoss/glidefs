#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! Multi-tenant export router for NBD server.
//!
//! Manages multiple NBD exports, each with its own write cache and S3 storage.
//! Supports dynamic export creation/removal for microVM scale-to-zero and live migration.

use crate::block::cache::BlockCache;
use crate::block::owed::CleanupKind;
use crate::block::local_sync::LocalSync;
use crate::block::content_store::{ContentStore, ForkSource, StoreObject, fork_entry, fork_manifest, fork_source_read, fork_source_verdict, SourceHead, get_json_object};
use glidefs_kernels::attempts::{backoff_after, bound, next_try, Next, Site, BACKOFF_CAP_MS, BACKOFF_START_MS};
use glidefs_kernels::copy_verdict::Verdict as CopyVerdict;
use crate::block::content_store::BaseCreate;
use glidefs_kernels::create_kernel;
use crate::block::flush_scheduler::flush_scheduler;
use crate::block::handler::BlockHandler;
use crate::block::pack_index_cache::PackIndexCache;
use crate::block::registry::{FromRef, ImageEntry, ResolvedSource, SnapshotEntry};
use crate::block::metrics::{ExportMetrics, MetricsSnapshot};
use crate::block::state::Active;
use crate::block::volume_manifest::{VerifiedManifest, VolumeManifest};
use crate::block::wal::WalPurge;
use crate::block::write_cache::{CacheError, CutIndex, SnapshotResult, WriteCache, WriteCacheConfig};
use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState};
use crate::config::{ExportConfig, FlushMode};
use crate::task::{self, spawn_supervised};
use std::time::Instant;
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::path::Path;
use serde::Serialize;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use thiserror::Error;
use dashmap::DashMap;
use tokio::sync::{Notify, RwLock, watch};
use tokio::task::JoinHandle;
use serde::Deserialize;
use tracing::{debug, error, info, trace, warn};
use crate::handoff::gate::WriteGate;
use glidefs_kernels::handoff_phase::WritesEnded;

/// How long a teardown waits for the writes admitted before it closed the gate. Past it the teardown still drains, and keeps the writer mark.
/// Under the 30 s default shutdown timeout, so a stop with a write that never ends still drains what it can.
const END_WRITES_WAIT: Duration = Duration::from_secs(10);

/// Close `gate` for good and wait, at most [`END_WRITES_WAIT`], for the writes admitted before to complete. A write that arrives later is held
/// unanswered: a ublk request is reissued to the next daemon (`UBLK_F_USER_RECOVERY_REISSUE`), an NBD session ends with the handler.
/// `None`: a write is still running, so nothing may claim the store has everything.
async fn end_writes(gate: &WriteGate, cache: &WriteCache<Active>) -> Option<WritesEnded> {
    gate.close();
    let deadline = tokio::time::Instant::now() + END_WRITES_WAIT;
    loop {
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        let zc_busy = cache.inner().zc_busy();
        #[cfg(not(all(target_os = "linux", feature = "ublk")))]
        let zc_busy = { let _ = cache; false };
        if let Some(ended) = gate.writes_ended(zc_busy) {
            return Some(ended);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// What a teardown does with the blocks the store lacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloseFor {
    /// A detach or a shutdown: drain them.
    Detach,
    /// A purge, or a close of state that is dropped with them: no drain.
    Discard,
    /// A close that opens again (a resize): they stay in the cache's files, so no drain, and the cache is consumed only over a saved block map
    /// (`export_lifecycle::reopen_close`).
    Reopen,
}

/// Per-transport device-map filenames in `cache_dir`. Each maps
/// `export_name → dev_id` and is rewritten on every device add/remove, so it
/// names exactly the exports this node currently owns a device for. Boot uses
/// these (via `discover_local_exports`) to recover only the node's working set
/// instead of every `export.json` in the shared bucket. Kept in sync with
/// `block::ublk::DEVICE_MAP_FILE` and `block::nbd::DEVICE_MAP_FILE` (private to
/// those modules; the `ublk` one is feature-gated, so we don't reference them
/// across the boundary).
const UBLK_DEVICE_MAP_FILE: &str = "ublk_devices.json";
const NBD_DEVICE_MAP_FILE: &str = "nbd_devices.json";




/// Publish the live manifest under the export's own name (a tag equal to the name, which instd's detach sends: the volume's own manifest).
///
/// That object is guarded by the cache's ETag (every sync is If-Match), so it is written the same way: under `flush_lock`, which every other ETag
/// reader/writer holds (sync, drain, snapshot), so the read-ETag / PUT / store-ETag sequence cannot interleave with another PUT of this key. It publishes
/// the CURRENT in-memory manifest, so the tag can never roll the live manifest back. Any other tag is a pointer (`ExportRouter::point_tag_at`): no
/// manifest is copied (CT 3.5/4.8).
async fn publish_self_tag(
    cache: &WriteCache<Active>,
    content_store: &crate::block::content_store::ContentStore,
    volume_manifest: &Arc<parking_lot::RwLock<VolumeManifest>>,
) -> Result<(), RouterError> {
    let _flush_guard = cache.flush_lock().lock().await;
    cache.publish_change(content_store, volume_manifest, |_| ()).await?;
    Ok(())
}

/// The holder a create writes into its head (T4.14 r17). A create names its node, incarnation and class; one that does not (a recovery of a definition whose head is
/// gone) is refused loudly, except in tests, whose heads belong to node 0.
fn holder_of(who: Option<crate::head::Holder>) -> Result<crate::head::Holder, RouterError> {
    match who {
        Some(w) => Ok(w),
        None if cfg!(any(test, feature = "test-utils")) => Ok(crate::head::Holder::new(0, 0, crate::head::HeadClass::Instance)),
        None => Err(RouterError::Manifest("a create names its holder (node, incarnation, class): none was given".to_string())),
    }
}

/// The file holding this node's holder identity (a sealed record of 16 bytes, little-endian). Its name starts with a `.`, which no export's name
/// does.
const NODE_HOLDER_FILE: &str = ".node-holder";
const NODE_HOLDER_WHAT: &str = "the node's holder identity";

/// How long an open waits for the restamp of a writer it re-opened before the export serves anyway ([`ExportRouter::await_restamps`]).
const RESTAMP_WAIT: Duration = Duration::from_secs(1);

/// The recorded holder: `Some(0)` when none ever was, `None` when the record is damaged.
fn read_node_holder(cache_dir: &std::path::Path) -> Result<Option<u128>, RouterError> {
    match crate::block::local_record::read(&cache_dir.join(NODE_HOLDER_FILE), Some(16), NODE_HOLDER_WHAT) {
        Ok(None) => Ok(Some(0)),
        Ok(Some(b)) => Ok(<[u8; 16]>::try_from(b.as_slice()).ok().map(u128::from_le_bytes)),
        Err(CacheError::LocalDamaged { .. }) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// The definition a head records (`def`, DESIGN-v5.1 s2): the export's `ExportConfig`, serialized once, so one request is one byte string (a retried
/// create finds its own head by it).
fn def_bytes(config: &ExportConfig) -> bytes::Bytes {
    bytes::Bytes::from(serde_json::to_vec(config).expect("an ExportConfig serializes"))
}


tokio::task_local! {
    /// The export this task is resizing, if any: its own steps are the resize's, not foreign operations (`export_lifecycle::lifecycle_gate`: `mine`).
    static RESIZING: String;
}

/// A resize's hold on a name: releases it on drop.
struct ResizeClaim<'a> {
    router: &'a ExportRouter,
    name: String,
}

impl Drop for ResizeClaim<'_> {
    fn drop(&mut self) {
        self.router.resizing.lock().remove(&self.name);
    }
}

/// Errors that can occur during export operations.
#[derive(Error, Debug)]
pub enum RouterError {
    #[error("stale_flush_mode: a newer or conflicting mode has already been applied")]
    StaleFlush,
    #[error("birth_fenced: the name has been retired through this token")]
    BirthFenced,
    #[error("retire_raced: a live volume holds the name")]
    RetireRaced,
    #[allow(dead_code)] // create_export is idempotent, but API layer still matches this
    #[error("Export '{0}' already exists")]
    ExportExists(String),

    #[error("Export '{0}' not found")]
    ExportNotFound(String),

    /// The store holds no head of a volume this node has served (`cache_loss::may_make_head`): a wrong bucket, prefix or pool reads the same, so
    /// its files are kept and nothing is made. A purge `DELETE` releases them.
    #[error("head_absent: the store holds no head of '{0}', which this node has served: its files are kept and nothing is created (check the bucket, prefix and pool; a purge DELETE releases them)")]
    HeadAbsent(String),

    /// A create met a head of another definition at its name: a different volume under the same id (T4.2). A bug, loud; never adopted.
    #[error("name_exists: '{0}' is a head of another definition")]
    NameExists(String),

    /// A create's head write left nothing at the name (the store did not answer and it did not land, or a delete won the race): nothing was
    /// made, and the create repeated writes it again (`manifest_publish::gone_may_be_said`: never `superseded`).
    #[error("retry_later: the create of '{0}' wrote no head, nothing was made")]
    CreateNotWritten(String),

    /// A create met its own head while a purge of that incarnation runs (T4.2): the purge ends within its retry, then the create writes a fresh one.
    #[error("retry_later: a purge of '{0}' is running")]
    RetryLater(String),

    /// A device-map name has no `{name}.pool` record on this node: its pool is unknown, so it is not served and NOT treated as purged (a head
    /// may stand at a pool no record names). Withheld with this message; an operator restores the record or purges the volume.
    #[error("pool_record_missing: '{0}' is in this node's device map but its pool record is gone; not served, not treated as purged")]
    PoolRecordMissing(String),

    /// The caller's `{pool, inc}` is not the current incarnation of the volume (T4.13): another inc at the pool, or another pool for an export
    /// attached here. One code, one meaning: re-read your record. Never retried.
    /// `now`: the incarnation that stands at the pool asked and its holder (`0`: not known), where the refusal has it in hand.
    #[error("stale_record: '{name}' record (pool, inc) is not the current incarnation")]
    StaleRecord { name: String, now: Option<(u128, u128)> },

    /// The head at the request's pool is `Purging`: a purge of the request's own incarnation runs (T4.13: 410 is kept only for this).
    #[error("lineage_lost: the head of '{0}' is being purged")]
    PurgeRunning(String),

    /// A conditional purge's `expect` ({ver, inc}) is not the head's: the caller's read is stale. Nothing was written.
    #[error("expect_mismatch: the head of '{0}' is not what the purge expected")]
    ExpectMismatch(String),

    /// A rollback of an export attached on this node: a live writer's mark is not an operator's to accept (the export is detached first).
    #[error("still_attached: '{0}' is attached on this node; detach it before accepting a cache loss")]
    StillAttached(String),

    /// This node still holds unpublished writes of the volume `name` of `pool`, or a writer mark for them (`local_debt`): it accepts no loss of
    /// them, and opens no other volume over their directory. A detach of that volume publishes them.
    #[error("node_owes: this node still owes '{name}' of pool '{pool}'; detach it here first")]
    NodeOwes { name: String, pool: String },

    /// A rollback named a writer attach whose mark no longer stands: another writer has attached since the refusal it answers.
    #[error("mark_moved: another writer of '{0}' attached since the cache loss was reported; nothing was rolled back (attach again to read the mark that stands)")]
    MarkMoved(String),

    /// The export resident here was superseded (`cache_loss::superseded`): it is closed and the volume opened again, never re-attached.
    #[error("superseded_export: another node attached '{0}' since this node's cache held it")]
    Superseded(String),

    /// A `bases/...` manifest name reached a fork through anything but an `image:` source (DESIGN-v5.2 T1.2): a base is forked only by its image
    /// name, so a volume or snapshot whose name begins `bases/` is not one.
    #[error("'{0}' names a base's manifest: a base is forked as `image:<name>` only")]
    BaseNotByImage(String),

    /// A fork's source was rewritten or deleted between its read and the recheck after the child manifest was PUT (`fork_source_verdict`
    /// is `Rollback`); the child is deleted.
    #[error("fork source '{source_name}' changed or vanished while '{name}' was created from it")]
    ForkSourceChanged { name: String, source_name: String },

    /// A fork of a snapshot into the name of the volume the snapshot was cut from (restore in place) would rewrite the live head with an older
    /// state. Refused (D29): no production state does it, and allowing it widens the hop-chain proof. A restore forks to a new name.
    #[error("restore in place refused: '{0}' cannot be forked from its own snapshot; fork it to a new name")]
    RestoreInPlace(String),

    /// A resize holds the export (`export_lifecycle::lifecycle_gate`): create, attach, detach, purge and promote of it wait for the resize to end.
    /// A volume this node owes and does not serve now; the message says why and what ends it.
    #[error("recovery_failed: {0}")]
    Withheld(String),
    #[error("Export '{0}' is being resized")]
    Resizing(String),

    /// The name's cache is not closed: another detach's teardown runs, or a detach owed and keeps the cache for its retry
    /// (`detach_handoff::entry`). A create, attach or purge of it waits; a detach is resumed.
    #[error("Export '{0}' is being detached")]
    Detaching(String),

    /// The cut a fork of a live volume takes of its source failed: `cause` is about `of`, never about the volume the request names.
    #[error("the cut of fork source '{of}' failed: {cause}")]
    ForkCut { of: String, cause: Box<RouterError> },

    #[error("base '{0}' already exists and holds a different manifest")]
    BaseConflict(String),

    /// Another attempt's base, of the same manifest and not registered, is at the name: a promote still running, or one that died (`promote_plan`,
    /// `Outcome::Held`). The same request sent twice at once is this, not a conflict of content.
    #[error("base '{0}' is held by another promote or bless of the same content that has not registered it; ask again once that one has ended")]
    BaseHeld(String),

    /// A fork failed after it PUT the child's manifest and the rollback could not remove it (or could not tell whether it is there): the manifest
    /// may remain, pinning every pack it names (`object_owner::child_rollback`). `cause` is why the fork failed, `rollback` why the removal did.
    #[error("fork '{name}' failed ({cause}) and its manifest may remain: {rollback}")]
    ForkRollbackFailed { name: String, cause: String, rollback: String },

    #[error("Snapshot {1} of export '{0}' not found")]
    SnapshotNotFound(String, u64),

    #[error(
        "Invalid export name '{0}': must be 1-128 chars, alphanumeric/hyphen/underscore/dot, starting with alphanumeric"
    )]
    InvalidExportName(String),

    #[error(
        "Cannot shrink export '{name}': current size {current_gb}GB, requested {requested_gb}GB"
    )]
    CannotShrink {
        name: String,
        current_gb: f64,
        requested_gb: f64,
    },

    #[error("Cache error: {0}")]
    Cache(#[from] CacheError),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("S3 error: {0}")]
    ObjectStore(#[from] object_store::Error),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Content store error: {0}")]
    ContentStore(#[from] crate::block::content_store::ContentStoreError),

    #[error("Manifest error: {0}")]
    Manifest(String),

    /// A promote stopped with the snapshot standing (a damaged or ambiguous reply, the volume moved under it): the request repeated can
    /// succeed (503).
    #[error("retry_later: {0}")]
    PromoteGaveUp(String),

    /// A forked export's volume manifest is missing, so its lineage (the
    /// base chain its unwritten blocks resolve through) cannot be restored.
    /// Serving it would present an empty disk, so the export is refused.
    #[error(
        "Export '{name}' was forked from '{source_ref}' but its volume manifest is missing; \
         lineage lost, refusing to export (re-fork it)"
    )]
    LineageLost { name: String, source_ref: String },

    #[error(
        "Drain incomplete for '{name}': {remaining} left after {iterations} iterations (blocks not stored yet, or requests still using the volume)"
    )]
    DrainIncomplete {
        name: String,
        remaining: u64,
        iterations: usize,
    },

    /// A newer fence token owns the volume: a purge or promote carrying this token is refused (409). Retrying with the same token cannot
    /// succeed.
    #[error("{op} of '{name}' refused: the volume is owned by a newer token than (generation={generation}, lease_revision={lease_revision}) (fenced)")]
    Fenced { name: String, op: &'static str, generation: u64, lease_revision: u64 },

    /// The volume's holder token could not be read from the store (503): retry.
    #[error("{op} of '{name}' refused: the volume's holder token could not be read from the store; retry")]
    HolderUnreadable { name: String, op: &'static str },

    #[error("Shutdown incomplete: {incomplete_count} export(s) with dirty blocks: {details}")]
    ShutdownIncomplete {
        incomplete_count: usize,
        details: String,
    },

    #[error("OCI pull error: {0}")]
    OciPull(String),

    #[error("Profile error: {0}")]
    Profile(String),

    #[error(
        "Export limit reached: cannot create export '{name}' (router holds {current} of max {max})"
    )]
    ExportLimitReached {
        name: String,
        current: usize,
        max: usize,
    },

    /// The ublk server's pool has no room for the device's queues. The export was not created
    /// with a device; nothing a retry on this node can fix until a device is deleted.
    #[error("ublk queue capacity reached for '{name}': {held} of {capacity} queue slots held, {need} needed")]
    DeviceCapacity {
        name: String,
        held: usize,
        need: usize,
        capacity: usize,
    },

    #[error("Invalid `from` ref: {0}")]
    InvalidFromRef(String),

    #[error("Source not found: {0}")]
    SourceNotFound(String),

    /// A fork's source volume has a head that is not `Live`: its create has not acknowledged it. The fork reads only an acknowledged head (503).
    #[error("fork source '{0}' is still completing its head; retry the request")]
    SourceNotLive(String),

    /// A fork of a live volume is a cut of it plus a fork of that snapshot (DESIGN-v5.2 CT 3.5), and only the node that holds the volume can cut.
    /// This node does not (409): the caller forks a snapshot of the volume, or sends the request to the holder.
    #[error("fork source '{0}' is not held by this node: a fork of a live volume cuts it here; fork a snapshot of it instead")]
    SourceNotHeld(String),

    /// The manifest of a volume the index lists is not in the store (`get_manifest` answered `None`). The same text as
    /// `Manifest`'s, a typed variant: the API answers it `404 manifest_missing:` so a client never reads the text.
    #[error("Manifest error: manifest '{0}' not found")]
    ManifestMissing(String),
}

/// Status of an OCI bless: `state` is `pulling` or `draining` while it runs, then `complete` or `failed`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlessStatus {
    pub state: String,
    pub oci_image: String,
    /// Why it failed. Only with `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// How many failed blesses a node remembers. The oldest is forgotten first; one forgotten is a 404, as is one from before a restart.
const FAILED_BLESSES_KEPT: usize = 256;

/// The blesses a node knows of, by `"{s3_prefix}/{name}"`. A completed one is in neither: its base is in the store.
#[derive(Default)]
struct Blesses {
    running: HashMap<String, BlessStatus>,
    /// Oldest first, at most [`FAILED_BLESSES_KEPT`], none of them running.
    failed: std::collections::VecDeque<(String, BlessStatus)>,
}

impl Blesses {
    /// Start one, unless it runs already: then its status. A new try forgets the last one's failure.
    fn start(&mut self, key: &str, status: &BlessStatus) -> Option<BlessStatus> {
        if let Some(running) = self.running.get(key) {
            return Some(running.clone());
        }
        self.failed.retain(|(k, _)| k != key);
        self.running.insert(key.to_string(), status.clone());
        None
    }

    fn end(&mut self, key: &str, failure: Option<String>) {
        let Some(status) = self.running.remove(key) else { return };
        if failure.is_some() {
            if self.failed.len() == FAILED_BLESSES_KEPT {
                self.failed.pop_front();
            }
            self.failed.push_back((key.to_string(), BlessStatus { state: "failed".to_string(), error: failure, ..status }));
        }
    }
}

/// Status of an in-flight boot-set profile operation.
///
/// `state` is `"running"` while the capture is in flight. Like bless, the
/// in-flight entry is removed on completion or failure — callers observe
/// completion via the `.boot-set.meta` sidecar (the GET handler checks it)
/// and failure as "no in-flight task AND no sidecar".
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProfileStatus {
    pub state: String,
}

/// Parameters for a daemon-side boot-set profile run
/// (`POST /api/profile/{s3_prefix}/{name}`).
#[derive(Clone, Debug)]
pub struct ProfileParams {
    /// Entrypoint override; falls back to the base's recorded runspec.
    pub cmd: Option<String>,
    /// Extra absolute in-image paths to fault under the tracer (unioned with
    /// the runspec's static seed). Lets the caller pin files it composed into
    /// the image into the boot set.
    pub seed_paths: Vec<String>,
    pub fs_type: Option<String>,
    pub runs: u32,
    pub timeout_secs: u64,
    pub force: bool,
    /// `true` refuses the namespaces sandbox (host kernel mounts the fs).
    pub untrusted: bool,
    /// Cap on captured blocks per run.
    pub max_blocks: usize,
}

/// What an export's stored-bytes answer is made of.
struct StoredSource {
    cache: Arc<WriteCache<Active>>,
    vm: Arc<parking_lot::RwLock<VolumeManifest>>,
    content_store: Arc<ContentStore>,
    pack_index_cache: Arc<PackIndexCache>,
}

impl StoredSource {
    fn of(s: &ExportState) -> Self {
        Self {
            cache: Arc::clone(&s.cache),
            vm: Arc::clone(&s.volume_manifest),
            content_store: Arc::clone(&s.content_store),
            pack_index_cache: Arc::clone(&s.pack_index_cache),
        }
    }

    async fn exact(&self) -> Option<u64> {
        crate::block::live_count::held_bytes_exact(&self.cache, &self.vm, &self.content_store, &self.pack_index_cache).await
    }
}

/// Information about an export.
#[derive(Clone, Debug)]
pub struct ExportInfo {
    pub name: String,
    pub size: u64,
    pub readonly: bool,
    pub transport: String,
    pub device: Option<PathBuf>,
    /// The pool holding the volume's head, packs and manifests.
    pub pool: String,
    /// The incarnation of the volume's head.
    pub inc: u128,
    /// The kind the definition records, if any.
    pub kind: Option<crate::config::ExportKind>,
    /// Unflushed bytes waiting to be synced to S3.
    pub dirty_bytes: u64,
    /// Bytes actually stored: non-zero blocks × block_size (dedup and
    /// compression do not reduce it). Always exact or `None`: a chunk whose
    /// count is unknown is computed from its pack indexes before answering, and
    /// if that fails the figure is withheld, never partial. This is what
    /// snapshots and volumes are billed on.
    pub stored_bytes: Option<u64>,
    /// Filesystem used bytes from ext4 superblock (None if not ext4 or read failed).
    pub fs_used_bytes: Option<u64>,
    /// Single-attach fencing token, high half: the orchestrator placement
    /// generation owning this export (0 = un-fenced on this half).
    pub generation: u64,
    /// Single-attach fencing token, low half: the node-lease claim revision
    /// owning this export (0 = un-fenced on this half). Composed with
    /// `generation` into the fence token; see [`crate::block::fence`].
    pub lease_revision: u64,
    /// Cache losses accepted for the volume (the head's `rollbacks`); `None` for an export that holds no head.
    pub rollbacks: Option<u64>,
}

/// Readiness check result for health endpoint.
#[derive(Debug, Serialize)]
pub struct ReadinessStatus {
    pub ready: bool,
    pub exports_count: usize,
    pub cache_writable: bool,
    pub s3_reachable: bool,
}

/// Aggregate stats across all exports for host-level pressure monitoring.
#[derive(Debug, Serialize)]
pub struct AggregateStats {
    pub ssd_utilization: f64,
    pub s3_circuit_state: u8,
    pub total_cache_hits: u64,
    pub total_cache_misses: u64,
    pub total_dirty_bytes: u64,
    pub exports_count: usize,
    /// ublk queue slots held now (a device holds as many as it has queues, and a device being torn down holds its own until they end),
    /// and the most this node can hold (`None`: no device-bearing transport, or nothing bounds it). instd refuses to bid at the cap.
    pub ublk_queues: usize,
    pub ublk_queue_capacity: Option<usize>,
}

/// Response from a snapshot operation.
#[derive(Debug, Serialize)]
pub struct SnapshotResponse {
    pub manifest_etag: Option<String>,
    pub sequence: u64,
    /// Stable logical snapshot id (`"{volume}@{inc}@{sequence}"`). Callers fork from
    /// this via `from: "snapshot:<id>"` — they never handle the raw sequence or
    /// pool. Recorded in the durable snapshot index (when `snapshot_persisted`).
    pub snapshot_id: String,
    /// Whether the versioned snapshot was persisted to S3.
    /// `false` means the manifest was saved but the versioned snapshot key wasn't.
    pub snapshot_persisted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
}

/// One attempt to create a new volume (`ExportRouter::begin_unsaved`), in memory: the pool its store state is in, the token it carried and a random
/// nonce it stamps on every manifest it PUTs (`VolumeManifest::writer`), so its unwind deletes only a manifest this attempt wrote.
pub struct UnsavedAttempt {
    intent: UnsavedIntent,
    /// Set when this attempt's own create wrote the head; empty for one that adopted a head, whose unwind then deletes nothing.
    wrote: std::sync::OnceLock<crate::head::Wrote>,
}

struct UnsavedIntent {
    name: String,
    pool: String,
    generation: u64,
    lease_revision: u64,
    nonce: u128,
}

/// State for a single export.
pub struct ExportState {
    pub handler: Arc<BlockHandler>,
    pub cache: Arc<WriteCache<Active>>,
    pub content_store: Arc<ContentStore>,
    pub pack_index_cache: Arc<PackIndexCache>,
    pub volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
    pub readonly: bool,
    pub metrics: Arc<ExportMetrics>,
    /// The pool whose head key this export holds (T4.13). Set ONLY from the head the export holds; never from a request.
    pub pool: String,
    /// The incarnation of that head (`V_own.inc`). A different inc is a different `ExportState`.
    pub inc: u128,
    /// The kind the definition records ([`ExportConfig::kind`]), answered by `GET /api/exports/{name}`.
    pub kind: Option<crate::config::ExportKind>,
    /// Transport type: "nbd" or "ublk".
    pub transport: String,
    /// Cooldown compaction window (flush cycles, 0 = disabled). Retained so a
    /// resize (remove + recreate) preserves the knob instead of silently
    /// resetting it.
    pub compaction_cooldown: u64,
    /// ublk queues of this export's device ([`ExportConfig::ublk_queues`]); `None` = the server's default. Kept so a resize
    /// (remove + recreate) and a device registered after the export (startup, a heal) get the same count.
    pub ublk_queues: Option<u16>,
    flush_shutdown_tx: watch::Sender<bool>,
    /// Supervised flush task. `Ok(Ok(()))` = clean exit, `Ok(Err(_))` =
    /// caught panic (already logged + counted by spawn_supervised),
    /// `Err(JoinError)` = aborted or unwind-after-catch (rare).
    flush_handle: JoinHandle<Result<(), task::Panicked>>,
    /// Background boot-prefetch / live-count backfill task (if spawned). Aborted on teardown
    /// to release Arc references to cache/content_store/etc.
    prefetch_handle: Option<JoinHandle<Result<(), task::Panicked>>>,
}

/// What a detach whose teardown owed keeps: the parts of the export it still needs to finish (`detach_handoff`). The handler is closed, the device
/// and the flush scheduler are gone; the cache is not closed, so the retry drains it and closes it.
struct Stranded {
    cache: Arc<WriteCache<Active>>,
    content_store: Arc<ContentStore>,
    pack_index_cache: Arc<PackIndexCache>,
    volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
    metrics: Arc<ExportMetrics>,
    /// The handler's write gate: each attempt closes it and asks again that its writes ended, the handler being gone after the first.
    gate: Arc<WriteGate>,
    /// The export's incarnation: what says whose the kept files are.
    inc: u128,
}

/// A name whose export left the router's map but whose cache is not closed (`detach_handoff::Loc::{Closing, Stranded}`).
enum Detaching {
    /// A teardown runs on it.
    Closing,
    /// A teardown ended with something owed and kept the cache for the retry.
    Stranded(Stranded),
}

/// What `claim_for_create` took.
/// One row of `GET /api/heads`: a head and who holds it.
#[derive(Debug, Clone)]
pub struct HeldHead {
    pub name: String,
    /// The head's incarnation (what a conditional purge presents as `expect_inc`).
    pub inc: u128,
    pub ver: u64,
    pub life: crate::head::HeadLife,
    pub holder: u128,
    pub class: crate::head::HeadClass,
    /// Something was committed, cut or indexed under the head (`head::Read::never_written` is its negation).
    pub written: bool,
    /// How many cache losses an operator accepted (`HeadRegister::rollback`): the volume's identity for a consumer that must not trust older state.
    pub rollbacks: u64,
}

/// What the route already read for a create or an attach, so the create does not read it again.
#[derive(Default)]
pub struct Intake {
    /// The base's manifest, read with its index entry (`resolve_source`): a base fork reads nothing else of the base.
    pub base: Option<StoreObject<Arc<VolumeManifest>>>,
    /// The head an attach of an existing volume was admitted on (`admit_record_def`).
    pub head: Option<crate::head::Read>,
    /// The create grant (CE-D1) the route asked for beside its source read: a fork's head create spends it instead of waiting for its own.
    pub grant: Option<Result<crate::head::Granted, crate::head::Error>>,
    /// The open takes up a volume already served (`reopen_export`): it opens the head that is there and never makes one.
    pub reopen: bool,
    /// The token of the request that opens (a create or an attach over the API): a head it finds at a newer one refuses it.
    pub token: Option<u128>,
}

/// The cut a fork of a live volume made of its source: what deletes it when the fork has ended.
struct ForkCut {
    store: Arc<ContentStore>,
    inc: u128,
    sequence: u64,
}

/// A fork's head that `create_export_deferred` left `Creating`: the caller makes it `Live` (`go_live`) beside its local io and answers success only
/// once that is acknowledged (`attach_kernel::attach_fate`). The attach's [`AttachHold`] is marked going-live for as long as it is held.
pub struct PendingLive {
    handle: Arc<crate::head::HeadHandle>,
    /// Milliseconds the create-only head PUT and the source recheck took (the `Live` PUT is timed by the caller, beside its io).
    pub head_create_ms: u64,
    pub recheck_ms: u64,
}

impl PendingLive {
    /// `W-live`: `Creating -> Live`. The one PUT the create's recheck gates.
    pub async fn go_live(&self) -> Result<(), RouterError> {
        self.handle.live().await.map_err(|e| RouterError::ContentStore(e.into()))
    }

    /// The head's handle, to run [`Self::go_live`] without borrowing the whole value.
    pub fn handle(&self) -> Arc<crate::head::HeadHandle> {
        Arc::clone(&self.handle)
    }
}

/// The one attach of a volume name in progress on this daemon (`attach_kernel::attach_admit`): held from before the export map is read until
/// the attach has ended, its unwind included, and released on drop. What installs an export for an attach, and what unwinds one, takes it, so an
/// unwind removes only what its own attach installed.
pub struct AttachHold {
    held: Arc<dashmap::DashMap<String, bool>>,
    name: String,
}

impl AttachHold {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The attach's head is `Creating` and its export about to be visible: every other request for the name is refused too (`is_going_live`).
    fn going_live(&self) {
        if let Some(mut live) = self.held.get_mut(&self.name) {
            *live = true;
        }
    }
}

impl Drop for AttachHold {
    fn drop(&mut self) {
        self.held.remove(&self.name);
    }
}

enum Creating {
    /// The name is held `Closing` (until the mark drops); `None` only when no claim is made (a mutant).
    Held(Option<ClosingMark>),
    /// An export is already served under the name: the create is the idempotent `Ok`.
    Serving,
}

/// Pause a lifecycle operation after it claimed the export name.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub(crate) struct LifecycleGate {
    pub(crate) reached: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}

/// A PUT held between its read of the map and its read of the going-live hold, for tests that interleave a create with it.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub struct LookupGate {
    pub reached: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
}

/// What `claim_export` took.
enum Claim {
    /// Nothing to remove: a detach reports.
    Done,
    /// Another teardown runs on the name.
    Refused,
    /// No export (a purge sweeps the store state, holding the name `Closing` until it ends so a create cannot start under it). The mark keeps the
    /// name reserved; the `SweepHeld` is the kernel's go-ahead for the sweep (`detach_handoff::hold`).
    Absent(Option<(ClosingMark, glidefs_kernels::detach_handoff::SweepHeld)>),
    /// The live export, now `Closing`, and the kernel's go-ahead for the sweep a purge runs after the teardown.
    Live(Box<ExportState>, Option<glidefs_kernels::detach_handoff::SweepHeld>),
    /// A stranded detach's retained state, now `Closing`.
    Strand(Stranded),
}

/// The result of one teardown: what the detach still owes, and the state to retain when something is owed and the cache survives.
struct Teardown {
    owed: u64,
    strand: Option<Stranded>,
}

/// Keep the name reserved through teardown and the entire purge sweep.
/// A cancelled caller drops the returned guard when the worker finishes.
struct ClosingMark {
    detaching: Arc<parking_lot::Mutex<std::collections::HashMap<String, Detaching>>>,
    name: String,
    strand: Option<Stranded>,
}

impl ClosingMark {
    fn finish(mut self, teardown: Teardown) -> (u64, Self) {
        self.strand = teardown.strand;
        (teardown.owed, self)
    }
}

impl Drop for ClosingMark {
    fn drop(&mut self) {
        let mut m = self.detaching.lock();
        if let Some(strand) = self.strand.take() {
            m.insert(std::mem::take(&mut self.name), Detaching::Stranded(strand));
        } else if matches!(m.get(&self.name), Some(Detaching::Closing)) {
            m.remove(&self.name);
        }
    }
}

/// An export this node owes and does not serve (boot recovery or a grow's reopen withheld it): why, and what a retry needs (`config`: its definition when it was read, else the retry reads it).
#[derive(Debug, Clone)]
pub struct Withheld {
    pub fate: glidefs_kernels::export_lifecycle::Fate,
    pub message: String,
    pub config: Option<ExportConfig>,
    pub readonly: bool,
}

/// What `admit_mutation` read of a volume's holder record.
struct HolderRead {
    stored: glidefs_kernels::export_lifecycle::Stored,
    /// The head as read (its version and body): a purge's claim is made on exactly this read (`HeadRegister::claim_at`), with no second GET.
    read: Option<crate::head::Read>,
    manifest: Option<VolumeManifest>,
    cs: Option<Arc<ContentStore>>,
}

/// Which head a claim may be made on, beyond what the token gate admits.
#[derive(Debug, Clone, Copy)]
enum Only {
    /// An unsaved create's own manifest: the one carrying its writer nonce.
    Writer(u128),
    /// What an owed purge was to delete (`object_owner::owed_purge_runs`): the nonce its head carried when the purge failed.
    Owed(u128),
}

/// `{name}.pool`: whose a directory is. `pool`, then the incarnation and `ro`/`rw`; a record with the pool alone is an earlier release's,
/// whose incarnation is not known.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DirRecord {
    pool: String,
    inc: Option<u128>,
    readonly: bool,
}

impl DirRecord {
    fn encode(&self) -> String {
        match self.inc {
            Some(inc) => format!("{}\n{inc:032x}\n{}", self.pool, if self.readonly { "ro" } else { "rw" }),
            None => self.pool.clone(),
        }
    }

    fn parse(bytes: &[u8]) -> Option<Self> {
        let mut lines = std::str::from_utf8(bytes).ok()?.split('\n');
        let pool = lines.next().filter(|p| !p.is_empty())?.to_string();
        let Some(inc) = lines.next() else { return Some(Self { pool, inc: None, readonly: false }) };
        let inc = Some(u128::from_str_radix(inc, 16).ok()?);
        let readonly = match lines.next()? {
            "ro" => true,
            "rw" => false,
            _ => return None,
        };
        lines.next().is_none().then_some(Self { pool, inc, readonly })
    }
}

/// The exports this node owns a device for, and the recoveries that could not even start: `boot_verdict`'s inputs.
#[derive(Debug)]
pub struct LocalExports {
    pub configs: Vec<ExportConfig>,
    /// Mapped exports whose definition could not be read: `(name, error)`.
    pub load_failed: Vec<(String, String)>,
}

/// How often [`ExportRouter::supervise_withheld`] tries the withheld exports again.
const WITHHELD_RETRY: Duration = Duration::from_secs(30);

/// A head error as a request's: typed as every writer's is (`ContentStoreError`), so a purged or re-created head answers `superseded` on
/// every route (`api/refusal.rs`).
impl From<crate::head::Error> for RouterError {
    fn from(e: crate::head::Error) -> Self {
        RouterError::ContentStore(e.into())
    }
}

/// The answer of a create whose head write left nothing at the name: the writer never held a head, so `Gone` may not be said to it.
fn create_left_no_head(name: &str) -> RouterError {
    if glidefs_kernels::manifest_publish::gone_may_be_said(false) {
        return RouterError::ContentStore(crate::head::Error::Gone.into());
    }
    RouterError::CreateNotWritten(name.to_string())
}

/// Maximum drain iterations before giving up (`attempts::Site::DrainPass`). Prevents infinite loops when
/// concurrent writes keep producing new dirty blocks faster than we flush.
fn max_drain_iterations() -> usize {
    bound(Site::DrainPass) as usize
}

/// How long a teardown waits for the last other reference to an export's cache to drop (polls of `CACHE_REF_WAIT_POLL`).
const CACHE_REF_WAIT_POLLS: u32 = 100;
const CACHE_REF_WAIT_POLL: Duration = Duration::from_millis(50);

/// Exports whose figures one list reads from the store at a time.
const LIST_READS: usize = 16;

/// Heads one `GET /api/heads` reads at a time. One after the other, the homelab's pool took 42 s.
const HEAD_READS: usize = 64;

/// Superblock offset in bytes (always 1024 for ext4).
const EXT4_SUPERBLOCK_OFFSET: u64 = 1024;

/// Superblock size in bytes.
const EXT4_SUPERBLOCK_SIZE: u32 = 1024;

/// [`read_fs_used_bytes`] for an answer about an export that may be detached meanwhile. The superblock can be a slow store read, and a handler
/// held across it holds the cache its teardown waits for (`CACHE_REF_WAIT_POLLS`): the read ends when the handler closes, and an export already
/// gone is not read.
async fn fs_used_bytes_until_closed(handler: Weak<BlockHandler>) -> Option<u64> {
    let handler = handler.upgrade()?;
    let closed = handler.closed().clone();
    tokio::select! {
        biased;
        () = closed.cancelled() => None,
        used = read_fs_used_bytes(&handler) => used,
    }
}

/// Read filesystem used bytes from ext4 superblock.
///
/// Returns `None` if the read fails or the data isn't a valid ext4 superblock.
/// This is a best-effort operation - failures are logged but don't propagate.
async fn read_fs_used_bytes(handler: &BlockHandler) -> Option<u64> {
    // Read superblock (at offset 1024, size 1024 bytes).
    let data = match handler.read_without_waiting(EXT4_SUPERBLOCK_OFFSET, EXT4_SUPERBLOCK_SIZE).await {
        Ok(d) => d,
        Err(e) => {
            trace!(error = ?e, "failed to read superblock for fs_used_bytes");
            return None;
        }
    };

    // Parse superblock.
    let sb = match ext4::format::SuperBlock::read_from(&data) {
        Ok(sb) => sb,
        Err(e) => {
            trace!(error = %e, "failed to parse ext4 superblock");
            return None;
        }
    };

    Some(sb.used_bytes())
}

/// Configuration for the export router.
pub struct RouterConfig {
    /// S3/MinIO/etc backend
    pub object_store: Arc<dyn ObjectStore>,
    /// Base S3 path prefix
    pub db_path: String,
    /// Local cache directory
    pub cache_dir: PathBuf,
    /// Block size in bytes for all exports (default, can be overridden per-export)
    pub block_size: usize,
    /// Shared block cache for decompressed block data
    pub clean_cache: Arc<dyn BlockCache>,
    /// Pre-built pack-index cache (with the server's O_DIRECT/sizing policy). When
    /// `None`, the router opens a buffered, default-sized one (CLI/test path).
    pub pack_index_cache: Option<Arc<PackIndexCache>>,
    /// Max concurrent S3 pack uploads across all exports (0 = unlimited).
    pub max_s3_uploads: usize,
    /// Max concurrent S3 pack downloads across all exports (0 = unlimited).
    pub max_s3_downloads: usize,
    /// Default blocks per pack for new exports (from NbdConfig).
    pub default_flush_threshold: usize,
    /// Number of ublk I/O queues per device (Linux + ublk feature only).
    #[cfg_attr(not(all(target_os = "linux", feature = "ublk")), allow(dead_code))]
    pub ublk_nr_queues: u16,
    /// Operator ceiling on ublk devices (`[servers.ublk] max_devices`); lowers the derived capacity.
    pub ublk_max_devices: Option<usize>,
    /// Dead connection timeout for NBD netlink devices (seconds).
    /// Enables kernel-side I/O queueing during restarts. 0 = disabled.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub nbd_dead_conn_timeout: u32,
    /// Maximum total exports the router will host. `create_export` past
    /// this cap returns `RouterError::ExportLimitReached`. Caps the cost
    /// of a tenant repeatedly POSTing /api/exports.
    pub max_exports: usize,
    /// Memory budget (bytes) for the base manifest and boot-set cache. See
    /// `DEFAULT_BASE_CACHE_BYTES`. Sized for the volume scale of
    /// the deployment — 10TB volumes need MB-per-manifest headroom.
    pub base_cache_bytes: usize,
    /// `[profile]` settings for the daemon profile API (`POST /api/profile/…`).
    /// `None` disables the API (requests are rejected with an explanatory error).
    pub profile: Option<crate::config::ProfileConfig>,
}

/// Multi-tenant export router.
///
/// Manages multiple NBD exports, each with independent storage and caching.
pub struct ExportRouter {
    /// Listener-fd registry. NBD/HTTP-API server tasks register their
    /// listener fds here on bind; the handoff predecessor snapshots
    /// the registry, dups every fd, and ships them to the successor
    /// via SCM_RIGHTS so the successor can resume accepting on the
    /// same kernel sockets without dropping in-flight client
    /// connections.
    pub listener_registry: crate::handoff::listener_registry::ListenerRegistry,

    /// Active exports: name → state. Sharded `DashMap` so per-export
    /// lookups don't contend with each other or with create/remove.
    /// Previously a `tokio::sync::RwLock<HashMap<...>>` which serialized
    /// all readers behind any writer — and writers held the lock across
    /// `.await` on slow S3 ops, freezing every other tenant's I/O.
    exports: DashMap<String, ExportState>,

    /// Gate on changing the export set. `PUT` / `DELETE /api/exports/{name}`
    /// hold it shared for their whole run (create + persist + device
    /// register, or remove). A handoff predecessor holds it exclusive from
    /// the successor's HELLO until it exits or aborts, so the export set it
    /// snapshots in HELLO_ACK is the set the successor takes over. See
    /// `handoff/ARCHITECTURE.md`, "Export-set fence".
    lifecycle: Arc<tokio::sync::RwLock<()>>,

    /// Names a resize holds (`export_lifecycle::lifecycle_gate`): every other lifecycle operation on one is refused until the resize's claim guard drops.
    resizing: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// Test-only: the step a resize stops at (`hold_resize_at`).
    #[cfg(test)]
    resize_gate: parking_lot::Mutex<Option<(u8, Arc<LifecycleGate>)>>,

    /// Names whose export left `exports` but whose cache is not closed (`detach_handoff`): `Closing` while a teardown runs, `Stranded` when it
    /// ended with something owed (a holder of the cache, blocks the store lacks) and the retry resumes it.
    detaching: Arc<parking_lot::Mutex<std::collections::HashMap<String, Detaching>>>,

    /// Cap on `exports.len()`. See `RouterConfig::max_exports`.
    max_exports: usize,

    /// Shared object store (S3/MinIO/etc)
    object_store: Arc<dyn ObjectStore>,

    /// Base S3 path prefix
    db_path: String,

    /// Local cache directory
    cache_dir: PathBuf,

    /// Block size for all exports (default, can be overridden per-export)
    block_size: usize,

    /// Shared pack index cache across all exports (v4 block resolution)
    pack_index_cache: Arc<PackIndexCache>,

    /// Shared clean cache across all exports (content-addressed dedup)
    clean_cache: Arc<dyn BlockCache>,

    /// Default blocks per pack for new exports (from global config).
    default_flush_threshold: usize,

    /// Scrubber metrics (global, not per-export)
    scrubber_metrics: Arc<crate::block::scrubber::ScrubberMetrics>,

    /// Shared S3 circuit breaker: opens after 5 consecutive failures, probes after 30s.
    s3_circuit_breaker: Arc<CircuitBreaker>,

    /// Exports whose boot recovery did not end in `Fate::Serve`: not served, answered with a typed error, retried
    /// (`export_lifecycle::boot_fate`). One entry never affects another export.
    withheld: dashmap::DashMap<String, Withheld>,

    /// Global S3 upload concurrency limit (None = unlimited).
    upload_semaphore: Option<Arc<tokio::sync::Semaphore>>,

    /// Global S3 download concurrency limit (None = unlimited).
    download_semaphore: Option<Arc<tokio::sync::Semaphore>>,

    /// Global flush concurrency limit (None = unlimited).
    flush_semaphore: Option<Arc<tokio::sync::Semaphore>>,

    /// SSD utilization ratio (0.0–1.0), updated by capacity monitor.
    /// Shared with BlockHandler instances for write rejection at high utilization.
    ssd_utilization: Arc<AtomicU64>, // f64 bits via to_bits()/from_bits()

    /// Failed steps of an unsaved create's unwind (`glidefs_unsaved_unwind_failures_total`).
    unsaved_failures: AtomicU64,
    /// Forks whose rollback could not remove the child's manifest (`glidefs_fork_rollback_failures_total`).
    fork_rollback_failures: AtomicU64,
    /// Creates whose `Creating -> Live` PUT, run beside the attach's local io, failed: the attach was unwound (`glidefs_create_live_failures_total`).
    unlive_creates: AtomicU64,
    /// Device-map names whose `{name}.pool` record is missing (`glidefs_pool_record_missing_total`): not served, never treated as purged.
    pool_record_missing: AtomicU64,
    /// Names an attach holds ([`AttachHold`]). `true`: its fork head is `Creating` while the `Live` PUT runs beside the attach's io, so every
    /// request for the name is told to retry, never handed the export.
    attaching: Arc<dashmap::DashMap<String, bool>>,
    /// Bases a refused promote left unindexed (`glidefs_unindexed_bases_total`).
    unindexed_bases: AtomicU64,
    /// The store's conditional DELETE (S3 `If-Match`): a refused promote removes the base its own PUT wrote with it, and with nothing else. `None`
    /// on a store without one: the rollback then fails loud and the base stays counted (`unindexed_bases`).
    cond_delete: Option<Arc<dyn crate::metastore::CondDelete>>,
    /// The daemon's metadata store, opened at startup (`metastore::open`): every pool's head register lives in it. Unset only in tests, whose pools
    /// get an object-store stand-in; a production pool without it cannot make a head register.
    meta: Option<Arc<dyn crate::metastore::MetaStore>>,
    /// Test seam (`test-utils` and unit tests): a create stops here, holding its claim, until released.
    #[cfg(any(test, feature = "test-utils"))]
    create_gate: parking_lot::Mutex<Option<Arc<LifecycleGate>>>,
    #[cfg(test)]
    purge_gate: parking_lot::Mutex<Option<Arc<LifecycleGate>>>,
    /// Test hook: holds a purge before it asks the head to accept it.
    #[cfg(test)]
    accept_gate: parking_lot::Mutex<Option<Arc<LifecycleGate>>>,
    /// Test seam: a create's PUT stops after its read of the map, before it reads the going-live hold, until released (`after_map_lookup`).
    #[cfg(any(test, feature = "test-utils"))]
    lookup_gate: parking_lot::Mutex<Option<Arc<LookupGate>>>,
    /// Test seam: a detach stops after its first drain, before it takes the export from the map, until released.
    #[cfg(test)]
    drained_gate: parking_lot::Mutex<Option<Arc<LookupGate>>>,
    /// Failed-create unwinds that left a kernel device or an owed teardown behind (`glidefs_cleanup_failures_total`).
    cleanup_failures: AtomicU64,
    /// Background OCI blesses that failed (`glidefs_bless_failures_total`).
    bless_failures: AtomicU64,
    /// Pressure flushes that outlived their budget (`glidefs_pressure_flush_timeouts_total`).
    pressure_flush_timeouts: AtomicU64,
    /// ublk devices whose unregister failed (handed to the background teardown), by export name: the device number to ask the kernel about. A
    /// retry of the removal finds the name here and answers only once the kernel says the device is gone.
    ublk_owed: parking_lot::Mutex<HashMap<String, i32>>,
    /// Test seam (`test-utils` and unit tests only): every kernel device removal and shutdown fails while set.
    #[cfg(any(test, feature = "test-utils"))]
    device_fault: std::sync::atomic::AtomicBool,
    /// Test-only: a sync of the cache directory fails.
    #[cfg(test)]
    dir_sync_fault: std::sync::atomic::AtomicBool,
    /// Exports whose local files could not all be removed on a path that returns nothing (`glidefs_local_file_remove_failures_total`).
    local_file_remove_failures: AtomicU64,

    /// The process has begun to stop ([`Self::begin_stop`]): set before the first export leaves the map, never cleared.
    stopping: std::sync::atomic::AtomicBool,

    /// This node's holder identity, as the last attach named it (`Holder::id`; `0`: none seen yet), kept in `{cache_dir}/.node-holder` so a
    /// restart judges the directories it reopens (`cache_loss::superseded`).
    node_holder: parking_lot::Mutex<Option<u128>>,

    /// Unpublished blocks dropped with superseded exports (`glidefs_superseded_dropped_blocks_total`).
    superseded_dropped_blocks: AtomicU64,
    /// Child manifests a failed fork could not remove or read, by name, with the bytes the fork sent: owed, settled by the next create of the
    /// name (`settle_owed_child`) and shown as `glidefs_owed_fork_children`. In memory: a restart forgets them (the purge of the name does not
    /// find a fork child's pool; documented in ARCHITECTURE.md).
    owed_fork_children: parking_lot::Mutex<std::collections::HashMap<String, u128>>,
    /// Cuts of forks of live volumes whose delete failed (`glidefs_fork_cuts_leaked`).
    fork_cuts_leaked: std::sync::atomic::AtomicU64,
    /// The purge claims this process made (`W-claim`, the head `Purging`): the purge's own version, which its last step deletes
    /// (`purge_s3_state`). A purge in another process, or after a restart, resumes the claim from the head (`HeadRegister::resume_claim`).
    purge_claims: parking_lot::Mutex<std::collections::HashMap<String, crate::head::Claim>>,
    /// The incarnation a purge of a name began on (the caller's record): `resume_claim` adopts a `Purging` head of this incarnation and no other.
    purge_incs: parking_lot::Mutex<std::collections::HashMap<String, u128>>,
    /// A conditional purge's one read of a head with nothing to clean: `purge_head` deletes on it (`HeadRegister::delete_clean_at`), never re-reading.
    purge_clean_reads: parking_lot::Mutex<std::collections::HashMap<String, (crate::head::Read, bool)>>,
    /// The head handle of an export attached here whose purge the gate admitted on the version the handle holds (`held_purge`): the purge deletes on it
    /// (`HeadHandle::delete_held`) with no GET of the head. A moved head refuses the delete and the purge reads and decides again.
    purge_held: parking_lot::Mutex<std::collections::HashMap<String, Arc<crate::head::HeadHandle>>>,
    /// Cleanups of failed creates and purges that could not finish after the store's retries, by name: owed, replayed by [`Self::settle_owed`]
    /// until the store accepts them, shown as `glidefs_owed_cleanups`, and kept in `owed_journal` so a restart resumes them.
    owed: parking_lot::Mutex<HashMap<String, crate::block::owed::Entry>>,
    owed_journal: crate::block::owed::Journal,
    /// Journal writes and removals that failed (`glidefs_owed_journal_failures_total`): the entry is still in memory, but a restart would lose it.
    owed_journal_failures: AtomicU64,
    /// Replays of owed cleanups attempted (`glidefs_owed_attempts_total`).
    owed_attempts: AtomicU64,
    /// Purges that failed and were booked owed, by error kind (`glidefs_owed_purge_failures_total{kind}`).
    owed_purge_kinds: parking_lot::Mutex<HashMap<&'static str, u64>>,

    /// NBD kernel device manager (Linux only).
    #[cfg(target_os = "linux")]
    nbd_devices: tokio::sync::Mutex<crate::block::nbd::NbdDeviceManager>,

    /// ublk device manager (Linux + ublk feature only).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    ublk_server: Arc<tokio::sync::Mutex<crate::block::ublk::UblkServer>>,
    /// Woken after every ublk commit (the table changed): what a delete waiting for a pending name, and a server swap waiting for idle, wait on. Held
    /// here, not in the server, so a swap cannot strand its waiters.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    ublk_settled: Arc<tokio::sync::Notify>,

    /// The per-node cache of base manifests and boot-sets, revalidated by the read that uses it (DESIGN-v5.2 T5; `block::base_cache`).
    base_cache: Arc<crate::block::base_cache::BaseCache>,

    /// The OCI blesses that run on this node, and the last ones that failed.
    blesses: parking_lot::Mutex<Blesses>,

    /// In-flight boot-set profile tasks: "{s3_prefix}/{name}" → status.
    /// Entries exist only while in-flight;
    /// completion is observable via the `.boot-set.meta` sidecar in S3.
    profile_tasks: RwLock<HashMap<String, ProfileStatus>>,

    /// `[profile]` config from the server settings. `None` when the daemon
    /// was started without one — profile API requests are then rejected.
    profile_config: Option<crate::config::ProfileConfig>,

    /// Owns the lifetime of `cache_dir` when constructed via `new_for_test()`.
    /// `Drop` removes the dir; production routers leave the field `None`.
    #[cfg(test)]
    _test_temp_dir: Option<tempfile::TempDir>,
}

// The files an export owns in `cache_dir` are `local_files::LOCAL_FILE_EXTS` as `{name}.{ext}` (what `local_files::own_file` reads): the cache, the
// flushing file, metadata, the WAL and its lockfiles, the WAL's two rewrite temporaries (`init.rs`, `wal.rs`), the rotation marker, the token with its
// temporary and the pool record (`{name}.pool`, `ExportRouter::write_local_pool`) with its temporary. `{name}.meta.tmp.{id}` carries a counter and
// is swept by `remove_local_files`. The write trace (`GLIDEFS_WRITE_TRACE_DIR`) is an operator's diagnostic output in a directory of the operator's,
// not volume state, and is not removed.
use glidefs_kernels::local_files::{LOCAL_FILE_EXTS, OwnFile, ProbeFile};
use glidefs_kernels::local_debt::{Debt, Open, Step};

/// Remove a file the export owns (`local_files::own_file` named it: the token, not a caller's path, says what goes). A file that is not there is gone
/// already (`Ok`); any other failure is returned, never logged and dropped.
fn remove_file_if_exists(dir: &std::path::Path, own: &OwnFile) -> std::io::Result<()> {
    match std::fs::remove_file(dir.join(own.file_name())) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// An owner tag is a path segment below `so/{h}/{vol}/{inc}/`, never a first segment: it keeps `manifest_names`' rules and may equal a family prefix.
fn validate_owner_name(name: &str) -> Result<(), RouterError> {
    if glidefs_kernels::manifest_names::export_name_admitted(name.as_bytes()) {
        Ok(())
    } else {
        Err(RouterError::InvalidExportName(name.to_string()))
    }
}

/// A volume, base or tag name: `key_grammar::vol_name_admitted` (the charset, and no family's first segment: `h`, `p`, `s`, `manifests`, ...).
pub(crate) fn validate_export_name(name: &str) -> Result<(), RouterError> {
    if glidefs_kernels::key_grammar::vol_name_admitted(name.as_bytes()) {
        Ok(())
    } else {
        Err(RouterError::InvalidExportName(name.to_string()))
    }
}

/// Backoff/restart policy for `run_supervisor_loop`. Pulled out as constants
/// so the unit test can construct a low-latency variant.
struct SupervisorPolicy {
    max_consecutive_panics: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
    stable_threshold: Duration,
}

impl Default for SupervisorPolicy {
    fn default() -> Self {
        Self {
            // After this many back-to-back panics with no stable run between,
            // the supervisor gives up and marks the export degraded.
            max_consecutive_panics: 5,
            initial_backoff: Duration::from_secs(1),
            // Restart attempts past this just sleep 60s each.
            max_backoff: Duration::from_secs(60),
            // If the inner ran at least this long, treat it as a fresh
            // failure (reset the streak). Without this, intermittent
            // failures over a long-running daemon would eventually exceed
            // the cap.
            stable_threshold: Duration::from_secs(300),
        }
    }
}

/// Generic auto-restart supervisor loop. Spawns `make_inner()` as an
/// `AssertUnwindSafe` task, awaits it, restarts on caught panic with backoff,
/// honors `shutdown_rx`, and gives up after the policy's
/// `max_consecutive_panics` (marking the export degraded via the metrics).
///
/// Aborting this supervisor's outer task also aborts the in-flight inner via
/// the `AbortOnDrop` guard — without that, dropping the supervisor's future
/// would only *detach* the inner task and it would keep running.
async fn run_supervisor_loop<F, Fut>(
    label: &str,
    mut shutdown_rx: watch::Receiver<bool>,
    metrics: Arc<ExportMetrics>,
    policy: SupervisorPolicy,
    mut make_inner: F,
) where
    F: FnMut() -> Fut + Send,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    use std::sync::atomic::Ordering;

    struct AbortOnDrop(Option<tokio::task::AbortHandle>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            if let Some(h) = self.0.take() {
                h.abort();
            }
        }
    }

    let mut consecutive_panics: u32 = 0;
    let mut backoff = policy.initial_backoff;

    loop {
        if *shutdown_rx.borrow() {
            info!(supervisor = label, "supervisor shutting down");
            return;
        }

        let started_at = Instant::now();
        let mut inner_handle = task::spawn_supervised("supervised-inner", make_inner());
        let _abort_guard = AbortOnDrop(Some(inner_handle.abort_handle()));

        let result = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => (&mut inner_handle).await,
            res = &mut inner_handle => res,
        };

        match result {
            Ok(Ok(())) => return,
            Ok(Err(panicked)) => {
                metrics.flush_task_panics.fetch_add(1, Ordering::Relaxed);
                if started_at.elapsed() >= policy.stable_threshold {
                    consecutive_panics = 0;
                    backoff = policy.initial_backoff;
                }
                consecutive_panics = consecutive_panics.saturating_add(1);
                if consecutive_panics >= policy.max_consecutive_panics {
                    error!(
                        supervisor = label,
                        consecutive_panics,
                        last_message = %panicked.message,
                        "supervised task panicked too many times in a row; giving up — export is degraded, manual restart required",
                    );
                    metrics.flush_degraded.store(1, Ordering::Relaxed);
                    return;
                }
                warn!(
                    supervisor = label,
                    consecutive_panics,
                    backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
                    last_message = %panicked.message,
                    "supervised task panicked; restarting after backoff",
                );
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = backoff.saturating_mul(2).min(policy.max_backoff);
            }
            Err(je) if je.is_cancelled() => {
                info!(supervisor = label, "supervised task aborted");
                return;
            }
            Err(je) => {
                error!(
                    supervisor = label,
                    error = ?je,
                    "supervised task join error (panic escaped catch_unwind?); marking degraded",
                );
                metrics.flush_degraded.store(1, Ordering::Relaxed);
                return;
            }
        }
    }
}

/// Auto-restarting supervisor for the per-export flush task.
///
/// Thin wrapper around `run_supervisor_loop` that constructs a fresh
/// `flush_scheduler` future per restart from cloned `Arc`s.
#[allow(clippy::too_many_arguments)]
async fn run_flush_supervisor(
    export_name: String,
    cache: Arc<WriteCache<Active>>,
    content_store: Arc<ContentStore>,
    pack_index_cache: Arc<PackIndexCache>,
    volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
    clean_cache: Arc<dyn BlockCache>,
    flush_notify: Arc<Notify>,
    shutdown_rx: watch::Receiver<bool>,
    metrics: Arc<ExportMetrics>,
    flush_semaphore: Option<Arc<tokio::sync::Semaphore>>,
    flush_threshold: Arc<AtomicUsize>,
    compaction_cooldown: u64,
) {
    let supervisor_metrics = Arc::clone(&metrics);
    let inner_shutdown_rx = shutdown_rx.clone();
    let make_inner = move || {
        let cache = Arc::clone(&cache);
        let content_store = Arc::clone(&content_store);
        let pack_index_cache = Arc::clone(&pack_index_cache);
        let volume_manifest = Arc::clone(&volume_manifest);
        let clean_cache = Arc::clone(&clean_cache);
        let flush_notify = Arc::clone(&flush_notify);
        let inner_shutdown = inner_shutdown_rx.clone();
        let inner_metrics = Arc::clone(&metrics);
        let flush_semaphore = flush_semaphore.clone();
        let flush_threshold = Arc::clone(&flush_threshold);
        let export_name = export_name.clone();
        async move {
            flush_scheduler(
                cache,
                content_store,
                pack_index_cache,
                volume_manifest,
                clean_cache,
                flush_notify,
                inner_shutdown,
                inner_metrics,
                flush_semaphore,
                flush_threshold,
                compaction_cooldown,
            )
            .await;
            info!(export = %export_name, "flush scheduler exited");
        }
    };

    run_supervisor_loop(
        "flush",
        shutdown_rx,
        supervisor_metrics,
        SupervisorPolicy::default(),
        make_inner,
    )
    .await;
}

/// A purge between the head's answers: the plan and what it holds.
struct PurgeRun {
    retire: Option<crate::head::Retire>,
    claim: Option<crate::head::Claim>,
    read: Option<crate::head::Read>,
    held_handle: Option<Arc<crate::head::HeadHandle>>,
    conditional: bool,
    plan: glidefs_kernels::purge_plan::Plan,
    next: glidefs_kernels::purge_plan::Next,
    rounds: u32,
    last_err: Option<RouterError>,
    /// The ETag of the image entry the plan read (`ReadImage`): the version its conditional delete names.
    image_etag: Option<String>,
    /// That delete found another version (a promote's entry), so the plan reads the entry again; the head's claim and read stand.
    image_raced: bool,
}

/// A purge the head has accepted: what the discard of the local files takes. Only [`ExportRouter::purge_releasing`] makes one, from
/// [`ExportRouter::accept_purge`]'s answer.
struct Discard {
    go: glidefs_kernels::purge_plan::Accepted,
    run: PurgeRun,
    pool: String,
    cs: Arc<ContentStore>,
    hold: PurgeHold,
}

/// What admission leaves for the plan, by name. Dropped on every way out of [`ExportRouter::purge_as`], a cancelled request's included, so
/// none of it is left for a later purge of the name.
struct PurgeInputs<'a> {
    router: &'a ExportRouter,
    name: &'a str,
}

impl Drop for PurgeInputs<'_> {
    fn drop(&mut self) {
        self.router.purge_clean_reads.lock().remove(self.name);
        self.router.purge_claims.lock().remove(self.name);
        self.router.purge_incs.lock().remove(self.name);
        self.router.purge_held.lock().remove(self.name);
    }
}

/// The name held for a purge from before the head is asked: it reads `Closing` (no create, attach or detach of it starts) while the export, if
/// any, stays in the map and served. Dropped unused (the head refused, or the request was cancelled) it puts back what was there.
struct PurgeHold {
    detaching: Arc<parking_lot::Mutex<std::collections::HashMap<String, Detaching>>>,
    name: String,
    before: Option<Detaching>,
    held: bool,
}

impl PurgeHold {
    fn restore(&mut self, map: &mut std::collections::HashMap<String, Detaching>) {
        if std::mem::take(&mut self.held) {
            match self.before.take() {
                Some(d) => map.insert(self.name.clone(), d),
                None => map.remove(&self.name),
            };
        }
    }
}

impl Drop for PurgeHold {
    fn drop(&mut self) {
        let map = Arc::clone(&self.detaching);
        self.restore(&mut map.lock());
    }
}

/// What a promote of snapshot `sequence` of `name` answers when its copy verdict refuses the source.
pub(crate) fn promote_refused(why: glidefs_kernels::copy_verdict::Why, name: &str, sequence: u64, base_name: &str) -> RouterError {
    use glidefs_kernels::copy_verdict::Why;
    match why {
        Why::SourceGone | Why::SourceTombed => RouterError::SnapshotNotFound(name.to_string(), sequence),
        Why::HeadPurging | Why::IncTombed => RouterError::PurgeRunning(name.to_string()),
        Why::HeadOfAnotherInc => RouterError::StaleRecord { name: name.to_string(), now: None },
        // The volume has no head: it is gone, and a retry finds the same.
        Why::HeadAbsent | Why::CutHeadGone => RouterError::ExportNotFound(name.to_string()),
        Why::SourceChanged => promote_gave_up(name, sequence, base_name, "the snapshot changed while it was being promoted; retry"),
        Why::CutHeadMoved => promote_gave_up(name, sequence, base_name, "the volume was published while it was being promoted; retry"),
    }
}

fn promote_gave_up(name: &str, sequence: u64, base_name: &str, why: &str) -> RouterError {
    RouterError::PromoteGaveUp(format!("promote of snapshot {sequence} of '{name}' to '{base_name}' gave up: {why}"))
}
/// The longest a server swap waits for running ublk registers to commit before it fails loudly.
#[cfg(all(target_os = "linux", feature = "ublk"))]
pub(crate) const UBLK_SWAP_DEADLINE: std::time::Duration = std::time::Duration::from_millis(glidefs_kernels::ublk_reserve_kernel::WAIT_DEADLINE_MS);

/// The conditional DELETE of a router that was given none: every call answers `Err`, so the delete it guards is counted and left, never skipped.
struct NoCondDelete;

#[async_trait::async_trait]
impl crate::metastore::CondDelete for NoCondDelete {
    async fn delete_if_match(&self, _: &object_store::path::Path, _: &str) -> Result<bool, String> {
        Err("the store has no conditional DELETE".to_string())
    }
}

impl ExportRouter {
    /// The store's conditional DELETE (`parse_object_store::s3_conditional_delete`), which the promote rollback needs.
    pub fn with_cond_delete(mut self, cd: Option<Arc<dyn crate::metastore::CondDelete>>) -> Self {
        self.cond_delete = cd;
        self
    }

    /// The conditional DELETE every content store this router builds is given. The server refuses to start without S3's (`cli/server.rs`), so a router
    /// with none exists only where a test removed it: its stores then fail each conditional DELETE, loudly (`NoCondDelete`).
    fn store_cond_delete(&self) -> Arc<dyn crate::metastore::CondDelete> {
        self.cond_delete.clone().unwrap_or_else(|| Arc::new(NoCondDelete))
    }

    /// The metadata store every pool's head register lives in (S3 Standard or DynamoDB, as `[metastore]` says).
    pub fn with_metastore(mut self, meta: Arc<dyn crate::metastore::MetaStore>) -> Self {
        self.meta = Some(meta);
        self
    }

    /// Create a new export router.
    pub async fn new(config: RouterConfig) -> Result<Self, RouterError> {
        let node_holder = read_node_holder(&config.cache_dir)?;
        let s3_circuit_breaker = Arc::new(CircuitBreaker::new(
            CircuitBreakerConfig::consecutive(5)
                // Guest requests wait for the store to come back (`BlockHandler::ride_out`), so an open circuit asks again soon: at most
                // three requests a second reach a store that is down.
                .reset_timeout(Duration::from_secs(1))
                .half_open_permits(3),
        ));

        let upload_semaphore = if config.max_s3_uploads > 0 {
            Some(Arc::new(tokio::sync::Semaphore::new(config.max_s3_uploads)))
        } else {
            None
        };
        let download_semaphore = if config.max_s3_downloads > 0 {
            Some(Arc::new(tokio::sync::Semaphore::new(
                config.max_s3_downloads,
            )))
        } else {
            None
        };
        // Flush semaphore mirrors upload semaphore: prevents flushes from
        // compressing data faster than S3 can drain it (compressed blocks
        // sit in memory between rayon completion and upload permit acquisition).
        let flush_semaphore = upload_semaphore
            .as_ref()
            .map(|s| Arc::new(tokio::sync::Semaphore::new(s.available_permits())));

        let pack_index_cache = match config.pack_index_cache {
            Some(c) => c,
            None => Arc::new(
                PackIndexCache::open(&config.cache_dir)
                    .await
                    .map_err(|e| RouterError::Manifest(format!("pack index cache: {e}")))?,
            ),
        };


        let base_cache = Arc::new(crate::block::base_cache::BaseCache::new(config.base_cache_bytes));

        // Build device managers before moving config.cache_dir.
        #[cfg(target_os = "linux")]
        let nbd_devices = tokio::sync::Mutex::new(
            crate::block::nbd::NbdDeviceManager::new()
                .with_cache_dir(config.cache_dir.clone())
                .with_dead_conn_timeout(config.nbd_dead_conn_timeout),
        );
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        let ublk_server = Arc::new(tokio::sync::Mutex::new(
            crate::block::ublk::UblkServer::new()
                .with_nr_queues(config.ublk_nr_queues)
                .with_max_devices(config.ublk_max_devices)
                .with_cache_dir(config.cache_dir.clone()),
        ));

        let (owed_journal, owed, unreadable) = crate::block::owed::Journal::open(&config.cache_dir);
        for (file, why) in &unreadable {
            error!(%file, %why, "an owed-cleanup entry could not be read: left in {}/owed for an operator", config.cache_dir.display());
        }
        if !owed.is_empty() {
            warn!(owed = owed.len(), "resuming cleanups the last process still owed");
        }
        // Tests run on stores with no conditional DELETE: they get the test-only stand-in. A production router gets the store's from the server.
        #[cfg(any(test, feature = "test-utils"))]
        let cond_delete: Option<Arc<dyn crate::metastore::CondDelete>> = Some(Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&config.object_store))));
        #[cfg(not(any(test, feature = "test-utils")))]
        let cond_delete: Option<Arc<dyn crate::metastore::CondDelete>> = None;
        Ok(Self {
            listener_registry: crate::handoff::listener_registry::ListenerRegistry::new(),
            exports: DashMap::new(),
            lifecycle: Arc::new(tokio::sync::RwLock::new(())),
            resizing: parking_lot::Mutex::new(std::collections::HashSet::new()),
            #[cfg(test)]
            resize_gate: parking_lot::Mutex::new(None),
            detaching: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
            max_exports: config.max_exports,
            // Every request of every export is waited for by the bytes it carries (`bounded_store`): uploads run under a `flush_lock` an attach takes.
            object_store: Arc::new(crate::block::bounded_store::BoundedStore::new(config.object_store)),
            db_path: config.db_path,
            cache_dir: config.cache_dir,
            block_size: config.block_size,
            pack_index_cache,
            clean_cache: config.clean_cache,
            default_flush_threshold: config.default_flush_threshold,
            scrubber_metrics: Arc::new(crate::block::scrubber::ScrubberMetrics::new()),
            s3_circuit_breaker,
            withheld: dashmap::DashMap::new(),
            upload_semaphore,
            download_semaphore,
            flush_semaphore,
            ssd_utilization: Arc::new(AtomicU64::new(0f64.to_bits())),
            unsaved_failures: AtomicU64::new(0),
            fork_rollback_failures: AtomicU64::new(0),
            unlive_creates: AtomicU64::new(0),
            pool_record_missing: AtomicU64::new(0),
            attaching: Arc::new(dashmap::DashMap::new()),
            unindexed_bases: AtomicU64::new(0),
            cond_delete,
            meta: None,
            #[cfg(any(test, feature = "test-utils"))]
            create_gate: parking_lot::Mutex::new(None),
            #[cfg(test)]
            purge_gate: parking_lot::Mutex::new(None),
            #[cfg(test)]
            accept_gate: parking_lot::Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            lookup_gate: parking_lot::Mutex::new(None),
            #[cfg(test)]
            drained_gate: parking_lot::Mutex::new(None),
            cleanup_failures: AtomicU64::new(0),
            bless_failures: AtomicU64::new(0),
            pressure_flush_timeouts: AtomicU64::new(0),
            ublk_owed: parking_lot::Mutex::new(HashMap::new()),
            #[cfg(any(test, feature = "test-utils"))]
            device_fault: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            dir_sync_fault: std::sync::atomic::AtomicBool::new(false),
            local_file_remove_failures: AtomicU64::new(0),
            stopping: std::sync::atomic::AtomicBool::new(false),
            node_holder: parking_lot::Mutex::new(node_holder),
            superseded_dropped_blocks: AtomicU64::new(0),
            owed_fork_children: parking_lot::Mutex::new(std::collections::HashMap::new()),
            fork_cuts_leaked: std::sync::atomic::AtomicU64::new(0),
            purge_claims: parking_lot::Mutex::new(std::collections::HashMap::new()),
            purge_incs: parking_lot::Mutex::new(std::collections::HashMap::new()),
            purge_clean_reads: parking_lot::Mutex::new(std::collections::HashMap::new()),
            purge_held: parking_lot::Mutex::new(std::collections::HashMap::new()),
            owed: parking_lot::Mutex::new(owed.into_iter().map(|c| (c.key(), Self::new_entry(c))).collect()),
            owed_journal,
            owed_journal_failures: AtomicU64::new(unreadable.len() as u64),
            owed_attempts: AtomicU64::new(0),
            owed_purge_kinds: parking_lot::Mutex::new(HashMap::new()),
            #[cfg(target_os = "linux")]
            nbd_devices,
            #[cfg(all(target_os = "linux", feature = "ublk"))]
            ublk_server,
            #[cfg(all(target_os = "linux", feature = "ublk"))]
            ublk_settled: Arc::new(tokio::sync::Notify::new()),
            base_cache,
            blesses: parking_lot::Mutex::default(),
            profile_tasks: RwLock::new(HashMap::new()),
            profile_config: config.profile,
            #[cfg(test)]
            _test_temp_dir: None,
        })
    }

    /// Get a reference to the shared clean cache (for scrubber).
    pub fn clean_cache(&self) -> &Arc<dyn BlockCache> {
        &self.clean_cache
    }

    /// The node's base manifest and boot-set cache (`glidefs_base_cache_*`).
    pub fn base_cache(&self) -> &crate::block::base_cache::BaseCache {
        &self.base_cache
    }

    /// Get the shared scrubber metrics (for scrubber + prometheus).
    pub fn scrubber_metrics(&self) -> &Arc<crate::block::scrubber::ScrubberMetrics> {
        &self.scrubber_metrics
    }

    /// Collect all known block hashes from active exports.
    ///
    /// Walks all VolumeManifest pack_ids and queries PackIndexCache for block
    /// hashes. Used by the background scrubber to know which cached blocks to
    /// verify. Results are best-effort — cold (uncached) pack indices return no
    /// hashes for those packs.
    pub async fn collect_block_hashes(&self) -> Vec<crate::block::block_map::Blake3Hash> {
        use std::collections::{HashMap, HashSet};

        // Group (chunk_idx → pack_ids) directly under the manifest lock,
        // avoiding an intermediate Vec of all pairs.
        let packs_by_chunk: HashMap<u32, Vec<crate::block::pack_ref::PackRef>> = {
            let mut map: HashMap<u32, Vec<crate::block::pack_ref::PackRef>> = HashMap::new();
            for entry in self.exports.iter() {
                let vm = entry.value().volume_manifest.read();
                for (chunk_idx, pack_id) in vm.all_pack_ids() {
                    map.entry(chunk_idx).or_default().push(pack_id);
                }
            }
            map
        };

        // Query PackIndexCache per-chunk. Global HashSet deduplicates across
        // chunks (same block hash can appear in multiple packs).
        let mut all_hashes = HashSet::new();
        for pack_ids in packs_by_chunk.values() {
            let chunk_hashes = self.pack_index_cache.known_hashes(pack_ids).await;
            all_hashes.extend(chunk_hashes);
        }
        all_hashes.into_iter().collect()
    }

    /// Warm the PackIndexCache for all active exports (v4 cold-start prefetch).
    ///
    /// In v4, pack indices are fetched on-demand (on first cold read, all pack
    /// indices for a chunk are prefetched in parallel). This function provides
    /// an explicit warm-up on server start, reducing first-read latency for
    /// all known packs across all exports.
    pub async fn prefetch_chunk_metas(&self) -> usize {
        use futures::stream::StreamExt;

        // Collect all (chunk_idx, pack_id, content_store) triples under lock.
        let to_fetch: Vec<(u32, crate::block::pack_ref::PackRef, Arc<ContentStore>)> = {
            let mut triples = Vec::new();
            for entry in self.exports.iter() {
                let cs = Arc::clone(&entry.value().content_store);
                let vm = entry.value().volume_manifest.read();
                for (chunk_idx, pack_id) in vm.all_pack_ids() {
                    triples.push((chunk_idx, pack_id, Arc::clone(&cs)));
                }
            }
            triples
        };

        if to_fetch.is_empty() {
            return 0;
        }

        // Filter out packs already in cache and fetch uncached ones in parallel.
        // The cache check and S3 fetch are combined into a single stream to avoid
        // a sequential O(N) await loop for the filter step.
        info!(total = to_fetch.len(), "prefetching pack indices from S3");
        let pic = Arc::clone(&self.pack_index_cache);
        let fetched: usize = futures::stream::iter(to_fetch)
            .map(|(chunk_idx, pack_id, cs)| {
                let pic = Arc::clone(&pic);
                async move {
                    // Fast path: already cached — no S3 fetch needed.
                    if pic.get_entries(pack_id).await.is_some() {
                        return 0;
                    }
                    match cs.get_pack_index(chunk_idx, pack_id).await {
                        Ok(entries) => {
                            pic.insert_entries(pack_id, &entries);
                            1usize
                        }
                        Err(e) => {
                            warn!(chunk_idx, %pack_id, error = %e, "pack index prefetch failed");
                            0
                        }
                    }
                }
            })
            .buffer_unordered(32)
            .fold(0usize, |acc, n| async move { acc + n })
            .await;

        info!(fetched, "pack index prefetch complete");
        fetched
    }

    /// Get the current S3 circuit breaker state for observability.
    pub fn s3_circuit_state(&self) -> CircuitState {
        self.s3_circuit_breaker.state()
    }

    /// Get the cache directory path (for capacity monitor `statvfs`).
    pub fn cache_dir(&self) -> &std::path::Path {
        &self.cache_dir
    }

    /// Get the current SSD utilization ratio (for Prometheus metrics).
    pub fn ssd_utilization(&self) -> f64 {
        f64::from_bits(self.ssd_utilization.load(Ordering::Relaxed))
    }

    /// Set the SSD utilization ratio (called by capacity monitor).
    pub fn set_ssd_utilization(&self, ratio: f64) {
        self.ssd_utilization
            .store(ratio.to_bits(), Ordering::Relaxed);
    }

    /// Flush dirty packs from the dirtiest exports under SSD pressure.
    ///
    /// Does NOT free SSD space — data files retain physical allocation.
    /// Purpose: ensure data reaches S3 (portability) before potential disk full.
    ///
    /// Acquires the per-export `flush_lock` via `try_lock` to serialize with
    /// the flush scheduler and drain paths. Skips exports where a flush is
    /// already in progress. Syncs the manifest after flushing so uploaded
    /// packs are always referenced (prevents orphaned packs on crash).
    pub async fn pressure_flush(&self) {
        // Clone Arc'd components under read lock, then release it so we don't
        // block export lifecycle operations (create/remove/shutdown) during flush.
        let mut targets: Vec<_> = self
            .exports
            .iter()
            .filter(|e| e.value().cache.dirty_block_count() > 0)
            .map(|e| {
                let s = e.value();
                (
                    e.key().clone(),
                    s.cache.dirty_block_count(),
                    Arc::clone(&s.cache),
                    Arc::clone(&s.content_store),
                    Arc::clone(&s.pack_index_cache),
                    Arc::clone(&s.volume_manifest),
                    Arc::clone(&s.metrics),
                )
            })
            .collect();
        targets.sort_by(|a, b| b.1.cmp(&a.1));
        for (name, _, cache, cs, cmc, vm, metrics) in targets.iter().take(8) {
            // Skip exports already being flushed (drain, snapshot, scheduler).
            let Ok(_flush_guard) = cache.flush_lock().try_lock() else {
                continue;
            };
            match cache.flush_packs(cs, cmc, vm, Some(&self.clean_cache)).await {
                Ok((stats, _)) if stats.packs_uploaded > 0 => {
                    if let Err(e) = cache.sync_manifest_locked(cs, vm).await {
                        // Counted as the export's flush error (`record_flush_error`): the packs are uploaded but unreferenced until the next publish.
                        metrics.record_flush_error();
                        warn!(export = %name, error = %e, "pressure flush manifest sync failed");
                    }
                    info!(export = %name, packs = stats.packs_uploaded, "pressure flush");
                }
                Err(e) => {
                    metrics.record_flush_error();
                    warn!(export = %name, error = %e, "pressure flush failed");
                }
                _ => {}
            }
        }
    }

    // =========================================================================
    // The definition lives in the head (`head.def`); no object of its own (T4.1)
    // =========================================================================

    /// The definition and incarnation of the head of `name` at `pool`: `None` when there is none. A name is never mapped to a pool: `pool` is the
    /// caller's (the route's, or the node's own record of what it attached, [`Self::local_pool`]).
    pub async fn read_definition(&self, name: &str, pool: &str) -> Result<Option<ExportConfig>, RouterError> {
        validate_export_name(name)?;
        Ok(self.read_def(name, pool).await?.map(|(c, _)| c))
    }

    async fn read_def(&self, name: &str, pool: &str) -> Result<Option<(ExportConfig, u128)>, RouterError> {
        let heads = self.content_store_for_prefix(pool).heads()?;
        let Some(read) = heads.read(name).await.map_err(|e| RouterError::ContentStore(e.into()))? else { return Ok(None) };
        let config: ExportConfig = serde_json::from_slice(&read.body.def)?;
        Ok(Some((config, read.head().inc)))
    }

    /// The source the volume's definition names, for a durable record of its lineage (a snapshot entry's parent). A read that failed is refused
    /// with its own error, never recorded as "no lineage" (`export_lifecycle::lineage_record`).
    async fn recorded_source(&self, name: &str, pool: &str) -> Result<Option<String>, RouterError> {
        use glidefs_kernels::export_lifecycle::{DefRead, Lineage, lineage_record};
        let read = self.read_def(name, pool).await.map(|r| r.map(|(c, _)| c));
        let seen = match &read {
            Ok(Some(c)) if c.source.is_some() => DefRead::Source,
            Ok(Some(_)) => DefRead::NoSource,
            Ok(None) => DefRead::Missing,
            Err(_) => DefRead::Failed,
        };
        match lineage_record(seen) {
            Lineage::WithSource | Lineage::WithoutSource => Ok(read.ok().flatten().and_then(|c| c.source)),
            Lineage::Refuse => Err(match read {
                Err(e) => e,
                Ok(_) => RouterError::Manifest(format!("the lineage of '{name}' is unknown")),
            }),
        }
    }

    /// [`Self::recorded_source`] for a volume this node holds: the writer holds the head it last wrote (`HeadHandle::current`), and its definition is the
    /// one the lineage record needs, so a cut reads no head for it (its own recheck is the cut's one read of the head). A cache with no handle reads.
    async fn held_source(&self, cache: &WriteCache<Active>, name: &str, pool: &str) -> Result<Option<String>, RouterError> {
        match cache.head_handle() {
            Some(handle) => {
                let (_, body) = handle.current().await;
                Ok(serde_json::from_slice::<ExportConfig>(&body.def)?.source)
            }
            None => self.recorded_source(name, pool).await,
        }
    }

    /// Whether `name` is attached in this process.
    pub fn is_attached(&self, name: &str) -> bool {
        self.exports.contains_key(name)
    }

    /// The incarnation of the head of `name` at `pool`, or `None` when there is none. A read of the head, for a caller that holds the pool.
    pub async fn head_incarnation(&self, name: &str, pool: &str) -> Result<Option<u128>, RouterError> {
        validate_export_name(name)?;
        let heads = self.content_store_for_prefix(pool).heads()?;
        Ok(heads.read(name).await.map_err(|e| RouterError::ContentStore(e.into()))?.map(|r| r.head().inc))
    }

    /// `GET /api/exports/{name}` for a volume not attached here (T4.12, "store"): the head at `pool`, answered as an [`ExportInfo`]. Size and geometry come from the
    /// head's manifest, kind and transport from its definition; nothing is attached, so no device, no dirty bytes and no exact stored size.
    pub async fn stored_export_info(&self, name: &str, pool: &str) -> Result<Option<ExportInfo>, RouterError> {
        validate_export_name(name)?;
        let heads = self.content_store_for_prefix(pool).heads()?;
        let Some(read) = heads.read(name).await.map_err(|e| RouterError::ContentStore(e.into()))? else { return Ok(None) };
        let vm = VolumeManifest::deserialize(&read.body.manifest).map_err(|e| RouterError::Manifest(format!("head manifest of '{name}': {e}")))?;
        let def: Option<ExportConfig> = serde_json::from_slice(&read.body.def).ok();
        let tok = read.head().tok;
        Ok(Some(ExportInfo {
            name: name.to_string(),
            size: vm.size,
            readonly: false,
            transport: def.as_ref().map_or("nbd", |d| d.transport()).to_string(),
            device: None,
            pool: pool.to_string(),
            inc: read.head().inc,
            kind: def.as_ref().and_then(|d| d.kind),
            dirty_bytes: 0,
            stored_bytes: None,
            fs_used_bytes: None,
            generation: (tok >> 64) as u64,
            lease_revision: tok as u64,
            rollbacks: Some(read.head().rollbacks),
        }))
    }

    /// The request's `{pool, inc}` against the volume's current incarnation (T4.12, T4.13). An export attached here answers from its map entry
    /// (pool and inc are set only from the head it holds); a name not in the map answers from the head at `pool`: no head is `ExportNotFound`,
    /// a `Purging` head is `PurgeRunning`, another inc is `StaleRecord`. A name is never mapped to a pool: `pool` is the caller's.
    pub async fn admit_record(&self, name: &str, pool: &str, inc: Option<u128>) -> Result<(), RouterError> {
        self.admit_record_inner(name, pool, inc, false).await.map(|_| ())
    }

    /// [`Self::admit_record`] for an attach of a volume not in the map, which also takes the definition from the head the check read
    /// (`head.def`, T4.1): one read answers both, there is no second object to ask. `None` is an export attached here.
    /// The head read comes back with it: the create and the fence that follow decide on that read, so an attach of an existing head is one GET.
    pub async fn admit_record_def(&self, name: &str, pool: &str, inc: Option<u128>) -> Result<Option<(ExportConfig, crate::head::Read)>, RouterError> {
        self.admit_record_inner(name, pool, inc, true).await
    }

    async fn admit_record_inner(&self, name: &str, pool: &str, inc: Option<u128>, want_def: bool) -> Result<Option<(ExportConfig, crate::head::Read)>, RouterError> {
        validate_export_name(name)?;
        if let Some(entry) = self.exports.get(name) {
            let s = entry.value();
            return if s.pool == pool && (inc.is_none_or(|i| s.inc == i) || cfg!(feature = "mut_map_ignores_inc")) { Ok(None) } else { Err(RouterError::StaleRecord { name: name.to_string(), now: (s.pool == pool).then_some((s.inc, 0)) }) };
        }
        let heads = self.content_store_for_prefix(pool).heads()?;
        match heads.read(name).await.map_err(|e| RouterError::ContentStore(e.into()))? {
            None => Err(RouterError::ExportNotFound(name.to_string())),
            Some(r) if inc.is_some_and(|i| r.head().inc != i) => Err(RouterError::StaleRecord { name: name.to_string(), now: Some((r.head().inc, r.head().holder)) }),
            Some(r) if r.head().life == crate::head::HeadLife::Purging => Err(RouterError::PurgeRunning(name.to_string())),
            Some(r) if want_def => Ok(Some((serde_json::from_slice(&r.body.def)?, r))),
            Some(_) => Ok(None),
        }
    }

    /// Remember this node's holder identity from an attach that names it, durably. Written only when it changes (once per node), or over a
    /// damaged record.
    fn note_node_holder(&self, who: Option<crate::head::Holder>) -> Result<(), RouterError> {
        let mut held = self.node_holder.lock();
        let Some(id) = glidefs_kernels::cache_loss::holder_to_record(held.unwrap_or(0), who.map(|w| w.id)) else { return Ok(()) };
        std::fs::create_dir_all(&self.cache_dir)?;
        let tmp = self.cache_dir.join(format!("{NODE_HOLDER_FILE}.tmp"));
        crate::block::local_record::write_tmp(&tmp, &id.to_le_bytes())?;
        std::fs::rename(&tmp, self.cache_dir.join(NODE_HOLDER_FILE))?;
        std::fs::File::open(&self.cache_dir)?.sync_all()?;
        *held = Some(id);
        Ok(())
    }

    /// `None`: not known yet. An error: the record is damaged and no attach has named the holder since.
    fn node_holder(&self) -> Result<Option<u128>, CacheError> {
        match *self.node_holder.lock() {
            Some(id) => Ok(Some(id).filter(|id| *id != 0)),
            None => Err(crate::block::local_record::damaged(&self.cache_dir.join(NODE_HOLDER_FILE), NODE_HOLDER_WHAT)),
        }
    }

    /// `cache_loss::superseded`, over this node's holder identity, read only where the answer turns on it (`cache_loss::superseded_whoever`):
    /// a damaged record of it refuses nothing else.
    fn judge_superseded(&self, head: crate::head::KernelHead, inc: Option<u128>, local: glidefs_kernels::cache_loss::Local, held: u128) -> Result<bool, CacheError> {
        match glidefs_kernels::cache_loss::superseded_whoever(head, inc, local, held) {
            Some(superseded) => Ok(superseded),
            None => Ok(glidefs_kernels::cache_loss::superseded(head, inc, local, self.node_holder()?, held)),
        }
    }

    /// Whether a handoff successor's cache of `name` was superseded before the handoff (`cache_loss::superseded`) over the head `head`.
    pub(crate) fn successor_superseded(&self, cache: &WriteCache<Active>, head: crate::head::KernelHead) -> Result<bool, RouterError> {
        Ok(self.judge_superseded(head, None, cache.local_attach_id()?, cache.held_composite())?)
    }

    /// Unpublished blocks dropped with superseded exports (`glidefs_superseded_dropped_blocks_total`).
    pub fn superseded_dropped_blocks(&self) -> u64 {
        self.superseded_dropped_blocks.load(Ordering::Relaxed)
    }

    /// Whether what the resident (or stranded) cache of `name` owes can never be published, over the head as it is now in `content_store`'s pool:
    /// a purge has the volume (`cache_loss::purged`) or a newer writer does (`cache_loss::superseded`).
    async fn superseded_now(&self, name: &str, cache: &WriteCache<Active>, content_store: &ContentStore, inc: Option<u128>) -> Result<bool, RouterError> {
        let head = content_store.heads()?.read_raw(name).await.map_err(|e| RouterError::ContentStore(e.into()))?;
        let Some(head) = head else { return Ok(false) };
        if glidefs_kernels::cache_loss::purged(head.head().life) {
            return Ok(true);
        }
        Ok(self.judge_superseded(*head.head(), inc, cache.local_attach_id()?, cache.held_composite())?)
    }

    /// The resident export of `name` is an older incarnation than the caller's record (`pool`, `inc`), and that record is the head's: the
    /// volume was purged and created again since. The export is superseded, not the record stale.
    pub(crate) async fn resident_is_older_incarnation(&self, name: &str, pool: &str, inc: u128) -> Result<bool, RouterError> {
        let Some((cache, held)) = self.exports.get(name).map(|e| (Arc::clone(&e.value().cache), e.value().inc)) else { return Ok(false) };
        if held == inc {
            return Ok(false);
        }
        let content_store = self.content_store_for_prefix(pool);
        let head = content_store.heads()?.read_raw(name).await.map_err(|e| RouterError::ContentStore(e.into()))?;
        if head.as_ref().is_none_or(|r| r.head().inc != inc) {
            return Ok(false);
        }
        self.superseded_now(name, &cache, &content_store, Some(held)).await
    }

    /// Close an export this node was superseded on (`cache_loss::superseded`): its device, handler and cache go without a drain or any store
    /// write, and its local files are removed. Its unpublished blocks can never be published (the node that attached since could do so only
    /// over a clean drain or an accepted loss), so they are dropped: counted, logged at ERROR and returned. Idempotent.
    pub(crate) async fn close_superseded(&self, name: &str) -> Result<u64, RouterError> {
        #[cfg(target_os = "linux")]
        {
            let transport = self.exports.get(name).map(|e| e.value().transport.clone());
            if let Some(transport) = transport {
                self.remove_device(name, &transport).await?;
            }
        }
        let owed = |cache: &WriteCache<Active>| cache.dirty_block_count() + cache.syncing_block_count();
        let task_name = name.to_string();
        let counted = |cache: &WriteCache<Active>| cache.inner().stranded_counted.load(Ordering::Relaxed);
        let (dropped, counted, handle) = match self.claim_export(glidefs_kernels::detach_handoff::Op::Detach, name) {
            Claim::Done => return Ok(0),
            Claim::Refused | Claim::Absent(_) => return Err(RouterError::Detaching(name.to_string())),
            Claim::Live(state, _) => {
                let (dropped, counted) = (owed(&state.cache), counted(&state.cache));
                let mark = self.closing_mark(name);
                (dropped, counted, tokio::spawn(async move { mark.finish(Self::teardown_export(&task_name, *state, CloseFor::Discard, true, false, true).await) }))
            }
            Claim::Strand(strand) => {
                let (dropped, counted) = (owed(&strand.cache), counted(&strand.cache));
                let mark = self.closing_mark(name);
                (dropped, counted, tokio::spawn(async move { mark.finish(Self::close_export(&task_name, None, strand, CloseFor::Discard, false, true).await) }))
            }
        };
        // The name stays `Closing` (`_held`) until its files are gone.
        let (remaining, _held) = handle.await.map_err(|e| RouterError::Io(std::io::Error::other(format!("teardown of '{name}' did not finish: {e}"))))?;
        if !crate::block::detach::detach_reported(remaining) {
            return Err(RouterError::DrainIncomplete { name: name.to_string(), remaining, iterations: max_drain_iterations() });
        }
        self.remove_local_files(name)?;
        self.report_superseded(name, Some(dropped), counted);
        Ok(dropped)
    }

    /// Open the cache a node may have kept of `name`, judged against the head that was read (`stored`). Returns whether it was superseded.
    async fn open_kept(&self, name: &str, config: &WriteCacheConfig, stored: Option<&crate::head::Read>, passive: bool, restart: bool) -> Result<(bool, WriteCache<Active>), RouterError> {
        // A directory kept across another node's attach is not this volume's any more (`cache_loss::superseded`): it is removed before anything
        // replays it, and the open goes on as on a node that never had it. Only a head that was read can say so. A handoff successor removes
        // nothing (its predecessor holds the files): it opens fenced.
        // The token the directory holds, read before a superseded directory goes.
        let mut held = 0;
        let superseded = match stored {
            Some(read) => {
                let (g, l) = WriteCache::<crate::block::state::Initializing>::read_held_token(config)?;
                let tok = crate::block::fence::compose_token(g, l);
                held = tok;
                // The incarnation the directory records, when it records one (a damaged record is the head's to judge).
                let inc = match self.local_record(name) {
                    Ok(r) => r.and_then(|r| r.inc),
                    Err(CacheError::LocalDamaged { .. }) => None,
                    Err(e) => return Err(e.into()),
                };
                self.judge_superseded(*read.head(), inc, config.read_attach_id()?, tok)?
            }
            None => false,
        };
        if superseded && !passive {
            self.discard_superseded_files(name, config.clone()).await?;
        }
        // The one door of a kept directory the store may have passed: this writer published bytes a failed sync may have lost
        // (`cache_loss::local_files`), decided before anything replays them.
        let go = match stored {
            Some(read) => {
                let (opened, failed) = LocalSync::new(name, config.boot_path()).this_boot()?;
                let trust = glidefs_kernels::durability::open_trust(passive, opened, failed);
                let opener = if passive { glidefs_kernels::cache_loss::Opener::Successor } else { glidefs_kernels::cache_loss::Opener::Sole };
                glidefs_kernels::cache_loss::discard_go(read.head().mark, config.read_attach_id()?, opener, trust)
            }
            None => None,
        };
        let passed = go.is_some();
        if let Some(go) = go {
            warn!(export = %name, "the store is ahead of this directory's files (published while a local sync was failing): they are removed, not replayed");
            config.discard_replayable(go)?;
        }
        // Bug 22: a head that carries a writer mark this directory does not own is a cache lost with acknowledged writes unpublished. Decided
        // before anything is opened, so a refusal touches nothing (`cache_loss::attach_verdict`). The go-ahead the seize takes is decided again
        // on the read its CAS is conditioned on (`WriteCache::attach_head_marked`), so this one only refuses early and persists nothing.
        if let Some(read) = stored
            && !(superseded && passive)
        {
            // A restart brings no token: over a mark that is not its own, a volume another writer holds is that writer's (`cache_loss::replaced`).
            let local = config.read_attach_id()?;
            let head = read.head();
            if restart
                && glidefs_kernels::cache_loss::attach_verdict(head.mark, local) == glidefs_kernels::cache_loss::Verdict::CacheLost
                && glidefs_kernels::cache_loss::replaced(head.holder, self.node_holder().unwrap_or(None), head.tok, held)
            {
                return Err(CacheError::Fenced {
                    held: (held >> 64) as u64,
                    held_lease: held as u64,
                    superseded_by: (head.tok >> 64) as u64,
                    superseded_by_lease: head.tok as u64,
                    newer_owner: true,
                }
                .into());
            }
            WriteCache::attach_go_on(name, config, head)?;
        }
        let cache = WriteCache::open(config.clone())?;
        info!("Recovering write cache for export '{}'...", name);
        let cache = cache.finish_recovery().await?;
        if passed {
            cache.set_renewed();
        }
        Ok((superseded, cache))
    }

    /// What a damaged file does to the open of `name` (`local_record::damaged_open`): `Ok` when the directory was removed and the open is tried
    /// again, `e` for anything that is not a damaged file of this export or an open with no token to write under, `cache_lost` when the head
    /// holds a writer mark.
    fn drop_damaged(&self, name: &str, e: RouterError, stored: Option<&crate::head::Read>, config: &WriteCacheConfig, passive: bool, brought: bool, dropped: bool) -> Result<(), RouterError> {
        let RouterError::Cache(CacheError::LocalDamaged { path, .. }) = &e else { return Err(e) };
        let ours = path.file_name().and_then(|f| f.to_str()).and_then(|f| glidefs_kernels::local_files::own_file(name, f)).is_some();
        if !ours || dropped {
            return Err(e);
        }
        // With no head, only a volume this node never served (`cache_loss::may_make_head`) is known to have nothing here the store lacks.
        let (mark, mark_since, head_tok, holder, inc) = match stored {
            Some(read) => (read.head().mark, read.head().mark_since, read.head().tok, read.head().holder, read.head().inc),
            None if glidefs_kernels::cache_loss::may_make_head(self.local_pool(name)?.is_some(), !brought, false, None) => (0, 0, 0, 0, 0),
            None => return Err(e),
        };
        let reads = match crate::block::local_record::read(&config.token_path(), Some(16), "the held token") {
            Ok(token) => token.is_some(),
            Err(CacheError::LocalDamaged { .. }) => false,
            Err(e) => return Err(e.into()),
        };
        match glidefs_kernels::local_record::damaged_open(mark, passive, reads, brought, head_tok) {
            glidefs_kernels::local_record::Damaged::Discard { keep_grant } => {
                error!(export = %name, error = %e, "a damaged directory of a volume with no writer mark is dropped: the store has every write");
                let kept = keep_grant.then(|| config.token_path());
                self.remove_local_data(name, kept.as_deref())?.finish()?;
                Ok(())
            }
            glidefs_kernels::local_record::Damaged::Lost if mark == 0 => Err(e),
            glidefs_kernels::local_record::Damaged::Lost => {
                let lost = CacheError::CacheLost { attach_id: mark, since_version: mark_since, holder, inc };
                crate::failloud::record(crate::failloud::Leak::CacheLost, name, &e);
                Err(lost.into())
            }
        }
    }

    /// The restart's half of [`Self::close_superseded`]: a reopened directory that is superseded is removed before anything replays it.
    async fn discard_superseded_files(&self, name: &str, config: WriteCacheConfig) -> Result<(), RouterError> {
        let dropped = Self::unpublished_in(name, config).await;
        self.remove_local_files(name)?;
        self.report_superseded(name, dropped, false);
        Ok(())
    }

    /// The unpublished blocks a directory with no export holds, for a caller about to remove it. Opened only to count; a directory that does not
    /// open (its device grew elsewhere) is `None`, logged.
    async fn unpublished_in(name: &str, config: WriteCacheConfig) -> Option<u64> {
        let opened = match WriteCache::open(config) {
            Ok(cache) => cache.finish_recovery().await,
            Err(e) => Err(e),
        };
        match opened {
            Ok(cache) => Some(cache.dirty_block_count() + cache.syncing_block_count()),
            Err(e) => {
                warn!(export = %name, error = %e, "a cache directory could not be opened to count what its removal drops");
                None
            }
        }
    }

    /// A handoff serves the superseded `name` fenced: what `cache` has not published never can be. Counted and logged now, with the replayed WAL
    /// in the cache; the close that drops the blocks does not count them again.
    pub(crate) fn report_stranded(&self, name: &str, cache: &WriteCache<Active>) {
        let blocks = cache.dirty_block_count() + cache.syncing_block_count();
        if blocks == 0 {
            warn!(export = %name, "handoff: superseded export served fenced; nothing unpublished was held");
        } else if !cache.inner().stranded_counted.swap(true, Ordering::Relaxed) {
            self.superseded_dropped_blocks.fetch_add(blocks, Ordering::Relaxed);
            error!(export = %name, dropped_blocks = blocks, "superseded export served fenced by a handoff: another node holds the volume, so its unpublished blocks can never be published");
        }
    }

    /// `counted`: [`Self::report_stranded`] already added these blocks.
    fn report_superseded(&self, name: &str, dropped: Option<u64>, counted: bool) {
        self.superseded_dropped_blocks.fetch_add(if counted { 0 } else { dropped.unwrap_or(0) }, Ordering::Relaxed);
        if dropped == Some(0) {
            info!(export = %name, "superseded export closed: another node attached the volume since; nothing unpublished was held");
        } else {
            let dropped = dropped.map_or_else(|| "unknown".to_string(), |n| n.to_string());
            error!(export = %name, dropped_blocks = %dropped, "superseded export closed: another node attached the volume since, so its unpublished blocks can never be published and are dropped");
        }
    }

    /// Single-attach fence (attach side). Attach this node's cache to the volume's head with composite token `(my_gen, my_lease)`
    /// (`HeadRegister::attach`): the fence decision is `fence_kernel::attach_seize` (grant iff the caller's token is at least the stored one; a
    /// higher one is stamped into the head, an equal one writes nothing), and a refusal installs nothing. A grant installs the token durably
    /// (`WriteCache::install_held_token`) and then holds the head's handle (V_own, V_a) and names packs at its slot (`WriteCache::set_head`).
    ///
    /// Must be called on an export already present in the map (after `create_export`), before serving I/O: a rejected attach has uploaded zero
    /// data packs, so there is nothing to orphan. `my_gen == 0 && my_lease == 0` is the back-compat caller: granted against an unfenced head,
    /// never a seize. A caller sending only a `lease_revision` DOES participate.
    pub async fn enforce_attach_fence(
        &self,
        name: &str,
        my_gen: u64,
        my_lease: u64,
        who: Option<crate::head::Holder>,
    ) -> Result<crate::block::fence::Fence, RouterError> {
        self.attach_fence_of(name, my_gen, my_lease, who, None, true).await
    }

    /// The attach of an export this request has just opened (a create's, or a re-attach on a node that did not have it), on a head read the
    /// caller made (`first`: `admit_record_def`'s): the decision and the seize use it with no second GET.
    /// [`Self::enforce_attach_fence`] is the re-attach of a RESIDENT export, which also refuses a superseded one ([`RouterError::Superseded`]).
    /// A head that moved since is a refused CAS, and the attach reads again and decides again (`HeadRegister::attach_on`).
    pub async fn enforce_attach_fence_on(
        &self,
        name: &str,
        my_gen: u64,
        my_lease: u64,
        who: Option<crate::head::Holder>,
        first: Option<crate::head::Read>,
    ) -> Result<crate::block::fence::Fence, RouterError> {
        self.attach_fence_of(name, my_gen, my_lease, who, first, false).await
    }

    async fn attach_fence_of(
        &self,
        name: &str,
        my_gen: u64,
        my_lease: u64,
        who: Option<crate::head::Holder>,
        first: Option<crate::head::Read>,
        resident: bool,
    ) -> Result<crate::block::fence::Fence, RouterError> {
        use crate::block::fence::Fence;
        self.note_node_holder(who)?;
        self.admit_lifecycle(name, glidefs_kernels::export_lifecycle::LifeOp::Attach)?;

        let (content_store, cache, inc) = {
            let entry = self
                .exports
                .get(name)
                .ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
            let s = entry.value();
            (Arc::clone(&s.content_store), Arc::clone(&s.cache), s.inc)
        };

        // A flush in flight ends first: the new handle replaces V_own, and a commit under the old one must not interleave with the swap. One that
        // is uploading gives up and starts again after this attach (`CacheError::AttachWaits`), so a wake does not wait for a slow link.
        let _flush = cache.flush_lock().lock_for_attach().await;
        let held = crate::block::fence::compose_token(my_gen, my_lease);
        // A cache that already holds the head at this very token (the create that just made it, a re-attach of the same writer) is granted by the
        // kernel's own verdict on the head it holds, with no read: an equal token writes nothing (`attach_seize`: `seize` false). A newer holder
        // shows at this writer's next commit, which is conditional on the version it holds (`head_kernel::step_owned`), exactly as after a read.
        // Not the first attach of an export a restart recovered: the head it holds is as old as the boot, and a late repeat of an attach from
        // before the crash would start a guest here whose writes, over a newer owner's head, are acknowledged and never published.
        let latched = cache.inner.fenced.load(std::sync::atomic::Ordering::Acquire);
        let recovered = resident && !cache.inner.attached.load(std::sync::atomic::Ordering::Acquire);
        if let (Some(handle), false) = (cache.head_handle(), latched || recovered) {
            let (head, _) = handle.current().await;
            let a = crate::block::fence::attach_seize((head.tok >> 64) as u64, head.tok as u64, head.holder, my_gen, my_lease, who.map_or(head.holder, |w| w.id), true);
            if a.fence == Fence::Grant && !a.write {
                cache.install_held_token(my_gen, my_lease)?;
                cache.clear_fence();
                return Ok(Fence::Grant);
            }
        }
        // The re-PUT's seize decides through the cache-loss verdict like every writer attach (bug 22): a head whose mark this directory does not own (a
        // rollback and another node's attach since this writer's, then a higher lease here) refuses it `CacheLost`, and a head that holds none (a rollback
        // cleared it) takes this writer's own mark, so the writes this cache still holds stay covered. It never keeps a foreign mark.
        let heads = content_store.heads()?;
        // `first` was read before the create that is attaching here (`create_or_attach_volume`): that create's own seize may have moved the head since
        // (its token, its writer mark). A decision made on the older read would see a head with no mark where one is held, mint a second id over the
        // directory's, and be refused `MarkHeld` (bug 31: every wake after a clean sleep). A read the cache's head has passed is read again.
        let handle_ver = match cache.head_handle() {
            Some(h) => Some(h.current().await.0.ver),
            None => None,
        };
        let first = first.filter(|r| glidefs_kernels::fence_kernel::keep_first_read(r.head().ver, handle_ver));
        // A resident cache may have been superseded since it last held the head: read the id it holds before any verdict persists another.
        let local = cache.local_attach_id()?;
        let me = match who.map(|w| w.id).filter(|id| *id != 0) {
            Some(id) => Some(id),
            None => self.node_holder()?,
        };
        let cache_tok = cache.held_composite();
        let superseded = |head: crate::head::KernelHead| resident && glidefs_kernels::cache_loss::superseded(head, Some(inc), local, me, cache_tok);
        let read = match first {
            Some(r) => r,
            None => match heads.read(name).await.map_err(|e| RouterError::ContentStore(e.into()))? {
                Some(r) => r,
                // A resident export and no head: nothing says who wrote, so nothing is closed or removed.
                None if resident => return Err(RouterError::HeadAbsent(name.to_string())),
                None => return Err(RouterError::ManifestMissing(name.to_string())),
            },
        };
        // An export this request has just opened is judged against the head its map came from: the one its handle holds, or (an open the token
        // latched holds none) the caller's read.
        let basis = match cache.head_handle() {
            Some(h) => h.current().await.0,
            None => *read.head(),
        };
        // Both verdicts are decided on every read the seize is conditioned on: this one and each re-read after a lost CAS
        // (`HeadRegister::attach_marked`). A token the fence refuses closes nothing.
        let decide = |h: &crate::head::KernelHead| -> Result<glidefs_kernels::cache_loss::AttachGo, RouterError> {
            if glidefs_kernels::fence_kernel::attach_fence(h.tok, held) == glidefs_kernels::fence_kernel::Fence::Grant {
                if superseded(*h) {
                    return Err(RouterError::Superseded(name.to_string()));
                }
                if !resident && !glidefs_kernels::cache_loss::map_still_current(&basis, h) {
                    return Err(CacheError::HeadMoved.into());
                }
            }
            Ok(cache.decide_attach(h)?)
        };
        match heads.attach_marked(name, held, Some(read), who, decide).await {
            Ok(handle) => {
                // Durable before the grant is reported: a restart recovers this token (`WriteCache::install_held_token`).
                cache.install_held_token(my_gen, my_lease)?;
                cache.clear_fence();
                cache.set_head(Arc::new(handle)).await;
                info!(export = %name, generation = my_gen, lease_revision = my_lease, "attach fence: attached to the head");
                Ok(Fence::Grant)
            }
            // A refusal installs nothing: the cache keeps the token it held.
            Err(crate::head::Decided::Head(crate::head::Error::Fenced { .. })) => Ok(Fence::Reject),
            Err(crate::head::Decided::Head(crate::head::Error::NotFound)) => Err(RouterError::ManifestMissing(name.to_string())),
            Err(crate::head::Decided::Head(e)) => Err(RouterError::ContentStore(e.into())),
            Err(crate::head::Decided::Refused(e)) => Err(e),
        }
    }

    // =========================================================================
    // Logical registry: image + snapshot indexes (sibling of export.json).
    //
    // These durable, name-keyed JSON objects let GlideFS resolve a logical
    // `from` ref (`image:`/`volume:`/`snapshot:`) to physical coordinates, so
    // callers never supply an `s3_prefix` or `manifest_name`. See
    // `crate::block::registry`.
    // =========================================================================

    /// S3 path for an image-index entry.
    fn index_image_path(&self, name: &str) -> Path {
        crate::block::registry::image_index_path(&self.db_path, name)
    }

    /// S3 path for a snapshot-index entry.
    fn index_snapshot_path(&self, id: &str) -> Result<Path, RouterError> {
        crate::block::registry::snapshot_index_path(&self.db_path, id).ok_or_else(|| RouterError::SourceNotFound(format!("snapshot:{id}")))
    }

    /// The incarnation of the export attached here: the one its snapshots' keys carry (T3.2).
    pub fn export_inc(&self, name: &str) -> Result<u128, RouterError> {
        self.exports.get(name).map(|e| e.value().inc).ok_or_else(|| RouterError::ExportNotFound(name.to_string()))
    }

    /// Persist an image-index entry (idempotent).
    pub async fn save_image_entry(&self, entry: &ImageEntry) -> Result<(), RouterError> {
        entry.check().map_err(RouterError::Manifest)?;
        let path = self.index_image_path(&entry.name);
        let json = serde_json::to_vec(entry)?;
        crate::block::content_store::put_json_guarded(self.object_store.as_ref(), &path, json).await?;
        debug!("Saved image index entry: {}", path);
        Ok(())
    }

    /// Load an image-index entry by logical name.
    pub async fn load_image_entry(&self, name: &str) -> Result<Option<ImageEntry>, RouterError> {
        Ok(self.load_image_entry_versioned(name).await?.map(|(entry, _)| entry))
    }

    /// [`Self::load_image_entry`] with the ETag the store returned for the object read: the version a conditional delete of it names.
    async fn load_image_entry_versioned(&self, name: &str) -> Result<Option<(ImageEntry, Option<String>)>, RouterError> {
        let path = self.index_image_path(name);
        match self.object_store.get(&path).await {
            Ok(result) => {
                let etag = result.meta.e_tag.clone();
                let data = result.bytes().await?;
                let entry: ImageEntry = serde_json::from_slice(&data)?;
                entry.check().map_err(RouterError::Manifest)?;
                Ok(Some((entry, etag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Persist a snapshot-index entry (idempotent).
    pub async fn save_snapshot_entry(&self, entry: &SnapshotEntry) -> Result<(), RouterError> {
        let path = self.index_snapshot_path(&entry.id)?;
        let json = serde_json::to_vec(entry)?;
        crate::block::content_store::put_json_guarded(self.object_store.as_ref(), &path, json).await?;
        debug!("Saved snapshot index entry: {}", path);
        Ok(())
    }

    /// Load a snapshot-index entry by stable id.
    pub async fn load_snapshot_entry(
        &self,
        id: &str,
    ) -> Result<Option<StoreObject<SnapshotEntry>>, RouterError> {
        let path = self.index_snapshot_path(id)?;
        Ok(get_json_object(self.object_store.as_ref(), &path).await?)
    }

    /// Resolve a logical [`FromRef`] to the physical coordinates the existing
    /// fork machinery needs. This is the heart of "callers speak names only":
    /// the source's pool becomes the new volume's pool (so CoW pack sharing
    /// works), and the source manifest/sequence drive the fork.
    pub async fn resolve_source(
        &self,
        from: &FromRef,
        volume: Option<(&str, u128)>,
    ) -> Result<ResolvedSource, RouterError> {
        match from {
            FromRef::Blank => Ok(ResolvedSource::blank()),
            FromRef::Image(name) => {
                // One conditional GET of the entry: a base's manifest is inside it (T1.9), so the create reads nothing else of the base.
                let path = self.index_image_path(name);
                let found = self.base_cache.image(self.object_store.as_ref(), &path).await.map_err(|e| RouterError::Manifest(format!("image:{name}: {e}")))?;
                match found.ok_or_else(|| RouterError::SourceNotFound(format!("image:{name}")))? {
                    // Only a base is a create source: its manifest never changes. An entry that names anything else (a tag a release before this one
                    // indexed) is movable, so a retry could meet another manifest: refused, loud.
                    crate::block::base_cache::Image::Tag(_) if !cfg!(feature = "mut_tag_source_accepted") => {
                        Err(RouterError::InvalidFromRef(format!("image:{name} is a tag, not a base: a tag is not a create source")))
                    }
                    crate::block::base_cache::Image::Tag(entry) => Ok(ResolvedSource { pool: Some(entry.pool), manifest_name: Some(entry.manifest), snapshot_sequence: None, base: None }),
                    crate::block::base_cache::Image::Base(obj) => {
                        let (pool, manifest) = (obj.get().entry.pool.clone(), obj.get().entry.manifest.clone());
                        let version = obj.version().map(str::to_owned);
                        Ok(ResolvedSource { pool: Some(pool), manifest_name: Some(manifest), snapshot_sequence: None, base: Some(StoreObject::new(Arc::clone(&obj.get().manifest), version)) })
                    }
                }
            }
            FromRef::Volume(name) => {
                // A volume source is named by the caller's record of it, `{from_pool, from_inc}` (T4.12): glidefs never looks a name up. The
                // head there must exist at that incarnation; a refusal is `source_not_found`, never a fork of another incarnation.
                let (pool, inc) = volume.ok_or_else(|| RouterError::SourceNotFound(format!("volume:{name} (no from_pool and from_inc)")))?;
                validate_export_name(name)?;
                let at = self.head_incarnation(name, pool).await?;
                if at != Some(inc) && !cfg!(feature = "mut_volume_source_ignores_inc") {
                    return Err(RouterError::SourceNotFound(format!("volume:{name}")));
                }
                // Only the volume's pool and name resolve here: the fork cuts the volume and forks that snapshot (`cut_for_fork`, CT 3.5), at the
                // create, so a re-attach that names this source (its `from` is ignored) cuts nothing.
                if name.starts_with("bases/") && !cfg!(feature = "mut_born_live_without_base_entry") {
                    return Err(RouterError::BaseNotByImage(format!("volume:{name}")));
                }
                Ok(ResolvedSource {
                    pool: Some(pool.to_string()),
                    manifest_name: Some(name.clone()),
                    snapshot_sequence: None,
                    base: None,
                })
            }
            FromRef::Snapshot(id) => {
                // The entry is read from the store (`fork_entry` takes only a `StoreObject`), so it resolves on every node.
                let entry = fork_entry(
                    self.load_snapshot_entry(id)
                        .await?
                        .ok_or_else(|| RouterError::SourceNotFound(format!("snapshot:{id}")))?,
                );
                // Snapshots are read via `get_snapshot(volume, sequence)`, so the
                // fork "manifest name" is the owning volume's name.
                if entry.volume.starts_with("bases/") && !cfg!(feature = "mut_born_live_without_base_entry") {
                    return Err(RouterError::BaseNotByImage(format!("snapshot:{id}")));
                }
                Ok(ResolvedSource {
                    pool: Some(entry.pool),
                    manifest_name: Some(entry.volume),
                    snapshot_sequence: Some((entry.inc, entry.sequence)),
                    base: None,
                })
            }
        }
    }

    /// Delete `index/images/{name}.json` if it is still the version `etag` names: the object the purge plan read (`ReadImage`) and named the export's
    /// own (`purge_gate::image_entry_goes`: it resolves to `manifests/{name}` in the export's pool, the manifest the purge deletes; a detach tags the
    /// volume so). The delete is conditional on that read (`If-Match`), so an entry a promote registered since is left: `Ok(false)` (replaced), and the
    /// plan reads it again (`Obs::Moved`). `Ok(true)`: removed, or already gone. A read that carried no ETag cannot be deleted conditionally: an
    /// error, never an unconditional delete. `mut_image_entry_delete_unconditional`: today's unconditional DELETE.
    async fn delete_own_image_entry(&self, name: &str, etag: Option<&str>) -> Result<bool, RouterError> {
        let path = self.index_image_path(name);
        let Some(target) = glidefs_kernels::purge_gate::purge_gate(&self.db_path, path.as_ref()) else {
            return Err(RouterError::ContentStore(crate::block::content_store::ContentStoreError::PurgeRefused(path.to_string(), glidefs_kernels::purge_gate::purge_refusal(&self.db_path, path.as_ref()))));
        };
        let etag = etag.ok_or_else(|| RouterError::Manifest(format!("the image entry of '{name}' was read without an ETag: its delete cannot be conditional")))?;
        // `mut_image_entry_delete_unconditional`: the delete ignores the version (`metastore::test_utils::UnconditionalDelete`).
        #[cfg(feature = "mut_image_entry_delete_unconditional")]
        let cd: Arc<dyn crate::metastore::CondDelete> = Arc::new(crate::metastore::test_utils::UnconditionalDelete(Arc::clone(&self.object_store)));
        #[cfg(not(feature = "mut_image_entry_delete_unconditional"))]
        let cd = self.store_cond_delete();
        cd.delete_if_match(&Path::from(target.key()), etag)
            .await
            .map_err(|e| RouterError::ContentStore(crate::block::content_store::ContentStoreError::ObjectStore(object_store::Error::Generic { store: "conditional delete", source: e.into() })))
    }

    /// The head's holder is this create's (`who`): a retry of the same create. `mut_create_adopts_other_holder` adopts any holder's head.
    fn holder_is_creators(head_holder: u128, who: Option<crate::head::Holder>) -> Result<bool, RouterError> {
        Ok(cfg!(feature = "mut_create_adopts_other_holder") || head_holder == holder_of(who)?.id)
    }

    /// Purge an export's durable S3 state: manifest, snapshot manifests, snapshot
    /// index entries, its own image-index entry, and last the head (the definition is in it). A claimed head is the
    /// retry handle: a purge that fails part-way leaves it `Purging`, so the next purge finds the volume and runs every
    /// step again. `pool` is the export's pool (`cs` is rooted at it).
    async fn purge_s3_state(&self, name: &str, pool: &str, cs: &ContentStore) -> Result<(), RouterError> {
        match self.accept_purge(name, pool, cs, None, None).await? {
            Some((run, _)) => self.finish_purge(name, pool, cs, run).await,
            None => Ok(()),
        }
    }

    /// The first half of a purge: the plan runs until the head has accepted it (`purge_plan::accepted`: the claim landed, the head with nothing to
    /// clean is deleted, or no head of this incarnation stands). Nothing local is touched here, so a purge the head refuses, or whose write gets no
    /// answer, leaves the export as it was. The `Accepted` is the only way into the discard of the volume's local files ([`Self::purge_swept`]).
    ///
    /// `local` is the incarnation the files here are of, where that is known (the export, or the stranded cache). `None` back: the volume asked
    /// for is gone, another incarnation holds the name, and the files here are not shown to be the purged one's, so they stay.
    async fn accept_purge(&self, name: &str, pool: &str, cs: &ContentStore, local: Option<u128>, retire: Option<crate::head::Retire>) -> Result<Option<(PurgeRun, glidefs_kernels::purge_plan::Accepted)>, RouterError> {
        #[cfg(test)]
        {
            let gate = self.accept_gate.lock().take();
            if let Some(g) = gate {
                g.reached.notify_one();
                g.release.notified().await;
            }
        }
        // `purge_plan::step` is the only decider (DESIGN-v5.2 T3.1): this loop performs the request `Next` names and feeds the reply back. A fast
        // purge (`cut_hw == 0`, not indexed) is one conditional DELETE of the head at the version read: no claim, no LIST, no image GET. A slow one
        // (the head names cuts or an image) goes claim -> incarnation tomb -> LIST+delete `ix/{vol}/{inc}/` -> LIST+delete `so/{h}/{vol}/{inc}/` ->
        // image entry -> head, LAST. A purge deletes no snapshot object and no pack: the collector is the only deleter of either (D13).
        use glidefs_kernels::purge_plan::{HeadRead, PURGING, Req, accepted, admit_from, Source};
        let heads = cs.heads()?;
        let map_err = |e: crate::head::Error| RouterError::ContentStore(e.into());
        // What admission already read: a conditional purge's own read (`expect_ver`: deleted on, never re-read), the fast read of an unconditional
        // one, or the claim a purge made before it ran.
        // `mut_expect_path_rereads`: the purge forgets the read admission made and reads the head again.
        let clean = self.purge_clean_reads.lock().remove(name).filter(|_| !cfg!(feature = "mut_expect_path_rereads"));
        let claim = self.purge_claims.lock().remove(name);
        let purge_inc = self.purge_incs.lock().remove(name);
        // The handle the gate admitted this purge on (`held_purge`): its version is the purge's read.
        let held_handle = self.purge_held.lock().remove(name);
        let conditional = clean.as_ref().is_some_and(|(_, c)| *c) && !cfg!(feature = "mut_expect_path_rereads");
        let mut read: Option<crate::head::Read> = clean.map(|(r, _)| r);
        let held_head = match (&held_handle, &read, &claim) {
            (Some(h), None, None) => Some(h.current().await.0),
            _ => None,
        };
        let clean_or_claim = read.is_some() || claim.is_some() || held_head.is_some();
        let to_read = |h: &crate::head::KernelHead| HeadRead { inc: h.inc, tok: h.tok, ver: h.ver, cut_hw: h.cut_hw, indexed: h.indexed };
        let first = match (&read, &claim) {
            (Some(r), _) => Some(to_read(r.head())),
            (None, Some(c)) => Some(HeadRead { tok: PURGING, ..to_read(c.head()) }),
            (None, None) if held_head.is_some() => held_head.as_ref().map(to_read),
            (None, None) => {
                read = heads.read(name).await.map_err(map_err)?;
                read.as_ref().map(|r| to_read(r.head()))
            }
        };
        // The incarnation this purge destroys: the one the caller named, else the head's (an owed sweep). With neither there is no head to ask.
        let inc = purge_inc.or(first.map(|h| h.inc));
        let token = first.map_or(0, |h| h.tok);
        let req = Req { inc: inc.unwrap_or(0), token };
        // The head admission already holds (the clean read or the claim) or has just read is the plan's first input: `admit_from`, no `ReadHead`.
        let held = clean_or_claim;
        let admitted = match inc {
            Some(_) => admit_from(req, if held { Source::Held(first.expect("held implies a head")) } else { Source::Read(first) }),
            None => admit_from(req, Source::Read(None)),
        };
        let mut run = PurgeRun { retire, claim, read, held_handle, conditional, plan: admitted.0, next: admitted.1, rounds: 0, last_err: None, image_etag: None, image_raced: false };
        loop {
            if let Some(go) = accepted(&run.next, local, run.plan.req.inc) {
                return Ok(Some((run, go)));
            }
            if matches!(run.next, glidefs_kernels::purge_plan::Next::AnothersHead) {
                return Ok(None);
            }
            self.purge_step(name, pool, cs, &mut run).await?;
        }
    }

    /// The second half: what is left in the store after the head accepted the purge.
    async fn finish_purge(&self, name: &str, pool: &str, cs: &ContentStore, mut run: PurgeRun) -> Result<(), RouterError> {
        #[cfg(test)]
        {
            let gate = self.purge_gate.lock().take();
            if let Some(g) = gate {
                g.reached.notify_one();
                g.release.notified().await;
            }
        }
        while !self.purge_step(name, pool, cs, &mut run).await? {}
        Ok(())
    }

    /// Perform the plan's next request and step the plan with its reply. `true`: the purge is done.
    async fn purge_step(&self, name: &str, pool: &str, cs: &ContentStore, run: &mut PurgeRun) -> Result<bool, RouterError> {
        use glidefs_kernels::purge_plan::{HeadRead, ImageEntry as PlanImage, Next as P, Obs, step};
        let heads = cs.heads()?;
        let map_err = |e: crate::head::Error| RouterError::ContentStore(e.into());
        let to_read = |h: &crate::head::KernelHead| HeadRead { inc: h.inc, tok: h.tok, ver: h.ver, cut_hw: h.cut_hw, indexed: h.indexed };
        let PurgeRun { retire, claim, read, held_handle, conditional, plan, next, rounds, last_err, image_etag, image_raced } = run;
        let conditional = *conditional;
    let obs = match *next {
            P::ReadHead => {
                *read = heads.read(name).await.map_err(map_err)?;
                Obs::Head(read.as_ref().map(|r| to_read(r.head())))
            }
            P::Claim { inc, ver } => match &*read {
                Some(r) if r.head().ver == ver && r.head().inc == inc => match heads.claim_for(name, read.take().expect("matched Some"), *retire).await {
                    Ok(c) => {
                        let v = c.head().ver;
                        *claim = Some(c);
                        Obs::Applied(v)
                    }
                    // Not `Live` (a create that never went live), or the head moved under the claim: decide again on a fresh read.
                    Err(crate::head::Error::NotFound | crate::head::Error::Refused(_) | crate::head::Error::Raced) => Obs::Moved,
                    Err(e) => {
                        *last_err = Some(map_err(e));
                        Obs::Err
                    }
                },
                _ => Obs::Moved,
            },
            // The model's range delete of the index: no decision returns it (a mutant's), and no performer does it.
            P::DeleteIxRange { .. } => {
                *last_err = Some(RouterError::HolderUnreadable { name: name.to_string(), op: "purge" });
                Obs::Err
            }
            P::PutIncTomb { inc } => match cs.put_inc_tomb(name, inc, None).await {
                Ok(()) => Obs::Ok,
                Err(e) => {
                    *last_err = Some(RouterError::ContentStore(e));
                    Obs::Err
                }
            },
            P::DeleteIx { inc } => match cs.delete_all_snapshots(&self.db_path, &cs.index_entries_prefix(&self.db_path, name, inc)).await {
                Ok(()) => Obs::Ok,
                Err(e) => {
                    *last_err = Some(RouterError::ContentStore(e));
                    Obs::Err
                }
            },
            P::DeleteSo { inc } => match cs.delete_all_snapshots(&self.db_path, &cs.owner_markers_prefix(name, inc)).await {
                Ok(()) => Obs::Ok,
                Err(e) => {
                    *last_err = Some(RouterError::ContentStore(e));
                    Obs::Err
                }
            },
            P::ReadImage => match self.load_image_entry_versioned(name).await {
                Ok(None) => Obs::Image(None),
                Ok(Some((e, etag))) => {
                    *image_etag = etag;
                    let ours = glidefs_kernels::purge_gate::image_entry_goes(e.pool.as_bytes(), e.manifest.as_bytes(), pool.as_bytes(), name.as_bytes());
                    Obs::Image(Some(PlanImage { names: ours.then_some(plan.req.inc), tag: 0 }))
                }
                Err(e) => {
                    *last_err = Some(e);
                    Obs::Err
                }
            },
            // The plan read the entry (`ReadImage`) and names it ours: delete it at the version read, no second GET.
            P::DeleteImageIf { .. } => match self.delete_own_image_entry(name, image_etag.as_deref()).await {
                Ok(true) => Obs::Ok,
                // Another version stands (a promote registered one since the read): left, and the plan reads it again.
                Ok(false) => {
                    *image_raced = true;
                    Obs::Moved
                }
                Err(e) => {
                    *last_err = Some(e);
                    Obs::Err
                }
            },
            P::DeleteHead { inc, ver } => {
                let deleted = match (&*claim, &*read) {
                    (Some(c), _) if c.head().ver == ver => heads.remove_claimed(c, inc, 0, *retire).await,
                    (None, Some(r)) if r.head().ver == ver && r.head().life != crate::head::HeadLife::Purging => {
                        heads.remove_clean_at(name, r, inc, r.head().tok, *retire).await
                    }
                    // The head this process holds, admitted by `held_purge`: deleted on its version, no GET (`delete_held`).
                    (None, None) if held_handle.is_some() => held_handle.as_ref().expect("checked").remove_held(inc, ver, *retire).await,
                    // A head a crashed purge left `Purging`: its claim is adopted for the delete that ends the purge.
                    (None, _) => match heads.resume_claim(name, inc, None).await {
                        Ok(Some(c)) => {
                            let v = c.head().ver;
                            let d = if v == ver { heads.remove_claimed(&c, inc, 0, *retire).await } else { Ok(false) };
                            *claim = Some(c);
                            d
                        }
                        Ok(None) => Ok(false),
                        Err(e) => Err(e),
                    },
                    _ => Ok(false),
                };
                match deleted {
                    Ok(true) => Obs::Ok,
                    Ok(false) | Err(crate::head::Error::Refused(_)) => {
                        // A conditional purge decided on the caller's read: a head that moved is a stale read, nothing was written.
                        if conditional {
                            return Err(RouterError::ExpectMismatch(name.to_string()));
                        }
                        *claim = None;
                        Obs::Moved
                    }
                    Err(crate::head::Error::NotFound) => Obs::Ok,
                    Err(e) => {
                        *last_err = Some(map_err(e));
                        Obs::Err
                    }
                }
            }
            // The head is gone, and it was the volume's only record (T4.1): nothing follows it. Nothing writes `index/images/{volume}` any more (a
            // tag writes no entry, P6a-1; a promote writes the BASE's entry under the base's own name, which `image_entry_goes` never deletes), so
            // there is no entry to sweep: no GET for one (DESIGN-v5.1 s8: the fast purge is the DELETE-if alone).
            P::Done | P::AlreadyGone | P::AnothersHead => return Ok(true),
            P::Stale => return Err(RouterError::Fenced { name: name.to_string(), op: "purge", generation: 0, lease_revision: 0 }),
            P::Failed => {
                // The plan restarts at admission; a failed attempt is loud and bounded (the retry is the caller's).
                *rounds += 1;
                let e = last_err.take().unwrap_or_else(|| RouterError::HolderUnreadable { name: name.to_string(), op: "purge" });
                warn!(export = %name, round = *rounds, error = %e, "purge attempt failed");
                return Err(e);
            }
        };
        // A version that keeps moving is bounded: the caller retries the purge.
        if matches!(obs, Obs::Moved) {
            *rounds += 1;
            if *rounds > 8 {
                return Err(RouterError::HolderUnreadable { name: name.to_string(), op: "purge" });
            }
            if !std::mem::take(image_raced) {
                *claim = None;
                *read = None;
                *held_handle = None;
            }
        }
        // A `Moved` the plan answers with `ReadHead`; the next step performs it.
        (*plan, *next) = step(*plan, obs);
        Ok(false)
    }

    /// Wait, at most [`RESTAMP_WAIT`] for all of them together, for the restamps owed by `name` (`None`: every export). Past it the exports serve
    /// and their schedulers keep trying: no open fails for one. Call before an export that was just opened starts to serve.
    pub async fn await_restamps(&self, name: Option<&str>) {
        let owing: Vec<(String, Arc<WriteCache<Active>>)> = self
            .exports
            .iter()
            .filter(|e| name.is_none_or(|n| e.key() == n) && e.value().cache.restamp_owed())
            .map(|e| (e.key().clone(), Arc::clone(&e.value().cache)))
            .collect();
        if owing.is_empty() {
            return;
        }
        let all = futures::future::join_all(owing.iter().map(|(_, cache)| cache.restamp_settled()));
        if let Err(waited) = tokio::time::timeout(RESTAMP_WAIT, all).await {
            let still: Vec<&str> = owing.iter().filter(|(_, c)| c.restamp_owed()).map(|(n, _)| n.as_str()).collect();
            warn!(exports = ?still, %waited, "serving before the writer's restamp landed: the store has not answered");
        }
    }

    /// Exports whose restamp has not landed (`glidefs_restamp_owed`).
    pub fn restamps_owed(&self) -> usize {
        self.exports.iter().filter(|e| e.value().cache.restamp_owed()).count()
    }

    /// Recover one export at boot or on a retry, and decide its fate (`export_lifecycle::boot_fate`): it serves only when `create_export` succeeded.
    /// Its definition is its head's, which `create_export` reads or writes, so there is no separate definition to save. Otherwise it is withheld:
    /// not in the map (a create that fails installs nothing), recorded with its typed error, and retried by [`Self::retry_withheld`]. It holds the
    /// name like any attach; a name an attach holds is left to that attach and tried again on the next pass. Never affects another export.
    pub async fn boot_recover(&self, config: ExportConfig) -> glidefs_kernels::export_lifecycle::Fate {
        let Some(hold) = self.hold_attach(&config.name) else {
            return glidefs_kernels::export_lifecycle::Fate::Withhold503;
        };
        self.recover_export(config, false, &hold).await
    }

    async fn recover_export(&self, config: ExportConfig, readonly: bool, hold: &AttachHold) -> glidefs_kernels::export_lifecycle::Fate {
        use glidefs_kernels::export_lifecycle::{Fate, Recovery, boot_fate};
        let name = config.name.clone();
        debug_assert_eq!(hold.name(), name);
        // A restart passes no flag: what the directory records of this volume holds. A record that cannot be read fails the recovery.
        let recorded = self.local_record(&name).map(|r| r.is_some_and(|r| r.pool == config.s3_prefix() && r.readonly));
        let readonly = readonly || matches!(recorded, Ok(true));
        let opened = match recorded {
            Ok(_) => self.reopen_export(config.clone(), readonly).await,
            Err(e) => Err(e.into()),
        };
        let (rec, message) = match opened {
            Ok(()) => (Recovery::Recovered, String::new()),
            Err(e @ RouterError::LineageLost { .. }) => (Recovery::LineageLost, e.to_string()),
            Err(e @ RouterError::Cache(CacheError::Fenced { newer_owner: true, .. })) => (Recovery::Superseded, e.to_string()),
            Err(e) => (Recovery::Failed, e.to_string()),
        };
        // `saved` is true: the definition is the head's, written by the create that made it (T4.1).
        let fate = boot_fate(rec, true);
        if fate == Fate::Serve {
            // The name is live in this process: what is still owed of it ends here, as the sweep would end it (`owed_fate`), and not at
            // the sweep's next pass. Until then an attach is answered "yours" (an export already attached takes nothing over), and a
            // detach before the pass would let the replay delete that volume's head.
            if !cfg!(feature = "mut_recover_keeps_owed") {
                for c in self.owed_for(&name) {
                    self.retire_owed(&c, glidefs_kernels::object_owner::owed_fate(glidefs_kernels::object_owner::Owed::Live));
                }
            }
            self.withheld.remove(&name);
            return fate;
        }
        warn!(export = %name, fate = ?fate, error = %message, "export withheld: not served until its recovery succeeds");
        self.withheld.insert(name, Withheld { fate, message, config: Some(config), readonly });
        fate
    }

    /// Record an export whose definition could not even be read at boot.
    pub fn withhold_unreadable(&self, name: &str, message: String) {
        use glidefs_kernels::export_lifecycle::{Recovery, boot_fate};
        let fate = boot_fate(Recovery::Failed, true);
        self.withheld.insert(name.to_string(), Withheld { fate, message, config: None, readonly: false });
    }

    /// Withhold a volume this node was serving and could not open again (a grow's reopen): the retry pass opens it from its head.
    fn withhold_reopen(&self, config: ExportConfig, readonly: bool, message: String) {
        use glidefs_kernels::export_lifecycle::{Recovery, boot_fate};
        let name = config.name.clone();
        let fate = boot_fate(Recovery::Failed, true);
        self.withheld.insert(name, Withheld { fate, message, config: Some(config), readonly });
    }

    /// The typed answer for an export boot withheld (`410` lost lineage, `503` otherwise), if it is withheld and not served.
    pub fn withheld_answer(&self, name: &str) -> Option<(glidefs_kernels::export_lifecycle::Fate, String)> {
        if self.exports.contains_key(name) {
            return None;
        }
        self.withheld.get(name).map(|w| (w.fate, w.message.clone()))
    }

    pub fn withheld_count(&self) -> usize {
        self.withheld.len()
    }

    /// One retry pass over the withheld exports (FA-supervisor-retry: [`Self::supervise_withheld`] runs it on a timer for as long as any is
    /// withheld). Each attempt holds the name as a resize and as an attach do, so no request runs on it meanwhile (they are answered "retry").
    pub async fn retry_withheld(self: &Arc<Self>) {
        let pending: Vec<String> = self.withheld.iter().map(|e| e.key().clone()).collect();
        for name in pending {
            // Held by a request: the next pass.
            let Ok(_claim) = self.claim_for_resize(&name) else { continue };
            let Some(hold) = self.hold_attach(&name) else { continue };
            // Read under the claim: a request may have served, detached or purged it since the list was taken.
            let Some(w) = self.withheld.get(&name).map(|e| e.value().clone()) else { continue };
            RESIZING.scope(name.clone(), self.retry_one(&name, w, &hold)).await;
        }
    }

    /// One attempt on a withheld export: finish a close that could not end, open the export, give it back its device. It leaves the withheld
    /// list only when all of it is done.
    async fn retry_one(self: &Arc<Self>, name: &str, w: Withheld, hold: &AttachHold) {
        let keep = |message: String| {
            warn!(export = %name, error = %message, "export still withheld: not served until its recovery succeeds");
            self.withheld.insert(name.to_string(), Withheld { message, ..w.clone() });
        };
        if self.loc_of(name) == glidefs_kernels::detach_handoff::Loc::Stranded
            && let Err(e) = self.remove_export(name, None).await
        {
            return keep(e.to_string());
        }
        // Withheld at boot because what it owes could not be told: told again now, so a volume that turns out to owe nothing is not opened.
        if !self.exports.contains_key(name) && w.config.is_none() {
            let unmapped = self.mapped_names().and_then(|m| Ok(!m.contains(name) && self.holds_attach_id(name)?));
            let finished = match unmapped {
                Ok(true) => match self.node_debt(name, None).await {
                    Ok((owed, blocks)) => match glidefs_kernels::local_debt::step(owed) {
                        Step::Done => self.forget_done(name, owed).map(|()| true),
                        Step::Discard => self.discard_superseded(name, blocks).map(|()| true),
                        Step::TakeUp | Step::Refuse => Ok(false),
                    },
                    Err(e) => Err(e),
                },
                other => other,
            };
            match finished {
                Ok(false) => {}
                Ok(true) => {
                    self.withheld.remove(name);
                    info!(export = %name, "nothing is owed: no longer withheld");
                    return;
                }
                Err(e) => return keep(e.to_string()),
            }
        }
        if !self.exports.contains_key(name) {
            let config = match &w.config {
                Some(c) => c.clone(),
                None => match self.load_local_export(name).await {
                    Ok(Some(c)) => c,
                    Ok(None) => return keep(RouterError::HeadAbsent(name.to_string()).to_string()),
                    Err(e) => return keep(e.to_string()),
                },
            };
            // `recover_export` records a withheld export with its error.
            if self.recover_export(config, w.readonly, hold).await != glidefs_kernels::export_lifecycle::Fate::Serve {
                return;
            }
        }
        self.await_restamps(Some(name)).await;
        // Owed a device only if the node's device maps name it: a static export with none gets none.
        let device = match self.keep_device(name).await {
            Ok(true) => self.restore_device(name).await,
            other => other.map(|_| ()),
        };
        match device {
            Ok(()) => {
                self.withheld.remove(name);
                info!(export = %name, "withheld export is served again");
            }
            Err(e) => keep(format!("the export is open and has no block device: {e}")),
        }
    }

    /// Retry withheld exports for as long as the process runs: an export can be withheld at any time (a grow's reopen), not only at boot.
    pub async fn supervise_withheld(self: Arc<Self>) {
        loop {
            tokio::time::sleep(WITHHELD_RETRY).await;
            if self.withheld_count() > 0 {
                let _set = self.export_set_changing().await;
                self.retry_withheld().await;
            }
        }
    }

    /// Whether this node owes `name` and does not serve it now (withheld, or a resize has it closed): its device and device-map entry stay.
    pub fn owes_export(&self, name: &str) -> bool {
        !self.exports.contains_key(name) && (self.withheld.contains_key(name) || self.is_resizing(name))
    }

    /// Whose the directory of `name` is: the node's own record (`{name}.pool` in `cache_dir`), written before the export is served and removed with
    /// the volume's other local files. `None` when there is none, an error when it does not check. A name is never mapped to a pool through the
    /// store (T4.1).
    fn local_record(&self, name: &str) -> Result<Option<DirRecord>, CacheError> {
        const WHAT: &str = "the pool record; an attach naming the pool writes it again";
        let path = self.cache_dir.join(format!("{name}.pool"));
        let Some(b) = crate::block::local_record::read(&path, None, WHAT)? else { return Ok(None) };
        DirRecord::parse(&b).map(Some).ok_or_else(|| crate::block::local_record::damaged(&path, WHAT))
    }

    fn local_pool(&self, name: &str) -> Result<Option<String>, CacheError> {
        Ok(self.local_record(name)?.map(|r| r.pool))
    }

    /// Record whose directory an export this node serves is: temporary file, fsync, rename, directory fsync, so a restart reads the old record or
    /// the new, never a torn one. Idempotent: the same record is a read and no write. A failure is the create's (it is not served).
    async fn write_local_record(&self, name: &str, record: &DirRecord) -> Result<(), RouterError> {
        let dir = self.cache_dir.clone();
        let (name, record) = (name.to_string(), crate::block::local_record::seal(record.encode().as_bytes()));
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            use std::io::Write;
            let final_path = dir.join(format!("{name}.pool"));
            if matches!(std::fs::read(&final_path), Ok(held) if held == record) {
                return Ok(());
            }
            // A tmp file in the same directory, synced, then renamed over the record (`persist`): a reader sees the old record or the new one,
            // never a torn file. The directory sync follows, so a granted create has its record on disk.
            let mut f = tempfile::Builder::new().prefix(&format!("{name}.")).suffix(".pool.tmp").tempfile_in(&dir)?;
            f.write_all(&record)?;
            f.as_file().sync_all()?;
            f.persist(&final_path).map_err(|e| e.error)?;
            std::fs::File::open(&dir)?.sync_all()
        })
        .await
        .map_err(|e| RouterError::Io(std::io::Error::other(format!("pool record write did not finish: {e}"))))??;
        Ok(())
    }

    /// Whether the directory of `name` holds an attach id: the one file that says the node may owe the volume something. A clean detach removes
    /// it, so a volume with nothing owed costs a `stat` and no store request.
    fn holds_attach_id(&self, name: &str) -> Result<bool, RouterError> {
        Ok(self.cache_dir.join(format!("{name}.attach")).try_exists()?)
    }

    /// The names whose directory holds an attach id.
    fn attach_id_names(&self) -> Result<Vec<String>, RouterError> {
        let dir = match std::fs::read_dir(&self.cache_dir) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut names = Vec::new();
        for entry in dir {
            let file = entry?.file_name();
            if let Some(name) = file.to_str().and_then(|f| f.strip_suffix(".attach"))
                && validate_export_name(name).is_ok()
            {
                names.push(name.to_string());
            }
        }
        Ok(names)
    }

    /// The names the node's device maps hold. A map that exists and cannot be used is an error (`local_record::read_device_map`): the set of
    /// exports this node owns is unknown, which is not the same as none.
    fn mapped_names(&self) -> Result<std::collections::HashSet<String>, RouterError> {
        let mut names = std::collections::HashSet::new();
        for file in [UBLK_DEVICE_MAP_FILE, NBD_DEVICE_MAP_FILE] {
            names.extend(crate::block::local_record::read_device_map(&self.cache_dir.join(file))?.into_keys());
        }
        Ok(names)
    }

    /// What this node owes for the volume `name` whose directory it holds, and the unpublished blocks there: the one answer a detach, a boot, a
    /// rollback and an attach of the name take (`local_debt::debt`). Read from the directory and the head, at the pool the directory records, or
    /// `pool` when it records none (a create cut off before its record). An error is "cannot tell", never "nothing".
    async fn node_debt(&self, name: &str, pool: Option<&str>) -> Result<(Debt, u64), RouterError> {
        use glidefs_kernels::local_debt::{HeadSeen, debt, needs_head};
        let config = WriteCacheConfig { cache_dir: self.cache_dir.clone(), device_name: name.to_string(), device_size: 0, block_size: 0 };
        let local = config.read_attach_id();
        let blocks = WriteCache::<crate::block::state::Initializing>::owed_blocks(&self.cache_dir, name);
        let (seen_local, seen_blocks) = (local.as_ref().ok().copied(), blocks.as_ref().ok().copied());
        if !needs_head(seen_blocks, seen_local) {
            return Ok((debt(seen_blocks, seen_local, HeadSeen::NotRead, None, None, 0), 0));
        }
        let record = self.local_record(name)?;
        let pool = record.as_ref().map(|r| r.pool.as_str()).or(pool).ok_or_else(|| RouterError::PoolRecordMissing(name.to_string()))?;
        let head = self.content_store_for_prefix(pool).heads()?.read_raw(name).await.map_err(|e| RouterError::ContentStore(e.into()))?;
        let seen = head.as_ref().map_or(HeadSeen::Absent, |r| HeadSeen::Read(*r.head()));
        let (generation, lease_revision) = WriteCache::<crate::block::state::Initializing>::read_held_token(&config)?;
        let answer = debt(seen_blocks, seen_local, seen, record.and_then(|r| r.inc), self.node_holder()?, crate::block::fence::compose_token(generation, lease_revision));
        if answer == Debt::Unknown {
            local?;
            blocks?;
            return Err(RouterError::HeadAbsent(name.to_string()));
        }
        Ok((answer, seen_blocks.unwrap_or(0)))
    }

    /// Drop the attach id of a directory that owes nothing: nothing later asks the store about it.
    fn forget_attach_id(&self, name: &str, _gone: glidefs_kernels::local_debt::IdGone) -> Result<(), RouterError> {
        match std::fs::remove_file(self.cache_dir.join(format!("{name}.attach"))) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    }

    /// [`Self::forget_attach_id`] for a directory found to owe nothing (`local_debt::id_done`).
    fn forget_done(&self, name: &str, owed: Debt) -> Result<(), RouterError> {
        match glidefs_kernels::local_debt::id_done(owed) {
            Some(gone) => self.forget_attach_id(name, gone),
            None => Ok(()),
        }
    }

    /// Remove the files of a superseded volume, its unpublished blocks counted and logged.
    fn discard_superseded(&self, name: &str, dropped: u64) -> Result<(), RouterError> {
        self.remove_local_files(name)?;
        self.report_superseded(name, Some(dropped), false);
        Ok(())
    }

    /// A detach of a name this process does not serve: take up what an earlier one left (`local_debt::step`). `Some`: it is finished here, with
    /// the blocks dropped. `None`: the export is open again (or there was nothing), and the detach goes on.
    async fn take_up(&self, name: &str, pool: Option<&str>) -> Result<Option<u64>, RouterError> {
        let (owed, blocks) = self.node_debt(name, pool).await?;
        match glidefs_kernels::local_debt::step(owed) {
            Step::Done => {
                self.forget_done(name, owed)?;
                Ok(None)
            }
            Step::Discard => {
                self.discard_superseded(name, blocks)?;
                Ok(Some(blocks))
            }
            Step::TakeUp => {
                let record = self.local_record(name)?;
                let pool = record.as_ref().map(|r| r.pool.as_str()).or(pool).ok_or_else(|| RouterError::PoolRecordMissing(name.to_string()))?;
                let config = self.read_definition(name, pool).await?.ok_or_else(|| RouterError::HeadAbsent(name.to_string()))?;
                info!(export = %name, unpublished = blocks, "taking up the detach an earlier process left unfinished");
                self.reopen_export(config, record.is_some_and(|r| r.readonly)).await?;
                Ok(None)
            }
            // `node_debt` answers what it cannot tell with its cause; a kernel that refuses anything else is refusing loud.
            Step::Refuse => Err(RouterError::NodeOwes { name: name.to_string(), pool: pool.unwrap_or_default().to_string() }),
        }
    }

    /// Before a create or an attach of `name` in `pool` opens anything: a directory that records another pool is another volume's. It is removed
    /// when it owes nothing, else refused (`local_debt::open_step`).
    async fn own_directory(&self, name: &str, pool: &str) -> Result<(), RouterError> {
        let record = match self.local_record(name) {
            Ok(Some(r)) if r.pool != pool => r,
            // A damaged record says nothing about whose the directory is; the attach that names the pool writes it again.
            Ok(_) | Err(CacheError::LocalDamaged { .. }) => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let (owed, blocks) = self.node_debt(name, None).await?;
        match glidefs_kernels::local_debt::open_step(false, owed) {
            Open::AsItIs => Ok(()),
            Open::Afresh if owed == Debt::Superseded => self.discard_superseded(name, blocks),
            Open::Afresh => {
                info!(export = %name, pool = %record.pool, "removing the files of another volume of this name, which owes nothing");
                self.remove_local_files(name)
            }
            Open::Refuse => Err(RouterError::NodeOwes { name: name.to_string(), pool: record.pool }),
        }
    }

    /// The definition of a volume this node served, from the head at the pool the node recorded for it. `None`: no head there (a purged
    /// volume). No pool record is an error (`PoolRecordMissing`, counted and logged at ERROR): a head may stand at a pool no record names, so
    /// the volume is neither served nor treated as purged. A pool is never guessed from the name (`mut_boot_guesses_pool`).
    async fn load_local_export(&self, name: &str) -> Result<Option<ExportConfig>, RouterError> {
        let pool = match self.local_pool(name)? {
            Some(p) => p,
            None if cfg!(feature = "mut_boot_guesses_pool") => name.to_string(),
            None => {
                self.pool_record_missing.fetch_add(1, Ordering::Relaxed);
                error!(export = %name, "device-map entry has no pool record: the volume is not served and not treated as purged");
                return Err(RouterError::PoolRecordMissing(name.to_string()));
            }
        };
        Ok(self.read_def(name, &pool).await?.map(|(c, _)| c))
    }

    /// Discover only the exports **this node** currently owns a device for.
    ///
    /// Reads the node-local device maps (`ublk_devices.json` / `nbd_devices.json` in `cache_dir`, rewritten on every device add/remove), and for
    /// each name the pool the node recorded for it ([`Self::local_pool`]); the definition is its head's. A node thus recovers only its working
    /// set on boot; everything else stays dormant in S3 and attaches on demand by `{pool, inc}` (`PUT /api/exports/{name}?intent=attach`). A
    /// fresh node (no maps) recovers nothing: correct, it attaches when a caller asks.
    pub async fn discover_local_exports(&self) -> Result<LocalExports, RouterError> {
        self.discover(false).await
    }

    /// A handoff successor's half of a boot: the predecessor's snapshot lists only what it served, so what it had withheld, or was still
    /// detaching, is found here as a restart finds it. A name already served is not looked at. Run once the predecessor's writes are over.
    pub(crate) async fn take_up_unlisted(self: &Arc<Self>) {
        let local = match self.discover(true).await {
            Ok(local) => local,
            Err(e) => {
                crate::failloud::record(crate::failloud::Leak::DiscoveryFailed, "handoff", &e);
                return;
            }
        };
        for (name, message) in local.load_failed {
            self.withhold_unreadable(&name, message);
        }
        // As a cold boot recovers them: nothing is served until this is done, so one slow store read does not wait for the next.
        use futures::stream::{self, StreamExt};
        stream::iter(local.configs)
            .for_each_concurrent(16, |config| async move {
                let name = config.name.clone();
                if self.boot_recover(config.clone()).await != glidefs_kernels::export_lifecycle::Fate::Serve {
                    return;
                }
                let device = match self.keep_device(&name).await {
                    Ok(true) => self.restore_device(&name).await,
                    other => other.map(|_| ()),
                };
                // Open: the retry pass has only the device left to give it.
                if let Err(e) = device {
                    self.withhold_reopen(config, false, format!("the export is open and has no block device: {e}"));
                }
            })
            .await;
    }

    /// The withheld volumes a handoff would lose. A successor finds one as a restart does, by the device maps and the attach ids
    /// ([`Self::take_up_unlisted`]). It does not find one that left neither (a static export that never opened here), nor one that is open and
    /// lacks only its device (the snapshot lists it as served).
    pub(crate) fn withheld_no_successor_finds(&self) -> Result<Vec<String>, RouterError> {
        if self.withheld.is_empty() {
            return Ok(Vec::new());
        }
        let mut found = self.mapped_names()?;
        found.extend(self.attach_id_names()?);
        Ok(self.withheld.iter().map(|w| w.key().clone()).filter(|n| !found.contains(n) || self.exports.contains_key(n)).collect())
    }

    async fn discover(&self, skip_served: bool) -> Result<LocalExports, RouterError> {
        use futures::stream::{self, StreamExt};

        // Union of export names this node has a (ublk or nbd) device for. A map that exists and cannot be used fails the boot
        // (`local_record::read_device_map`): the set of exports this node owns is unknown, which is not the same as none.
        let mut names = self.mapped_names()?;
        // And what no map names that the node still owes: a detach (or a create) an earlier process did not finish.
        let mut load_failed = Vec::new();
        for name in self.attach_id_names()? {
            if names.contains(&name) || (skip_served && self.exports.contains_key(&name)) {
                continue;
            }
            // Under the name's hold: an attach persists its id before it seizes, and must not lose it to this pass.
            let Some(_hold) = self.hold_attach(&name) else { continue };
            let judged = match self.node_debt(&name, None).await {
                Ok((owed, blocks)) => match glidefs_kernels::local_debt::step(owed) {
                    Step::Done => self.forget_done(&name, owed),
                    Step::Discard => self.discard_superseded(&name, blocks),
                    Step::TakeUp => {
                        info!(export = %name, unpublished = blocks, "no device names it and this node still owes it: recovering it");
                        names.insert(name.clone());
                        Ok(())
                    }
                    Step::Refuse => Err(RouterError::HolderUnreadable { name: name.clone(), op: "boot" }),
                },
                Err(e) => Err(e),
            };
            match judged {
                Ok(()) => {}
                // No record and no map: the create never got as far as serving it, so nothing is unpublished. Its retry or its detach names the pool.
                Err(e @ RouterError::PoolRecordMissing(_)) => warn!(export = %name, error = %e, "a create cut off before its pool record left an attach id"),
                Err(e) => {
                    warn!(export = %name, error = %e, "cannot tell what this node owes");
                    load_failed.push((name, e.to_string()));
                }
            }
        }

        if skip_served {
            names.retain(|name| !self.exports.contains_key(name));
        }

        if names.is_empty() {
            info!("No local device-map entries and nothing owed — recovering no exports (fresh node / clean state)");
            return Ok(LocalExports { configs: Vec::new(), load_failed });
        }

        let total = names.len();
        let loads: Vec<Result<Option<ExportConfig>, (String, String)>> = stream::iter(names)
            .map(|name| async move {
                match self.load_local_export(&name).await {
                    Ok(Some(config)) => Ok(Some(config)),
                    // This node served it (it recorded the pool) and there is no head: withheld, never skipped as purged.
                    Ok(None) => Err((name.clone(), RouterError::HeadAbsent(name.clone()).to_string())),
                    Err(e) => {
                        warn!("Failed to load local export '{}': {}", name, e);
                        Err((name.clone(), e.to_string()))
                    }
                }
            })
            .buffer_unordered(32)
            .collect()
            .await;
        let mut configs: Vec<ExportConfig> = Vec::new();
        for l in loads {
            match l {
                Ok(Some(c)) => configs.push(c),
                Ok(None) => {}
                Err(f) => load_failed.push(f),
            }
        }

        info!(
            "Recovered {}/{} local export(s) from device map",
            configs.len(),
            total
        );
        Ok(LocalExports { configs, load_failed })
    }

    /// Forks whose rollback left a child manifest it could not remove or read (`glidefs_fork_rollback_failures_total`).
    pub fn fork_rollback_failures(&self) -> u64 {
        self.fork_rollback_failures.load(Ordering::Relaxed)
    }

    /// Device-map names found with no pool record (`glidefs_pool_record_missing_total`).
    pub fn pool_record_missing(&self) -> u64 {
        self.pool_record_missing.load(Ordering::Relaxed)
    }

    /// Creates whose head `Live` PUT failed beside the attach's io (`glidefs_create_live_failures_total`).
    pub fn unlive_creates(&self) -> u64 {
        self.unlive_creates.load(Ordering::Relaxed)
    }

    /// Count a failed `Creating -> Live` PUT of a create that was unwound for it.
    pub fn count_create_live_failure(&self) {
        self.unlive_creates.fetch_add(1, Ordering::Relaxed);
    }

    /// Test seam between the PUT's read of the map and its read of the hold: stops there while a test holds `lookup_gate`. Compiled to nothing
    /// without `test-utils`; with it and no gate set, it returns at once.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn after_map_lookup(&self) {
        let gate = self.lookup_gate.lock().clone();
        if let Some(g) = gate {
            g.reached.notify_one();
            g.release.notified().await;
        }
    }

    #[cfg(not(any(test, feature = "test-utils")))]
    #[inline(always)]
    pub async fn after_map_lookup(&self) {}

    #[cfg(test)]
    pub(crate) fn set_drained_gate(&self, gate: Option<Arc<LookupGate>>) {
        *self.drained_gate.lock() = gate;
    }

    /// Hold (`Some`) or clear (`None`) the lookup gate.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_lookup_gate(&self, gate: Option<Arc<LookupGate>>) {
        *self.lookup_gate.lock() = gate;
    }

    /// The name's fork head is `Creating`, its `Live` PUT not yet acknowledged: a re-PUT must not be answered with the export.
    pub fn is_going_live(&self, name: &str) -> bool {
        self.attaching.get(name).is_some_and(|live| *live)
    }

    /// Take `name`'s attach hold. `None`: another attach of it is in progress, and the caller is told to retry. One in-memory map entry, no await.
    pub fn hold_attach(&self, name: &str) -> Option<AttachHold> {
        use dashmap::mapref::entry::Entry;
        use glidefs_kernels::attach_kernel::{Admit, attach_admit};
        match self.attaching.entry(name.to_string()) {
            Entry::Vacant(slot) if attach_admit(false) == Admit::Admit => {
                slot.insert(false);
            }
            Entry::Occupied(_) if attach_admit(true) == Admit::Admit => {}
            _ => return None,
        }
        Some(AttachHold { held: Arc::clone(&self.attaching), name: name.to_string() })
    }

    /// A fork failed with `cause` after it sent `sent` as the child's manifest (or tried to): remove what the fork wrote, and nothing else.
    /// The name is re-read and compared with the bytes sent (`object_owner::child_rollback`): a PUT that landed and answered with an error is
    /// the fork's and goes, a create-only PUT that was refused leaves another writer's volume at the name and it stays, a read that failed
    /// is reported. A rollback that cannot finish is `ForkRollbackFailed` (logged, counted), never the bare `cause`: the manifest may remain.
    /// **Idempotent**: a child already gone is `cause` itself.
    ///
    /// **The read and the delete are tied by the head's version**: the delete is `delete_clean` (`head_kernel::delete_fresh`, then an `If-Match`
    /// DELETE at the version just read), and `create_kernel::rollback_plan` allows it only for a `Creating` head of the incarnation this attempt
    /// minted, so a head another creator wrote, or one that went `Live`, is left. (`two_creators_of_one_name_never_delete_each_others_manifest`.)
    async fn rollback_fork_child(&self, content_store: &ContentStore, name: &str, ours: u128, cause: RouterError) -> RouterError {
        match self.settle_child(content_store, name, ours).await {
            Ok(()) => cause,
            Err(failed) => {
                self.fork_rollback_failures.fetch_add(1, Ordering::Relaxed);
                self.owed_fork_children.lock().insert(name.to_string(), ours);
                error!(export = %name, cause = %cause, rollback = %failed, "a failed fork left its child head in the store: it pins the packs its manifest names until it is deleted; the next create of the name deletes it");
                RouterError::ForkRollbackFailed { name: name.to_string(), cause: cause.to_string(), rollback: failed }
            }
        }
    }

    /// A create whose answer never came (`HeadRegister::create` ended ambiguous): its head may be in the store. A `Creating` head that holds the
    /// bytes this call sent (its manifest carries this call's writer nonce) is this call's (`object_owner::child_rollback`) and is settled like any
    /// failed fork's; any other head, another create of the same definition included, is another writer's and is left. A head that cannot be read is
    /// `ForkRollbackFailed` (counted; the retry adopts it by its definition).
    async fn rollback_unanswered_create(&self, content_store: &ContentStore, name: &str, def: &bytes::Bytes, sent: &bytes::Bytes, cause: RouterError) -> RouterError {
        use glidefs_kernels::object_owner::{ChildRead, Rollback, child_rollback};
        let found = match content_store.heads() {
            Ok(heads) => heads.read(name).await.map_err(|e| format!("the head could not be read to tell: {e}")),
            Err(e) => Err(e.to_string()),
        };
        match found {
            Ok(Some(r))
                if r.head().life == crate::head::HeadLife::Creating
                    && child_rollback(if r.body.def == *def && r.body.manifest == *sent { ChildRead::Sent } else { ChildRead::Other }) == Rollback::Delete =>
            {
                self.rollback_fork_child(content_store, name, r.head().inc, cause).await
            }
            Ok(_) => cause,
            Err(failed) => {
                self.fork_rollback_failures.fetch_add(1, Ordering::Relaxed);
                error!(export = %name, cause = %cause, rollback = %failed, "a fork's create was not answered and its head could not be read: a retry of the same fork adopts it");
                RouterError::ForkRollbackFailed { name: name.to_string(), cause: cause.to_string(), rollback: failed }
            }
        }
    }

    /// Read the child's head and delete it if it is a `Creating` head of the incarnation `ours` (`create_kernel::rollback_plan`). `Err` says why it
    /// could not be settled.
    async fn settle_child(&self, content_store: &ContentStore, name: &str, ours: u128) -> Result<(), String> {
        use glidefs_kernels::create_kernel::{HLife, HeadView, Rb, Req, rollback_plan};
        let heads = content_store.heads().map_err(|e| e.to_string())?;
        let found = heads.read(name).await.map_err(|e| format!("the head could not be read to tell: {e}"))?;
        let view = found.as_ref().map(|r| HeadView {
            inc: r.head().inc,
            life: match r.head().life {
                crate::head::HeadLife::Creating => HLife::Creating,
                crate::head::HeadLife::Live => HLife::Live,
                crate::head::HeadLife::Purging => HLife::Purging,
            },
            req: Req::Snapshot,
        });
        match (rollback_plan(view, ours), found) {
            (Rb::Delete, Some(r)) => heads.delete_clean(name, ours, r.head().tok).await.map(|_| ()).map_err(|e| format!("the delete failed: {e}")),
            _ => Ok(()),
        }
    }

    /// A fork into `name` first settles the child an earlier failed fork of the name left owed (its rollback could not finish). A child that
    /// still cannot be settled fails this fork with `ForkRollbackFailed` rather than being refused opaquely by the create-only create.
    async fn settle_owed_child(&self, content_store: &ContentStore, name: &str) -> Result<(), RouterError> {
        let Some(ours) = self.owed_fork_children.lock().get(name).copied() else { return Ok(()) };
        match self.settle_child(content_store, name, ours).await {
            Ok(()) => {
                self.owed_fork_children.lock().remove(name);
                Ok(())
            }
            Err(rollback) => Err(RouterError::ForkRollbackFailed { name: name.to_string(), cause: "an earlier fork of the name left its child".to_string(), rollback }),
        }
    }

    /// Child manifests still owed a delete (`glidefs_owed_fork_children`).
    pub fn owed_fork_children(&self) -> usize {
        self.owed_fork_children.lock().len()
    }

    /// A volume's own manifest as its head holds it (a resize or a reconstitute into the SAME name: no copy, so no hop). `None`: no head.
    async fn read_own_head_manifest(&self, cs: &ContentStore, name: &str) -> Result<Option<StoreObject<Arc<VolumeManifest>>>, RouterError> {
        let Some(read) = cs.heads()?.read(name).await.map_err(|e| RouterError::ContentStore(e.into()))? else { return Ok(None) };
        let vm = VolumeManifest::deserialize(&read.body.manifest).map_err(|e| RouterError::Manifest(format!("head manifest of '{name}': {e}")))?;
        Ok(Some(StoreObject::new(Arc::new(vm), Some(read.etag))))
    }

    /// A fork of a live volume is a cut of it and a fork of that snapshot (DESIGN-v5.2 CT 3.5): no head's manifest is copied, so no head-to-head
    /// hop exists. Returns the cut's `(inc, sequence)`; `None` when `source` has no head (a tag's manifest, which the caller reads as an object).
    /// A head that is `Creating` is refused (`SourceNotLive`: nobody has acknowledged it), and a head this node does not hold is refused
    /// (`SourceNotHeld`: only the holder can cut). The cut is the call's own and must be persisted, or the fork fails and nothing was forked.
    async fn cut_for_fork(&self, cs: &ContentStore, source: &str) -> Result<Option<(u128, u64)>, RouterError> {
        let Some(read) = cs.heads()?.read(source).await.map_err(|e| RouterError::ContentStore(e.into()))? else { return Ok(None) };
        if read.head().life == crate::head::HeadLife::Creating && !cfg!(feature = "mut_fork_copies_creating_source") {
            return Err(RouterError::SourceNotLive(source.to_string()));
        }
        if !self.exports.contains_key(source) {
            return Err(RouterError::SourceNotHeld(source.to_string()));
        }
        let snap = self.snapshot_export(source, None).await.map_err(|e| RouterError::ForkCut { of: source.to_string(), cause: Box::new(e) })?;
        if !snap.snapshot_persisted {
            return Err(RouterError::Manifest(format!("fork of '{source}': its cut (sequence {}) was not persisted; nothing was forked", snap.sequence)));
        }
        // Both from the id the cut gave: the name may be another volume's by now.
        let (_, inc, sequence) = crate::block::registry::parse_snapshot_id(&snap.snapshot_id)
            .ok_or_else(|| RouterError::Manifest(format!("fork of '{source}': '{}' is not a snapshot's id", snap.snapshot_id)))?;
        Ok(Some((inc, sequence)))
    }

    /// The cut a fork of a live volume made is the fork's own intermediate: deleted once the fork has ended, whether it was made or not (the child
    /// holds the packs it names; a failed fork leaves nothing). A delete that fails leaves the snapshot listed (visible, deletable by the caller)
    /// and counts `glidefs_fork_cuts_leaked`: never silent.
    ///
    /// It is deleted by what the cut returned, not through the export: a resize or a release of the source meanwhile closes the export, and the cut
    /// would stay for ever.
    async fn drop_fork_cut(&self, source: &str, cut: ForkCut) {
        let ForkCut { store, inc, sequence } = cut;
        if let Err(e) = self.delete_snapshot_of(&store, source, inc, sequence).await {
            self.fork_cuts_leaked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            error!(source = %source, sequence, error = %e, "the cut of a fork of a live volume could not be deleted; it stays listed as a snapshot of the source");
        }
    }

    /// Snapshots a fork of a live volume cut and could not delete (`glidefs_fork_cuts_leaked`).
    pub fn fork_cuts_leaked(&self) -> u64 {
        self.fork_cuts_leaked.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Create a new export.
    ///
    /// If `readonly` is true, the export will reject writes. Used during live migration to
    /// pre-stage the export on the destination node before promoting it to read-write.
    ///
    /// If `manifest_name` is provided, the export is forked from an S3 manifest:
    /// the manifest is downloaded, the pack index is populated, and the cache is
    /// initialized from the manifest state (no local recovery needed).
    ///
    /// **Idempotent**: If export already exists, returns Ok(()) without error.
    pub async fn create_export(
        &self,
        config: ExportConfig,
        readonly: bool,
        manifest_name: Option<&str>,
        snapshot_sequence: Option<(u128, u64)>,
    ) -> Result<(), RouterError> {
        self.create_export_for(config, readonly, manifest_name, snapshot_sequence, None, None).await
    }

    /// Open again a volume already served (a boot, its retry, a detach left unfinished, a resize, a handoff): from the head that is there. With
    /// none it is refused and nothing is made: `config` is what was kept of the volume, not a request for a new one (`cache_loss::may_make_head`).
    pub(crate) async fn reopen_export(&self, config: ExportConfig, readonly: bool) -> Result<(), RouterError> {
        self.create_export_with(config, readonly, None, None, Intake { reopen: true, ..Default::default() }, None, None, None).await.map(|_| ())
    }

    /// An explicit create of a name this node serves: only the incarnation the head names answers it (`cache_loss::resident_on_create`). An export
    /// of a volume that is gone is closed, and `true` says the create goes on as on a node that never had it.
    pub(crate) async fn close_gone_resident(&self, name: &str) -> Result<bool, RouterError> {
        use glidefs_kernels::cache_loss::{OnCreate, resident_on_create};
        let Some((cache, pool, inc)) = self.exports.get(name).map(|e| (Arc::clone(&e.value().cache), e.value().pool.clone(), e.value().inc)) else {
            return Ok(false);
        };
        let head = self.content_store_for_prefix(&pool).heads()?.read_raw(name).await.map_err(|e| RouterError::ContentStore(e.into()))?;
        match resident_on_create(head.map(|r| r.head().inc), inc, cache.dirty_block_count() + cache.syncing_block_count()) {
            OnCreate::Answers => Ok(false),
            OnCreate::Close => {
                drop(cache);
                self.close_superseded(name).await?;
                Ok(true)
            }
            OnCreate::Refuse => Err(RouterError::HeadAbsent(name.to_string())),
        }
    }

    /// [`Self::create_export`] for an attach: with `attempt` (a new volume's attempt, `begin_unsaved`), a fork into a new name stamps the
    /// attempt's token and nonce into the child manifest it PUTs, so the attach fence finds the stored token equal to the caller's and stamps
    /// nothing (`fence_kernel::attach_seize`: equal tokens grant with `seize` false). The name has no prior owner, so the stamp is what the
    /// seize PUT would have written, in one PUT instead of two.
    pub async fn create_export_for(
        &self,
        config: ExportConfig,
        readonly: bool,
        manifest_name: Option<&str>,
        snapshot_sequence: Option<(u128, u64)>,
        attempt: Option<&UnsavedAttempt>,
        who: Option<crate::head::Holder>,
    ) -> Result<(), RouterError> {
        // A caller with no route (recovery, tests, the handoff) that names a base gets its manifest the way a route does: from the base's index entry.
        let base = match manifest_name.and_then(|m| m.strip_prefix("bases/")) {
            Some(image) => self.resolve_source(&FromRef::Image(image.to_string()), None).await?.base,
            None => None,
        };
        self.create_export_with(config, readonly, manifest_name, snapshot_sequence, Intake { base, ..Default::default() }, attempt, None, who).await.map(|_| ())
    }

    /// [`Self::create_export_for`] that leaves a fork's `Creating -> Live` PUT to the caller (`PendingLive`): the export is in the map with its head
    /// `Creating`, and the caller must make it `Live` before it answers success (`attach_kernel`: a kept export is live) or unwind it. Order of
    /// store transitions is unchanged: `Creating` PUT, source recheck, `Live` PUT. The caller holds the name (`hold`) until its attach has ended.
    pub async fn create_export_deferred(
        &self,
        config: ExportConfig,
        readonly: bool,
        manifest_name: Option<&str>,
        snapshot_sequence: Option<(u128, u64)>,
        intake: Intake,
        attempt: Option<&UnsavedAttempt>,
        who: Option<crate::head::Holder>,
        hold: &AttachHold,
    ) -> Result<Option<PendingLive>, RouterError> {
        debug_assert_eq!(hold.name(), config.name);
        self.create_export_with(config, readonly, manifest_name, snapshot_sequence, intake, attempt, Some(hold), who).await
    }

    async fn create_export_with(
        &self,
        config: ExportConfig,
        readonly: bool,
        manifest_name: Option<&str>,
        snapshot_sequence: Option<(u128, u64)>,
        intake: Intake,
        attempt: Option<&UnsavedAttempt>,
        defer_live: Option<&AttachHold>,
        who: Option<crate::head::Holder>,
    ) -> Result<Option<PendingLive>, RouterError> {
        let stamp = attempt.map(|a| (a.intent.generation, a.intent.lease_revision, a.intent.nonce));
        let (mut cut, mut wrote): (Option<ForkCut>, _) = (None, None);
        let made = self.create_export_cutting(config, readonly, manifest_name, snapshot_sequence, intake, stamp, defer_live, who, &mut cut, &mut wrote).await;
        if let (Some(a), Some(wrote)) = (attempt, wrote) {
            let _ = a.wrote.set(wrote);
        }
        // A fork of a live volume cut its source for the copy (`cut_for_fork`); the cut goes with the fork, made or not.
        if let (Some(cut), Some(source)) = (cut, manifest_name) {
            self.drop_fork_cut(source, cut).await;
        }
        made
    }

    /// `create_export_once`'s body. `cut` is set to the cut a fork of a live volume made of its source, as soon as it exists;
    /// `wrote` as soon as this call's own create-only head write lands.
    async fn create_export_cutting(
        &self,
        config: ExportConfig,
        readonly: bool,
        manifest_name: Option<&str>,
        snapshot_sequence: Option<(u128, u64)>,
        mut intake: Intake,
        stamp: Option<(u64, u64, u128)>,
        defer_live: Option<&AttachHold>,
        who: Option<crate::head::Holder>,
        cut: &mut Option<ForkCut>,
        wrote: &mut Option<crate::head::Wrote>,
    ) -> Result<Option<PendingLive>, RouterError> {
        let name = config.name.clone();
        let mut pending: Option<PendingLive> = None;
        // The writer's name (`mark`, `mark_since`) on a head this open found, for the restamp decision below.
        let mut found: Option<(u128, u64)> = None;
        self.admit_lifecycle(&name, glidefs_kernels::export_lifecycle::LifeOp::Create)?;
        validate_export_name(&name)?;
        // D29: refused before anything is read or written, whether or not the export is attached here.
        if snapshot_sequence.is_some() && manifest_name == Some(name.as_str()) {
            return Err(RouterError::RestoreInPlace(name));
        }
        // A pool is one path segment: `purge_gate`'s proofs (a purge's keys are never a pack's) take `{db}/exports/{pool}` with a slash-free pool.
        if let Some(pool) = &config.s3_prefix
            && (pool.is_empty() || pool.contains('/'))
        {
            return Err(RouterError::InvalidExportName(pool.clone()));
        }

        // Check if export already exists - idempotent: return success if already exists.
        // Also enforce the export-count cap here so a tenant flooding
        // POST /api/exports can't race past the limit. Note: with DashMap
        // there's still a small TOCTOU window between this check and the
        // insert below; under heavy concurrent create-storms a few extra
        // exports above the cap can briefly land. The cap is a safety
        // bound, not a hard regulator — acceptable.
        if self.exports.contains_key(&name) {
            info!("Export '{}' already exists, skipping creation", name);
            return Ok(None);
        }
        if self.exports.len() >= self.max_exports {
            return Err(RouterError::ExportLimitReached {
                name: name.clone(),
                current: self.exports.len(),
                max: self.max_exports,
            });
        }

        // The name is held from here: nothing that removes or purges it can see it absent while this create has files open.
        let _creating = match self.claim_for_create(&name)? {
            Creating::Serving => {
                info!("Export '{}' already exists, skipping creation", name);
                return Ok(None);
            }
            held => held,
        };
        #[cfg(any(test, feature = "test-utils"))]
        {
            let gate = self.create_gate.lock().clone();
            if let Some(g) = gate {
                g.reached.notify_one();
                g.release.notified().await;
            }
        }

        info!(
            "Creating export '{}': size={}GB, s3_prefix={}, readonly={}, fork_from={:?}, lineage={:?}",
            name,
            config.size_gb,
            config.s3_prefix(),
            readonly,
            manifest_name,
            config.source,
        );

        // Create metrics for this export (created first so S3BlockStore can use it)
        let metrics = Arc::new(ExportMetrics::new());

        self.own_directory(&name, config.s3_prefix()).await?;

        // Use per-export block size if specified, otherwise use global default
        let block_size = config.block_size_or(self.block_size);

        let s3_prefix = format!("{}/exports/{}", self.db_path, config.s3_prefix());

        // Content-addressed pack storage with circuit breaker + concurrency limits
        let mut cs = ContentStore::new(Arc::clone(&self.object_store), &s3_prefix, self.store_cond_delete()).with_metastore(self.meta.clone())
            .with_circuit_breaker(Arc::clone(&self.s3_circuit_breaker));
        if let Some(sem) = &self.upload_semaphore {
            cs = cs.with_upload_semaphore(Arc::clone(sem));
        }
        if let Some(sem) = &self.download_semaphore {
            cs = cs.with_download_semaphore(Arc::clone(sem));
        }
        let content_store = Arc::new(cs);
        let clean_cache = Arc::clone(&self.clean_cache);
        let pack_index_cache = Arc::clone(&self.pack_index_cache);

        // Determine effective device size — for forks, must be at least as large
        // as the base image (ext4 superblock records filesystem size, kernel rejects
        // a device smaller than that).
        let mut device_size = config.size_bytes();

        let t_create_inner = Instant::now();
        let mut t_manifest_fetch_ms: u128 = 0;
        let mut t_cache_init_ms: u128 = 0;

        // An explicit create (`stamp`) of a name this node served: with no head, what the directory owes decides (`cache_loss::may_make_head`).
        // Nothing owed: the leftovers go and the create goes on as on a node that never had the volume. A read that fails is not an absent head.
        // A damaged pool record still says this node served the name.
        let served = |r: Result<Option<String>, CacheError>| match r {
            Ok(p) => Ok(p.is_some()),
            Err(CacheError::LocalDamaged { .. }) => Ok(true),
            Err(e) => Err(RouterError::from(e)),
        };
        if stamp.is_some() && manifest_name != Some(name.as_str()) && served(self.local_pool(&name))? {
            let head = content_store.heads()?.read_raw(&name).await.map_err(|e| RouterError::Manifest(format!("failed to load head for '{name}': {e}")))?;
            if head.is_none() {
                let owed = match WriteCache::<crate::block::state::Initializing>::owed_blocks(&self.cache_dir, &name) {
                    Ok(n) => Some(n),
                    Err(e) => {
                        error!(export = %name, error = %e, "the directory of a volume with no head cannot be read: it may hold the only copy of writes");
                        None
                    }
                };
                if !glidefs_kernels::cache_loss::may_make_head(true, false, true, owed) {
                    return Err(RouterError::HeadAbsent(name.clone()));
                }
                info!(export = %name, "removing the files of a volume that is gone and owes nothing");
                self.remove_local_files(&name)?;
            }
        }

        let mut seen_inc: Option<u128> = None;
        // A fork of a live volume into a new name is a cut and a fork of that snapshot (CT 3.5): from here it is a snapshot fork.
        let snapshot_sequence = match manifest_name {
            Some(source) if snapshot_sequence.is_none() && source != name.as_str() && !source.starts_with("bases/") => {
                let made = self.cut_for_fork(&content_store, source).await?;
                *cut = made.map(|(inc, sequence)| ForkCut { store: Arc::clone(&content_store), inc, sequence });
                made
            }
            _ => snapshot_sequence,
        };
        // Any other fork into a new name is a base or a snapshot: a volume with no head is a tag, and a tag is a pointer, never a source (CT 3.5).
        if let Some(source) = manifest_name
            && source != name.as_str()
            && !source.starts_with("bases/")
            && snapshot_sequence.is_none()
        {
            return Err(RouterError::SourceNotFound(format!("volume:{source}")));
        }
        let (cache, volume_manifest) = if let Some(manifest_name) = manifest_name {
            // Fork path: load VolumeManifest, preferring in-memory cache for bases/*
            let is_base = manifest_name.starts_with("bases/");

            let t_manifest = Instant::now();
            // Every arm yields a `StoreObject`: what the store returned (or acknowledged, for a cached entry), never a manifest this node
            // holds alone. `fork_manifest` is the fork's only intake of it.
            // A base's manifest is the one its index entry carried (`resolve_source` read it through the node's `BaseCache`: one GET conditional on the cached ETag), so the source is the store's answer at this moment. A snapshot, a tag and a volume are never cached.
            if manifest_name != name.as_str() {
                self.settle_owed_child(&content_store, &name).await?;
            }
            // A snapshot is read through the volume it was cut from: that volume's head must be acknowledged (`Live`), as a fork of the volume
            // itself requires (`cut_for_fork`). No head: the snapshot outlives its volume, which a fork may still read.
            if snapshot_sequence.is_some() && manifest_name != name.as_str()
                && let Some(read) = content_store.heads()?.read(manifest_name).await.map_err(|e| RouterError::ContentStore(e.into()))?
                && read.head().life == crate::head::HeadLife::Creating
                && !cfg!(feature = "mut_fork_copies_creating_snapshot_source")
            {
                return Err(RouterError::SourceNotLive(manifest_name.to_string()));
            }
            let source: StoreObject<Arc<VolumeManifest>> = if let Some((snap_inc, seq)) = snapshot_sequence {
                match content_store.get_snapshot_object(manifest_name, snap_inc, seq).await {
                    Ok(Some(fetched)) => fetched,
                    // The index entry stands but its object is gone (a snapshot delete's leftover): no retry finds it.
                    Ok(None) => {
                        return Err(RouterError::SourceNotFound(format!("snapshot '{manifest_name}' seq={seq} is gone")));
                    }
                    Err(e) => {
                        return Err(RouterError::Manifest(format!("snapshot '{}' seq={} fetch error: {}", manifest_name, seq, e)));
                    }
                }
            } else if is_base {
                // The base came with its index entry (`resolve_source`): a base is never read from `manifests/bases/` here.
                intake.base.ok_or_else(|| RouterError::ManifestMissing(manifest_name.to_string()))?
            } else {
                // The volume's own manifest is its head's (DESIGN-v5.1 s2): read fresh, never cached. Only a reconstitute into the SAME name reads it
                // (a copy of a head into itself, no hop); a fork into another name is a snapshot or a base, never a head's or a tag's manifest.
                match self.read_own_head_manifest(&content_store, manifest_name).await? {
                    Some(fetched) => fetched,
                    None => return Err(RouterError::ManifestMissing(manifest_name.to_string())),
                }
            };
            // What the fork read, for its recheck after the child manifest is PUT.
            let source_version = source.version().map(str::to_owned);
            let fork_vm = fork_manifest(source);
            t_manifest_fetch_ms = t_manifest.elapsed().as_millis();

            // Ensure fork is at least as large as the base
            if device_size < fork_vm.size {
                warn!(
                    "Export '{}': requested size ({:.1} GB) is smaller than base image ({:.1} GB), \
                     using base size to avoid ext4 geometry mismatch",
                    name,
                    device_size as f64 / 1e9,
                    fork_vm.size as f64 / 1e9,
                );
                device_size = fork_vm.size;
            }

            let mut vm = fork_vm;
            vm.size = device_size;
            // A fork into a NEW name has no prior owner: the single-attach fence guards a name against two holders, and this
            // name has none yet. Left on the copy, the SOURCE's stamp would refuse a child placed below the source's
            // generation or lease (409) on a volume nobody else can hold. The caller's own token stamps it at attach
            // (`enforce_attach_fence`). A fork into the SAME name (a parked volume reconstituted from its own manifest) keeps
            // the stamp: that name has an owner, and a lower token must still be refused.
            if manifest_name != name {
                // A nonce no other creator of this name shares: two forks of one source version otherwise PUT byte-identical manifests,
                // and the create-only PUT one of them loses would read as its own bytes (`manifest_publish::on_conflict` `Adopt`), which
                // the winner's failed rollback could then delete (`rollback_fork_child`).
                // The attempt's nonce when this is an attach, else a random one. The token is the head's (`tok` of the create below), never the
                // manifest's: the copy carries none.
                vm.generation = 0;
                vm.lease_revision = 0;
                vm.writer = match stamp {
                    Some((_, _, w)) => w,
                    None => rand::random::<u128>().max(1),
                };
            }

            // The volume manifest for this export
            let volume_manifest = Arc::new(parking_lot::RwLock::new(vm));

            let cache_config = WriteCacheConfig {
                cache_dir: self.cache_dir.clone(),
                device_name: name.clone(),
                device_size,
                block_size,
            };

            // Open a fresh cache (local SSD starts empty, reads go through VolumeManifest → ChunkMetaCache → S3)
            let t_cache = Instant::now();
            let cache = WriteCache::open_fresh_active(cache_config)?;
            t_cache_init_ms = t_cache.elapsed().as_millis();

            // Make the fork's lineage DURABLE before it can serve I/O. The forked VolumeManifest (the base's block map, resized) is the only
            // thing that resolves this export's unwritten blocks; held in memory alone, a crash/OOM/reboot found no head for the name, "started
            // fresh" with an EMPTY manifest and served an unreadable disk. The manifest is the head's (DESIGN-v5.1 s2): the create writes the
            // head, create-only, and the writer then holds it (`WriteCache::set_head`: V_own and V_a). Ordered before `save_export` and device
            // registration (the API runs them after create_export), so any visible export has it.
            let heads = content_store.heads()?;
            let def = def_bytes(&config);
            if manifest_name != name.as_str() {
                // A fork into a NEW name: its head is `Creating` until the source recheck below, and is the fork's own from the create. A
                // retry whose create landed (reply lost, or a crash after it) finds that head by its definition, which is the request: the same
                // request completes the same create, once. Another definition at the name is somebody's volume and is never overwritten.
                let tok = if cfg!(feature = "mut_fork_unstamped_child") { 0 } else { stamp.map_or(0, |(g, l, _)| crate::block::fence::compose_token(g, l)) };
                let bytes = bytes::Bytes::from(volume_manifest.read().serialize().map_err(|e| RouterError::Manifest(format!("serialize manifest: {e}")))?);
                // `create_kernel::step` decides how the child is born (DESIGN-v5.2 T1.2): a fork of a Base entry's manifest needs no recheck (a base is
                // immutable by name), so its head is PUT `Live` in one create; a snapshot, tag or volume source is `Creating` until its recheck commits.
                let req = if snapshot_sequence.is_some() {
                    create_kernel::Req::Snapshot
                } else if is_base {
                    create_kernel::Req::Base
                } else {
                    // A fork into a new name is a snapshot or a base (refused above otherwise).
                    create_kernel::Req::Base
                };
                let (_, born) = create_kernel::step(req, create_kernel::Ph::Start, create_kernel::Ev::Put(create_kernel::Put::Created));
                let born_life = if born == create_kernel::Act::GoLive && !cfg!(feature = "mut_base_fork_creating") { crate::head::HeadLife::Live } else { crate::head::HeadLife::Creating };
                let t_head = Instant::now();
                // The head is born holding this writer's mark (bug 23), the id the cache's directory persists first.
                let birth = cache.birth_mark()?;
                let created = match intake.grant.take() {
                    Some(Ok(granted)) => heads.create_granted(granted, &name, tok, born_life, def.clone(), bytes.clone(), holder_of(who)?, birth).await,
                    Some(Err(e)) => Err(e),
                    None => heads.create(&name, tok, born_life, def.clone(), bytes.clone(), holder_of(who)?, birth).await,
                };
                let handle = match created {
                    Ok(crate::head::Created::Created(h, mine)) => {
                        *wrote = Some(mine);
                        h
                    }
                    Ok(crate::head::Created::Exists(read)) => {
                        found = Some((read.head().mark, read.head().mark_since));
                        let life = match read.head().life {
                            crate::head::HeadLife::Creating => create_kernel::HLife::Creating,
                            crate::head::HeadLife::Live => create_kernel::HLife::Live,
                            crate::head::HeadLife::Purging => create_kernel::HLife::Purging,
                        };
                        // Own: the same definition, not purging, AND this create's holder (node, incarnation) stands on the head: a create adopts
                        // only its own retry (T4.2). The same definition from another holder is another creator's volume: `name_exists`.
                        let same = read.body.def == def && Self::holder_is_creators(read.head().holder, who)?;
                        if create_kernel::retry_of(life, same) != create_kernel::Retry::Own {
                            return Err(if same && life == create_kernel::HLife::Purging { RouterError::RetryLater(name.clone()) } else { RouterError::NameExists(name.clone()) });
                        }
                        // The stored manifest is the create's (or what the volume has become since): never the fresh copy.
                        let stored = VolumeManifest::deserialize(&read.body.manifest).map_err(|e| RouterError::Manifest(format!("head manifest of '{name}': {e}")))?;
                        *volume_manifest.write() = stored;
                        // The retry attaches through the verdict as every writer does (bug 26): a mark this directory does not own refuses it.
                        cache.seize_marked(&heads, *read, Some(tok), who).await?
                    }
                    Ok(crate::head::Created::Retired) => return Err(RouterError::BirthFenced),
                    Ok(crate::head::Created::DeletedConcurrently) => return Err(create_left_no_head(&name)),
                    // The create's answer never came: it may have landed. The head at the name that records this definition is this attempt's.
                    Err(e) => return Err(self.rollback_unanswered_create(&content_store, &name, &def, &bytes, RouterError::ContentStore(e.into())).await),
                };
                let head_create_ms = t_head.elapsed().as_millis() as u64;
                let mut recheck_ms = 0u64;
                let handle = Arc::new(handle);
                let (child, _) = handle.current().await;
                // The child head is in the store before the recheck: a source that is gone or tombed refuses the fork (`head_fork_source`), so no child lives that
                // the pass's order (heads, snapshots, manifests) could miss.
                // The fork goes live only if its source is still found at the version it read; else the child is deleted and the fork fails
                // (`copy_verdict::copy_verdict`, `create_kernel`). A head that was already Live passed its recheck when it went live.
                if child.life != crate::head::HeadLife::Live {
                    let fork_source = match snapshot_sequence {
                        Some((sinc, seq)) => ForkSource::Snapshot(manifest_name, sinc, seq),
                        None => ForkSource::Manifest(manifest_name),
                    };
                    let t_recheck = Instant::now();
                    // A snapshot's source is read as it is NOW: its object (a HEAD) and its volume's head (a GET), together. Nothing is assumed of
                    // either (`fork_source_read`); a read that fails fails the fork and the child is rolled back.
                    let (recheck, source_head) = if snapshot_sequence.is_some() {
                        let (o, h) = tokio::join!(content_store.head_fork_source(fork_source), content_store.read_source_head(manifest_name));
                        (o, h.map(Some))
                    } else {
                        (content_store.head_fork_source(fork_source).await, Ok(None))
                    };
                    let (recheck, source_head) = match (recheck, source_head) {
                        (Ok(o), Ok(h)) => (o, h),
                        (Err(e), _) | (_, Err(e)) => return Err(self.rollback_fork_child(&content_store, &name, child.inc, e.into()).await),
                    };
                    recheck_ms = t_recheck.elapsed().as_millis() as u64;
                    // A fork of a snapshot decides through the create kernel's recheck step (the child is `Created`, its recheck is the
                    // fresh read `fork_source_read`); a fork of a manifest through `copy_verdict` directly.
                    let refused = if snapshot_sequence.is_some() {
                        let read = fork_source_read(source_version.as_deref(), &recheck, source_head.unwrap_or(SourceHead::Absent));
                        let (_, act) = create_kernel::step(create_kernel::Req::Snapshot, create_kernel::Ph::Created { w: create_kernel::Witness::None }, create_kernel::Ev::Recheck(read));
                        act != create_kernel::Act::GoLive
                    } else {
                        fork_source_verdict(source_version.as_deref(), &recheck) != CopyVerdict::Commit
                    };
                    if refused {
                        let changed = RouterError::ForkSourceChanged { name: name.clone(), source_name: manifest_name.to_string() };
                        return Err(self.rollback_fork_child(&content_store, &name, child.inc, changed).await);
                    }
                    if let Some(hold) = defer_live {
                        // The recheck passed. The head stays `Creating` here: the caller runs `Live` beside its local io and answers success only
                        // after it is acknowledged. The name is held out of every request's reach from before the export is visible.
                        hold.going_live();
                        pending = Some(PendingLive { handle: Arc::clone(&handle), head_create_ms, recheck_ms });
                    } else if let Err(e) = handle.live().await {
                        return Err(self.rollback_fork_child(&content_store, &name, child.inc, RouterError::ContentStore(e.into())).await);
                    }
                }
                // `Live` moves neither `inc`, `published` nor `tok`, which is all `set_head` reads, so a deferred head is set before it.
                cache.set_head(handle).await;
            } else {
                // A fork into the source's own name (a parked volume reconstituted) rewrites the head it holds with a copy that names the
                // same packs: the writer attaches at its own token and commits the copy (the size it grew to) as its next commit.
                let (g, l) = cache.held_token();
                let held = crate::block::fence::compose_token(g, l);
                // Bug 22: this cache is fresh, so a head whose writer mark is not this directory's is a cache lost with acknowledged writes
                // unpublished: refused before the attach seizes anything, and the seize that proceeds sets this attach's mark
                // (`WriteCache::seize_marked`, `cache_loss::attach_verdict`).
                let read = heads.read(&name).await.map_err(|e| RouterError::ContentStore(e.into()))?.ok_or_else(|| RouterError::ContentStore(crate::head::Error::NotFound.into()))?;
                // The copy is of the version read above: a head written since is not seized over with it.
                if source_version.as_deref() != Some(read.etag.as_str()) {
                    return Err(CacheError::HeadMoved.into());
                }
                found = Some((read.head().mark, read.head().mark_since));
                let handle = cache.seize_marked(&heads, read, None, None).await?;
                cache.set_head(Arc::new(handle)).await;
                cache.publish_live(&content_store, &volume_manifest).await?;
                // `W-resize`: the head's definition names the size the volume now has, after the commit that grew its manifest.
                if let Some(handle) = cache.head_handle() {
                    let (_, body) = handle.current().await;
                    if body.def != def {
                        handle.resize(held, def).await.map_err(|e| RouterError::ContentStore(e.into()))?;
                    }
                }
            }

            info!("Export '{}' created from manifest (fork)", name);
            (Arc::new(cache), volume_manifest)
        } else {
            // Normal path: open cache, recover from WAL.
            //
            // The persisted manifest, not `export.json`, knows the device's size: a fork is at least as
            // large as its base whatever size was requested, and `export.json` written before the
            // effective size was recorded still says the request. Opening the cache at the smaller
            // size is refused ("Cannot shrink device"), which failed the export's recovery and so
            // every restart and handoff. Take the larger.
            //
            // The manifest is the volume's head's (DESIGN-v5.1 s2). CRITICAL: if a head exists but cannot be read or decoded (transient S3
            // error, corruption), we MUST fail rather than start with an empty manifest: the first commit would then replace the real one and
            // lose every block reference.
            let heads = content_store.heads()?;
            // An attach's route already read the head (`admit_record_def`): that read is this one, so the attach is one GET.
            let stored = match intake.head {
                Some(read) => Some(read),
                None => heads.read(&name).await.map_err(|e| match e {
                    // The head names an `m/` that is gone (s9.6): the disk's block map is lost. Never start blank.
                    crate::head::Error::LineageLost => RouterError::LineageLost { name: name.clone(), source_ref: config.source.clone().unwrap_or_default() },
                    e => RouterError::Manifest(format!(
                        "failed to load head for '{name}': {e} — refusing to start with empty manifest (would overwrite existing data on first flush)"
                    )),
                })?,
            };
            seen_inc = stored.as_ref().map(|r| r.head().inc);
            // Absence is not evidence (`cache_loss::may_make_head`): decided before anything here is opened, removed or made.
            if stored.is_none() {
                // A volume with a recorded lineage (`source`) always has a manifest: forks persist theirs at creation. Starting empty would
                // serve a disk whose reads fail while looking "recovered"; refuse so the caller re-forks.
                if let Some(source) = &config.source {
                    return Err(RouterError::LineageLost { name: name.clone(), source_ref: source.clone() });
                }
                if !glidefs_kernels::cache_loss::may_make_head(self.local_pool(&name)?.is_some(), intake.reopen, stamp.is_some(), None) {
                    return Err(RouterError::HeadAbsent(name.clone()));
                }
            }
            let stored_vm = match &stored {
                Some(read) => {
                    use crate::head::HeadLife;
                    // A create (an attempt, `stamp`) that finds a head at its name is a retry of itself or a collision (T4.2): its own, same
                    // definition, Creating or Live, is adopted; the same definition under a purge waits (`retry_later`); another definition is
                    // somebody's volume (`name_exists`). An attach (no attempt) is admitted by the record the route checked.
                    if stamp.is_some() {
                        let life = match read.head().life {
                            HeadLife::Creating => create_kernel::HLife::Creating,
                            HeadLife::Live => create_kernel::HLife::Live,
                            HeadLife::Purging => create_kernel::HLife::Purging,
                        };
                        let same = read.body.def == def_bytes(&config) && Self::holder_is_creators(read.head().holder, who)?;
                        match create_kernel::retry_of(life, same) {
                            create_kernel::Retry::Own => {}
                            create_kernel::Retry::Other if same && life == create_kernel::HLife::Purging && !cfg!(feature = "mut_create_adopts_purging") => {
                                return Err(RouterError::RetryLater(name.clone()));
                            }
                            create_kernel::Retry::Other if same && life == create_kernel::HLife::Purging => {}
                            create_kernel::Retry::Other => return Err(RouterError::NameExists(name.clone())),
                        }
                    }
                    // The fence, on the head already read and before anything opens. This open attaches at the token the directory holds, and
                    // marks the head as written here: a late, out-of-date request refused only after that had a valid attach elsewhere told
                    // `cache_lost` for as long as the mark stood.
                    if let Some(token) = intake.token
                        && glidefs_kernels::fence_kernel::attach_fence(read.head().tok, token) == glidefs_kernels::fence_kernel::Fence::Reject
                        && !cfg!(feature = "mut_open_before_the_fence")
                    {
                        return Err(RouterError::Fenced { name: name.clone(), op: "attach", generation: (token >> 64) as u64, lease_revision: token as u64 });
                    }
                    match read.head().life {
                        HeadLife::Live => {}
                        // A create that never went live is completed by the create that made it, never served (`create_kernel::creating_on_attach`).
                        HeadLife::Creating => return Err(RouterError::Manifest(format!("head of '{name}' is Creating: its create has not completed"))),
                        HeadLife::Purging => return Err(RouterError::Manifest(format!("head of '{name}' is claimed by a purge"))),
                    }
                    let vm = VolumeManifest::deserialize(&read.body.manifest).map_err(|e| {
                        RouterError::Manifest(format!("failed to deserialize manifest for '{}': {}", name, e))
                    })?;
                    if vm.size > device_size {
                        warn!(
                            "Export '{}': the head's definition says {:.1} GB but its manifest is {:.1} GB; recovering at the manifest's size",
                            name,
                            device_size as f64 / 1e9,
                            vm.size as f64 / 1e9,
                        );
                        device_size = vm.size;
                    }
                    Some((vm, read.clone()))
                }
                None => None,
            };
            let cache_config = WriteCacheConfig {
                cache_dir: self.cache_dir.clone(),
                device_name: name.clone(),
                device_size,
                block_size,
            };
            self.note_node_holder(who)?;
            let passive = crate::block::write_cache::successor_passive();
            // Once: a damaged directory the store has every write of is dropped, and the open goes on as on a node that never had the volume.
            let mut dropped = false;
            let (superseded, cache) = loop {
                match self.open_kept(&name, &cache_config, stored.as_ref(), passive, who.is_none()).await {
                    Ok(opened) => break opened,
                    Err(e) => {
                        // A `PUT` carries its own token (`who`); a restart writes under the one the directory holds or not at all.
                        self.drop_damaged(&name, e, stored.as_ref(), &cache_config, passive, who.is_some(), dropped)?;
                        dropped = true;
                    }
                }
            };
            info!("Export '{}' cache ready", name);

            let (g, l) = cache.held_token();
            let held = crate::block::fence::compose_token(g, l);
            let volume_manifest = match stored_vm {
                Some((vm, read)) => {
                    // The writer holds the head at the token its cache holds (V_own and V_a, s2.3). A token below the stored one is fenced: the
                    // export serves its reads, the latch refuses every guest write (a restart of a node that was superseded).
                    // `stored_vm` is `Some` only for a head that was read, so the verdict was decided on it above.
                    if superseded && passive {
                        cache.latch_fenced_by_newer_owner();
                    } else {
                        found = Some((read.head().mark, read.head().mark_since));
                        cache.attach_head_marked(&heads, read).await?;
                    }
                    // `fork_from=None` in "Creating export" is not a missing
                    // manifest: `manifest_name` is only the source of a
                    // *fresh* fork. A recovered export (a fork included)
                    // arrives with none and loads its own persisted manifest
                    // here.
                    info!(
                        lineage = ?config.source,
                        "Loaded existing volume manifest for '{}'", name
                    );
                    Arc::new(parking_lot::RwLock::new(vm))
                }
                None => {
                    // No head: a genuinely new (blank) export. Its head is created here, `Live` (a blank create needs no recheck), at the
                    // attempt's token and nonce when this is an attach (the attach fence then stamps nothing); create-only, so a head another
                    // writer made in the meantime is attached, never replaced.
                    info!("No existing head for '{}', creating it", name);
                    let mut vm = VolumeManifest::new(device_size, block_size as u32);
                    if let Some((_, _, w)) = stamp {
                        vm.writer = w;
                    }
                    let tok = stamp.map_or(held, |(g, l, _)| crate::block::fence::compose_token(g, l));
                    let bytes = vm.serialize().map_err(|e| RouterError::Manifest(format!("serialize manifest: {e}")))?;
                    let def = def_bytes(&config);
                    // `create_kernel::step` decides how the head is born, as for a fork: a blank create needs no recheck, so it is born `Live`.
                    let (_, born) = create_kernel::step(create_kernel::Req::Blank, create_kernel::Ph::Start, create_kernel::Ev::Put(create_kernel::Put::Created));
                    let born_life = if born == create_kernel::Act::GoLive && !cfg!(feature = "mut_blank_bypasses_step") { crate::head::HeadLife::Live } else { crate::head::HeadLife::Creating };
                    // Born holding this writer's mark (bug 23), the id the cache's directory persists first.
                    let birth = cache.birth_mark()?;
                    match heads.create(&name, tok, born_life, def.clone(), bytes.into(), holder_of(who)?, birth).await {
                        Ok(crate::head::Created::Created(handle, mine)) => {
                            *wrote = Some(mine);
                            cache.set_head(Arc::new(handle)).await;
                        }
                        // A head stands: it is this create's own (a retry whose first put landed) only when it records this definition and is not
                        // being purged (`create_kernel::retry_of`); anything else is another writer's volume.
                        Ok(crate::head::Created::Exists(read)) => {
                            found = Some((read.head().mark, read.head().mark_since));
                            let life = match read.head().life {
                                crate::head::HeadLife::Creating => create_kernel::HLife::Creating,
                                crate::head::HeadLife::Live => create_kernel::HLife::Live,
                                crate::head::HeadLife::Purging => create_kernel::HLife::Purging,
                            };
                            if create_kernel::retry_of(life, read.body.def == def) != create_kernel::Retry::Own {
                                return Err(RouterError::ContentStore(crate::head::Error::Exists.into()));
                            }
                            let stored = VolumeManifest::deserialize(&read.body.manifest).map_err(|e| RouterError::Manifest(format!("head manifest of '{name}': {e}")))?;
                            vm = stored;
                            // The retry attaches through the verdict as every writer does: a mark this directory does not own refuses it.
                            let handle = cache.seize_marked(&heads, *read, Some(tok), None).await?;
                            cache.set_head(Arc::new(handle)).await;
                        }
                        Ok(crate::head::Created::Retired) => return Err(RouterError::BirthFenced),
                        Ok(crate::head::Created::DeletedConcurrently) => return Err(create_left_no_head(&name)),
                        Err(e) => return Err(RouterError::ContentStore(e.into())),
                    }
                    Arc::new(parking_lot::RwLock::new(vm))
                }
            };

            (Arc::new(cache), volume_manifest)
        };

        // An open that found its own writer's name on the head and wrote nothing owes that name a replacement (`head_kernel::owes_restamp`), or a
        // rollback issued while this node was away would still be accepted and drop what the writer acknowledges from now on. The flush scheduler
        // settles it, started below; the caller waits for it, bounded, before the export serves (`await_restamps`). A handoff successor takes over a
        // writer that never stopped: it owes nothing, and a write by a warming one would stale the head its predecessor commits against.
        if let (Some((mark, since)), Some(handle)) = (found, cache.head_handle())
            && !crate::block::write_cache::successor_passive()
        {
            let head = handle.current().await.0;
            if glidefs_kernels::head_kernel::owes_restamp(mark, since, head.mark, head.mark_since) {
                cache.owe_restamp(mark, since);
            }
        }

        // Runtime exports keep the cache's default codec (zstd-1, or whatever
        // GLIDEFS_COMPRESSION_LEVEL sets fleet-wide); only bless overrides it.
        // The read path auto-detects, so existing LZ4 packs stay readable.

        // Record any recovery issues in metrics
        let rw = cache.recovery_warning_count();
        if rw > 0 {
            for _ in 0..rw {
                metrics.record_recovery_warning();
            }
        }

        // Boot prefetch on device open (forked exports only). Two tiers, both
        // driven by the export's OWN manifest — no sidecar artifact:
        //   1. INDEX warm: fetch this export's pack indices (the real chunk
        //      indices) so even a lazily-read tail block costs one S3 GET (data)
        //      instead of two (index + data). Cheap — one fetch per pack.
        //   2. DATA warm — by image type (a base has at most one):
        //      2a. EROFS: the manifest carries a `prefetch_len` (build-time
        //          `PriorityOrder` reorder), so warm the contiguous
        //          `[0, prefetch_len)` priority region — ONE range GET, boot reads
        //          become cache hits.
        //      2b. non-EROFS (ext4/raw/...): the base carries a `.boot-set`
        //          sidecar — a bounded list of the boot set's SCATTERED device
        //          blocks (these images can't reorder). Warm them PRECISELY and
        //          in parallel (exact blocks, no over-fetch).
        //      Both bounded → the lazy tail still faults on demand.
        // The JoinHandle is stored in ExportState so teardown can abort it.
        let prefetch_handle = if let Some(mname) = manifest_name {
            let cache_clone = Arc::clone(&cache);
            let cmc = Arc::clone(&pack_index_cache);
            let vm = Arc::clone(&volume_manifest);
            let cs = Arc::clone(&content_store);
            let base_cache = Arc::clone(&self.base_cache);
            let clean_cache_clone = Arc::clone(&clean_cache);
            let metrics_clone = Arc::clone(&metrics);
            let prefetch_len = volume_manifest.read().prefetch_len;
            // The base name for the `.boot-set` sidecar (strip the bless prefix). Only a base has one: a fork of a snapshot or a volume names its source
            // volume, whose name is no base's, so there is nothing to ask the store for.
            let boot_set_name = mname.strip_prefix("bases/").map(str::to_string);
            // The manifest's REAL chunk indices (NOT block indices — see
            // volume_manifest::block_index_is_not_chunk_index).
            let chunk_indices: Vec<u64> =
                volume_manifest.read().chunks.keys().map(|&c| u64::from(c)).collect();

            Some(spawn_supervised("boot-prefetch", async move {
                // Tier 1: index warm from the manifest's real chunks, so the data
                // warm's per-pack index lookups don't each cost a GET.
                cache_clone.prefetch_chunks(&chunk_indices, &cmc, &vm, &cs).await;
                // Tier 2: DATA warm. Prefer the `.boot-set` — a PRECISE-COALESCED
                // warm of the exact boot blocks (zero over-fetch), for ANY base
                // including EROFS once its exact blocks are captured at bless. Fall
                // back to the contiguous `[0, prefetch_len)` range warm for EROFS
                // bases that carry only the reorder hint (no captured block list).
                let boot_set = match &boot_set_name {
                    None => None,
                    Some(n) => match base_cache.boot_set(&cs, n).await {
                        Ok(d) => d,
                        Err(e) => {
                            warn!("failed to fetch boot set: {e}");
                            None
                        }
                    },
                };
                if let Some(data) = boot_set {
                    match crate::block::manifest::deserialize_block_list(data.as_slice()) {
                        Ok(blocks) => {
                            info!(blocks = blocks.len(), "warming precise boot block set (coalesced)");
                            cache_clone
                                .prefetch_data_blocks(
                                    &blocks,
                                    &clean_cache_clone,
                                    &cmc,
                                    &vm,
                                    &cs,
                                    &metrics_clone,
                                )
                                .await;
                        }
                        Err(e) => warn!("failed to parse boot set: {e}"),
                    }
                } else if let Some(plen) = prefetch_len {
                    info!(prefetch_len = plen, "warming priority data region (range fallback)");
                    cache_clone
                        .prefetch_data_range(
                            plen,
                            &clean_cache_clone,
                            &cmc,
                            &vm,
                            &cs,
                            &metrics_clone,
                        )
                        .await;
                }
                info!("boot prefetch complete");
                crate::block::live_count::backfill_live_counts(&vm, &cs, &cmc).await;
            }))
        } else if crate::block::live_count::needs_backfill(&volume_manifest) {
            let vm = Arc::clone(&volume_manifest);
            let cs = Arc::clone(&content_store);
            let pic = Arc::clone(&pack_index_cache);
            Some(spawn_supervised("live-count-backfill", async move {
                crate::block::live_count::backfill_live_counts(&vm, &cs, &pic).await;
            }))
        } else {
            None
        };

        // Resolve per-export flush_threshold: export config > global default.
        // 0 = manual mode (no auto-flush). The handler holds the live value and the scheduler shares it (`set_flush_mode`).
        let flush_threshold = config.flush_threshold_or(self.default_flush_threshold);

        // Cooldown compaction window (flush cycles). 0 = disabled (default).
        let compaction_cooldown = config.compaction_cooldown();

        // Shared notify: write path signals when dirty count crosses flush_threshold
        let flush_notify = Arc::new(Notify::new());

        // Optional block-write tracer for offline analysis (e.g. the
        // `compaction_sim` / `write_trace_analyze` tools). Enabled by setting
        // GLIDEFS_WRITE_TRACE_DIR; each export records to <dir>/<name>.trace.
        // Zero cost when the env var is unset.
        let write_tracer = std::env::var_os("GLIDEFS_WRITE_TRACE_DIR").and_then(|dir| {
            let path = std::path::Path::new(&dir).join(format!("{}.trace", config.name));
            match crate::block::write_trace::WriteTracer::new(
                &path,
                block_size as u32,
                device_size / block_size as u64,
                &config.name,
            ) {
                Ok(t) => {
                    info!(export = %config.name, path = %path.display(), "block-write tracing enabled");
                    Some(Arc::new(t))
                }
                Err(e) => {
                    warn!(export = %config.name, path = %path.display(), "failed to open write trace: {e}");
                    None
                }
            }
        });

        // Create handler for block I/O
        let handler = Arc::new(BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::clone(&clean_cache),
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            device_size,
            readonly,
            Arc::clone(&metrics),
            Arc::clone(&self.ssd_utilization),
            Arc::clone(&flush_notify),
            flush_threshold,
            write_tracer,
        ));

        // Start flush scheduler for this export, behind an auto-restart
        // supervisor. A bare `spawn_supervised(flush_scheduler)` would
        // log + count a panic but the flush task would stay dead forever
        // — dirty blocks pile up in write_cache, SSD eventually fills,
        // capacity_monitor rejects new writes for that export, operator
        // must restart the daemon. The supervisor catches the panic via
        // the inner JoinHandle, sleeps with exponential backoff, and
        // re-spawns flush_scheduler. Gives up after 5 consecutive panics
        // (resets the counter if the scheduler runs >5min between panics)
        // and marks the export degraded via metrics.flush_degraded.
        let (flush_shutdown_tx, flush_shutdown_rx) = watch::channel(false);
        let flush_handle = spawn_supervised(
            "flush-supervisor",
            run_flush_supervisor(
                name.clone(),
                Arc::clone(&cache),
                Arc::clone(&content_store),
                Arc::clone(&pack_index_cache),
                Arc::clone(&volume_manifest),
                Arc::clone(&clean_cache),
                flush_notify,
                flush_shutdown_rx,
                Arc::clone(&metrics),
                self.flush_semaphore.clone(),
                handler.flush_threshold_cell(),
                compaction_cooldown,
            ),
        );

        // Store export state. `pool` and `inc` come from the head this export holds (T4.13), never from a request: the writer holds its
        // head from `set_head`/`attach_head` on every path above, so a missing handle is an internal error, not a default.
        let transport = config.transport().to_string();
        let pool = config.s3_prefix().to_string();
        // A writer fenced at its open (a token below the head's) serves reads with no handle: the incarnation is the head's that was read.
        let inc = match (cache.head_handle(), seen_inc) {
            (Some(h), _) => h.current().await.0.inc,
            (None, Some(i)) => i,
            (None, None) => return Err(RouterError::Manifest(format!("export '{name}' holds no head: its incarnation is unknown"))),
        };
        // The node's own record of the pool, before the export is served: a restart finds the export's head by it (`load_local_export`).
        if let Err(e) = self.write_local_record(&name, &DirRecord { pool: pool.clone(), inc: Some(inc), readonly }).await {
            flush_handle.abort();
            if let Some(h) = &prefetch_handle {
                h.abort();
            }
            return Err(e);
        }
        let state = ExportState {
            handler,
            cache,
            content_store,
            pack_index_cache,
            volume_manifest,
            readonly,
            metrics,
            pool,
            inc,
            kind: config.kind,
            transport: transport.clone(),
            compaction_cooldown,
            ublk_queues: config.ublk_queues,
            flush_shutdown_tx,
            flush_handle,
            prefetch_handle,
        };

        // DashMap entry-API: claim the slot atomically. If a concurrent
        // create_export got here first, we yield and clean up our spawned
        // flush task to avoid leaking it.
        use dashmap::mapref::entry::Entry;
        match self.exports.entry(name.clone()) {
            Entry::Occupied(_) => {
                info!(
                    "Export '{}' already exists (concurrent create), cleaning up",
                    name
                );
                state.flush_handle.abort();
                return Ok(pending);
            }
            Entry::Vacant(slot) => {
                slot.insert(state);
                self.withheld.remove(&name);
            }
        }

        info!(
            "Export '{}' created successfully (readonly={})",
            name, readonly
        );

        #[allow(clippy::cast_possible_truncation)]
        let manifest_fetch_ms = t_manifest_fetch_ms as u64; // timing < u64::MAX millis
        #[allow(clippy::cast_possible_truncation)]
        let cache_init_ms = t_cache_init_ms as u64; // timing < u64::MAX millis

        tracing::info!(
            target: "glidefs.timing",
            export = %name,
            fork = manifest_name.is_some(),
            total_ms = t_create_inner.elapsed().as_millis() as u64,
            manifest_fetch_ms,
            cache_init_ms,
            "create_export timing"
        );

        Ok(pending)
    }

    /// Snapshot an export: flush dirty blocks to S3 and upload a manifest.
    ///
    /// Returns the manifest ETag and sequence number for use by the control plane.
    /// If `tag` is provided, also publishes the manifest under that name within
    /// the export's S3 namespace (for content-addressed lookup by orchestrators).
    pub async fn snapshot_export(
        &self,
        name: &str,
        tag: Option<&str>,
    ) -> Result<SnapshotResponse, RouterError> {
        self.snapshot_export_owned(name, tag, None).await
    }

    /// The response for an owned cut that already exists: its sequence, re-registered in the snapshot index.
    async fn answer_owned_cut(
        &self,
        content_store: &ContentStore,
        name: &str,
        pool: &str,
        tag: Option<&str>,
        owner: Option<&str>,
        inc: u128,
        sequence: u64,
    ) -> Result<SnapshotResponse, RouterError> {
        info!(export = %name, owner = ?owner, sequence, "owned snapshot already cut; answering it");
        let snapshot_id = crate::block::registry::snapshot_id(name, inc, sequence);
        let parent = self.recorded_source(name, pool).await?;
        let entry = SnapshotEntry {
            id: snapshot_id.clone(),
            pool: pool.to_string(),
            volume: name.to_string(),
            inc,
            sequence,
            label: tag.map(|t| t.to_string()),
            parent,
        };
        self.save_snapshot_entry(&entry).await?;
        // Persisted is what the store holds, not an assumption: the cut's manifest is there (a HEAD now) and its index entry was just saved
        // (`snapshot_objects::snapshot_reported`, the same verdict a fresh cut reports through).
        let persisted = !matches!(
            content_store.head_snapshot_etag(name, inc, sequence).await.map_err(RouterError::ContentStore)?,
            crate::block::content_store::StoreHead::Absent
        );
        Ok(SnapshotResponse {
            manifest_etag: None,
            sequence,
            snapshot_id,
            snapshot_persisted: glidefs_kernels::snapshot_objects::snapshot_reported(persisted, true),
            tag: tag.map(|t| t.to_string()),
        })
    }

    /// [`Self::snapshot_export`] with an owner tag (opaque, export-name charset). The cut is idempotent per
    /// (export, owner): a retry with the same owner answers the sequence the first cut persisted and cuts no
    /// second one. The owner's sequences are listed with [`Self::list_export_snapshots_owned`], including a
    /// cut that crashed after its marker and before its manifest, so a caller that lost the answer can always
    /// find and delete what it cut.
    pub async fn snapshot_export_owned(
        &self,
        name: &str,
        tag: Option<&str>,
        owner: Option<&str>,
    ) -> Result<SnapshotResponse, RouterError> {
        // An owned cut is bounded: a closed tag's marker is removed once older than this bound (`closed_marker_removable`), so no cut that began
        // before the close outlives it.
        self.snapshot_export_owned_at(name, tag, owner, std::time::Instant::now()).await
    }

    /// [`Self::snapshot_export_owned`] for a request issued at `started`: an owned cut older than the bound writes nothing.
    pub(crate) async fn snapshot_export_owned_at(
        &self,
        name: &str,
        tag: Option<&str>,
        owner: Option<&str>,
        started: std::time::Instant,
    ) -> Result<SnapshotResponse, RouterError> {
        if owner.is_none() {
            return self.snapshot_export_owned_inner(name, tag, owner, started).await;
        }
        let bound = std::time::Duration::from_secs(glidefs_kernels::snapshot_owner::OWNED_CUT_REQUEST_BOUND_SECS);
        if started.elapsed() >= bound {
            return Err(RouterError::Cache(crate::block::write_cache::CacheError::OwnedCutExpired));
        }
        let deadline = tokio::time::Instant::from_std(started + bound);
        match tokio::time::timeout_at(deadline, self.snapshot_export_owned_inner(name, tag, owner, started)).await {
            Ok(r) => r,
            Err(_) => Err(RouterError::Manifest(format!(
                "owned snapshot of '{name}' exceeded {}s and was cancelled",
                bound.as_secs()
            ))),
        }
    }

    /// Close an owner tag of an export (idempotent): see `WriteCache::close_owner`.
    pub async fn close_snapshot_owner(&self, name: &str, owner: &str) -> Result<(), RouterError> {
        validate_export_name(name)?;
        validate_owner_name(owner)?;
        let (cache, content_store, volume_manifest) = {
            let entry = self
                .exports
                .get(name)
                .ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
            let s = entry.value();
            (Arc::clone(&s.cache), Arc::clone(&s.content_store), Arc::clone(&s.volume_manifest))
        };
        cache.close_owner(&content_store, &volume_manifest, owner).await.map_err(RouterError::Cache)
    }

    async fn snapshot_export_owned_inner(
        &self,
        name: &str,
        tag: Option<&str>,
        owner: Option<&str>,
        started: std::time::Instant,
    ) -> Result<SnapshotResponse, RouterError> {
        validate_export_name(name)?;
        if let Some(t) = tag {
            validate_export_name(t)?;
        }
        if let Some(o) = owner {
            validate_owner_name(o)?;
        }

        // Clone Arc'd components from the per-shard guard, then drop the
        // guard so we don't hold it across .await on the snapshot below.
        // `inc` is read here and not after the cut: by then the export may be closed (a resize), or the name another volume's.
        let (cache, content_store, pack_index_cache, volume_manifest, pool, inc) = {
            let entry = self
                .exports
                .get(name)
                .ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
            let s = entry.value();
            // Effective pool: the volume's s3_prefix, or its name by default.
            let pool = s.pool.clone();
            (
                Arc::clone(&s.cache),
                Arc::clone(&s.content_store),
                Arc::clone(&s.pack_index_cache),
                Arc::clone(&s.volume_manifest),
                pool,
                s.inc,
            )
        };

        // Mutation: the retry check runs before the flush lock, as it did before the proof found the race.
        #[cfg(feature = "mut_owner_check_outside_lock")]
        if let Some(owner) = owner
            && let Some(sequence) = cache
                .owned_cut_answer(&content_store, owner)
                .await
                .map_err(RouterError::Cache)?
        {
            return self.answer_owned_cut(&content_store, name, &pool, tag, Some(owner), inc, sequence).await;
        }

        if let Some(tag) = tag.filter(|t| *t != name) {
            self.refuse_tag_of_export(name, &pool, tag).await?;
        }
        // The index entry the cut writes at its slot (`cut_plan::Next::PutIx`), built before the cut: a definition that cannot be read fails the cut
        // before it writes anything, never leaves an entry without its lineage. `id`, `inc` and `sequence` are the cut's own, filled in when it writes.
        let cut_index = CutIndex {
            db_path: self.db_path.clone(),
            entry: SnapshotEntry {
                id: String::new(),
                pool: pool.clone(),
                volume: name.to_string(),
                inc: 0,
                sequence: 0,
                label: tag.map(|t| t.to_string()),
                parent: self.held_source(&cache, name, &pool).await?,
            },
        };
        info!("Taking snapshot of export '{}'...", name);
        let mut result: SnapshotResult = cache
            .snapshot_owned(&content_store, &pack_index_cache, &volume_manifest, owner, started, Some(&cut_index))
            .await
            .map_err(RouterError::Cache)?;

        // A retry of an owned cut answers the sequence the first one persisted (decided under the flush lock).
        if result.already_cut {
            return self.answer_owned_cut(&content_store, name, &pool, tag, owner, inc, result.sequence).await;
        }

        info!(
            "Snapshot of '{}' complete: seq={}, blocks_claimed={}, packs_uploaded={}",
            name, result.sequence, result.stats.blocks_claimed, result.stats.packs_uploaded,
        );

        let snapshot_id = crate::block::registry::snapshot_id(name, inc, result.sequence);
        // The cut wrote the snapshot's index entry itself (`cut_plan::Next::PutIx`, after its recheck): a snapshot that was reported persisted is
        // indexed, and one that was not is neither.
        let indexed = result.snapshot_persisted;

        // A tag is a pointer to the snapshot this cut made (T2.2, CT 3.5/4.8): an image-index entry naming `{vol, inc, seq}`, written once the snapshot is
        // indexed. No manifest is copied. A failed entry fails the call: the snapshot is cut and indexed, and a retry cuts a new one.
        if let Some(tag) = tag {
            if tag == name {
                // The tag of the export's own name is its live manifest, not a pointer (a detach's tag).
                publish_self_tag(&cache, &content_store, &volume_manifest).await?;
            } else if result.snapshot_persisted {
                self.point_tag_at(tag, &pool, name, inc, result.sequence).await?;
                info!("Tagged snapshot of '{}' as '{}'", name, tag);
            }
        }

        Ok(SnapshotResponse {
            manifest_etag: result.manifest_etag,
            sequence: result.sequence,
            snapshot_id,
            // Persisted means obtainable from the store on any node: its manifest and its index entry are both there
            // (`snapshot_objects::thm_a_reported_snapshot_is_fetchable_in_every_run`).
            snapshot_persisted: glidefs_kernels::snapshot_objects::snapshot_reported(result.snapshot_persisted, indexed),
            // The tag names the snapshot only when one landed: a cut that was not persisted pointed nothing.
            tag: tag.filter(|_| result.snapshot_persisted).map(|t| t.to_string()),
        })
    }

    /// A tag is a manifest nobody CASes, so it must not be the live manifest of another export of the pool: a tag naming a volume of the pool (one with a head there) would
    /// replace that export's manifest with this one's bytes (N6). The tag of the export's own name is its live manifest and is published
    /// If-Match under the flush lock instead.
    async fn refuse_tag_of_export(&self, name: &str, pool: &str, tag: &str) -> Result<(), RouterError> {
        if tag != name && self.head_incarnation(tag, pool).await?.is_some() {
            return Err(RouterError::ExportExists(tag.to_string()));
        }
        Ok(())
    }

    /// Tag the export's current state `tag`.
    ///
    /// A tag equal to the export's own name is its live manifest, published without a cut (a detach's tag). Any other tag is a cut plus a pointer
    /// (CT 3.5/4.8): the export is flushed and snapshotted (`cut_plan`, so the state the tag names is every write acked before the call), and the tag
    /// is an image-index entry naming the snapshot `{vol, inc, seq}`. No manifest is copied. A retag moves the entry; a tag never replaces a base.
    pub async fn tag_export(&self, name: &str, tag: &str) -> Result<(), RouterError> {
        validate_export_name(name)?;
        validate_export_name(tag)?;
        // Clone the Arc'd handles under the shard guard; the guard is dropped before any .await.
        let (content_store, cache, volume_manifest, pool) = {
            let entry = self.exports.get(name).ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
            let s = entry.value();
            (Arc::clone(&s.content_store), Arc::clone(&s.cache), Arc::clone(&s.volume_manifest), s.pool.clone())
        };
        self.refuse_tag_of_export(name, &pool, tag).await?;
        // A tag is named only by the volume's holder (a cut of a fenced holder is refused too). Mutant `mut_tag_unconditional` skips the question.
        if !cfg!(feature = "mut_tag_unconditional") {
            if let Some(handle) = cache.head_handle() {
                let (g, l) = cache.held_token();
                let held = glidefs_kernels::fence_kernel::compose_token(g, l);
                match handle.holds(held).await {
                    Ok(()) => {}
                    Err(crate::head::Error::Fenced { .. }) => {
                        crate::head::count_tag_fenced();
                        return Err(RouterError::Fenced { name: name.to_string(), op: "tag", generation: g, lease_revision: l });
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        if tag == name {
            publish_self_tag(&cache, &content_store, &volume_manifest).await?;
            info!("Tagged export '{}' as '{}'", name, tag);
            return Ok(());
        }
        let snap = self.snapshot_export(name, Some(tag)).await?;
        if !snap.snapshot_persisted {
            return Err(RouterError::Manifest(format!("tag '{tag}' of '{name}': the cut was not persisted; nothing was tagged")));
        }
        info!("Tagged export '{}' as '{}' (snapshot {})", name, tag, snap.snapshot_id);
        Ok(())
    }

    /// Write the tag's pointer: the image-index entry `index/images/{tag}.json` naming `{vol, inc, seq}` (`snap/{id}` as its manifest, kind Tag).
    /// A new tag is create-only; a retag is a replace of the entry; a tag never replaces a base (`promote_plan::index_plan`: `BaseConflict`).
    async fn point_tag_at(&self, tag: &str, pool: &str, vol: &str, inc: u128, sequence: u64) -> Result<(), RouterError> {
        let id = crate::block::registry::snapshot_id(vol, inc, sequence);
        self.index_image(tag, pool, &format!("snap/{id}"), None).await
    }

    /// Promote a frozen snapshot of an export to a base manifest.
    ///
    /// Publishes the snapshot's manifest (already flushed and immutable) under
    /// `bases/{base_name}` in the export's S3 namespace — no data re-upload,
    /// the manifest's pack references resolve as-is because forks share their
    /// parent's prefix. The promoted base behaves exactly like a blessed one:
    /// it can be forked by name and profiled (`.boot-set` warm on fork).
    ///
    /// Idempotent for the same content: `Ok(false)` without writing when `bases/{base_name}` already holds this snapshot's manifest.
    /// `Ok(true)` when newly promoted. A base holding any other manifest is `RouterError::BaseConflict`, and one another attempt wrote and has not
    /// registered is `RouterError::BaseHeld` (the API answers both 409).
    /// `request_id` makes the attempt's nonce: a caller that retries after a crash passes the same id and finds its own base.
    pub async fn promote_snapshot_to_base(
        &self,
        name: &str,
        sequence: u64,
        base_name: &str,
        request_id: Option<&str>,
    ) -> Result<bool, RouterError> {
        validate_export_name(name)?;
        validate_export_name(base_name)?;
        let (content_store, pool) = {
            let entry = self
                .exports
                .get(name)
                .ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
            let s = entry.value();
            let pool = s.pool.clone();
            (Arc::clone(&s.content_store), pool)
        };

        let manifest_name = format!("bases/{}", base_name);
        // The incarnation the snapshot is read under: the one the base's trailer names, unless the volume moved since (`promote_plan::trailer_source`).
        let read_inc = self.export_inc(name)?;
        let (snapshot_bytes, version) = content_store
            .get_snapshot_versioned(name, read_inc, sequence)
            .await
            .map_err(RouterError::ContentStore)?
            .ok_or_else(|| RouterError::SnapshotNotFound(name.to_string(), sequence))?;
        // The decisions are `promote_plan::step` (read, PUT, recheck, index, rollback); this loop performs the action it names and feeds back the reply.
        use glidefs_kernels::promote_plan::{Act, Ev, Found, Idx, IxOut, Nonce, Outcome, PutOut, owner_of, pick_nonce, start, step};
        let idx_of = |entry: Option<ImageEntry>| match entry {
            None => Idx::Absent,
            Some(e) if e.pool == pool && e.manifest == manifest_name => Idx::Base,
            Some(_) => Idx::Other,
        };
        let present = Some(version.clone());
        // This attempt's nonce: derived from the caller's request id, so a retry after a crash finds its own base (`promote_plan::pick_nonce`); a
        // caller with no stable id gets a fresh one and the base is held (409) to a retry after a crash until its operator removes it.
        let derived = request_id.map_or(0, |r| crate::block::base_trailer::derived_nonce(&pool, base_name, r));
        let nonce = pick_nonce(request_id.map(|_| derived), derived, rand::random::<u128>());
        // What the base and its index entry are copied from, and what the base at the name is compared with: verified before any of it
        // (`VerifiedManifest`). A damaged reply fails this attempt with nothing written; the snapshot stands and a retry reads it again.
        let verified = |bytes: &[u8], what: &str| {
            let (manifest, _) = crate::block::base_trailer::split(bytes);
            VerifiedManifest::new(manifest.to_vec()).map_err(|e| {
                error!(export = %name, sequence, base = %base_name, error = %e, "promote: {what} read from the store is damaged: nothing is copied");
                promote_gave_up(name, sequence, base_name, &format!("{what} read from the store is damaged ({e}); retry"))
            })
        };
        let snapshot_manifest = verified(&snapshot_bytes, "the snapshot")?;
        // The version of the base this attempt wrote (the PUT's ETag, or the one read back with our nonce): the only version the rollback deletes.
        let mut base_etag: Option<String> = None;
        let mut pre_existing = false;
        let source_head = content_store.read_source_head(name).await.map_err(RouterError::ContentStore)?;
        let (mut ph, mut act) = step(start(), Ev::Source(fork_source_read(version.as_deref(), &present, source_head)));
        let outcome = loop {
            let ev = match act {
                Act::Done(o) => break o,
                Act::PutBase => {
                    // Create-only: a base another writer created since is not replaced. A refused or ambiguous PUT reads the base at the name
                    // (`ReadBase`); the kernel spends one of its `TRIES` per round and ends `Exhausted` when none is left.
                    // The trailer names the snapshot read, or the PUT does not happen: an export re-created since the read has another incarnation, and the
                    // manifest in hand is the old one's (CT 3.11).
                    let source = glidefs_kernels::promote_plan::trailer_source(glidefs_kernels::promote_plan::SnapId { inc: read_inc, seq: sequence }, self.export_inc(name)?)
                        .ok_or_else(|| promote_gave_up(name, sequence, base_name, "the export changed incarnation while the snapshot was being promoted; retry"))?;
                    match content_store.create_base(&manifest_name, &snapshot_manifest, &nonce, &crate::block::base_trailer::Source { vol: name.to_string(), inc: source.inc, seq: source.seq }).await.map_err(RouterError::ContentStore)? {
                        BaseCreate::Landed(etag) => {
                            base_etag = etag;
                            Ev::Put(PutOut::Landed)
                        }
                        BaseCreate::Refused => {
                            pre_existing = true;
                            Ev::Put(PutOut::Refused)
                        }
                        BaseCreate::Ambiguous => Ev::Put(PutOut::Ambiguous),
                    }
                }
                Act::ReadBase => {
                    let existing = content_store.get_base_object(&manifest_name).await.map_err(RouterError::ContentStore)?;
                    match existing {
                        None => Ev::Read(None),
                        Some((bytes, found_nonce, etag)) => {
                            let manifest = verified(&bytes, "the base at the name")?;
                            let same = glidefs_kernels::promote_base::promote_verdict(Some(manifest.bytes()), snapshot_manifest.bytes()) == glidefs_kernels::promote_base::Promote::AlreadyThere;
                            let idx = idx_of(self.load_image_entry(base_name).await?);
                            // A base with no trailer (a bless, or one written before the trailer) is no attempt's: foreign.
                            let owner = found_nonce.map_or(Nonce::Foreign, |t| owner_of(t, nonce));
                            if owner == Nonce::Ours {
                                base_etag = etag;
                            }
                            Ev::Read(Some(Found { same_manifest: same, nonce: owner, idx }))
                        }
                    }
                }
                Act::ReadSource => {
                    let (now, head) = tokio::join!(content_store.head_fork_source(ForkSource::Snapshot(name, self.export_inc(name)?, sequence)), content_store.read_source_head(name));
                    let (now, head) = (now.map_err(RouterError::ContentStore)?, head.map_err(RouterError::ContentStore)?);
                    Ev::Recheck(fork_source_read(version.as_deref(), &now, head))
                }
                Act::IndexCas => {
                    match self.index_image(base_name, &pool, &manifest_name, Some(snapshot_manifest.bytes())).await {
                        Ok(()) => Ev::Ix(IxOut::Created),
                        Err(RouterError::BaseConflict(_)) => Ev::Ix(IxOut::Held(Idx::Other)),
                        Err(RouterError::ContentStore(crate::block::content_store::ContentStoreError::ObjectStore(
                            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
                        ))) => Ev::Ix(IxOut::Held(idx_of(self.load_image_entry(base_name).await?))),
                        Err(e) => {
                            warn!(export = %name, base = %base_name, error = %e, "the index entry write ended without an answer: reading it back");
                            Ev::Ix(IxOut::Ambiguous)
                        }
                    }
                }
                Act::ReadIndex => Ev::IxRead(idx_of(self.load_image_entry(base_name).await?)),
                Act::Delete(o, guard) => {
                    // Roll back: delete the base this attempt wrote, at the version of its PUT (`promote_plan`'s `Delete`, `Guard::IfEtag`). A
                    // failed delete leaves the base unindexed and counted: it pins the packs it names until a retry with the same request id
                    // indexes it or deletes it, or an operator removes it.
                    // `delete_base_if` executes only the kernel's `IfEtag` guard and refuses any other (fail closed).
                    let deleted = match (&base_etag, &self.cond_delete) {
                        (Some(etag), Some(cd)) => content_store.delete_base_if(cd.as_ref(), &manifest_name, guard, etag).await.map_err(|e| e.to_string()),
                        (None, _) => Err("the base's PUT returned no ETag to delete at".to_string()),
                        (_, None) => Err("the store has no conditional DELETE".to_string()),
                    };
                    match deleted {
                        Ok(true) => debug!(export = %name, base = %base_name, outcome = ?o, "a refused promote removed its base"),
                        Ok(false) => warn!(export = %name, base = %base_name, outcome = ?o, "a refused promote's base is no longer the version it wrote: left to its writer"),
                        Err(why) => {
                            self.unindexed_bases.fetch_add(1, Ordering::Relaxed);
                            error!(export = %name, base = %base_name, outcome = ?o, %why, "a refused promote could not remove its base: it stays unindexed and pins the packs it names until a retry or an operator removes it");
                        }
                    }
                    break o;
                }
                Act::Stay => return Err(RouterError::Manifest(format!("promote of snapshot {sequence} of '{name}': the plan took an event it does not expect in {ph:?}"))),
            };
            (ph, act) = step(ph, ev);
        };
        match outcome {
            Outcome::Promoted => {
                info!(export = %name, sequence, base = %base_name, "promoted snapshot to base manifest");
                // `Ok(false)`: the base's bytes were already there (a retry that only registered it).
                Ok(!pre_existing)
            }
            Outcome::AlreadyThere => {
                debug!(export = %name, base = %base_name, "promote: base already holds this snapshot and is indexed, skipping");
                Ok(false)
            }
            Outcome::Held => Err(RouterError::BaseHeld(base_name.to_string())),
            Outcome::Conflict | Outcome::IndexHeld => Err(RouterError::BaseConflict(base_name.to_string())),
            Outcome::Exhausted => {
                // The store kept answering ambiguously or with nothing: fail visibly. A base this attempt wrote stays, unindexed and counted; a retry
                // with the same request id resumes at the recheck.
                if base_etag.is_some() {
                    self.unindexed_bases.fetch_add(1, Ordering::Relaxed);
                }
                Err(promote_gave_up(name, sequence, base_name, "the store kept answering ambiguously or with nothing"))
            }
            Outcome::SourceRefused(why) => {
                warn!(export = %name, sequence, base = %base_name, ?why, "promote: the source refused");
                Err(promote_refused(why, name, sequence, base_name))
            }
        }
    }

    /// Record (idempotently) an image-index entry mapping a logical image name to its physical `(pool, manifest)`. A failed write fails the
    /// call: a base whose `image:{name}` does not resolve is not published (the base bytes are durable and a retry re-registers).
    async fn index_image(&self, name: &str, pool: &str, manifest: &str, base_manifest: Option<&[u8]>) -> Result<(), RouterError> {
        let entry = match base_manifest {
            Some(bytes) => ImageEntry::with_base(name, pool, manifest, bytes.to_vec()),
            None => ImageEntry::new(name, pool, manifest),
        };
        let saved = crate::block::registry::index_image_entry(&self.object_store, &self.db_path, &entry).await.map_err(|e| match e {
            crate::block::registry::IndexError::Refused(n) => RouterError::BaseConflict(n),
            crate::block::registry::IndexError::Store(e) => RouterError::from(e),
            crate::block::registry::IndexError::Codec(e) => RouterError::from(e),
        });
        let saved = saved.inspect_err(|e| warn!(image = %name, error = %e, "failed to persist image index entry"));
        if cfg!(feature = "mut_oci9_today") {
            // Today (`router.rs:2640`): the failure is only logged and the base is published.
            return Ok(());
        }
        saved
    }

    /// Bases a refused promote left unindexed (`glidefs_unindexed_bases_total`).
    pub fn unindexed_bases(&self) -> u64 {
        self.unindexed_bases.load(Ordering::Relaxed)
    }

    /// Check if a manifest exists in S3 (HEAD request, no data transfer).
    ///
    /// Does not require a running export — resolves the manifest path from
    /// `s3_prefix` and `manifest_name` against the router's object store.
    pub async fn head_manifest(
        &self,
        s3_prefix: &str,
        manifest_name: &str,
    ) -> Result<bool, RouterError> {
        let base = format!("{}/exports/{}", self.db_path, s3_prefix);
        let cs = ContentStore::new(Arc::clone(&self.object_store), &base, self.store_cond_delete()).with_metastore(self.meta.clone())
            .with_circuit_breaker(Arc::clone(&self.s3_circuit_breaker));
        // A name with no `/` may be a volume (its manifest is its head's) or a tag (a `manifests/{tag}` object): the head first, then the object.
        if !manifest_name.contains('/') && !manifest_name.starts_with("bless-oci-")
            && cs.heads()?.read(manifest_name).await.map_err(|e| RouterError::ContentStore(e.into()))?.is_some()
        {
            return Ok(true);
        }
        cs.head_manifest(manifest_name)
            .await
            .map_err(RouterError::ContentStore)
    }

    /// The status of a bless of `bases/{name}`: running here, complete (the base is in the store, whoever put it there), or failed here.
    /// `None`: this node knows of none.
    pub async fn bless_status(&self, s3_prefix: &str, name: &str) -> Result<Option<BlessStatus>, RouterError> {
        let key = format!("{s3_prefix}/{name}");
        if let Some(running) = self.blesses.lock().running.get(&key) {
            return Ok(Some(running.clone()));
        }
        if self.head_manifest(s3_prefix, &format!("bases/{name}")).await? {
            return Ok(Some(BlessStatus { state: "complete".to_string(), oci_image: String::new(), error: None }));
        }
        Ok(self.blesses.lock().failed.iter().find(|(k, _)| *k == key).map(|(_, status)| status.clone()))
    }

    /// Get the status of an in-flight profile task.
    pub async fn get_profile_status(&self, key: &str) -> Option<ProfileStatus> {
        self.profile_tasks.read().await.get(key).cloned()
    }

    /// Build a ContentStore for an arbitrary prefix, reusing the router's
    /// shared S3 infra (circuit breaker + transfer semaphores).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn content_store_for_test(&self, pool: &str) -> Arc<ContentStore> {
        self.content_store_for_prefix(pool)
    }

    /// Every head in `pool` whose holder is `node` (the high half of `head.holder`): the listing of the head store plus one GET per head (T4.14
    /// r17), no index, `HEAD_READS` at a time: a pool holds the heads of every node. `only` asks for one name, and reads that head alone. A head
    /// that vanishes between the listing and its read is skipped (it was purged: not held). A store failure is an error.
    pub async fn heads_held_by(&self, pool: &str, node: u64, only: Option<&str>) -> Result<Vec<HeldHead>, RouterError> {
        use futures::TryStreamExt;
        let heads = self.content_store_for_prefix(pool).heads().map_err(|e| RouterError::Manifest(format!("head store: {e}")))?;
        let map = |e: crate::head::Error| RouterError::Manifest(format!("head store: {e}"));
        let names = match only {
            Some(name) => vec![name.to_string()],
            None => heads.names().await.map_err(map)?,
        };
        let heads = &heads;
        let held = futures::stream::iter(names)
            .map(|name| async move {
                let Some(r) = heads.read(&name).await.map_err(map)? else { return Ok(None) };
                let h = r.head();
                Ok::<_, RouterError>(((h.holder >> 64) as u64 == node).then(|| HeldHead {
                    name,
                    inc: h.inc,
                    ver: h.ver,
                    life: h.life,
                    holder: h.holder,
                    class: h.class,
                    written: !r.never_written(),
                    rollbacks: h.rollbacks,
                }))
            })
            .buffered(HEAD_READS)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(held.into_iter().flatten().collect())
    }

    /// Accept a cache loss (bug 22, the operator's override): the volume `name` of `pool`, not attached here, has a writer mark whose acknowledged writes
    /// were lost with their cache. Recovery is from the last published head, which is a ROLLBACK of the volume; this clears the mark by CAS and counts the
    /// acceptance (`rollbacks`), so the next attach proceeds and a consumer that reads `rollbacks` sees a new identity. Only the writer attach
    /// `(mark, since)`, as the `cache_lost` refusal reported it, is accepted: another one standing is `MarkMoved` and nothing is written. Returns
    /// `rollbacks`; idempotent: a head with no mark answers it and writes nothing, so a repeat reads as the first did.
    pub async fn rollback_export(&self, name: &str, pool: &str, mark: u128, since: u64) -> Result<u64, RouterError> {
        validate_export_name(name)?;
        // Held as an attach holds it: nothing opens the volume here while its loss is accepted.
        let _hold = self.hold_attach(name).ok_or_else(|| RouterError::StillAttached(name.to_string()))?;
        if self.loc_of(name) != glidefs_kernels::detach_handoff::Loc::Absent {
            return Err(RouterError::StillAttached(name.to_string()));
        }
        // Nor on a node that still holds the writes (`local_debt::may_rollback`); a directory that records another pool is another volume's.
        if self.holds_attach_id(name)? && !matches!(self.local_pool(name), Ok(Some(p)) if p != pool) {
            let unopenable = |e: &CacheError| matches!(e, CacheError::LocalDamaged { .. } | CacheError::InvalidMetadata);
            let (owed, unopenable) = match self.node_debt(name, Some(pool)).await {
                Ok((Debt::Owed, _)) => match WriteCache::<crate::block::state::Initializing>::recovery_refused(&self.cache_dir, name) {
                    Ok(refused) => (Debt::Owed, refused),
                    Err(e) if unopenable(&e) => (Debt::Owed, true),
                    Err(e) => return Err(e.into()),
                },
                Ok((owed, _)) => (owed, false),
                Err(RouterError::Cache(e)) if unopenable(&e) => (Debt::Unknown, true),
                Err(e) => return Err(e),
            };
            if !glidefs_kernels::local_debt::may_rollback(owed, unopenable) {
                return Err(RouterError::NodeOwes { name: name.to_string(), pool: pool.to_string() });
            }
        }
        let heads = self.content_store_for_prefix(pool).heads()?;
        match heads.rollback(name, mark, since).await {
            Ok(rollbacks) => {
                warn!(export = %name, pool, rollbacks, mark = %format_args!("{mark:032x}"), since, "operator accepted a cache loss: the volume rolls back to its last published head");
                Ok(rollbacks)
            }
            Err(crate::head::Error::Refused(crate::head::Refusal::MarkMoved)) => Err(RouterError::MarkMoved(name.to_string())),
            Err(crate::head::Error::Refused(crate::head::Refusal::NoMark)) => {
                let read = heads.read(name).await.map_err(|e| RouterError::ContentStore(e.into()))?.ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
                Ok(read.head().rollbacks)
            }
            Err(crate::head::Error::NotFound) => Err(RouterError::ExportNotFound(name.to_string())),
            Err(e) => Err(RouterError::ContentStore(e.into())),
        }
    }

    /// [`Self::rollback_export`] of the writer attach that stands now: what an operator sends straight after a refusal.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn rollback_standing_for_test(&self, name: &str, pool: &str) -> Result<u64, RouterError> {
        let head = self.content_store_for_prefix(pool).heads()?.read(name).await.map_err(|e| RouterError::ContentStore(e.into()))?;
        let (mark, since) = head.map_or((0, 0), |r| (r.head().mark, r.head().mark_since));
        self.rollback_export(name, pool, mark, since).await
    }

    /// The create grant (CE-D1) of the head register, asked for beside a create's source read (`Intake::grant`). The gate is the metadata
    /// store's, whatever the pool, so no pool is named. Not asked: nothing here writes.
    pub async fn ask_create_grant(&self) -> Result<crate::head::Granted, crate::head::Error> {
        let heads = self.content_store_for_prefix("").heads().map_err(|e| crate::head::Error::Store(crate::metastore::Failure::Refused(e.to_string())))?;
        heads.grant().await
    }

    pub(crate) fn content_store_for_prefix(&self, s3_prefix: &str) -> Arc<ContentStore> {
        let base = format!("{}/exports/{}", self.db_path, s3_prefix);
        let mut cs = ContentStore::new(Arc::clone(&self.object_store), &base, self.store_cond_delete()).with_metastore(self.meta.clone())
            .with_circuit_breaker(Arc::clone(&self.s3_circuit_breaker));
        if let Some(sem) = &self.upload_semaphore {
            cs = cs.with_upload_semaphore(Arc::clone(sem));
        }
        if let Some(sem) = &self.download_semaphore {
            cs = cs.with_download_semaphore(Arc::clone(sem));
        }
        Arc::new(cs)
    }

    /// Check if a base's `.boot-set.meta` commit marker exists in S3.
    ///
    /// The profile GET handler uses this to report `complete` for finished
    /// profiles (in-flight entries are removed on exit, like bless).
    pub async fn boot_set_meta_exists(
        &self,
        s3_prefix: &str,
        name: &str,
    ) -> Result<bool, RouterError> {
        let cs = self.content_store_for_prefix(s3_prefix);
        Ok(cs
            .get_boot_set_meta(name)
            .await
            .map_err(RouterError::ContentStore)?
            .is_some())
    }

    /// Start a boot-set profile of `bases/{name}` in the background.
    ///
    /// Returns immediately with the current status:
    /// - If a profile is already in-flight for this key, returns its status.
    /// - Otherwise spawns a background capture task and returns `running`.
    ///
    /// The capture itself ([`crate::oci::profile_runner::profile_base`]) is
    /// idempotent on the base manifest's ETag, so re-POSTing for an unchanged
    /// base costs a few S3 GETs and publishes nothing. Completion/failure are
    /// observed the same way as bless: the in-flight entry disappears, and
    /// `.boot-set.meta` existence distinguishes success from failure.
    pub async fn start_profile(
        self: &Arc<Self>,
        s3_prefix: &str,
        name: &str,
        params: ProfileParams,
    ) -> Result<ProfileStatus, RouterError> {
        validate_export_name(name)?;
        let Some(profile_cfg) = self.profile_config.clone() else {
            return Err(RouterError::Profile(
                "no [profile] section in the server config — profiling is disabled".to_string(),
            ));
        };

        let key = format!("{s3_prefix}/{name}");
        // Check if already in-flight; double-check under the write lock.
        {
            let tasks = self.profile_tasks.read().await;
            if let Some(status) = tasks.get(&key) {
                return Ok(status.clone());
            }
        }
        let status = ProfileStatus {
            state: "running".to_string(),
        };
        {
            let mut tasks = self.profile_tasks.write().await;
            if let Some(existing) = tasks.get(&key) {
                return Ok(existing.clone());
            }
            tasks.insert(key.clone(), status.clone());
        }

        let router = Arc::clone(self);
        let content_store = self.content_store_for_prefix(s3_prefix);
        let name_owned = name.to_string();
        // Profiler scratch lands under the daemon's on-disk cache dir, never a
        // tmpfs /tmp (foyer clean-cache regions would otherwise run in RAM).
        let scratch_dir = self.cache_dir.clone();
        let cleanup_key = key;
        let _handle = spawn_supervised("profile-bg", async move {
            // Guard removes the profile_tasks entry on any exit (return,
            // error, panic) — same rationale as the bless guard above.
            struct ProfileGuard {
                router: Arc<ExportRouter>,
                key: String,
            }
            impl Drop for ProfileGuard {
                fn drop(&mut self) {
                    let router = Arc::clone(&self.router);
                    let key = std::mem::take(&mut self.key);
                    tokio::spawn(async move {
                        router.profile_tasks.write().await.remove(&key);
                    });
                }
            }
            let _guard = ProfileGuard {
                router: Arc::clone(&router),
                key: cleanup_key,
            };

            let spec = crate::oci::profile_runner::ProfileSpec {
                name: name_owned.clone(),
                cmd: params.cmd,
                seed_paths: params.seed_paths,
                fs_type: params.fs_type,
                sandbox: None, // [profile] config decides (ns default, firecracker in prod)
                trusted: !params.untrusted,
                runs: params.runs,
                timeout: Duration::from_secs(params.timeout_secs.max(1)),
                force: params.force,
                max_blocks: params.max_blocks,
            };
            match crate::oci::profile_runner::profile_base(
                content_store,
                &profile_cfg,
                spec,
                Some(scratch_dir),
            )
            .await
            {
                Ok(crate::oci::profile_runner::ProfileOutcome::UpToDate { .. }) => {
                    info!(name = %name_owned, "profile: boot set already up to date");
                }
                Ok(crate::oci::profile_runner::ProfileOutcome::Profiled {
                    block_count, ..
                }) => {
                    info!(name = %name_owned, block_count, "profile: boot set published");
                }
                Err(e) => {
                    error!(name = %name_owned, error = %e, "profile task failed");
                }
            }
        });

        Ok(status)
    }

    /// Start an OCI image bless operation.
    ///
    /// Returns immediately with the current status:
    /// - If the manifest already exists in S3, returns `{ state: "complete" }`.
    /// - If a bless is already in-flight for this key, returns the current status.
    /// - Otherwise, also after a failure, spawns a background task and returns `{ state: "pulling" }`.
    ///
    /// The spawned task adapts the CLI bless flow (`cli/bless.rs:run_bless_oci`)
    /// to reuse the running router's shared S3/cache infrastructure.
    pub async fn bless_oci_image(
        self: &Arc<Self>,
        s3_prefix: &str,
        name: &str,
        oci_image: &str,
        credentials: oci_registry::Credentials,
        insecure: bool,
    ) -> Result<BlessStatus, RouterError> {
        validate_export_name(name)?;
        let key = format!("{s3_prefix}/{name}");

        // Check if already in-flight.
        if let Some(status) = self.blesses.lock().running.get(&key) {
            return Ok(status.clone());
        }

        // Check if manifest already exists in S3.
        let manifest_name = format!("bases/{}", name);
        if self.head_manifest(s3_prefix, &manifest_name).await? {
            return Ok(BlessStatus {
                state: "complete".to_string(),
                oci_image: oci_image.to_string(),
                error: None,
            });
        }

        let status = BlessStatus { state: "pulling".to_string(), oci_image: oci_image.to_string(), error: None };
        if let Some(running) = self.blesses.lock().start(&key, &status) {
            return Ok(running);
        }

        /// Ends the bless however its task ends. A task that panics or is dropped never says how it went: that is a failure.
        struct BlessGuard {
            router: Arc<ExportRouter>,
            key: String,
            failure: Option<String>,
        }
        impl Drop for BlessGuard {
            fn drop(&mut self) {
                if self.failure.is_some() {
                    self.router.fail_bless();
                }
                self.router.blesses.lock().end(&self.key, self.failure.take());
            }
        }
        let mut guard = BlessGuard { router: Arc::clone(self), key, failure: Some("the bless task ended without a result".to_string()) };

        let router = Arc::clone(self);
        let s3_prefix = s3_prefix.to_string();
        let name = name.to_string();
        let oci_image = oci_image.to_string();
        let _handle = spawn_supervised("bless-bg", async move {
            let done = router.run_bless_oci_task(&s3_prefix, &name, &oci_image, credentials, insecure).await;
            if let Err(e) = &done {
                error!(s3_prefix = %s3_prefix, name = %name, oci_image = %oci_image, error = %e, "bless OCI task failed");
            }
            guard.failure = done.err().map(|e| e.to_string());
        });

        Ok(status)
    }

    /// Publish a blessed base: `ContentStore::publish_base` (a base another writer published is never replaced); a conflict is
    /// `RouterError::BaseConflict`.
    async fn publish_blessed_base(content_store: &ContentStore, name: &str, manifest_key: &str, manifest_data: Vec<u8>, scratch_token: Option<u64>) -> Result<(), RouterError> {
        match content_store.publish_base_as(manifest_key, manifest_data, scratch_token).await.map_err(RouterError::ContentStore)?.0 {
            glidefs_kernels::promote_base::Promote::Conflict => Err(RouterError::BaseConflict(name.to_string())),
            _ => Ok(()),
        }
    }

    /// Background bless task body. Adapted from `cli/bless.rs:run_bless_oci`.
    async fn run_bless_oci_task(
        &self,
        s3_prefix: &str,
        name: &str,
        oci_image: &str,
        credentials: oci_registry::Credentials,
        insecure: bool,
    ) -> Result<(), RouterError> {
        // The bless's own store: the scratch's pending markers live in it, so its end releases them (`ContentStore::end_scratch`).
        let s3_base = format!("{}/exports/{}", self.db_path, s3_prefix);
        let mut cs = ContentStore::new(Arc::clone(&self.object_store), &s3_base, self.store_cond_delete()).with_metastore(self.meta.clone()).with_circuit_breaker(Arc::clone(&self.s3_circuit_breaker));
        if let Some(sem) = &self.upload_semaphore {
            cs = cs.with_upload_semaphore(Arc::clone(sem));
        }
        if let Some(sem) = &self.download_semaphore {
            cs = cs.with_download_semaphore(Arc::clone(sem));
        }
        let cs = Arc::new(cs);
        let outcome = self.run_bless_oci_task_inner(s3_prefix, name, oci_image, credentials, insecure, Arc::clone(&cs)).await;
        // The scratch cache's manifest `manifests/bless-oci-{name}` is no root once the base is published, and a failed bless must not pin
        // the packs it uploaded: removed on every exit (idempotent).
        if cfg!(feature = "mut_oci3_today") {
            // Today (`flush.rs:1625`, `router.rs:3101`): the scratch manifest stays in the pool.
            return outcome;
        }
        // A scratch manifest that cannot be removed is a root that pins the bless's packs: counted, and it fails a bless that succeeded
        // (`failloud::settle`). The base is published by then, so a rerun answers `BaseConflict` (a bless draws a fresh uuid); its own
        // cleanup still runs on that exit and removes the scratch manifest: the error says so.
        let cleanup = cs.end_scratch(&self.db_path, &format!("bless-oci-{name}")).await.map_err(|e| {
            RouterError::Manifest(format!(
                "bless of '{name}' published its base but could not remove manifests/bless-oci-{name}, drop its claim or release its markers (they pin the bless's packs): {e}; \
                 a second bless of '{name}' answers BaseConflict and removes it"
            ))
        });
        crate::failloud::settle(outcome, cleanup, crate::failloud::Leak::ScratchManifest, name)
    }

    async fn run_bless_oci_task_inner(
        &self,
        s3_prefix: &str,
        name: &str,
        oci_image: &str,
        credentials: oci_registry::Credentials,
        insecure: bool,
        content_store: Arc<ContentStore>,
    ) -> Result<(), RouterError> {
        use crate::block::handler::BlockHandler;
        use crate::block::metrics::ExportMetrics;
        use crate::block::pack::DEFAULT_FLUSH_THRESHOLD;
        use crate::block::write_cache::{WriteCache, WriteCacheConfig};
        use crate::oci::ingest::IngestOptions;
        use crate::oci::pull::pull_image;
        use ext4::writer::WriterOption;
        use oci_registry::RegistryClient;

        let start = std::time::Instant::now();

        // --- Resolve OCI image ---
        let registry_client = if insecure {
            RegistryClient::with_config(oci_registry::ClientConfig {
                protocol: oci_registry::ClientProtocol::Http,
                ..Default::default()
            })
        } else {
            RegistryClient::new()
        };
        let image: oci_registry::Reference = oci_image
            .parse()
            .map_err(|e| RouterError::OciPull(format!("invalid image reference: {e}")))?;

        info!(image = %oci_image, name = %name, s3_prefix = %s3_prefix, "resolving OCI image");

        let resolved = registry_client
            .resolve(&image, &credentials)
            .await
            .map_err(|e| RouterError::OciPull(format!("failed to resolve image: {e}")))?;

        // Estimate device size: compressed × 4, next power-of-2, min 64 MiB.
        // The ×4 (vs ×3) leaves headroom for block-grid alignment padding, which
        // inflates the logical ext4 with holes/zeros the block store drops.
        let total_compressed: u64 = resolved.layers().iter().map(|l| l.size as u64).sum();
        let estimated = (total_compressed * 4).max(64 * 1024 * 1024);
        let device_size = estimated.next_power_of_two();

        info!(
            layers = resolved.layers().len(),
            total_compressed,
            device_size,
            "estimated device size"
        );

        // --- Temporary infrastructure ---
        let temp_dir = tempfile::TempDir::new().map_err(RouterError::Io)?;
        let cache = Arc::new(WriteCache::open_fresh_active(WriteCacheConfig {
            cache_dir: temp_dir.path().to_path_buf(),
            device_name: format!("bless-oci-{}", name),
            device_size,
            block_size: self.block_size,
        })?);
        crate::block::lease::install_scratch_token(&self.object_store, &self.db_path, name, &cache).await.map_err(|e| RouterError::Manifest(e.to_string()))?;
        // The name is claimed before anything is uploaded (`ContentStore::claim_base`): the base is published `If-Match` on the claim and the
        // collector deletes it before it reclaims this scratch's markers, so a late PUT is refused. `end_scratch` drops it.
        content_store.claim_base(&format!("bases/{name}"), cache.held_token().0).await.map_err(|e| match e {
            crate::block::content_store::ContentStoreError::BaseClaimed(_) => RouterError::BaseConflict(name.to_string()),
            e => RouterError::ContentStore(e),
        })?;
        // Bless is offline + write-once/read-many: use the highest zstd level.
        cache.set_compression_level(crate::block::block_map::COMPRESSION_BLESS);

        #[allow(clippy::cast_possible_truncation)]
        let block_size_u32 = self.block_size as u32; // block_size typically 4096, fits in u32
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            device_size,
            block_size_u32,
        )));


        let metrics = Arc::new(ExportMetrics::new());
        let flush_notify = Arc::new(Notify::const_new());

        let handler = Arc::new(BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::clone(&self.clean_cache),
            Arc::clone(&self.pack_index_cache),
            Arc::clone(&volume_manifest),
            device_size,
            false,
            metrics,
            Arc::new(AtomicU64::new(0f64.to_bits())),
            flush_notify,
            DEFAULT_FLUSH_THRESHOLD,
            None,
        ));

        // --- Pull + ingest OCI image ---
        let uuid = bless_uuid(&resolved.manifest_digest());
        let ingest_opts = IngestOptions {
            writer_options: vec![
                WriterOption::MaximumDiskSize(device_size as i64),
                WriterOption::Uuid(uuid),
                WriterOption::Journal(1024), // 4 MiB journal
                // Align large file payloads to the dedup block grid (the volume
                // block size) so the same file dedups across blessed images.
                WriterOption::AlignData { align: block_size_u32, min_size: block_size_u32 },
            ],
        };

        info!("pulling and ingesting layers");

        // Static boot set only: server-side bless never RUNS the untrusted image
        // (no --profile); operators get the profiled boot set via the CLI.
        let (resolved, boot_blocks) = pull_image(
            &registry_client,
            &image,
            &credentials,
            resolved,
            Arc::clone(&handler),
            ingest_opts,
            Some(crate::oci::pull::BootSet {
                profile: false,
                scratch: std::env::temp_dir(),
            }),
        )
        .await
        .map_err(|e| RouterError::OciPull(format!("pull failed: {e}")))?;

        // --- Update status to draining ---
        if let Some(status) = self.blesses.lock().running.get_mut(&format!("{s3_prefix}/{name}")) {
            status.state = "draining".to_string();
        }

        // --- Drain to S3 ---
        info!("draining to S3");

        Self::drain_for_bless(name, &cache, &content_store, &self.pack_index_cache, &volume_manifest).await?;

        // --- Save manifest as a base. Index warming on fork is driven by the
        // manifest's pack list; non-EROFS bases also store the precise boot block
        // list for the device-open precise warm (ext4 can't reorder it). ---
        let manifest_key = format!("bases/{}", name);
        let manifest_data = volume_manifest
            .read()
            .serialize()
            .map_err(|e| RouterError::Manifest(e.to_string()))?;
        Self::bless_may_publish(name, &cache)?;
        Self::publish_blessed_base(&content_store, name, &manifest_key, manifest_data.clone(), Some(cache.held_token().0)).await?;
        // Register the blessed image in the logical index so it is forkable by
        // `from: "image:<name>"` from any node.
        self.index_image(name, s3_prefix, &manifest_key, Some(&manifest_data)).await?;
        if !boot_blocks.is_empty() {
            let data = crate::block::manifest::serialize_block_list(&boot_blocks);
            content_store.put_boot_set(name, data).await.map_err(RouterError::ContentStore)?;
        }

        let elapsed = start.elapsed();
        info!(
            name = %name,
            s3_prefix = %s3_prefix,
            layers = resolved.layers().len(),
            device_size,
            elapsed_secs = elapsed.as_secs_f64(),
            "bless OCI complete"
        );

        Ok(())
    }

    /// List snapshot sequence numbers for an export.
    pub async fn list_export_snapshots(
        &self,
        name: &str,
    ) -> Result<Vec<u64>, RouterError> {
        self.list_export_snapshots_owned(name, None).await
    }

    /// The sequences cut under an owner tag (`None`: every sequence of the export).
    pub async fn list_export_snapshots_owned(
        &self,
        name: &str,
        owner: Option<&str>,
    ) -> Result<Vec<u64>, RouterError> {
        validate_export_name(name)?;
        let (pool, inc) = self.served_record(name)?;
        self.list_snapshots_at(name, &pool, inc, owner).await
    }

    /// [`Self::list_export_snapshots_owned`] of the volume `(pool, inc)`, whether or not it is served here: only the store is read. A cut still
    /// running on the volume's holder may land after the answer; only a closed tag's listing is final.
    pub async fn list_snapshots_at(&self, name: &str, pool: &str, inc: u128, owner: Option<&str>) -> Result<Vec<u64>, RouterError> {
        validate_export_name(name)?;
        let cs = self.content_store_for_prefix(pool);
        match owner {
            Some(o) => {
                validate_owner_name(o)?;
                cs.list_snapshots_owned(name, inc, o).await
            }
            None => cs.list_snapshots(name, inc).await,
        }
        .map_err(RouterError::ContentStore)
    }

    /// The `(pool, inc)` of an export served here.
    fn served_record(&self, name: &str) -> Result<(String, u128), RouterError> {
        let entry = self.exports.get(name).ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
        Ok((entry.pool.clone(), entry.inc))
    }

    /// A registered snapshot's stored bytes (non-zero blocks x block size),
    /// from the snapshot's own manifest. Does not need the export attached:
    /// the location comes from the durable name index, so it works after the
    /// boot export has been released. `Ok(None)` = no exact figure possible.
    pub async fn snapshot_stored_bytes(
        &self,
        name: &str,
        pool: &str,
        inc: u128,
        sequence: u64,
    ) -> Result<Option<u64>, RouterError> {
        use crate::block::live_count::{SnapshotSizeError, snapshot_stored_bytes};
        validate_export_name(name)?;
        let cs = self.content_store_for_prefix(pool);
        match snapshot_stored_bytes(&cs, &self.pack_index_cache, name, inc, sequence).await {
            Ok(b) => Ok(b),
            Err(SnapshotSizeError::NotFound) => Err(RouterError::SnapshotNotFound(name.to_string(), sequence)),
            Err(SnapshotSizeError::Corrupt(m)) => Err(RouterError::Manifest(m)),
            Err(SnapshotSizeError::Store(e)) => Err(RouterError::ContentStore(e)),
        }
    }

    /// Delete a specific snapshot for an export (idempotent): by tomb (DESIGN-v5.1 s7.2, CT 4.6). PUT the tomb `s/{h}/{vol}/{inc}/{seq}.tomb` first: from
    /// then on no list serves the snapshot and no fork reads it. Then the index entry goes (`D/ix/{vol}/{inc}/{seq}`), then its owner markers. The
    /// snapshot object is never deleted here: the collector is the only object deleter (D13), and removes it once its tomb is persistent
    /// (`gc_pass`). Every step is idempotent, so a crash anywhere is finished by the retry; a failure is returned, and the caller retries the whole delete.
    pub async fn delete_export_snapshot(
        &self,
        name: &str,
        sequence: u64,
    ) -> Result<(), RouterError> {
        validate_export_name(name)?;
        let (pool, inc) = self.served_record(name)?;
        self.delete_snapshot_at(name, &pool, inc, sequence).await
    }

    /// [`Self::delete_export_snapshot`] of the volume `(pool, inc)`, whether or not it is served here: a volume that moved leaves the cuts its earlier
    /// node owns. Every step is a store request keyed by `(name, inc, sequence)`, and none takes the holder's lock, so the volume's holder cuts, lists
    /// and forks beside it exactly as beside its own delete.
    pub async fn delete_snapshot_at(&self, name: &str, pool: &str, inc: u128, sequence: u64) -> Result<(), RouterError> {
        validate_export_name(name)?;
        self.delete_snapshot_of(&self.content_store_for_prefix(pool), name, inc, sequence).await
    }

    /// [`Self::delete_export_snapshot`] of the snapshot `(name, inc, sequence)` of `cs`, whether or not the volume is served here.
    async fn delete_snapshot_of(&self, cs: &ContentStore, name: &str, inc: u128, sequence: u64) -> Result<(), RouterError> {
        // The order and what a failure does are `snapshot_delete::step`'s; this loop performs the request it names and feeds the reply back.
        use glidefs_kernels::snapshot_delete::{Next, Obs, start_go, step_go};
        let mut failure: Option<RouterError> = None;
        let ((mut del, mut next), mut go) = start_go(inc, sequence);
        loop {
            let reply = match next {
                Next::PutTomb => cs.put_snapshot_tomb(name, inc, sequence).await.map_err(RouterError::ContentStore),
                // The kernel's go-ahead for the two deletes that follow the tomb: the performers take it, so neither runs on any other say-so.
                Next::DeleteEntry => match go.take() {
                    Some(go) => self.delete_snapshot_entry(name, inc, sequence, go).await,
                    None => Err(RouterError::Manifest(format!("delete of snapshot {sequence} of '{name}': no go-ahead for its entry delete"))),
                },
                Next::DeleteMarkers => match go.take() {
                    Some(go) => Self::delete_snapshot_markers(cs, name, inc, sequence, go).await,
                    None => Err(RouterError::Manifest(format!("delete of snapshot {sequence} of '{name}': no go-ahead for its marker delete"))),
                },
                Next::Done => return Ok(()),
                Next::Fail(f) => {
                    return Err(failure.take().unwrap_or_else(|| RouterError::Manifest(format!("delete of snapshot {sequence} of '{name}' ended without an answer ({f:?})"))));
                }
            };
            let obs = match reply {
                Ok(()) => Obs::Ok,
                Err(e) => {
                    failure = Some(e);
                    Obs::Err
                }
            };
            ((del, next), go) = step_go(del, obs, inc, sequence);
        }
    }

    /// Delete a snapshot's index entry `D/ix/{vol}/{inc}/{seq}` (a missing entry is success): the second request of `snapshot_delete::step`, after
    /// the tomb landed. The key is `(name, inc, sequence)`, a sequence never reused, so it removes only the tombed snapshot's own entry; the
    /// `AfterTomb` the kernel minted for this request is the performer's licence.
    async fn delete_snapshot_entry(&self, name: &str, inc: u128, sequence: u64, go: glidefs_kernels::snapshot_delete::AfterTomb) -> Result<(), RouterError> {
        if !go.licenses_entry(inc, sequence) {
            return Err(RouterError::Manifest(format!("delete of snapshot {sequence} of '{name}': the go-ahead is not for its entry's delete of this snapshot")));
        }
        let path = self.index_snapshot_path(&crate::block::registry::snapshot_id(name, inc, sequence))?;
        match self.object_store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Delete a snapshot's owner markers (none is success): the third request of `snapshot_delete::step`, after the entry went.
    async fn delete_snapshot_markers(cs: &ContentStore, name: &str, inc: u128, sequence: u64, go: glidefs_kernels::snapshot_delete::AfterTomb) -> Result<(), RouterError> {
        cs.delete_snapshot(name, inc, sequence, go).await.map_err(RouterError::ContentStore)
    }

    /// Get info for a single export.
    pub async fn get_export_info(&self, name: &str) -> Option<ExportInfo> {
        let (mut info, handler, stored) = {
            let entry = self.exports.get(name)?;
            let state = entry.value();
            let block_size = state.cache.block_size() as u64;
            // The fence token this writer holds (the head's `tok` once attached): the head, not the manifest, carries the fence.
            let (generation, lease_revision) = state.cache.held_token();
            let info = ExportInfo {
                name: name.to_string(),
                size: state.handler.device_size(),
                readonly: state.readonly,
                transport: state.transport.clone(),
                device: None,
                pool: state.pool.clone(),
                inc: state.inc,
                kind: state.kind,
                dirty_bytes: state.cache.dirty_block_count() * block_size,
                stored_bytes: None,
                fs_used_bytes: None,
                generation,
                lease_revision,
                rollbacks: state.cache.head_rollbacks(),
            };
            (info, Arc::downgrade(&state.handler), StoredSource::of(state))
        };
        info.stored_bytes = stored.exact().await;
        info.device = self.get_device_path(name).await;
        info.fs_used_bytes = fs_used_bytes_until_closed(handler).await;
        Some(info)
    }

    /// Get handler for an export (used during NBD negotiation).
    pub async fn get_handler(&self, name: &str) -> Option<Arc<BlockHandler>> {
        self.exports.get(name).map(|e| Arc::clone(&e.value().handler))
    }

    /// Check if an export is readonly.
    #[allow(dead_code)]
    pub async fn is_readonly(&self, name: &str) -> Option<bool> {
        self.exports.get(name).map(|e| e.value().readonly)
    }

    /// List all exports.
    pub async fn list_exports(&self) -> Vec<ExportInfo> {
        // First pass: collect basic info and handlers, dropping each
        // shard guard immediately as we walk. The handlers are weak: a list waits for the store, and holds no export open meanwhile.
        let (result, handlers): (Vec<ExportInfo>, Vec<(Weak<BlockHandler>, StoredSource)>) = self
            .exports
            .iter()
            .map(|entry| {
                let state = entry.value();
                let block_size = state.cache.block_size() as u64;
                // The token this writer holds: the head carries it, never the manifest.
                let (generation, lease_revision) = state.cache.held_token();
                let info = ExportInfo {
                    name: entry.key().clone(),
                    size: state.handler.device_size(),
                    readonly: state.readonly,
                    transport: state.transport.clone(),
                    device: None,
                    pool: state.pool.clone(),
                    inc: state.inc,
                    kind: state.kind,
                    dirty_bytes: state.cache.dirty_block_count() * block_size,
                    stored_bytes: None,
                    fs_used_bytes: None,
                    generation,
                    lease_revision,
                    rollbacks: state.cache.head_rollbacks(),
                };
                (info, (Arc::downgrade(&state.handler), StoredSource::of(state)))
            })
            .unzip();

        // Second pass: populate device paths and fs_used_bytes (async,
        // outside any shard guard).
        // The device paths come from one look at each device server: a lock per export made the list wait N times behind every create
        // holding the ublk server.
        let paths = self.get_device_paths(result.iter().map(|i| i.name.as_str())).await;
        futures::stream::iter(result.into_iter().zip(handlers).zip(paths))
            .map(|((mut info, (handler, stored)), path)| async move {
                info.stored_bytes = stored.exact().await;
                info.device = path;
                info.fs_used_bytes = fs_used_bytes_until_closed(handler).await;
                info
            })
            .buffered(LIST_READS)
            .collect()
            .await
    }

    /// Get export names.
    pub async fn list_export_names(&self) -> Vec<String> {
        self.exports.iter().map(|e| e.key().clone()).collect()
    }

    // ========================================================================
    // pub(crate) accessors — exposed for the handoff coordinator
    // (`crate::handoff::coordinator::HandoffCoordinator`), which sits in a
    // sibling module and needs to walk per-export state without `pub(super)`
    // privilege. Not part of the public surface.
    // ========================================================================

    /// Direct access to the per-export `DashMap`. Lookups are cheap and
    /// lock-free; iteration holds shard guards briefly.
    pub(crate) fn exports_map(&self) -> &DashMap<String, ExportState> {
        &self.exports
    }

    /// Local SSD cache directory (used by `revive_after_failed_handoff`
    /// to construct a fresh `UblkServer` after a successor crash).
    pub(crate) fn cache_dir_path(&self) -> &std::path::Path {
        &self.cache_dir
    }

    /// The shared `UblkServer` mutex (cfg-gated to ublk builds).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub(crate) fn ublk_server_mutex(
        &self,
    ) -> &tokio::sync::Mutex<crate::block::ublk::UblkServer> {
        &self.ublk_server
    }

    // --- Device management (unified across transports) ---

    /// Register a kernel block device for an export.
    /// Dispatches to NBD netlink or ublk based on transport.
    /// Call after `create_export` succeeds. No-op for unknown transports.
    #[cfg(target_os = "linux")]
    pub async fn register_device(
        self: &Arc<Self>,
        name: &str,
        transport: &str,
    ) -> Result<(), RouterError> {
        match transport {
            "nbd" => {
                let size = self
                    .get_handler(name)
                    .await
                    .map(|h| h.device_size())
                    .unwrap_or(0);
                let mut nbd = self.nbd_devices.lock().await;
                let path = nbd
                    .add_device(name, Arc::clone(self), size)
                    .await
                    .map_err(|e| RouterError::Io(std::io::Error::other(e)))?;
                info!(export = %name, path = %path.display(), "nbd device registered");
                Ok(())
            }
            #[cfg(feature = "ublk")]
            "ublk" => {
                let handler = self
                    .get_handler(name)
                    .await
                    .ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
                let queues = self.exports.get(name).and_then(|e| e.value().ublk_queues);
                // The whole add runs in its own task: a caller that gives up (a dropped request) must not strand a reservation, which a delete of
                // the name would wait on for ever.
                let router = Arc::clone(self);
                let name = name.to_string();
                tokio::spawn(async move { router.register_ublk(&name, handler, queues, glidefs_kernels::ublk_reserve_kernel::WAIT_DEADLINE_MS).await })
                    .await
                    .map_err(|e| RouterError::Io(std::io::Error::other(format!("ublk register task failed: {e}"))))?
            }
            _ => Ok(()), // unknown transport, no device to register
        }
    }

    /// Add a ublk device in three steps so the slow kernel work runs outside the `ublk_server` lock (`ublk_reserve_kernel`): reserve (slots and
    /// the name, under the lock), register (`ADD_DEV`..`START_DEV`, no lock), commit (under the lock, then the device-map flush with it dropped).
    /// A failed register gives its reservation back under the lock and returns the error it always did.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn register_ublk(self: &Arc<Self>, name: &str, handler: Arc<BlockHandler>, queues: Option<u16>, deadline_ms: u64) -> Result<(), RouterError> {
        let t_lock = Instant::now();
        let reservation = {
            let mut ublk = self.ublk_server.lock().await;
            ublk.reserve_device(name, handler, queues, &self.ublk_settled).await
        }
        .map_err(|e| match e.downcast_ref::<crate::block::ublk::DeviceCapacity>() {
            Some(c) => RouterError::DeviceCapacity { name: name.to_string(), held: c.held, need: c.need, capacity: c.capacity },
            None => RouterError::Io(std::io::Error::other(e)),
        })?;
        let lock_wait_ms = t_lock.elapsed().as_millis() as u64;
        let t_add = Instant::now();
        // A panic in the register tears its kernel device down and fails loud (`register_caught`); the reservation is settled either way.
        // The register runs in a task of its own that owns the reservation until the register (its blocking thread included) returns. The caller waits at most the
        // add's deadline (`ublk_reserve_kernel::deadline_step`; the map write after it shares it). A caller that gives up fails loudly, and the name stays reserved
        // until the register returns: then a device it built is deleted, never published, and the name released (`late_step`, `finish_late_register`).
        let reservation = Arc::new(reservation);
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        {
            let (router, reservation) = (Arc::clone(self), Arc::clone(&reservation));
            tokio::spawn(async move {
                let built = reservation.register_caught().await;
                if let Err(built) = tx.send(built) {
                    router.finish_late_register(&reservation, built).await;
                }
            });
        }
        use glidefs_kernels::ublk_reserve_kernel::{deadline_step, late_step, Deadline, Late};
        let waited = match deadline_step(t_add.elapsed().as_millis() as u64, deadline_ms) {
            Deadline::Within(left) => tokio::time::timeout(std::time::Duration::from_millis(left), &mut rx).await.map_or(None, Some),
            Deadline::Expired => None,
        };
        let built = match waited {
            Some(Ok(built)) => built,
            Some(Err(_)) => Err(anyhow::anyhow!("ublk register task for '{name}' ended without a result")),
            None => {
                // Closed first, so a result sent from here on is the task's to clean up; one already sent is ours.
                rx.close();
                let got = rx.try_recv().ok();
                match (late_step(got.is_some(), got.as_ref().is_some_and(|b| b.is_ok()), got.is_some()), got) {
                    (Late::Deliver, Some(built)) => built,
                    (step, _) => {
                        crate::block::ublk::ADD_DEADLINES_EXPIRED.fetch_add(1, Ordering::Relaxed);
                        // A register still running is `Hold`: its name stays reserved and the register's task releases it. Nothing else is possible for a result
                        // that did not arrive; an answer other than `Hold` is a kernel bug and fails loud without touching the name.
                        let note = if step == Late::Hold { String::new() } else { format!("; late_step answered {step:?} for a running register") };
                        error!(export = %name, deadline_ms, ?step, "ublk register hit its deadline");
                        return Err(RouterError::Io(std::io::Error::other(format!(
                            "ublk register for '{name}' did not finish in {}s; the name stays reserved until it returns{note}",
                            deadline_ms / 1000
                        ))));
                    }
                }
            }
        };
        let add_device_ms = t_add.elapsed().as_millis() as u64;
        let (committed, flush) = {
            let mut ublk = self.ublk_server.lock().await;
            (ublk.commit_device(&reservation, built), ublk.flush())
        };
        // The table changed under the lock: wake the deletes and swaps waiting on a pending name.
        self.ublk_settled.notify_waiters();
        let path = match committed {
            Ok(crate::block::ublk::Committed::Published(path)) => path,
            Ok(crate::block::ublk::Committed::TearDown(device)) => {
                // Nothing reserved the device any more (the server was replaced under the register): it must not stay up unnamed.
                return Err(match crate::block::ublk::unregister_device(name, device).await {
                    Ok(()) => RouterError::Io(std::io::Error::other(format!("ublk device for export '{name}' lost its reservation and was taken down"))),
                    Err(u) => {
                        crate::block::device_map::UNREGISTER_FAILURES.fetch_add(1, Ordering::Relaxed);
                        RouterError::Io(std::io::Error::other(format!("ublk device for export '{name}' lost its reservation, and taking it down failed: {u}")))
                    }
                });
            }
            Err(e) => {
                return Err(match e.downcast_ref::<crate::block::ublk::DeviceCapacity>() {
                    Some(c) => RouterError::DeviceCapacity { name: name.to_string(), held: c.held, need: c.need, capacity: c.capacity },
                    None => RouterError::Io(std::io::Error::other(e)),
                });
            }
        };
        // The device map names this device before the caller is told it exists, written with the mutex dropped.
        let flushed = match deadline_step(t_add.elapsed().as_millis() as u64, deadline_ms) {
            Deadline::Within(left) => match tokio::time::timeout(std::time::Duration::from_millis(left), flush.wait()).await {
                Ok(done) => Some(done.map_err(|e| e.to_string())),
                Err(_) => None,
            },
            Deadline::Expired => None,
        };
        let flushed = flushed.unwrap_or_else(|| {
            crate::block::ublk::ADD_DEADLINES_EXPIRED.fetch_add(1, Ordering::Relaxed);
            Err(format!("the device map write for '{name}' did not finish in {}s", deadline_ms / 1000))
        });
        if let Err(e) = flushed {
            // Not on disk, so the caller is not told the device exists: take it down again (best effort; the failure is the error).
            let mut msg = e.clone();
            let taken = self.take_ublk_device(name).await;
            let device = match taken {
                Ok(device) => device,
                Err(w) => {
                    msg = format!("{msg}; and the device could not be taken down: {w}");
                    None
                }
            };
            if let Some(device) = device {
                let unregistered = self.unregister_closing(name, device).await;
                if let Err(u) = unregistered {
                    crate::block::device_map::UNREGISTER_FAILURES.fetch_add(1, Ordering::Relaxed);
                    error!(export = %name, write_error = %e, unregister_error = %u, "ublk device could not be taken down after its map write failed: the device is leaked");
                    msg = format!("{msg}; and taking the device down failed: {u}");
                }
            }
            return Err(RouterError::Io(std::io::Error::other(msg)));
        }
        info!(target: "glidefs.timing", export = %name, lock_wait_ms, add_device_ms, flushed_ms = t_lock.elapsed().as_millis() as u64, "ublk register timing");
        info!(export = %name, path = %path.display(), "ublk device registered");
        Ok(())
    }

    /// A register returned after its caller gave up (`ublk_reserve_kernel::late_step`): a device it built is deleted, never published, and its name is
    /// released (the commit of an error under its own reservation) and the waiters woken.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn finish_late_register(&self, reservation: &crate::block::ublk::Reservation, built: anyhow::Result<crate::block::ublk::device::UblkDevice>) {
        use glidefs_kernels::ublk_reserve_kernel::{late_return, Late};
        let name = reservation.name();
        // A device a late register built is torn down whatever else is said (`late_return` is `TearDownRelease` for it); a failure releases the name.
        let step = late_return(built.is_ok());
        let outcome = match built {
            Ok(device) => {
                debug_assert_eq!(step, Late::TearDownRelease);
                match crate::block::ublk::unregister_device(name, device).await {
                    Ok(()) => anyhow::anyhow!("late register torn down"),
                    Err(u) => {
                        crate::block::device_map::UNREGISTER_FAILURES.fetch_add(1, Ordering::Relaxed);
                        error!(export = %name, error = %u, "a ublk register returned after its deadline and its device could not be taken down: the device is leaked");
                        anyhow::anyhow!("late register: taking its device down failed: {u}")
                    }
                }
            }
            Err(e) => e,
        };
        {
            let mut ublk = self.ublk_server.lock().await;
            // A failed register settles to its own error: that is the late register's outcome, and it is logged here (nobody else holds it).
            match ublk.commit_device(reservation, Err(outcome)) {
                Err(e) => warn!(export = %name, error = %e, "a ublk register returned after its deadline and failed; its name is released"),
                Ok(_) => error!(export = %name, "settling a failed late register published or handed back a device (impossible: `settle` of an error is Release or Nothing)"),
            }
        }
        self.ublk_settled.notify_waiters();
        crate::block::ublk::LATE_REGISTER_CLEANUPS.fetch_add(1, Ordering::Relaxed);
    }

    /// Take the named ublk device out of the table. A name whose register is running, or whose device another call is tearing down, is waited
    /// for, not skipped, for at most [`UBLK_SWAP_DEADLINE`] (`ublk_reserve_kernel::wait_step`): when this returns `Ok`, no device for the name is
    /// coming up behind it. The caller must end the teardown it is handed with [`Self::unregister_closing`].
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn take_ublk_device(&self, name: &str) -> Result<Option<crate::block::ublk::device::UblkDevice>, RouterError> {
        Ok(self.take_ublk_device_flush(name, UBLK_SWAP_DEADLINE).await?.0)
    }

    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn take_ublk_device_flush(
        &self,
        name: &str,
        within: std::time::Duration,
    ) -> Result<(Option<crate::block::ublk::device::UblkDevice>, crate::block::ublk::Flush), RouterError> {
        use crate::block::ublk::Taken;
        use glidefs_kernels::ublk_reserve_kernel::{wait_step, WaitStep};
        let start = tokio::time::Instant::now();
        loop {
            let mut ublk = self.ublk_server.lock().await;
            match ublk.take_or_wait(name) {
                Taken::Device(d) => return Ok((Some(d), ublk.flush())),
                Taken::Gone => return Ok((None, ublk.flush())),
                Taken::Wait => {
                    let elapsed_ms = start.elapsed().as_millis() as u64;
                    match wait_step(1, elapsed_ms, within.as_millis() as u64) {
                        WaitStep::GiveUp => {
                            return Err(RouterError::Io(std::io::Error::other(format!(
                                "ublk device '{name}' is still being created or torn down after {}s; retry the removal",
                                within.as_secs()
                            ))));
                        }
                        WaitStep::Proceed | WaitStep::Wait => {}
                    }
                    // Created while the lock is held, so the settle's wake-up cannot be missed.
                    let woken = self.ublk_settled.notified();
                    drop(ublk);
                    match tokio::time::timeout_at(start + within, woken).await {
                        Ok(()) | Err(_) => {}
                    }
                }
            }
        }
    }

    /// Tear down a device `take_ublk_device` handed out, in a task of its own so a caller that gives up cannot leave the name `Closing` for
    /// ever; then let the name be created again and wake the waiters. The name is released whether the teardown succeeded or went to the
    /// background teardown (which owns the device's queue slots; `ublk_owed` keeps the removal owed).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn unregister_closing(&self, name: &str, device: crate::block::ublk::device::UblkDevice) -> anyhow::Result<()> {
        let (server, settled, owned) = (Arc::clone(&self.ublk_server), Arc::clone(&self.ublk_settled), name.to_string());
        tokio::spawn(async move {
            let done = crate::block::ublk::unregister_device(&owned, device).await;
            server.lock().await.finish_teardown(&owned);
            settled.notify_waiters();
            done
        })
        .await
        .map_err(|e| anyhow::anyhow!("ublk teardown task failed: {e}"))?
    }

    /// Swap the `UblkServer` for `new` once nothing blocks it (`ublk_reserve_kernel::wait_step`): no register running (they share the server's worker pool
    /// and hold reservations in its table) and no device being torn down (its queues hold pool slots). Waits for the settles, each of which wakes it, for at
    /// most [`UBLK_SWAP_DEADLINE`]; a blocker that never ends is an error, not a hang. Returns the old server.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub(crate) async fn replace_ublk_server_idle(&self, new: crate::block::ublk::UblkServer) -> Result<crate::block::ublk::UblkServer, RouterError> {
        self.replace_ublk_server_within(new, UBLK_SWAP_DEADLINE).await
    }

    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub(crate) async fn replace_ublk_server_within(
        &self,
        new: crate::block::ublk::UblkServer,
        within: std::time::Duration,
    ) -> Result<crate::block::ublk::UblkServer, RouterError> {
        use glidefs_kernels::ublk_reserve_kernel::{wait_step, WaitStep};
        let start = tokio::time::Instant::now();
        loop {
            let mut ublk = self.ublk_server.lock().await;
            let blockers = ublk.blockers();
            let elapsed_ms = start.elapsed().as_millis() as u64;
            match wait_step(blockers, elapsed_ms, within.as_millis() as u64) {
                WaitStep::Proceed => return Ok(std::mem::replace(&mut *ublk, new)),
                WaitStep::GiveUp => {
                    return Err(RouterError::Io(std::io::Error::other(format!(
                        "ublk server not swapped: {blockers} register(s) or teardown(s) still running after {}s",
                        within.as_secs()
                    ))));
                }
                WaitStep::Wait => {
                    let woken = self.ublk_settled.notified();
                    drop(ublk);
                    match tokio::time::timeout_at(start + within, woken).await {
                        Ok(()) | Err(_) => {}
                    }
                }
            }
        }
    }

    /// [`Self::replace_ublk_server_idle`] with a default server (shutdown, handoff cutover): what the caller takes is the old server.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub(crate) async fn take_ublk_server_idle(&self) -> Result<crate::block::ublk::UblkServer, RouterError> {
        self.replace_ublk_server_idle(crate::block::ublk::UblkServer::default()).await
    }

    /// Remove a kernel block device for an export (idempotent).
    ///
    /// For ublk this is a *two-phase* operation so the global
    /// `UblkServer` mutex is held only for the cheap map-removal step
    /// — the slow `kill_dev` ioctl + worker drain runs outside any
    /// lock, letting concurrent DELETEs proceed in parallel instead of
    /// queuing one-by-one behind the mutex.
    #[cfg(target_os = "linux")]
    async fn remove_device(&self, name: &str, transport: &str) -> Result<(), RouterError> {
        // The kernel removes a device once its requests are answered: one that waits for the store would hold the removal up.
        let end_waits = |end| {
            if let Some(e) = self.exports.get(name) {
                e.value().handler.end_store_waits(end);
            }
        };
        end_waits(true);
        let removed = self.remove_kernel_device(name, transport).await;
        if removed.is_err() {
            end_waits(false); // The export may stay, served.
        }
        removed
    }

    #[cfg(target_os = "linux")]
    async fn remove_kernel_device(&self, name: &str, transport: &str) -> Result<(), RouterError> {
        #[cfg(any(test, feature = "test-utils"))]
        if self.device_fault.load(Ordering::Relaxed) {
            return Err(RouterError::Io(std::io::Error::other("injected device fault")));
        }
        match transport {
            "nbd" => {
                let mut nbd = self.nbd_devices.lock().await;
                nbd.remove_device(name)
                    .await
                    .map_err(|e| RouterError::Io(std::io::Error::other(e)))
            }
            #[cfg(feature = "ublk")]
            "ublk" => {
                // Phase 1: take the device under the lock (microseconds).
                let (device, flush) = self.take_ublk_device_flush(name, UBLK_SWAP_DEADLINE).await?;
                // Nothing taken (an earlier call removed it): nothing to wait for. A device map that cannot be written must not hold a retry
                // of a device that is already gone.
                let Some(device) = device else {
                    let owed = self.ublk_owed.lock().get(name).copied();
                    let released = match owed {
                        Some(id) => crate::block::ublk::device_released(id).await,
                        None => true,
                    };
                    return self.ublk_teardown_settled(name, |_| released);
                };
                let dev_id = device.dev_id();
                // The device map no longer names the device before it is killed (a restart in between never finds it). A map that could not be
                // written does not abandon the taken device (dropping it leaves the kernel device QUIESCED, served by no one): it is
                // unregistered anyway and the write error is returned after, so the caller keeps the export and retries.
                let flushed = flush.wait().await.map_err(|e| RouterError::Io(std::io::Error::other(e)));
                // Phase 2: kill_dev outside the lock (seconds). Other
                // concurrent DELETEs reach this point in parallel and
                // each waits on its own device's STOP_DEV drain rather
                // than serializing on the UblkServer mutex.
                if let Err(e) = self.unregister_closing(name, device).await {
                    // The teardown continues in the background; the retry must not find "nothing taken" and report the device gone.
                    self.owe_ublk_teardown(name, dev_id);
                    return Err(RouterError::Io(std::io::Error::other(e)));
                }
                flushed
            }
            _ => Ok(()),
        }
    }

    /// Get the device path for an export, if a kernel device is registered.
    pub async fn get_device_path(&self, name: &str) -> Option<PathBuf> {
        self.get_device_paths([name]).await.pop().flatten()
    }

    /// The device path of each named export (NBD first, then ublk), in order, each device server locked once for all of them.
    pub async fn get_device_paths<'a>(&self, names: impl IntoIterator<Item = &'a str>) -> Vec<Option<PathBuf>> {
        let names: Vec<&str> = names.into_iter().collect();
        #[allow(unused_mut)]
        let mut paths: Vec<Option<PathBuf>> = vec![None; names.len()];
        #[cfg(target_os = "linux")]
        {
            {
                let nbd = self.nbd_devices.lock().await;
                for (path, name) in paths.iter_mut().zip(&names) {
                    *path = nbd.get_device_path(name).map(|p| p.to_path_buf());
                }
            }
            #[cfg(feature = "ublk")]
            if paths.iter().any(Option::is_none) {
                let ublk = self.ublk_server.lock().await;
                for (path, name) in paths.iter_mut().zip(&names) {
                    if path.is_none() {
                        *path = ublk.get_device_path(name).map(|p| p.to_path_buf());
                    }
                }
            }
        }
        paths
    }

    /// Whether `name` has a block device now.
    async fn has_device(&self, name: &str) -> bool {
        #[cfg(target_os = "linux")]
        if self.nbd_devices.lock().await.has(name) {
            return true;
        }
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        if self.ublk_server.lock().await.has(name) {
            return true;
        }
        let _ = name;
        false
    }

    /// Keep `name`'s device-map entry while the node owes it, device or none. Whether the node's maps name it: it then is owed a device.
    async fn keep_device(&self, name: &str) -> Result<bool, RouterError> {
        #[allow(unused_mut)]
        let mut named = false;
        #[cfg(target_os = "linux")]
        {
            let io = |e: anyhow::Error| RouterError::Io(std::io::Error::other(e));
            named |= self.nbd_devices.lock().await.keep(name).await.map_err(io)?;
            #[cfg(feature = "ublk")]
            {
                let flush = {
                    let mut ublk = self.ublk_server.lock().await;
                    if ublk.keep(name).map_err(io)? {
                        named = true;
                        Some(ublk.flush())
                    } else {
                        None
                    }
                };
                if let Some(flush) = flush {
                    flush.wait().await.map_err(|e| RouterError::Io(std::io::Error::other(e)))?;
                }
            }
        }
        let _ = name;
        Ok(named)
    }

    /// Drop a name the node no longer owes from its device maps, and reclaim a device still parked for it.
    async fn forget_device(&self, name: &str) {
        #[cfg(target_os = "linux")]
        {
            if let Err(e) = self.nbd_devices.lock().await.forget(name).await {
                self.fail_cleanup(name, &format!("the nbd device map could not be written: {e}"));
            }
            #[cfg(feature = "ublk")]
            {
                let (flush, parked) = {
                    let mut ublk = self.ublk_server.lock().await;
                    let parked = ublk.forget(name);
                    (ublk.flush(), parked)
                };
                if let Err(e) = flush.wait().await {
                    self.fail_cleanup(name, &format!("the ublk device map could not be written: {e}"));
                }
                let halted = self.ublk_server.lock().await.take_halted(name);
                if let Some(device) = halted {
                    if let Err(e) = crate::block::ublk::unregister_device(name, device).await {
                        self.fail_cleanup(name, &format!("its half-recovered ublk device could not be deleted: {e}"));
                    }
                } else if parked {
                    // Out of the map, no handler and not owed: the scan reclaims it (`scan_verdict`).
                    self.ublk_server.lock().await.recover_quiesced_devices_of(name, None).await;
                }
            }
        }
        let _ = name;
    }

    /// Give the open export `name` the block device the node owes it: the one still parked for it (a restart's, which its guest holds open), or a
    /// new one. An NBD device that cannot be made is a warning, as at a create.
    async fn restore_device(self: &Arc<Self>, name: &str) -> Result<(), RouterError> {
        let Some((transport, handler)) = self.exports.get(name).map(|e| (e.value().transport.clone(), Arc::clone(&e.value().handler))) else {
            return Err(RouterError::ExportNotFound(name.to_string()));
        };
        if self.has_device(name).await {
            return Ok(());
        }
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        if transport == "ublk" {
            let done = self.ublk_server.lock().await.recover_quiesced_devices_of(name, Some(handler)).await;
            if done.recovered > 0 {
                return Ok(());
            }
            // A new device beside the parked one would not be the disk the guest holds.
            if let Some((_, why)) = done.parked.first() {
                return Err(RouterError::Io(std::io::Error::other(format!("its parked device could not be recovered: {why}"))));
            }
        }
        let _ = handler;
        #[cfg(target_os = "linux")]
        if let Err(e) = self.register_device(name, &transport).await {
            if transport == "ublk" {
                return Err(e);
            }
            warn!(export = %name, error = %e, "nbd device registration failed");
        }
        let _ = transport;
        Ok(())
    }

    /// Recover QUIESCED ublk devices left by a previous daemon crash.
    ///
    /// Scans `/sys/class/ublk-char/` for glidefs-owned devices in QUIESCED
    /// state and resumes them using the already-created export handlers.
    /// Returns the number of successfully recovered devices.
    ///
    /// Call AFTER all exports have been created (via `create_export`) so that
    /// handlers exist for matching.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn recover_ublk_devices(&self) -> usize {
        // Snapshot ublk-transport handlers. With DashMap, we never hold a
        // shard guard across the ublk-mutex acquisition below.
        let handlers: HashMap<String, Arc<BlockHandler>> = self
            .exports
            .iter()
            .filter(|e| e.value().transport == "ublk")
            .map(|e| (e.key().clone(), Arc::clone(&e.value().handler)))
            .collect();

        let mut ublk = self.ublk_server.lock().await;
        let done = ublk.recover_quiesced_devices(|name| handlers.get(name).cloned(), |name| self.withheld.contains_key(name)).await;
        drop(ublk);
        self.withhold_parked(done.parked);
        done.recovered
    }

    /// Withhold each export whose parked device a recovery pass could not take: the retry pass tries again, and a detach or a purge ends it.
    pub(crate) fn withhold_parked(&self, parked: Vec<(String, String)>) {
        for (name, why) in parked {
            self.withhold_unreadable(&name, format!("its block device is parked and could not be recovered: {why}"));
        }
    }

    /// Snapshot ublk worker pool capacity and utilization. Forwarded
    /// from `UblkServer::worker_capacity_snapshot`. Returns one tuple per
    /// worker: `(worker_idx, used_slots, capacity_slots, hosted_queues)`.
    /// Cheap (relaxed atomic loads); briefly holds the `ublk_server`
    /// mutex but does not block the worker threads.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn ublk_worker_capacity(&self) -> Vec<(usize, usize, usize, usize)> {
        self.ublk_server.lock().await.worker_capacity_snapshot()
    }

    /// Check if a transport is available on this build/platform.
    #[allow(dead_code)] // Used by API layer (api.rs)
    #[allow(clippy::match_like_matches_macro)] // arms have different cfg! expressions
    pub fn device_available(transport: &str) -> bool {
        match transport {
            "nbd" => cfg!(target_os = "linux"),
            "ublk" => cfg!(all(target_os = "linux", feature = "ublk")),
            _ => false,
        }
    }

    /// The readiness probe file: one per call. Two concurrent checks on one name made the second `remove_file` find it gone and report a
    /// writable cache as unwritable (the endpoint answered 503 for a healthy node). `local_files::probe_file` names it (distinct per `(pid, seq)`,
    /// and a dot file, so never an export's); `mut_readiness_shared_probe`: today's single name.
    fn readiness_probe(&self) -> Option<ProbeFile> {
        static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);
        let name = glidefs_kernels::local_files::probe_name(std::process::id(), PROBE_SEQ.fetch_add(1, Ordering::Relaxed));
        let seen = crate::block::local_seen(&self.cache_dir.join(&name));
        glidefs_kernels::local_files::probe_file(name, seen)
    }

    /// Whether `dir` takes a write and its removal: the probe file's own, which nothing else reads or writes. The caller reports the answer as
    /// `ReadinessStatus.cache_writable`, so a failure is the visible outcome, never swallowed.
    async fn cache_dir_takes_a_probe(dir: &std::path::Path, probe: &ProbeFile) -> bool {
        let path = dir.join(probe.file_name());
        tokio::fs::write(&path, b"ok").await.is_ok() && tokio::fs::remove_file(&path).await.is_ok()
    }

    /// Check readiness: exports exist, cache writable, and S3 reachable.
    pub async fn readiness_check(&self) -> ReadinessStatus {
        let exports_count = self.exports.len();

        // No probe file (the name is taken, or could not be examined) is an unwritable answer, never a write over what is there.
        let cache_writable = match self.readiness_probe() {
            Some(probe) => Self::cache_dir_takes_a_probe(&self.cache_dir, &probe).await,
            None => false,
        };

        let s3_reachable = {
            let probe_path = Path::from(format!("{}/", self.db_path));
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                self.object_store.list_with_delimiter(Some(&probe_path)),
            )
            .await
            .is_ok_and(|r| r.is_ok())
        };

        ReadinessStatus {
            ready: exports_count > 0 && cache_writable && s3_reachable,
            exports_count,
            cache_writable,
            s3_reachable,
        }
    }

    /// Get metrics snapshot for an export.
    pub async fn get_export_metrics(&self, name: &str) -> Option<MetricsSnapshot> {
        self.exports.get(name).map(|e| Self::snapshot_export_metrics(e.value()))
    }

    /// Snapshot metrics for all exports under a single lock acquisition.
    /// Aggregate stats across all exports for host-level pressure monitoring.
    /// Cheap — reads in-memory atomics only, no I/O.
    pub async fn aggregate_stats(&self) -> AggregateStats {
        use crate::circuit_breaker::CircuitState;
        use std::sync::atomic::Ordering;

        let mut total_cache_hits: u64 = 0;
        let mut total_cache_misses: u64 = 0;
        let mut total_dirty_bytes: u64 = 0;

        for entry in self.exports.iter() {
            let state = entry.value();
            total_cache_hits += state.metrics.cache_hits.load(Ordering::Relaxed);
            total_cache_misses += state.metrics.cache_misses.load(Ordering::Relaxed);
            let block_size = state.cache.block_size() as u64;
            total_dirty_bytes += state.cache.dirty_block_count() * block_size;
        }

        let s3_circuit_state = match self.s3_circuit_state() {
            CircuitState::Closed { .. } => 0,
            CircuitState::Open => 1,
            CircuitState::HalfOpen { .. } => 2,
        };

        #[cfg(all(target_os = "linux", feature = "ublk"))]
        let (ublk_queues, ublk_queue_capacity) = {
            let ublk = self.ublk_server.lock().await;
            (
                ublk.queues_held(),
                Some(ublk.queue_capacity().unwrap_or_else(|| self.max_exports.saturating_mul(usize::from(ublk.nr_queues())))),
            )
        };
        #[cfg(not(all(target_os = "linux", feature = "ublk")))]
        let (ublk_queues, ublk_queue_capacity) = (0, None);

        AggregateStats {
            ssd_utilization: self.ssd_utilization(),
            s3_circuit_state,
            total_cache_hits,
            total_cache_misses,
            total_dirty_bytes,
            exports_count: self.exports.len(),
            ublk_queues,
            ublk_queue_capacity,
        }
    }

    pub async fn all_export_metrics(&self) -> Vec<(String, MetricsSnapshot)> {
        self.exports
            .iter()
            .map(|e| (e.key().clone(), Self::snapshot_export_metrics(e.value())))
            .collect()
    }

    /// Sync snapshot: the stored-bytes gauge is withheld while a chunk's count
    /// is unknown (the API read computes it; a scrape never does I/O).
    fn snapshot_export_metrics(s: &ExportState) -> MetricsSnapshot {
        let block_size = s.cache.block_size() as u64;
        let dirty_blocks = s.cache.dirty_block_count();
        let manifest = s.volume_manifest.read();
        let mut snapshot = s.metrics.snapshot().with_cache_state(
            dirty_blocks,
            s.cache.syncing_block_count(),
            dirty_blocks * block_size,
            manifest.stored_bytes(),
        );
        snapshot.local_sync_failed = s.cache.local_sync_failed();
        snapshot
    }

    /// Drain an export's dirty blocks to S3.
    pub async fn drain_export(&self, name: &str) -> Result<(), RouterError> {
        validate_export_name(name)?;

        // Clone Arc'd components from the per-shard guard, then drop it
        // so we don't hold the lock across the long-running drain.
        let (cache, content_store, pack_index_cache, volume_manifest) = {
            let entry = self
                .exports
                .get(name)
                .ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
            let s = entry.value();
            (
                Arc::clone(&s.cache),
                Arc::clone(&s.content_store),
                Arc::clone(&s.pack_index_cache),
                Arc::clone(&s.volume_manifest),
            )
        };

        info!("Draining export '{}'...", name);
        Self::drain_cache(name, &cache, &content_store, &pack_index_cache, &volume_manifest, crate::block::detach::drained).await
    }

    /// The bless drain: every OCI bless (the router's, the CLI's ext4 and EROFS) publishes its base only after this returns, so it ends by
    /// `export_lifecycle::bless_drained` (nothing claimed, dirty or syncing) and by nothing else.
    pub(crate) async fn drain_for_bless(
        name: &str,
        cache: &Arc<WriteCache<Active>>,
        content_store: &Arc<ContentStore>,
        pack_index_cache: &Arc<PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<VolumeManifest>>,
    ) -> Result<(), RouterError> {
        // A base's packs are `chunks/` packs, never a volume's `p/` packs (layout v5.1 s1).
        cache.write_base_packs();
        Self::drain_cache(name, cache, content_store, pack_index_cache, volume_manifest, glidefs_kernels::export_lifecycle::bless_drained).await
    }

    /// The step that decides a bless may publish its base, run immediately before the manifest PUT (the three callers: the router's OCI bless and
    /// the CLI's two). A bless takes its token once and never renews it; the collector reclaims its markers once the token is
    /// `SCRATCH_MARKER_TTL_MS` old (`marker_reclaimable_at`), after which the packs it uploaded may be gone. One that outlived the TTL publishes
    /// nothing and fails visibly (counted: `failloud` `bless_expired`); the kernel's `scratch_marker_expired` decides, here as in the collector.
    pub(crate) fn bless_may_publish(name: &str, cache: &WriteCache<Active>) -> Result<(), RouterError> {
        Self::bless_may_publish_at(name, cache.held_token().0, crate::block::lease::now_ms())
    }

    pub(crate) fn bless_may_publish_at(name: &str, token: u64, now_ms: u64) -> Result<(), RouterError> {
        if !glidefs_kernels::gc_liveness::scratch_marker_expired(token, now_ms) {
            return Ok(());
        }
        let why = format!(
            "bless of '{name}' ran longer than {} ms: the collector may have reclaimed its markers, so it is not published; run it again",
            glidefs_kernels::gc_liveness::SCRATCH_MARKER_TTL_MS
        );
        crate::failloud::record(crate::failloud::Leak::BlessExpired, name, &why);
        Err(RouterError::Manifest(why))
    }

    /// Flush a cache to the store pass by pass until `ends` (a kernel: `detach::drained` for a detach, `export_lifecycle::bless_drained` for the
    /// OCI bless) says a pass left nothing claimed, dirty or syncing. The one drain loop, so a bless cannot publish a base while blocks are still
    /// dirty or syncing.
    async fn drain_cache(
        name: &str,
        cache: &Arc<WriteCache<Active>>,
        content_store: &Arc<ContentStore>,
        pack_index_cache: &Arc<PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<VolumeManifest>>,
        ends: fn(u64, u64, u64) -> bool,
    ) -> Result<(), RouterError> {
        let mut passes = 0u32;
        loop {
            let i = passes;
            let stats = cache
                .flush_to_s3(content_store, pack_index_cache, volume_manifest)
                .await
                .map_err(RouterError::Cache)?;
            if ends(stats.blocks_claimed as u64, cache.dirty_block_count(), cache.syncing_block_count()) {
                info!("Export '{}' drained successfully", name);
                return Ok(());
            }
            if stats.blocks_claimed == 0 {
                tracing::debug!(
                    dirty = cache.dirty_block_count(),
                    iteration = i,
                    "drain: dirty blocks remain (likely partial), waiting for backfill"
                );
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            passes += 1;
            if next_try(Site::DrainPass, passes, true) == Next::GiveUp {
                break;
            }
        }
        let remaining = crate::block::detach::remaining_after_drain(
            crate::block::detach::DrainEnd::Exhausted,
            cache.dirty_block_count(),
            cache.syncing_block_count(),
            true,
        );
        warn!(
            "drain hit iteration limit ({}), {} dirty blocks remain",
            max_drain_iterations(), remaining,
        );
        Err(RouterError::DrainIncomplete {
            name: name.to_string(),
            remaining,
            iterations: max_drain_iterations(),
        })
    }

    /// Record a drain/flush error for the named export's metrics.
    ///
    /// Best-effort: silently does nothing if the export doesn't exist
    /// (it may have been removed between the drain attempt and this call).
    pub async fn record_drain_error(&self, name: &str) {
        if let Some(entry) = self.exports.get(name) {
            entry.value().metrics.record_flush_error();
        }
    }

    /// Drain all exports. Returns (name, error) pairs for any that failed.
    pub async fn drain_all(self: &Arc<Self>) -> Vec<(String, RouterError)> {
        use futures::stream;

        let names = self.list_export_names().await;
        let failed: Vec<_> = stream::iter(names)
            .map(|name| {
                let this = Arc::clone(self);
                async move {
                    match this.drain_export(&name).await {
                        Ok(()) => None,
                        Err(e) => {
                            warn!(export = %name, error = %e, "failed to drain export");
                            Some((name, e))
                        }
                    }
                }
            })
            .buffer_unordered(16)
            .filter_map(|x| async { x })
            .collect()
            .await;
        failed
    }

    /// What the store holds for a volume's holder record, read from its manifest (the in-map export's own store, else the one its `export.json`
    /// names). The in-memory manifest is not asked: a stale holder's copy still carries the stale token. The ETag and store come back so a purge
    /// can claim the record conditionally on exactly what was read.
    async fn read_holder(&self, name: &str) -> HolderRead {
        self.read_holder_in(name, None).await
    }

    /// [`Self::read_holder`] against an explicit store (a volume with no definition and no export: an unsaved create's pool).
    async fn read_holder_in(&self, name: &str, store: Option<Arc<ContentStore>>) -> HolderRead {
        use glidefs_kernels::export_lifecycle::Stored;
        let in_map = store.or_else(|| self.exports.get(name).map(|e| Arc::clone(&e.value().content_store)));
        // A volume neither in the map nor named by a store is one whose pool this call does not know: it is never looked up by name (T4.1), so
        // the holder is unreadable and the gate answers `Unavailable`. Every caller outside the map passes its pool's store.
        let cs = match in_map {
            Some(cs) => cs,
            None => return HolderRead { stored: Stored::Unreadable, read: None, manifest: None, cs: None },
        };
        // The holder record is the volume's head (DESIGN-v5.1 s2): its token, and the manifest it holds inline.
        let heads = match cs.heads() {
            Ok(h) => h,
            Err(_) => return HolderRead { stored: Stored::Unreadable, read: None, manifest: None, cs: Some(cs) },
        };
        match heads.read(name).await {
            Ok(Some(read)) => match VolumeManifest::deserialize(&read.body.manifest) {
                Ok(m) => {
                    let tok = read.head().tok;
                    HolderRead { stored: Stored::Token { generation: (tok >> 64) as u64, lease_revision: tok as u64 }, read: Some(read), manifest: Some(m), cs: Some(cs) }
                }
                Err(_) => HolderRead { stored: Stored::Unreadable, read: None, manifest: None, cs: Some(cs) },
            },
            Ok(None) => HolderRead { stored: Stored::Unfenced, read: None, manifest: None, cs: Some(cs) },
            Err(_) => HolderRead { stored: Stored::Unreadable, read: None, manifest: None, cs: Some(cs) },
        }
    }

    /// Admit a purge or a promote carrying `(generation, lease_revision)` (`export_lifecycle::mutation_gate`, theorem W): a stale holder can
    /// neither delete a volume nor flip it read-write. A purge first CLAIMS the volume: it stamps the Purging record `(u64::MAX, u64::MAX)` with a
    /// conditional PUT (If-Match on the ETag it read, or create-if-absent), so no attach is granted after the claim and a seize that moved the
    /// record between the read and the claim makes it fail; the purge then re-reads and is refused (a newer token) or claims again
    /// (`thm_no_attach_after_a_purge_claim`, `lemma_a_failed_claim_rereads_and_is_enabled_or_refused`).
    async fn admit_mutation(
        &self,
        op: glidefs_kernels::export_lifecycle::Mutation,
        name: &str,
        generation: u64,
        lease_revision: u64,
    ) -> Result<(), RouterError> {
        self.admit_mutation_in(op, name, generation, lease_revision, None, None, None, None).await.map(|_| ())
    }

    /// [`Self::admit_mutation`] against an explicit store, and, with `only`, only for the head it names (else `Fenced`): an unsaved create's own
    /// manifest, so a purge never takes a manifest it did not write, or the one an owed purge was to delete, so a replay never takes a volume
    /// attached since. The nonce is checked on the manifest the claim's If-Match PUT replaces. Returns that nonce (`None`: no manifest was read).
    #[allow(clippy::too_many_arguments)]
    async fn admit_mutation_in(
        &self,
        op: glidefs_kernels::export_lifecycle::Mutation,
        name: &str,
        generation: u64,
        lease_revision: u64,
        store: Option<Arc<ContentStore>>,
        only: Option<Only>,
        expect: Option<(u64, u128)>,
        retire: Option<crate::head::Retire>,
    ) -> Result<Option<u128>, RouterError> {
        use glidefs_kernels::export_lifecycle::{Gate, LifeOp, Mutation, lifecycle_gate};
        let op_name = if op == Mutation::Purge { "purge" } else { "promote" };
        let life_op = if op == Mutation::Purge { LifeOp::Purge } else { LifeOp::Promote };
        // The bound is the kernel's (`attempts::Site::AdmitClaim`).
        let mut claims_lost = 0u32;
        loop {
            let held = self.read_holder_in(name, store.clone()).await;
            let found = held.manifest.as_ref().map(|m| m.writer);
            // A conditional purge (`expect_ver`, the caller's earlier read): the head must be at that version, and the claim is on this one read,
            // never decided again on a newer head. A mismatch writes nothing.
            if let Some((v, i)) = expect
                && !cfg!(feature = "mut_purge_ignores_expect")
                && !matches!(held.stored, glidefs_kernels::export_lifecycle::Stored::Unreadable)
                && held.read.as_ref().map(|r| (r.head().ver, r.head().inc)) != Some((v, i))
            {
                return Err(RouterError::ExpectMismatch(name.to_string()));
            }
            // A head of another incarnation than the purge asks for is not claimed: the plan reads it and ends `AnothersHead`. No nonce is
            // returned, so a failure from here books nothing a replay could delete it by.
            if op == Mutation::Purge {
                let asked = self.purge_incs.lock().get(name).copied();
                if !glidefs_kernels::purge_plan::purge_reaches(held.read.as_ref().map(|r| r.head().inc), asked) {
                    return Ok(None);
                }
            }
            // A conditional purge of a head a crashed purge left `Purging` at the expected `{ver, inc}`: that read is the claim (no `claim_at`, no re-read).
            if expect.is_some()
                && let (Some(read), Some(cs)) = (&held.read, &held.cs)
                && read.head().life == crate::head::HeadLife::Purging
                && let Some(claim) = cs.heads()?.resume_claim(name, read.head().inc, Some(read)).await.map_err(|e| RouterError::Manifest(format!("head store: {e}")))?
            {
                self.purge_claims.lock().insert(name.to_string(), claim);
                return Ok(found);
            }
            // An unreadable holder is not "not ours": it falls to the gate, which answers `Unavailable` (a retry).
            if let Some(Only::Writer(w)) = only
                && !cfg!(feature = "mut_unwind_ignores_identity")
                && !matches!(held.stored, glidefs_kernels::export_lifecycle::Stored::Unreadable)
                && !matches!(&held.manifest, Some(m) if m.writer == w)
            {
                return Err(RouterError::Fenced { name: name.to_string(), op: "unwind-identity", generation, lease_revision });
            }
            if let Some(Only::Owed(w)) = only
                && !matches!(held.stored, glidefs_kernels::export_lifecycle::Stored::Unreadable)
            {
                use glidefs_kernels::object_owner::{OwedHead, owed_purge_runs};
                let head = match &held.read {
                    None => OwedHead::Absent,
                    Some(r) if r.head().life == crate::head::HeadLife::Purging => OwedHead::Claimed,
                    Some(_) => OwedHead::Standing { recorded_writer: found == Some(w) },
                };
                if !owed_purge_runs(head) {
                    return Err(RouterError::Fenced { name: name.to_string(), op: "owed-identity", generation, lease_revision });
                }
            }
            let (resizing, mine) = self.resize_state(name);
            match lifecycle_gate(life_op, resizing, mine, held.stored, generation, lease_revision) {
                Gate::Resizing => return Err(RouterError::Resizing(name.to_string())),
                Gate::Admit | Gate::Resume => return Ok(found),
                Gate::Stale => return Err(RouterError::Fenced { name: name.to_string(), op: op_name, generation, lease_revision }),
                Gate::Unavailable => return Err(RouterError::HolderUnreadable { name: name.to_string(), op: op_name }),
                Gate::Claim => {
                    // No store to stamp (no definition names one): nothing is held, nothing to claim.
                    let Some(cs) = held.cs else { return Ok(found) };
                    // The claim is `W-claim` on the head (`Purging`, token MAX): no attach is granted after it, and a writer that read the head
                    // before it fails its commit. A head that is not `Live` (a create that never went live) has nothing to claim: the purge
                    // deletes it clean. An absent head has nothing to stamp.
                    let heads = cs.heads()?;
                    let Some(read) = held.read else { return Ok(found) };
                    // A head with nothing to clean (`purge_plan`'s fast path: `cut_hw == 0`, not indexed): the purge deletes on THIS read
                    // (`delete_clean_at`, conditional on its version), so none is claimed. A never-`Live` head is deleted the same way.
                    if read.head().cut_hw == 0 && !read.head().indexed && matches!(read.head().life, crate::head::HeadLife::Live | crate::head::HeadLife::Creating) && !cfg!(feature = "mut_fast_path_claims") {
                        self.purge_clean_reads.lock().insert(name.to_string(), (read, expect.is_some()));
                        return Ok(found);
                    }
                    match heads.claim_for(name, read, retire).await {
                        Ok(claim) => {
                            self.purge_claims.lock().insert(name.to_string(), claim);
                            return Ok(found);
                        }
                        Err(crate::head::Error::NotFound) | Err(crate::head::Error::Refused(_)) => return Ok(found),
                        // The head moved under the claim: re-read and decide again.
                        Err(crate::head::Error::Raced) => {
                            if expect.is_some() && !cfg!(feature = "mut_purge_ignores_expect") {
                                return Err(RouterError::ExpectMismatch(name.to_string()));
                            }
                            claims_lost += 1;
                            if next_try(Site::AdmitClaim, claims_lost, true) == Next::GiveUp {
                                return Err(RouterError::HolderUnreadable { name: name.to_string(), op: op_name });
                            }
                            continue;
                        }
                        Err(e) => return Err(RouterError::ContentStore(e.into())),
                    }
                }
            }
        }
    }

    /// Promote a readonly export to read-write, for a caller whose token `(generation, lease_revision)` is at or above the store's.
    pub async fn promote_export(&self, name: &str, generation: u64, lease_revision: u64) -> Result<(), RouterError> {
        validate_export_name(name)?;
        if !self.exports.contains_key(name) {
            return Err(RouterError::ExportNotFound(name.to_string()));
        }
        self.admit_mutation(glidefs_kernels::export_lifecycle::Mutation::Promote, name, generation, lease_revision).await?;
        // The record first: a restart after the answer opens it read-write.
        let held = self.exports.get(name).map(|e| (e.value().pool.clone(), e.value().inc, e.value().readonly));
        if let Some((pool, inc, true)) = held {
            self.write_local_record(name, &DirRecord { pool, inc: Some(inc), readonly: false }).await?;
        }
        let mut entry = self
            .exports
            .get_mut(name)
            .ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
        let state = entry.value_mut();

        if !state.readonly {
            info!("Export '{}' is already read-write", name);
            return Ok(());
        }

        state.readonly = false;
        state.handler.set_readonly(false);
        info!("Export '{}' promoted to read-write", name);
        Ok(())
    }

    /// Switch a served export between background upload and drain-only while it runs. **Idempotent.**
    ///
    /// The mode is written to the head's definition first (the `W-resize` compare-and-swap, which every later open reads), then the
    /// live threshold changes. A failure of the write leaves the live mode as it was; a write that landed but could not be confirmed
    /// (no answer, and the read after it failed) leaves the head ahead of the live mode until the request is repeated.
    ///
    /// Holds the name as a resize does (`export_lifecycle::lifecycle_gate`): resize, attach, detach, purge, promote and another switch
    /// are refused `Resizing` meanwhile, and a handoff waits for it.
    pub async fn set_flush_mode(self: &Arc<Self>, name: &str, mode: FlushMode) -> Result<(), RouterError> {
        self.set_flush_mode_at(name, mode, None, None).await
    }

    pub(crate) async fn set_flush_mode_at(self: &Arc<Self>, name: &str, mode: FlushMode, generation: Option<u64>, record: Option<(String, u128)>) -> Result<(), RouterError> {
        validate_export_name(name)?;
        let _set = self.export_set_changing().await;
        let _claim = self.claim_for_resize(name)?;
        // The route checked before it held the name. Bind a delayed switch to the same incarnation here.
        if let Some(expected) = record && self.served_record(name)? != expected {
            return Err(RouterError::StaleRecord { name: name.to_owned(), now: None });
        }
        let served = self.exports.get(name).map(|e| (Arc::clone(&e.value().cache), Arc::clone(&e.value().handler)));
        let Some((cache, handler)) = served else {
            use glidefs_kernels::detach_handoff::Loc;
            return Err(match self.loc_of(name) {
                Loc::Closing | Loc::Stranded => RouterError::Detaching(name.to_string()),
                _ => RouterError::ExportNotFound(name.to_string()),
            });
        };
        let (g, l) = cache.held_token();
        let token = crate::block::fence::compose_token(g, l);
        let handle = cache.head_handle().ok_or_else(|| RouterError::Fenced { name: name.to_string(), op: "flush-mode", generation: g, lease_revision: l })?;
        let store = |e: crate::head::Error| RouterError::ContentStore(e.into());
        // Also for a repeat that writes nothing: a writer that was fenced out or purged is never told the mode is set.
        handle.holds(token).await.map_err(store)?;
        let def = handle.set_mode(token, mode, generation).await.map_err(store)?.ok_or(RouterError::StaleFlush)?;
        let config: ExportConfig = serde_json::from_slice(&def)?;
        handler.set_flush_threshold(config.flush_threshold_or(self.default_flush_threshold));
        info!(export = %name, mode = mode.as_str(), "flush mode set");
        Ok(())
    }

    /// Whether a lifecycle operation on `name` may run now: refused while a resize holds the name unless this task is that resize
    /// (`export_lifecycle::lifecycle_gate`, theorem N4: one decision per name).
    fn admit_lifecycle(&self, name: &str, op: glidefs_kernels::export_lifecycle::LifeOp) -> Result<(), RouterError> {
        use glidefs_kernels::export_lifecycle::{Gate, Stored, lifecycle_gate};
        use glidefs_kernels::export_lifecycle::LifeOp;
        let (resizing, mine) = self.resize_state(name);
        match lifecycle_gate(op, resizing, mine, Stored::Unfenced, 0, 0) {
            Gate::Resizing => return Err(RouterError::Resizing(name.to_string())),
            _ => {}
        }
        // A create or attach is never admitted over a cache that is not closed (`detach_handoff::entry`).
        if matches!(op, LifeOp::Create | LifeOp::Attach) {
            let loc = self.loc_of(name);
            if glidefs_kernels::detach_handoff::entry(glidefs_kernels::detach_handoff::Op::Create, loc) == glidefs_kernels::detach_handoff::Act::Refuse {
                return Err(RouterError::Detaching(name.to_string()));
            }
        }
        Ok(())
    }

    /// Where the export named `name` lives (`detach_handoff::Loc`).
    pub(crate) fn loc_of(&self, name: &str) -> glidefs_kernels::detach_handoff::Loc {
        self.loc_in(&self.detaching.lock(), name)
    }

    /// [`Self::loc_of`] for a caller that already holds the `detaching` lock (a claim reads and writes it as one step).
    fn loc_in(&self, held: &std::collections::HashMap<String, Detaching>, name: &str) -> glidefs_kernels::detach_handoff::Loc {
        use glidefs_kernels::detach_handoff::Loc;
        match held.get(name) {
            Some(Detaching::Closing) => Loc::Closing,
            Some(Detaching::Stranded(_)) => Loc::Stranded,
            None if self.exports.contains_key(name) => Loc::Serving,
            None => Loc::Absent,
        }
    }

    fn closing_mark(&self, name: &str) -> ClosingMark {
        ClosingMark { detaching: Arc::clone(&self.detaching), name: name.to_string(), strand: None }
    }

    /// Claim the export for a detach or a purge, atomically with the decision (`detach_handoff::entry`): the name is `Closing` from here until the
    /// teardown task records its outcome, so no other request sees it absent in between.
    fn claim_export(&self, op: glidefs_kernels::detach_handoff::Op, name: &str) -> Claim {
        self.claim_in(&mut self.detaching.lock(), op, name)
    }

    /// Hold `name` for a purge before anything is asked or changed, or refuse it (`detach_handoff::claim_action`).
    fn hold_for_purge(&self, name: &str) -> Result<PurgeHold, RouterError> {
        use glidefs_kernels::detach_handoff::{Act, Op, claim_action};
        let mut held = self.detaching.lock();
        let loc = self.loc_in(&held, name);
        let in_use = matches!(held.get(name), Some(Detaching::Stranded(s)) if Arc::strong_count(&s.cache) > 1);
        if claim_action(Op::Purge, loc, in_use) == Act::Refuse {
            return Err(RouterError::Detaching(name.to_string()));
        }
        let before = held.insert(name.to_string(), Detaching::Closing);
        Ok(PurgeHold { detaching: Arc::clone(&self.detaching), name: name.to_string(), before, held: true })
    }

    /// [`Self::claim_export`] of a name a purge holds, as one step: nothing comes between the hold and the claim.
    fn claim_held(&self, mut purge: PurgeHold) -> Claim {
        let mut held = self.detaching.lock();
        purge.restore(&mut held);
        self.claim_in(&mut held, glidefs_kernels::detach_handoff::Op::Purge, &purge.name)
    }

    fn claim_in(&self, held: &mut std::collections::HashMap<String, Detaching>, op: glidefs_kernels::detach_handoff::Op, name: &str) -> Claim {
        use glidefs_kernels::detach_handoff::{Act, hold};
        let loc = self.loc_in(held, name);
        let in_use = matches!(held.get(name), Some(Detaching::Stranded(s)) if Arc::strong_count(&s.cache) > 1);
        let act = glidefs_kernels::detach_handoff::claim_action(op, loc, in_use);
        match act {
            Act::Done => Claim::Done,
            Act::Refuse => Claim::Refused,
            Act::Resume => match held.insert(name.to_string(), Detaching::Closing) {
                Some(Detaching::Stranded(s)) => Claim::Strand(s),
                _ => Claim::Done,
            },
            Act::DropStrand => {
                held.insert(name.to_string(), Detaching::Closing);
                // The mark is made first: a claim the kernel did not hold (never for a dropped strand) releases the name when it drops.
                let mark = self.closing_mark(name);
                Claim::Absent(hold(op, act, false).map(|h| (mark, h)))
            }
            Act::Drain | Act::Proceed => match self.exports.remove(name) {
                Some((_k, state)) => {
                    held.insert(name.to_string(), Detaching::Closing);
                    Claim::Live(Box::new(state), hold(op, act, true))
                }
                // A purge of a name nothing serves holds it for its whole sweep: a create of the name that starts meanwhile is refused
                // (`detach_handoff::entry`, `Loc::Closing`), so the purge cannot report done while the create goes live.
                None => match hold(op, act, false) {
                    Some(h) => {
                        held.insert(name.to_string(), Detaching::Closing);
                        Claim::Absent(Some((self.closing_mark(name), h)))
                    }
                    None => Claim::Absent(None),
                },
            },
        }
    }

    /// Claim `name` for a create, atomically with the decision (`detach_handoff::entry`, `Op::Create`): the name is `Closing` from here until the
    /// returned mark drops (the export is in the map, or the create failed), so a purge or detach of the name that starts meanwhile is refused
    /// (`Detaching`) instead of seeing it absent while the create has opened its cache files, and a second create of the name is refused too.
    fn claim_for_create(&self, name: &str) -> Result<Creating, RouterError> {
        use glidefs_kernels::detach_handoff::{Act, Loc, Op, claim_loc, entry};
        if cfg!(feature = "mut_create_unclaimed") {
            return Ok(Creating::Held(None));
        }
        let mut held = self.detaching.lock();
        let loc = self.loc_in(&held, name);
        match entry(Op::Create, loc) {
            Act::Proceed => match claim_loc(Op::Create, loc) {
                Loc::Closing => {
                    held.insert(name.to_string(), Detaching::Closing);
                    Ok(Creating::Held(Some(self.closing_mark(name))))
                }
                // A served export: the create path answers its idempotent Ok and builds nothing.
                Loc::Serving => Ok(Creating::Serving),
                _ => Ok(Creating::Held(None)),
            },
            _ => Err(RouterError::Detaching(name.to_string())),
        }
    }

    /// Whether a resize holds `name`, and whether this task is that resize.
    fn resize_state(&self, name: &str) -> (bool, bool) {
        (self.resizing.lock().contains(name), RESIZING.try_with(|n| n == name).unwrap_or(false))
    }

    /// Claim `name` for a resize, atomically with the check (`resize_claim::op_admits`, `Op::Claim`). The returned guard releases the claim
    /// when it drops, on every path out of the resize.
    fn claim_for_resize(&self, name: &str) -> Result<ResizeClaim<'_>, RouterError> {
        use glidefs_kernels::export_lifecycle::{Gate, LifeOp, Stored, lifecycle_gate};
        let mut claims = self.resizing.lock();
        if lifecycle_gate(LifeOp::Resize, claims.contains(name), false, Stored::Unfenced, 0, 0) == Gate::Resizing {
            return Err(RouterError::Resizing(name.to_string()));
        }
        claims.insert(name.to_string());
        Ok(ResizeClaim { router: self, name: name.to_string() })
    }

    /// Resize an export (grow only).
    ///
    /// This drains dirty blocks, then recreates the export with the new size.
    /// The cache files are preserved, so existing data is retained.
    ///
    /// **Grow only**: Shrinking is not supported and will return an error.
    /// **Idempotent**: If new_size_gb <= current size, returns Ok(()) without changes.
    ///
    /// Note: NBD client must reconnect to see the new size.
    pub async fn resize_export(self: &Arc<Self>, name: &str, new_size_gb: f64) -> Result<(), RouterError> {
        validate_export_name(name)?;
        // One lifecycle transition: the name is claimed from before the drain until the resize ends (success or failure), so no create,
        // attach, detach, purge or promote of it runs between the remove and the recreate (`export_lifecycle::lifecycle_gate`).
        let _claim = self.claim_for_resize(name)?;
        RESIZING.scope(name.to_string(), self.resize_export_claimed(name, new_size_gb)).await
    }

    async fn resize_export_claimed(self: &Arc<Self>, name: &str, new_size_gb: f64) -> Result<(), RouterError> {
        use glidefs_kernels::export_lifecycle::{Resize, resize_plan};
        validate_export_name(name)?;
        let (current_size, readonly, cache, content_store, volume_manifest, transport, compaction_cooldown, ublk_queues) = {
            let entry = self.exports.get(name).ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
            let s = entry.value();
            (
                s.handler.device_size(),
                s.readonly,
                Arc::clone(&s.cache),
                Arc::clone(&s.content_store),
                Arc::clone(&s.volume_manifest),
                s.transport.clone(),
                s.compaction_cooldown,
                s.ublk_queues,
            )
        };

        // A resize is the holder's own operation: it runs under the token the export holds, decided against the head as it is now, before
        // anything changes (`export_lifecycle::resize_plan`, theorem R).
        let (g, l) = cache.held_token();
        let fenced = || RouterError::Fenced { name: name.to_string(), op: "resize", generation: g, lease_revision: l };
        let gone = || RouterError::ContentStore(crate::head::Error::Gone.into());
        let handle = cache.head_handle().ok_or_else(fenced)?;
        let read = handle.read_stored().await.map_err(|e| RouterError::ContentStore(e.into()))?.ok_or_else(gone)?;
        if read.head().inc != handle.current().await.0.inc {
            return Err(gone());
        }
        // The definition is the head's (T4.1): only the size and what the export runs with now change.
        let mut config: ExportConfig = serde_json::from_slice(&read.body.def)?;
        config.size_gb = new_size_gb;
        config.block_size = Some(cache.block_size());
        config.transport = Some(transport);
        config.compaction_cooldown = (compaction_cooldown != 0).then_some(compaction_cooldown);
        config.ublk_queues = ublk_queues;
        let new_size_bytes = config.size_bytes();
        // The size the volume has: a grow whose close failed recorded more than the device shows.
        let recorded = volume_manifest.read().size;

        let token = match resize_plan(read.head().tok, crate::block::fence::compose_token(g, l), current_size, recorded, new_size_bytes) {
            Resize::Fenced => return Err(fenced()),
            Resize::Shrink => {
                return Err(RouterError::CannotShrink { name: name.to_string(), current_gb: current_size.max(recorded) as f64 / 1_073_741_824.0, requested_gb: new_size_gb });
            }
            Resize::Noop => return Ok(()),
            Resize::Grow { token } => token,
        };
        info!(export = %name, from_bytes = current_size, to_bytes = new_size_bytes, "resizing export");

        // The size is durable on the head first, while the export is still served: a failure here leaves it served as it was, and from here on
        // every open of the volume (the one below, a re-PUT, a restart) takes the new size. The manifest's size is the one an open enforces; the
        // definition names it.
        {
            let _flush = cache.flush_lock().lock().await;
            cache.publish_change(&content_store, &volume_manifest, |vm| vm.size = new_size_bytes).await?;
            self.resize_step(1).await;
            handle.resize(token, def_bytes(&config)).await.map_err(|e| RouterError::ContentStore(e.into()))?;
        }

        // Open it again at that size, as a restart does (`close_for_reopen`): the local cache files and the token stay. From here the node may
        // hold no export of the name, so its device-map entry is kept first (a restart in between finds it), and a failure withholds it: the
        // retry pass opens it again with no request.
        self.resize_step(2).await;
        drop((cache, content_store, volume_manifest, handle));
        let had_device = self.keep_device(name).await?;
        let reopened = match self.close_for_reopen(name).await {
            Ok(()) => {
                self.resize_step(3).await;
                match self.reopen_export(config.clone(), readonly).await {
                    Ok(()) => {
                        self.await_restamps(Some(name)).await;
                        if had_device { self.restore_device(name).await } else { Ok(()) }
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        };
        if let Err(e) = reopened {
            // Still served with its device (a close that was refused): nothing is owed.
            if self.exports.contains_key(name) && (!had_device || self.has_device(name).await) {
                return Err(e);
            }
            error!(export = %name, error = %e, "a grow is recorded on the head and the export could not be opened again: withheld, and retried");
            let message = format!("the grow of '{name}' is recorded and the export is not served yet: {e}");
            self.withhold_reopen(config, readonly, message.clone());
            return Err(RouterError::Withheld(message));
        }
        info!("Export '{}' resized to {}GB", name, new_size_gb);
        Ok(())
    }

    /// Stop the next resize at `step`: 1 the size is committed and the definition is not, 2 the head is recorded and the export still served,
    /// 3 the export is detached and not yet open again.
    #[cfg(test)]
    pub(crate) fn hold_resize_at(&self, step: u8) -> Arc<LifecycleGate> {
        let gate = Arc::new(LifecycleGate::default());
        *self.resize_gate.lock() = Some((step, Arc::clone(&gate)));
        gate
    }

    #[cfg(test)]
    async fn resize_step(&self, step: u8) {
        let gate = self.resize_gate.lock().take_if(|(at, _)| *at == step);
        if let Some((_, g)) = gate {
            g.reached.notify_one();
            g.release.notified().await;
        }
    }

    #[cfg(not(test))]
    #[inline(always)]
    async fn resize_step(&self, _step: u8) {}

    /// Close `name` for `resize_export` to open again: a restart of one export. The device goes, the flush cycle that runs ends, the handler
    /// closes and the cache is closed with everything on disk. Nothing is drained, so a guest that writes all the while, or a store that is down,
    /// does not hold it up, and the head keeps this writer's mark: the blocks still dirty are replayed by the open.
    async fn close_for_reopen(&self, name: &str) -> Result<(), RouterError> {
        use glidefs_kernels::detach_handoff::Op;
        use glidefs_kernels::export_lifecycle::{Reopen, reopen_close};
        self.admit_lifecycle(name, glidefs_kernels::export_lifecycle::LifeOp::Detach)?;
        // A cache known to be unable to save its block map is detached from the start: the drain runs while the export is served, and one that
        // cannot finish leaves it so. A sync that fails later is caught where the cache would be consumed (`close_export`).
        if self.exports.get(name).is_some_and(|e| reopen_close(e.value().cache.local_sync_failed(), true) == Reopen::Keep) {
            return self.remove_export(name, None).await.map(|_| ());
        }
        #[cfg(target_os = "linux")]
        {
            let transport = self.exports.get(name).map(|e| e.value().transport.clone());
            // The export leaves the map only once its device is gone (`device_teardown::leaves_after_device`): a failure leaves it served.
            if let Some(transport) = transport {
                self.remove_device(name, &transport).await?;
            }
        }
        let Claim::Live(state, _) = self.claim_export(Op::Detach, name) else { return Err(RouterError::Detaching(name.to_string())) };
        let mark = self.closing_mark(name);
        let task_name = name.to_string();
        let (owed, _) = tokio::spawn(async move { mark.finish(Self::teardown_export(&task_name, *state, CloseFor::Reopen, false, false, true).await) })
            .await
            .map_err(|e| RouterError::Io(std::io::Error::other(format!("teardown of '{name}' did not finish: {e}"))))?;
        if !crate::block::detach::detach_reported(owed) {
            // A cache that was kept is finished as a detach: drained, then its files removed. A failure keeps it, and the request repeated
            // finishes it.
            if self.loc_of(name) == glidefs_kernels::detach_handoff::Loc::Stranded {
                return self.remove_export(name, None).await.map(|_| ());
            }
            return Err(RouterError::DrainIncomplete { name: name.to_string(), remaining: owed, iterations: 0 });
        }
        Ok(())
    }

    /// Finish the close a withheld export's grow left owed, so a PUT of the name can open the volume again. Nothing to do for any other name.
    pub async fn finish_resize_detach(&self, name: &str) -> Result<(), RouterError> {
        if !self.withheld.contains_key(name) || self.loc_of(name) != glidefs_kernels::detach_handoff::Loc::Stranded {
            return Ok(());
        }
        self.remove_export(name, None).await.map(|_| ())
    }

    /// Whether a resize holds `name` now.
    pub fn is_resizing(&self, name: &str) -> bool {
        self.resizing.lock().contains(name)
    }

    /// Tear down in-memory state for an export whose `save_export` failed
    /// after `create_export` succeeded. Without this, the `create_export`
    /// idempotency check makes every retry a no-op success while
    /// `export.json` never lands in S3 — the export silently disappears
    /// on next daemon restart. `skip_drain=true`: no S3 manifest to stay
    /// consistent with, and the orchestrator already saw 503.
    pub async fn cleanup_failed_create(&self, hold: &AttachHold, transport: &str) {
        let name = hold.name();
        let Some((_k, state)) = self.exports.remove(name) else {
            return;
        };

        #[cfg(target_os = "linux")]
        {
            state.handler.end_store_waits(true);
            if let Err(e) = self.remove_device(name, transport).await {
                // The export is already out of the map and cannot be put back: a device that stays is counted and logged at ERROR (a ublk
                // device that failed to unregister is retried by its background teardown until DEL_DEV).
                self.fail_cleanup(name, &format!("remove_device: {e}"));
            }
        }
        let _ = transport;

        // `create_export` may have just replayed a WAL of acked, unflushed writes into this cache, and the teardown below skips the drain: a cache
        // that owes the store a block keeps its files (`export_lifecycle::unwind_removes_local_files`, theorem D). The write gate is closed first,
        // so what is read here cannot change (a device that failed to go away still delivers writes).
        state.handler.close();
        let ended = end_writes(&state.handler.write_gate(), &state.cache).await;
        let (dirty, syncing) = (state.cache.dirty_block_count(), state.cache.syncing_block_count());
        let drained = glidefs_kernels::export_lifecycle::unwind_removes_local_files(dirty, syncing);
        // The head stays (this is a retry's to find) and may hold this writer's mark, whose id lives in the local files: the clear is attempted
        // first (`cache_loss::clear_go_failed_create`), then the head is read, and the files go only if it is known not to carry this directory's
        // mark (`cache_loss::may_remove_failed_create`). A clear's answer proves nothing: with no head handle, or with a handle older than a
        // seize that landed and was never installed, it clears nothing.
        let mut removes = false;
        if drained {
            let fenced_out = state.cache.is_fenced();
            let ahead = state.cache.manifest_ahead(&state.volume_manifest);
            if let Some(go) = ended.as_ref().and_then(|e| glidefs_kernels::cache_loss::clear_go_failed_create(e, drained, fenced_out, ahead))
                && let Err(e) = state.cache.clear_writer_mark(go).await
            {
                self.fail_cleanup(name, &format!("clearing the writer mark: {e}"));
            }
            let head = match state.content_store.heads() {
                Ok(heads) => heads.read_raw(name).await.map(|r| r.map(|r| *r.head())).map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            let local = state.cache.local_attach_id().map_err(|e| e.to_string());
            removes = glidefs_kernels::cache_loss::may_remove_failed_create(drained, fenced_out, ahead, head.as_ref().ok().copied().flatten(), state.inc, local.as_ref().ok().copied());
            if !removes {
                let why = match (head, local) {
                    (Err(e), _) => format!("the head could not be read ({e})"),
                    (_, Err(e)) => format!("the directory's attach id could not be read ({e})"),
                    _ if ahead && !fenced_out => "the manifest is ahead of the store".to_string(),
                    (Ok(None), _) => "the head is absent".to_string(),
                    _ => "the head still holds this directory's writer mark".to_string(),
                };
                self.fail_cleanup(name, &format!("{why}: the local files stay for the retry"));
            }
        }

        let retain = false;
        let torn = Self::teardown_export(name, state, CloseFor::Discard, true, false, retain).await;
        if torn.owed > 0 {
            self.fail_cleanup(name, &format!("the teardown owes {} blocks", torn.owed));
        }

        if removes {
            self.remove_local_files_counted(name);
            info!(export = %name, "cleanup_failed_create: in-memory state and local files cleared");
        } else {
            warn!(export = %name, dirty, syncing, "cleanup_failed_create: local files kept; a retry replays them");
        }
    }

    /// Begin an attempt to create a NEW volume (no definition before it). In memory only: no store round trip on the create's path. What the
    /// attempt wrote is deleted by its own unwind ([`Self::unwind_failed_create`]); an unwind that fails, or a process that dies first, leaves
    /// a manifest with no definition, which the purge instd sends for a failed create deletes (`purge_absent_export`).
    pub fn begin_unsaved(&self, name: &str, pool: &str, generation: u64, lease_revision: u64) -> UnsavedAttempt {
        let nonce = rand::random::<u128>().max(1);
        UnsavedAttempt { intent: UnsavedIntent { name: name.to_string(), pool: pool.to_string(), generation, lease_revision, nonce }, wrote: Default::default() }
    }

    /// Stamp the attempt's nonce on the export's in-memory manifest, so every manifest the attempt PUTs from here (the seize, a flush) carries it.
    /// The unwind deletes a manifest only when it carries this nonce.
    pub fn stamp_writer(&self, name: &str, attempt: &UnsavedAttempt) {
        if let Some(e) = self.exports.get(name) {
            e.value().volume_manifest.write().writer = attempt.intent.nonce;
        }
    }

    /// Unwind a failed attach, and delete the head when the attach's own create wrote it.
    ///
    /// The decision is `attach_kernel::unwind_purge`: delete only a head this attempt's create-only write made (`head::Wrote`; a create that
    /// adopted one deletes nothing), whose purge was claimed (`admit_mutation_in`: the token admitted AND the manifest carries this attempt's
    /// nonce, claimed by an If-Match PUT, so no attach is granted after it). A purge that fails or cannot read a fact is counted and returned; the
    /// head then stays owed, and for the purge instd sends (`purge_absent_export`).
    ///
    /// **Idempotent**: an export that is gone and a manifest already deleted are `Ok`.
    pub async fn unwind_failed_create(&self, hold: &AttachHold, transport: &str, attempt: Option<&UnsavedAttempt>) -> Result<(), RouterError> {
        use glidefs_kernels::object_owner::Owed;
        self.cleanup_failed_create(hold, transport).await;
        match attempt {
            Some(a) => {
                let settled = self.decide_unsaved(&a.intent, a.wrote.get().is_some()).await;
                self.book(Self::unwind_cleanup(&a.intent), if settled.is_err() { Owed::Failed } else { Owed::Settled });
                if settled.is_ok() && a.wrote.get().is_some() {
                    self.drop_files_of_a_deleted_create(&a.intent).await;
                }
                settled
            }
            None => Ok(()),
        }
    }

    /// The files a failed create left for a retry (`cleanup_failed_create` ran while its head still stood) go once the head is deleted: the caller may
    /// never retry the name, and nothing else would remove them. Decided as a create of a name with no head decides (`cache_loss::may_make_head`):
    /// only with the head read absent and nothing owed. Anything else keeps them. The caller holds the name.
    async fn drop_files_of_a_deleted_create(&self, i: &UnsavedIntent) {
        if !matches!(self.local_pool(&i.name), Ok(Some(p)) if p == i.pool) {
            return;
        }
        let absent = match self.unsaved_store(&i.pool).heads() {
            Ok(heads) => matches!(heads.read_raw(&i.name).await, Ok(None)),
            Err(_) => false,
        };
        let owed = WriteCache::<crate::block::state::Initializing>::owed_blocks(&self.cache_dir, &i.name).ok();
        if absent && glidefs_kernels::cache_loss::may_make_head(true, false, true, owed) {
            self.remove_local_files_counted(&i.name);
            info!(export = %i.name, "the failed create's head is deleted: its local files are removed");
        }
    }

    fn unwind_cleanup(i: &UnsavedIntent) -> crate::block::owed::Cleanup {
        crate::block::owed::Cleanup { name: i.name.clone(), kind: CleanupKind::Unwind, pool: i.pool.clone(), generation: i.generation, lease_revision: i.lease_revision, nonce: i.nonce }
    }

    fn new_entry(cleanup: crate::block::owed::Cleanup) -> crate::block::owed::Entry {
        let now = Instant::now();
        crate::block::owed::Entry { cleanup, wait_ms: glidefs_kernels::object_owner::OWED_BACKOFF_START_MS, next_at: now, since: now, attempts: 0 }
    }

    /// Book a cleanup by what its attempt found (`step`: `Failed` when it errored): `object_owner::owed_fate` decides whether it is owed. An owed
    /// cleanup is kept in memory and in the journal under its own identity (`Cleanup::key`), so a purge of one generation and an unwind of a
    /// later attempt of the same name are both owed. A journal write that fails is counted and logged: the entry is still owed in this process.
    fn book(&self, c: crate::block::owed::Cleanup, step: glidefs_kernels::object_owner::Owed) {
        use glidefs_kernels::object_owner::{OwedFate, owed_fate};
        let fate = owed_fate(step);
        if fate != OwedFate::Keep || self.owed.lock().contains_key(&c.key()) {
            return;
        }
        if let Err(e) = self.owed_journal.record(&c, fate) {
            self.owed_journal_failures.fetch_add(1, Ordering::Relaxed);
            error!(export = %c.name, error = %e, "could not journal an owed cleanup: it is owed in memory only, a restart would lose it");
        }
        warn!(export = %c.name, kind = ?c.kind, "a cleanup the store would not take is owed: the sweep retries it until it lands");
        self.owed.lock().insert(c.key(), Self::new_entry(c));
    }

    /// Take an obligation off the books by the kernel's verdict (`Retire`: it finished, or its name is live). Idempotent.
    fn retire_owed(&self, c: &crate::block::owed::Cleanup, fate: glidefs_kernels::object_owner::OwedFate) {
        if fate != glidefs_kernels::object_owner::OwedFate::Retire {
            return;
        }
        self.owed.lock().remove(&c.key());
        if let Err(e) = self.owed_journal.retire(c, fate) {
            self.owed_journal_failures.fetch_add(1, Ordering::Relaxed);
            error!(export = %c.name, error = %e, "could not remove a settled owed-cleanup entry: a restart replays it (idempotent)");
        }
    }

    /// One pass over the owed cleanups: each entry whose wait has elapsed and whose name is not live in this process is replayed
    /// (`owed_attempts`), and leaves the books when it finished or its name is live (`owed_fate`); a failure keeps it, and doubles its wait
    /// (`owed_backoff`, at most 5 minutes, with jitter) so a persistent 503 is not fed. A replay is the operation that failed, so it is as
    /// idempotent as it: the unwind re-reads the definition and claims the manifest by its nonce, the purge is admitted by its token.
    pub async fn settle_owed(&self) {
        use glidefs_kernels::object_owner::{Owed, OwedFate, owed_attempts, owed_backoff, owed_fate};
        let now = Instant::now();
        let due: Vec<crate::block::owed::Cleanup> = self.owed.lock().values().filter(|e| e.next_at <= now).map(|e| e.cleanup.clone()).collect();
        for c in due {
            // A replay runs under the name's attach hold, as a DELETE does, so no attach installs or adopts what it is deleting; a name an attach
            // holds waits for a later pass. An entry ended since it was listed (`take_over_owed_head`) is not replayed.
            let Some(_hold) = self.hold_attach(&c.name) else { continue };
            if !self.owed.lock().contains_key(&c.key()) {
                continue;
            }
            let live = self.exports.contains_key(&c.name);
            let step = if !owed_attempts(live) {
                Owed::Live
            } else {
                self.owed_attempts.fetch_add(1, Ordering::Relaxed);
                let done = match c.kind {
                    CleanupKind::Unwind => self.decide_unsaved(&UnsavedIntent {
                        name: c.name.clone(), pool: c.pool.clone(), generation: c.generation, lease_revision: c.lease_revision, nonce: c.nonce
                    }, true).await,
                    CleanupKind::Purge | CleanupKind::Retire => {
                        let through = (c.kind == CleanupKind::Retire).then(|| crate::head::Retire(crate::block::fence::compose_token(c.generation, c.lease_revision)));
                        self.purge_as(&c.name, &c.pool, c.generation, c.lease_revision, None, None, Some(c.nonce), through).await.map(|_| ())
                    }
                };
                match done {
                    Ok(()) => Owed::Settled,
                    // A newer holder owns the name, or somebody attached it since: its purge is not ours to finish.
                    Err(RouterError::Fenced { .. }) => Owed::Settled,
                    Err(e) => {
                        warn!(export = %c.name, error = %e, "an owed cleanup is still not done");
                        Owed::Failed
                    }
                }
            };
            let fate = owed_fate(step);
            if fate == OwedFate::Retire {
                self.retire_owed(&c, fate);
            } else if let Some(e) = self.owed.lock().get_mut(&c.key()) {
                e.attempts += 1;
                e.wait_ms = owed_backoff(e.wait_ms);
                let jitter = rand::random::<u64>() % (e.wait_ms / 4 + 1);
                e.next_at = Instant::now() + Duration::from_millis(e.wait_ms - jitter);
            }
        }
    }

    fn owed_for(&self, name: &str) -> Vec<crate::block::owed::Cleanup> {
        self.owed.lock().values().filter(|e| e.cleanup.name == name).map(|e| e.cleanup.clone()).collect()
    }

    /// Whether a failed create or purge of `name` is still owed: each would delete the volume's head.
    pub(crate) fn owes_delete(&self, name: &str) -> bool {
        !self.owed_for(name).is_empty()
    }

    /// Make the head of the attached export `name` one that no owed cleanup of the name can delete, then end those cleanups
    /// (`object_owner::owed_fate`, the live verdict). A replay deletes only a head whose manifest carries the writer nonce it recorded, so the manifest is
    /// committed under another: this attempt's (`stamp_writer`), or a new one for an attach that has none. An adoption may write nothing else
    /// (an equal token, holder and mark), and the journal entry may survive its removal; neither matters once this commit is acknowledged.
    pub(crate) async fn take_over_owed_head(&self, name: &str) -> Result<(), RouterError> {
        use glidefs_kernels::object_owner::{Owed, owed_fate};
        let owed = self.owed_for(name);
        let (cache, content_store, volume_manifest) = {
            let e = self.exports.get(name).ok_or_else(|| RouterError::ExportNotFound(name.to_string()))?;
            let s = e.value();
            (Arc::clone(&s.cache), Arc::clone(&s.content_store), Arc::clone(&s.volume_manifest))
        };
        {
            let _flush = cache.flush_lock().lock().await;
            cache
                .publish_change(&content_store, &volume_manifest, |vm| {
                    if owed.iter().any(|c| c.nonce == vm.writer) {
                        vm.writer = rand::random::<u128>().max(1);
                    }
                })
                .await?;
        }
        for c in owed {
            self.retire_owed(&c, owed_fate(Owed::Live));
        }
        Ok(())
    }

    /// The class of a failed purge's error, for the log and `glidefs_owed_purge_failures_total{kind}`.
    fn purge_error_kind(e: &RouterError) -> &'static str {
        use crate::block::content_store::ContentStoreError as C;
        match e {
            RouterError::ContentStore(C::ManifestRaced(_)) => "head_raced",
            RouterError::ContentStore(C::HeadStore(_)) => "head_store",
            RouterError::ContentStore(C::ManifestGone(_)) => "head_gone",
            RouterError::ContentStore(C::PreconditionFailed(_)) => "precondition",
            RouterError::ContentStore(C::ObjectStore(_)) => "content_object_store",
            RouterError::ContentStore(C::CircuitOpen) => "circuit_open",
            RouterError::ContentStore(_) => "content_store_other",
            RouterError::ObjectStore(_) => "object_store",
            _ => "io",
        }
    }

    /// Purge failures booked owed, by error kind (`glidefs_owed_purge_failures_total`).
    pub fn owed_purge_failures(&self) -> Vec<(&'static str, u64)> {
        let mut v: Vec<_> = self.owed_purge_kinds.lock().iter().map(|(k, n)| (*k, *n)).collect();
        v.sort_unstable();
        v
    }

    /// Cleanups still owed (`glidefs_owed_cleanups`).
    pub fn owed_cleanups(&self) -> usize {
        self.owed.lock().len()
    }

    /// Replays attempted (`glidefs_owed_attempts_total`).
    pub fn owed_attempts_total(&self) -> u64 {
        self.owed_attempts.load(Ordering::Relaxed)
    }

    /// Age in seconds of the oldest owed entry (`glidefs_owed_oldest_age_seconds`; 0 when nothing is owed): the alert's signal.
    pub fn owed_oldest_age_secs(&self) -> u64 {
        self.owed.lock().values().map(|e| e.since.elapsed().as_secs()).max().unwrap_or(0)
    }

    /// Journal writes and removals that failed (`glidefs_owed_journal_failures_total`).
    pub fn owed_journal_failures(&self) -> u64 {
        self.owed_journal_failures.load(Ordering::Relaxed)
    }

    fn unsaved_store(&self, pool: &str) -> Arc<ContentStore> {
        let base = format!("{}/exports/{}", self.db_path, pool);
        Arc::new(ContentStore::new(Arc::clone(&self.object_store), &base, self.store_cond_delete()).with_metastore(self.meta.clone()).with_circuit_breaker(Arc::clone(&self.s3_circuit_breaker)))
    }

    /// The decision for an unsaved create's store state: a create that did not write the head is done at once; else the purge is claimed with
    /// the attempt's identity, then [`Self::finish_unsaved`] applies the kernel's verdict.
    async fn decide_unsaved(&self, i: &UnsavedIntent, wrote: bool) -> Result<(), RouterError> {
        use glidefs_kernels::attach_kernel::{Know, Purge, unwind_purge};
        use glidefs_kernels::export_lifecycle::Mutation;
        // Kept whatever the holder says: nothing is claimed, so nothing of the head is touched.
        if unwind_purge(wrote, Know::Unknown) == Purge::Keep {
            return Ok(());
        }
        let cs = self.unsaved_store(&i.pool);
        // The head is the volume's only record (T4.1): there is no definition outside it that a concurrent save could have made, so the claim is
        // taken on the attempt's identity (the manifest's writer nonce) alone.
        let admitted = match self.admit_mutation_in(Mutation::Purge, &i.name, i.generation, i.lease_revision, Some(Arc::clone(&cs)), Some(Only::Writer(i.nonce)), None, None).await {
            Ok(_) => Know::Yes,
            Err(RouterError::Fenced { .. }) => Know::No,
            Err(_) => Know::Unknown,
        };
        self.finish_unsaved(i, &cs, wrote, admitted).await
    }

    /// Apply the kernel's verdict for an unsaved create's store state, and settle its intent. `Delete` runs `purge_s3_state` then removes the
    /// intent; `Keep` removes it; `Retry` (or a failed purge) leaves it and counts the failure.
    ///
    /// The one window left is between the definition re-read here and `delete_manifest` (object_store 0.12.5 has no conditional delete). It
    /// is closed by the claim made just before: the manifest read at the claim carried this attempt's nonce and was replaced by the Purging
    /// record with an If-Match PUT, and every writer of that key is conditional (`publish_mode`; nothing is a plain overwrite), so after the
    /// claim no attach is granted (`thm_no_attach_after_a_purge_claim`), no definition is saved by one, and the DELETE removes our own record.
    /// A writer that read the manifest before the claim fails its If-Match; one that seized first changed the nonce and the claim refused.
    async fn finish_unsaved(&self, i: &UnsavedIntent, cs: &ContentStore, wrote: bool, fence_claim: glidefs_kernels::attach_kernel::Know) -> Result<(), RouterError> {
        use glidefs_kernels::attach_kernel::{Purge, unwind_purge};
        match unwind_purge(wrote, fence_claim) {
            Purge::Delete => {
                if let Err(e) = self.purge_s3_state(&i.name, &i.pool, cs).await {
                    self.unsaved_failures.fetch_add(1, Ordering::Relaxed);
                    error!(export = %i.name, error = %e, "unwind of a failed create could not delete its store state; the purge of the name deletes it");
                    return Err(e);
                }
                Ok(())
            }
            Purge::Keep => Ok(()),
            Purge::Retry => {
                self.unsaved_failures.fetch_add(1, Ordering::Relaxed);
                warn!(export = %i.name, "unwind of a failed create could not read the holder; the head stays for the purge of the name");
                Err(RouterError::HolderUnreadable { name: i.name.clone(), op: "unwind" })
            }
        }
    }

    /// A step of a failed create's unwind did not finish and cannot be retried: counted and logged at ERROR, never only logged.
    fn fail_cleanup(&self, name: &str, what: &str) {
        self.cleanup_failures.fetch_add(1, Ordering::Relaxed);
        error!(export = %name, what = %what, "cleanup_failed_create left something behind");
    }

    /// Failed-create unwinds that left a device or an owed teardown (`glidefs_cleanup_failures_total`).
    pub fn cleanup_failures(&self) -> u64 {
        self.cleanup_failures.load(Ordering::Relaxed)
    }

    /// A ublk device of `name` could not be unregistered in time and went to the background teardown: remember its number so the retry of the
    /// removal does not find "nothing taken" and report it gone (`mut_ublk_forgets_failed_unregister`).
    #[cfg_attr(not(feature = "ublk"), allow(dead_code))]
    fn owe_ublk_teardown(&self, name: &str, dev_id: i32) {
        if cfg!(feature = "mut_ublk_forgets_failed_unregister") {
            return;
        }
        self.ublk_owed.lock().insert(name.to_string(), dev_id);
    }

    /// Whether a ublk device removal owed for `name` has settled: `Ok` with nothing owed, or once `released` says the kernel no longer has the
    /// device (the record is then dropped); `Err` while it is still there (the export stays, the caller retries).
    #[cfg_attr(not(feature = "ublk"), allow(dead_code))]
    fn ublk_teardown_settled(&self, name: &str, released: impl Fn(i32) -> bool) -> Result<(), RouterError> {
        let owed = self.ublk_owed.lock().get(name).copied();
        let Some(dev_id) = owed else { return Ok(()) };
        if released(dev_id) {
            self.ublk_owed.lock().remove(name);
            return Ok(());
        }
        Err(RouterError::Io(std::io::Error::other(format!("ublk device {dev_id} of '{name}' is still being torn down"))))
    }

    /// A pressure flush with a budget: one that outlives it is abandoned (the next poll of the capacity monitor runs it again), counted
    /// (`glidefs_pressure_flush_timeouts_total`) and logged. A timeout means the SSD stays full while the flush is stuck.
    pub async fn pressure_flush_within(&self, budget: std::time::Duration) -> bool {
        self.within_pressure_budget(budget, self.pressure_flush()).await
    }

    async fn within_pressure_budget(&self, budget: std::time::Duration, flush: impl std::future::Future<Output = ()>) -> bool {
        let Err(_elapsed) = tokio::time::timeout(budget, flush).await else {
            return true;
        };
        if !cfg!(feature = "mut_pressure_timeout_uncounted") {
            self.pressure_flush_timeouts.fetch_add(1, Ordering::Relaxed);
        }
        warn!(budget_secs = budget.as_secs(), "pressure flush timed out");
        false
    }

    /// Pressure flushes that timed out (`glidefs_pressure_flush_timeouts_total`).
    pub fn pressure_flush_timeouts(&self) -> u64 {
        self.pressure_flush_timeouts.load(Ordering::Relaxed)
    }

    /// A background bless failed: counted, and the client reads `failed` and why on its next poll ([`Self::bless_status`]).
    fn fail_bless(&self) {
        self.bless_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// Background OCI blesses that failed (`glidefs_bless_failures_total`).
    pub fn bless_failures(&self) -> u64 {
        self.bless_failures.load(Ordering::Relaxed)
    }

    /// Failed steps of an unsaved create's unwind (`glidefs_unsaved_unwind_failures_total`).
    pub fn unsaved_unwind_failures(&self) -> u64 {
        self.unsaved_failures.load(Ordering::Relaxed)
    }

    /// An attach was interrupted with no runtime to unwind it: counted, never silent; the purge of the name deletes what it wrote.
    /// A registered block device an interrupted attach left behind, with no runtime to remove it on (`glidefs_cleanup_failures_total`).
    pub fn count_device_left(&self, name: &str) {
        self.fail_cleanup(name, "the block device of an interrupted attach was left registered (no runtime to remove it on)");
    }

    pub fn count_skipped_unwind(&self, name: &str, attempt: Option<&UnsavedAttempt>) {
        self.unsaved_failures.fetch_add(1, Ordering::Relaxed);
        if let Some(a) = attempt.filter(|a| a.wrote.get().is_some()) {
            // Its unwind never ran: the cleanup is owed whole.
            self.book(Self::unwind_cleanup(&a.intent), glidefs_kernels::object_owner::Owed::Failed);
        }
    }

    /// Hold the export set steady for the life of the returned guard: every
    /// `PUT` / `DELETE` of an export waits (see [`Self::lifecycle`]). Waits for
    /// in-flight ones to finish, so the caller learns of a stuck one.
    pub(crate) async fn fence_export_set(
        &self,
        wait: Duration,
    ) -> Option<tokio::sync::OwnedRwLockWriteGuard<()>> {
        tokio::time::timeout(wait, Arc::clone(&self.lifecycle).write_owned())
            .await
            .ok()
    }

    /// Shared hold on the export set, taken by the API's create and remove.
    pub(crate) async fn export_set_changing(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.lifecycle.read().await
    }

    /// Test hook (T8.3): wait for `name`'s boot-prefetch / backfill task to finish, so its requests are all in the store's log before a request
    /// budget is read (the task is otherwise unawaited and lands in whichever op's window it happens to run in).
    #[cfg(test)]
    pub(crate) async fn settle_boot_prefetch(&self, name: &str) {
        let handle = self.exports.get_mut(name).and_then(|mut e| e.prefetch_handle.take());
        if let Some(h) = handle {
            h.await.expect("boot prefetch joined").expect("boot prefetch did not panic");
        }
    }

    /// Drop an export from this process without writing anything: no drain,
    /// no metadata save, no S3 call. For a handoff successor that warmed an
    /// export the predecessor has since removed; the predecessor already
    /// flushed or purged it, and anything written here would resurrect it.
    ///
    /// `purged`: the export's definition is gone from S3, so the successor's
    /// own warm-up may have recreated local files after the predecessor's
    /// purge removed them. Delete those too.
    ///
    /// **Idempotent**: an export that isn't here is a no-op.
    pub(crate) async fn forget_export(&self, name: &str, purged: bool) {
        let Some((_k, state)) = self.exports.remove(name) else {
            return;
        };
        let ExportState { flush_handle, prefetch_handle, flush_shutdown_tx, handler, cache, .. } = state;
        let _ = flush_shutdown_tx.send(true);
        if let Some(h) = prefetch_handle {
            h.abort();
            let _ = h.await;
        }
        flush_handle.abort();
        let _ = flush_handle.await;
        drop(handler);
        drop(cache);
        if purged {
            self.remove_local_files_counted(name);
        }
        info!(export = %name, purged, "export forgotten (handoff successor)");
    }

    /// Delete every local file an export owns: cache, flushing file, metadata,
    /// WAL and both WAL lockfiles. Only after the last owner drops
    /// may either lock inode be removed.
    ///
    /// Tries every file, then reports done only when none failed (`export_lifecycle::local_files_done`): a file left behind is returned as
    /// an error naming it, so a purge is not reported while a deleted volume's cache or WAL remains for the next create of the name to replay.
    /// Idempotent: a retry removes what is left.
    fn remove_local_files(&self, name: &str) -> Result<(), RouterError> {
        self.remove_local_data(name, None)?.finish()?;
        Ok(())
    }

    /// Exclude other processes and held caches from `name`'s local files, or say they are held.
    fn lock_local(&self, name: &str) -> Result<WalPurge, RouterError> {
        let wal_path = self.cache_dir.join(format!("{name}.wal"));
        WalPurge::acquire(wal_path.clone()).map_err(|error| {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                RouterError::Cache(CacheError::Locked(wal_path))
            } else {
                RouterError::Io(error)
            }
        })
    }

    /// An absent map entry does not imply the previous cache is gone.
    /// Before unlinking anything exclude other processes, other routers,
    /// and held references from a teardown that has timed out.
    fn remove_local_data(&self, name: &str, keep: Option<&std::path::Path>) -> Result<WalPurge, RouterError> {
        let guard = self.lock_local(name)?;
        let mut failed = 0u64;
        let mut first: Option<std::io::Error> = None;
        // Every candidate passes `local_files::own_file`: the export's own files by name, and the directory's entries that are its checkpoint
        // temporaries; another export's file, whose name merely begins with this one's, is not matched.
        let mut candidates: std::collections::BTreeSet<String> = LOCAL_FILE_EXTS.iter().map(|ext| format!("{name}.{ext}")).collect();
        // `{name}.meta.tmp.{id}` (`write_metadata`, one per checkpoint, left by a failed or crashed one): the id is a counter, so a name that
        // merely begins with `{name}.meta.tmp.` (another export's `{x}.cache`) has a dot after it and is not matched.
        match std::fs::read_dir(&self.cache_dir) {
            Ok(dir) => {
                for entry in dir {
                    match entry {
                        Ok(e) => {
                            candidates.insert(e.file_name().to_string_lossy().into_owned());
                        }
                        Err(e) => {
                            failed += 1;
                            first.get_or_insert(e);
                        }
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                failed += 1;
                first.get_or_insert(e);
            }
        }
        // The two WAL lockfiles are removed last, under the purge lock (`WalPurge::finish`), not here. The `.boot` record goes after every
        // other file, and only when they are all gone: it is what tells an open of the leftovers that a sync failed (as in
        // `discard_unsynced_state`). The `.pool` record goes just before it, by the same rule: without one the directory is a volume's that was
        // never served here (`drop_damaged`), which leftovers of a removal cut short are not.
        let (pool_record, boot_record) = (format!("{name}.pool"), format!("{name}.boot"));
        let records = |file: &str| u8::from(file == pool_record) + 2 * u8::from(file == boot_record);
        let mut owned: Vec<_> = candidates.iter().filter_map(|f| glidefs_kernels::local_files::own_file(name, f)).filter(|own| !own.is_wal_lock()).collect();
        owned.sort_by_key(|own| records(own.file_name()));
        for own in owned.into_iter().filter(|own| keep.and_then(|k| k.file_name()) != Some(own.file_name().as_ref())) {
            if records(own.file_name()) > 0 && failed > 0 {
                break;
            }
            if let Err(e) = remove_file_if_exists(&self.cache_dir, &own) {
                failed += 1;
                first.get_or_insert(std::io::Error::new(e.kind(), format!("{}: {e}", self.cache_dir.join(own.file_name()).display())));
            }
        }
        if glidefs_kernels::export_lifecycle::local_files_done(failed) {
            // On disk before the caller answers: a reset within seconds of an unsynced unlink brings the files back, and a purged volume has no
            // head to say what they are and nobody who will delete it again (`head_absent`, withheld for ever). Not skipped when nothing was
            // removed: the files may be gone by an earlier try whose sync failed.
            self.sync_cache_dir()?;
            return Ok(guard);
        }
        Err(RouterError::Io(first.unwrap_or_else(|| std::io::Error::other("a local file could not be removed"))))
    }

    /// Make every removal in the cache directory so far survive a power loss. A directory that is not there holds nothing.
    fn sync_cache_dir(&self) -> std::io::Result<()> {
        #[cfg(test)]
        if self.dir_sync_fault.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("injected directory sync fault"));
        }
        match std::fs::File::open(&self.cache_dir) {
            Ok(dir) => dir.sync_all(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// [`Self::remove_local_files`] for a path that returns nothing (the unwind of a failed create, a handoff forget): a file left behind is
    /// counted (`glidefs_local_file_remove_failures_total`) and logged at ERROR; the purge of the name removes it.
    fn remove_local_files_counted(&self, name: &str) {
        if let Err(e) = self.remove_local_files(name) {
            self.fail_local_file_removal(name, &e);
        }
    }

    /// A local file of `name` stays on disk: counted and logged at ERROR, never only logged.
    fn fail_local_file_removal(&self, name: &str, e: &RouterError) {
        self.local_file_remove_failures.fetch_add(1, Ordering::Relaxed);
        error!(export = %name, error = %e, "a local file of the export could not be removed; the next purge of the name removes it");
    }

    /// Exports whose local files could not all be removed on a path that cannot return the error (`glidefs_local_file_remove_failures_total`).
    pub fn local_file_remove_failures(&self) -> u64 {
        self.local_file_remove_failures.load(Ordering::Relaxed)
    }

    /// Detach an export: drain it to the store, then remove it. Flushes only, deletes nothing.
    ///
    /// **Idempotent**: If export doesn't exist, returns Ok(()) without error.
    pub async fn detach_export(&self, name: &str) -> Result<(), RouterError> {
        self.release_export(name, None, None, None).await.map(|_| ())
    }

    /// [`Self::detach_export`], returning the unpublished blocks it dropped: nonzero only for a superseded export ([`Self::close_superseded`]).
    /// `pool`: the caller's, used only where the directory records none.
    /// `inc` and `token`: the incarnation and the fence token the request names (`None`: none), judged here, under the caller's hold of
    /// the name, before anything is touched (`fence_kernel::detach_admit`).
    pub async fn release_export(&self, name: &str, pool: Option<&str>, inc: Option<u128>, token: Option<(u64, u64)>) -> Result<u64, RouterError> {
        self.admit_detach(name, inc, token)?;
        let dropped = if self.withheld.contains_key(name) && self.loc_of(name) == glidefs_kernels::detach_handoff::Loc::Absent {
            self.drop_withheld(name).await?;
            0
        } else {
            // A name nothing here serves or tears down may still be owed by this node, by what its directory says (`node_debt`).
            let absent = self.loc_of(name) == glidefs_kernels::detach_handoff::Loc::Absent && validate_export_name(name).is_ok() && self.holds_attach_id(name)?;
            let finished = if absent {
                self.admit_lifecycle(name, glidefs_kernels::export_lifecycle::LifeOp::Detach)?;
                self.take_up(name, pool).await?
            } else {
                None
            };
            match finished {
                Some(dropped) => dropped,
                None => self.remove_export(name, None).await?,
            }
        };
        self.forget(name).await;
        Ok(dropped)
    }

    fn admit_detach(&self, name: &str, inc: Option<u128>, token: Option<(u64, u64)>) -> Result<(), RouterError> {
        use glidefs_kernels::fence_kernel::{Detach, detach_admit};
        validate_export_name(name)?;
        let resident = self.exports.get(name).map(|e| (e.value().inc, e.value().cache.held_token()));
        let other_inc = resident.zip(inc).is_some_and(|((here, _), named)| here != named);
        // The attach that stands: the resident export's, else the one the directory records. A request with no token asks neither.
        let held = match resident {
            _ if token.is_none() => (0, 0),
            Some((_, held)) => held,
            None => WriteCache::<crate::block::state::Initializing>::read_held_token(&WriteCacheConfig {
                cache_dir: self.cache_dir.clone(),
                device_name: name.to_string(),
                device_size: 0,
                block_size: 0,
            })?,
        };
        let compose = crate::block::fence::compose_token;
        match detach_admit(other_inc, compose(held.0, held.1), token.map(|(generation, lease_revision)| compose(generation, lease_revision))) {
            Detach::Ends => Ok(()),
            Detach::OlderAttach => {
                let (generation, lease_revision) = token.unwrap_or_default();
                Err(RouterError::Fenced { name: name.to_string(), op: "detach", generation, lease_revision })
            }
            Detach::OtherIncarnation => Err(RouterError::StaleRecord { name: name.to_string(), now: None }),
        }
    }

    /// A detach of a withheld export (`export_lifecycle::detach_withheld`): refused while a retry can still serve it, because nothing has been
    /// published for it since it closed; dropped from the retry list when nothing ever can. Its local files stay.
    async fn drop_withheld(&self, name: &str) -> Result<(), RouterError> {
        self.admit_lifecycle(name, glidefs_kernels::export_lifecycle::LifeOp::Detach)?;
        let Some(w) = self.withheld.get(name).map(|e| e.value().clone()) else { return Ok(()) };
        let headless = matches!(self.load_local_export(name).await, Ok(None));
        if !glidefs_kernels::export_lifecycle::detach_withheld(w.fate, headless) {
            return Err(RouterError::Withheld(format!(
                "'{name}' is withheld and was not detached: detach it again once it serves, or purge it. {}",
                w.message
            )));
        }
        self.withheld.remove(name);
        warn!(export = %name, fate = ?w.fate, "a withheld export that cannot be served was detached; its local files stay");
        Ok(())
    }

    /// The node no longer owes `name`: its retry entry, device-map entry and any device left parked for it go.
    async fn forget(&self, name: &str) {
        self.withheld.remove(name);
        self.forget_device(name).await;
    }

    /// Purge an export: delete its local files and its store state (manifest, snapshots, definition). Admitted only for a token at or above the
    /// one the store holds (`admit_mutation`).
    ///
    /// **Idempotent**: If export doesn't exist, the store state is still swept.
    ///
    /// Test-only: the pool is the volume's name (a blank create's default). A production purge names its pool (`purge_export_at`, T4.12).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn purge_export(&self, name: &str, generation: u64, lease_revision: u64) -> Result<(), RouterError> {
        self.purge_export_at(name, name, generation, lease_revision, None, None).await
    }

    /// The head handle of `name` when this process holds the export and the gate admits a purge by the token it holds (`export_lifecycle::lifecycle_gate`
    /// on the handle's token) AND the held head has nothing to clean (`Live`, `cut_hw == 0`, not indexed): the purge then deletes on the held version
    /// and reads nothing. Every other case is `None` and goes the read path, which decides on a fresh read (a stale or higher token, a head with cuts or
    /// an image, a resize). The held version can be stale only if the head moved, and a moved head refuses the conditional DELETE (`delete_held`).
    /// `mut_fast_path_claims` turns it off.
    async fn held_purge(&self, name: &str, generation: u64, lease_revision: u64) -> Option<(Arc<crate::head::HeadHandle>, u128)> {
        use glidefs_kernels::export_lifecycle::{Gate, LifeOp, Stored, lifecycle_gate};
        if cfg!(feature = "mut_fast_path_claims") {
            return None;
        }
        let handle = self.exports.get(name).and_then(|e| e.value().cache.head_handle())?;
        let (head, body) = handle.current().await;
        if head.life != crate::head::HeadLife::Live || head.cut_hw != 0 || head.indexed {
            return None;
        }
        let (resizing, mine) = self.resize_state(name);
        let stored = Stored::Token { generation: (head.tok >> 64) as u64, lease_revision: head.tok as u64 };
        // A manifest this process cannot decode sends the purge the read path.
        let writer = VolumeManifest::deserialize(&body.manifest).ok()?.writer;
        (lifecycle_gate(LifeOp::Purge, resizing, mine, stored, generation, lease_revision) == Gate::Claim).then_some((handle, writer))
    }

    /// [`Self::purge_export`] of the volume at `pool`: the caller's pool, never one found by name (T4.12).
    pub async fn purge_export_at(&self, name: &str, pool: &str, generation: u64, lease_revision: u64, expect: Option<(u64, u128)>, inc: Option<u128>) -> Result<(), RouterError> {
        self.purge_releasing(name, pool, generation, lease_revision, expect, inc).await.map(|_| ())
    }

    /// [`Self::purge_export_at`], returning the unpublished blocks its local files held, which went with them.
    pub(crate) async fn purge_releasing(&self, name: &str, pool: &str, generation: u64, lease_revision: u64, expect: Option<(u64, u128)>, inc: Option<u128>) -> Result<u64, RouterError> {
        self.purge_as(name, pool, generation, lease_revision, expect, inc, None, None).await
    }

    /// Without an incarnation this command can only seal absence. It never purges a volume found by name.
    pub(crate) async fn retire_export(&self, name: &str, pool: &str, generation: u64, lease_revision: u64, expect: Option<(u64, u128)>, inc: Option<u128>) -> Result<u64, RouterError> {
        validate_export_name(name)?;
        let retire = crate::head::Retire(crate::block::fence::compose_token(generation, lease_revision));
        let dropped = if inc.is_some() {
            self.purge_as(name, pool, generation, lease_revision, expect, inc, None, Some(retire)).await?
        } else {
            if self.exports.contains_key(name) {
                return Err(RouterError::RetireRaced);
            }
            0
        };
        // A repeated purge might have found no head, or a different incarnation. Never report success on
        // absence alone. A concurrent live head wins and the caller must reconcile its actual record.
        let cs = self.content_store_for_prefix(pool);
        if !cs.heads()?.retire_absent(name, retire).await.map_err(|e| RouterError::ContentStore(e.into()))? {
            return Err(RouterError::RetireRaced);
        }
        Ok(dropped)
    }

    /// [`Self::purge_releasing`], or with `owed` the replay of a purge that failed on the head carrying that nonce ([`Only::Owed`]).
    #[allow(clippy::too_many_arguments)]
    async fn purge_as(&self, name: &str, pool: &str, generation: u64, lease_revision: u64, expect: Option<(u64, u128)>, inc: Option<u128>, owed: Option<u128>, through: Option<crate::head::Retire>) -> Result<u64, RouterError> {
        validate_export_name(name)?;
        // Every refusal comes before anything is asked of the head or changed here.
        self.admit_lifecycle(name, glidefs_kernels::export_lifecycle::LifeOp::Purge)?;
        let hold = self.hold_for_purge(name)?;
        // The route gate read the incarnation before the name was held: a successor may have been attached since.
        if !glidefs_kernels::purge_plan::purge_reaches(self.exports.get(name).map(|e| e.inc), inc) {
            return Err(RouterError::StaleRecord { name: name.to_string(), now: None });
        }
        let local = self.exports.get(name).map(|e| e.inc).or(match &hold.before {
            Some(Detaching::Stranded(s)) => Some(s.inc),
            _ => None,
        });
        let inputs = PurgeInputs { router: self, name };
        // Files with no export and no stranded cache here: another process that holds them refuses the purge now, not after the head accepted it.
        if hold.before.is_none() && !self.exports.contains_key(name) && self.cache_dir.join(format!("{name}.wal")).exists() {
            drop(self.lock_local(name)?);
        }
        // An export attached here holds its head's version: a clean one is deleted on it, with no GET of the head (DESIGN-v5.1 s8).
        let held = if expect.is_none() && owed.is_none() { self.held_purge(name, generation, lease_revision).await } else { None };
        if let Some(i) = inc {
            self.purge_incs.lock().insert(name.to_string(), i);
        }
        // The nonce of the head this purge is to delete: what it books if the store does not finish it.
        let writer = match held {
            Some((handle, writer)) => {
                self.purge_held.lock().insert(name.to_string(), handle);
                Some(writer)
            }
            None => {
                self.admit_mutation_in(glidefs_kernels::export_lifecycle::Mutation::Purge, name, generation, lease_revision, Some(self.content_store_for_prefix(pool)), owed.map(Only::Owed), expect, through).await?
            }
        };
        use glidefs_kernels::object_owner::Owed;
        // The export's own store and pool where one is served; else the caller's pool, never one found by name (T4.12).
        let (cs, pool_of_files) = match self.exports.get(name).map(|e| (Arc::clone(&e.value().content_store), e.value().pool.clone())) {
            Some(own) => own,
            None => (self.content_store_for_prefix(pool), pool.to_string()),
        };
        // The head accepts before anything local is discarded: until it has, the export is served and its files stand.
        let mut accepted = false;
        let answer = self.accept_purge(name, &pool_of_files, &cs, local, through).await;
        // The plan has taken what it takes; dropped here, while the name is still held.
        drop(inputs);
        let purged = match answer {
            Ok(Some((run, go))) => {
                accepted = true;
                let removed = self.remove_export(name, Some(Discard { go, run, pool: pool_of_files, cs, hold })).await;
                if removed.is_ok() {
                    self.forget(name).await;
                }
                removed
            }
            // The volume asked for is gone, and what is here is not shown to be its.
            Ok(None) => Ok(0),
            Err(e) => Err(e),
        };
        let kind = if through.is_some() { CleanupKind::Retire } else { CleanupKind::Purge };
        let c = crate::block::owed::Cleanup { name: name.to_string(), kind, pool: pool.to_string(), generation, lease_revision, nonce: writer.unwrap_or(0) };
        match &purged {
            // Nothing of the name is left to delete, whatever head an earlier try of this purge stood on.
            Ok(_) => {
                for e in self.owed_for(name) {
                    if (e.kind == CleanupKind::Purge || e.kind == kind) && e.pool == c.pool && (e.generation, e.lease_revision) == (generation, lease_revision) {
                        self.retire_owed(&e, glidefs_kernels::object_owner::owed_fate(Owed::Settled));
                    }
                }
            }
            // The purge began and the store would not finish it: owed, so a later pass finishes it if the caller does not.
            // Past the head's answer every failure is owed: the volume is gone or going, and its files are still here. Before it, a store that
            // gave no answer is owed for a name nothing serves; a served export is as it was, and its caller repeats the purge.
            Err(e) if accepted || (!self.exports.contains_key(name) && matches!(e, RouterError::ContentStore(_) | RouterError::ObjectStore(_) | RouterError::Io(_))) => {
                let kind = Self::purge_error_kind(e);
                let attempt = self.owed.lock().get(&c.key()).map_or(1, |o| o.attempts + 2);
                *self.owed_purge_kinds.lock().entry(kind).or_default() += 1;
                warn!(export = name, kind, attempt, error = %e, "a purge failed and is owed to the sweep");
                self.book(c, Owed::Failed)
            }
            // Refused before it touched the store (fenced, draining, invalid): nothing is owed.
            Err(_) => {}
        }
        purged
    }

    /// Remove an export.
    ///
    /// With a [`Discard`] (the head has accepted a purge) the local cache files go too; without one this is a detach.
    /// Properly transitions the cache through Draining state.
    ///
    /// **Idempotent**: If export doesn't exist, returns Ok(()) without error.
    async fn remove_export(&self, name: &str, discard: Option<Discard>) -> Result<u64, RouterError> {
        use glidefs_kernels::detach_handoff::Op;
        validate_export_name(name)?;
        let purge = discard.is_some();
        // A purge was refused or held before the head was asked (`hold_for_purge`). A detach the name's state refuses (`detach_handoff::entry`: a
        // teardown, a stranded cache, a create or a purge's sweep holds it) is refused before anything is drained or torn down: a refused request
        // changes nothing. `claim_export` below decides again, atomically, for the request that passes.
        if !purge {
            self.admit_lifecycle(name, glidefs_kernels::export_lifecycle::LifeOp::Detach)?;
            if glidefs_kernels::detach_handoff::entry(Op::Detach, self.loc_of(name)) == glidefs_kernels::detach_handoff::Act::Refuse {
                return Err(RouterError::Detaching(name.to_string()));
            }
        }
        // A detach drains BEFORE the export leaves the map: a drain that cannot finish (the store is down, the manifest cannot be published)
        // is an error the caller retries against the same export, whose dirty blocks and cache are still here. Removing first would make the
        // retry find nothing to remove and report a detach that never flushed.
        // Whether that drain finished and the final sync landed: the teardown below then drains only what is dirty again (T7.2: a detach drains once).
        let mut pre_drained = false;
        if !purge {
            // A detach that already owes is judged again: its node may have been superseded since, and then the retry can never drain it.
            let stranded = match self.detaching.lock().get(name) {
                Some(Detaching::Stranded(s)) => Some((Arc::clone(&s.cache), Arc::clone(&s.content_store))),
                _ => None,
            };
            if let Some((cache, content_store)) = stranded {
                let superseded = self.superseded_now(name, &cache, &content_store, None).await?;
                drop(cache);
                if superseded {
                    return self.close_superseded(name).await;
                }
            }
            let parts = self.exports.get(name).map(|e| {
                let s = e.value();
                (Arc::clone(&s.cache), Arc::clone(&s.content_store), Arc::clone(&s.pack_index_cache), Arc::clone(&s.volume_manifest), Arc::clone(&s.metrics), s.inc)
            });
            if let Some((cache, content_store, pack_index_cache, volume_manifest, metrics, inc)) = parts {
                let end = Self::drain_until_clean(name, &cache, &content_store, &pack_index_cache, &volume_manifest, &metrics).await;
                // The final manifest sync is part of the gate: the export leaves the map only when nothing is owed (`detach::leaves_the_map`).
                let final_sync_ok = end == crate::block::detach::DrainEnd::Fenced || cache.sync_manifest(&content_store, &volume_manifest).await.is_ok();
                let (dirty, syncing) = (cache.dirty_block_count(), cache.syncing_block_count());
                if !crate::block::detach::leaves_the_map(end, dirty, syncing, final_sync_ok) {
                    let remaining = crate::block::detach::remaining_after_drain(end, dirty, syncing, final_sync_ok);
                    // A drain that can never succeed says why, not that it ran out of passes.
                    let owes = if cache.rotation_stuck() {
                        RouterError::Cache(CacheError::FlushStuck)
                    } else {
                        RouterError::DrainIncomplete { name: name.to_string(), remaining, iterations: max_drain_iterations() }
                    };
                    // What a superseded export owes can never be published: it is closed and dropped. Every other export keeps it.
                    let superseded = self.superseded_now(name, &cache, &content_store, Some(inc)).await;
                    drop((cache, content_store, pack_index_cache, volume_manifest, metrics));
                    return match superseded {
                        Ok(true) => self.close_superseded(name).await,
                        Ok(false) => Err(owes),
                        Err(e) => {
                            warn!(export = %name, error = %e, "the head could not be read to judge whether the export is superseded");
                            Err(owes)
                        }
                    };
                }
                pre_drained = true;
                #[cfg(test)]
                {
                    let gate = self.drained_gate.lock().clone();
                    if let Some(g) = gate {
                        g.reached.notify_one();
                        g.release.notified().await;
                    }
                }
            }
        }
        // Remove the kernel block device before the export leaves the map (a device that is gone admits no write).
        #[cfg(target_os = "linux")]
        {
            let transport = self.exports.get(name).map(|e| e.value().transport.clone());
            if let Some(transport) = transport {
                // The export leaves the map only once its device is gone (`device_teardown::leaves_after_device`): a closed handler under a
                // device that is still there fails the guest's I/O and leaks the device. A failure is returned; the retry removes it again.
                let removed = self.remove_device(name, &transport).await;
                let device_gone = removed.is_ok();
                if !glidefs_kernels::device_teardown::leaves_after_device(device_gone) {
                    if let Err(e) = removed {
                        error!(export = %name, error = %e, "device removal failed: the export stays, the call is retried");
                        return Err(e);
                    }
                }
            }
        }

        // One decision for the request, taken atomically with the claim (`detach_handoff::entry`): the export is torn down by a task that records its
        // outcome whatever becomes of this request, so a detach that owes keeps its cache for the retry (`Stranded`) and a second request sees the
        // teardown (`Closing`) instead of an absent export.
        let op = if purge { Op::Purge } else { Op::Detach };
        // A purge discards: what the export had not published goes with its files, and is said.
        let mut dropped = 0;
        let (discard, claim) = match discard {
            Some(Discard { go, run, pool, cs, hold }) => (Some((go, run, pool, cs)), self.claim_held(hold)),
            None => (None, self.claim_export(op, name)),
        };
        let (sweep_held, handle) = match claim {
            Claim::Done => {
                info!("Export '{}' doesn't exist, nothing to remove", name);
                return Ok(0);
            }
            Claim::Refused => return Err(RouterError::Detaching(name.to_string())),
            Claim::Absent(held) => {
                if let Some((go, run, pool, cs)) = discard {
                    // The mark keeps the name `Closing` through the sweep; a purge the claim did not hold has no go-ahead to sweep: refused, loud.
                    let (_mark, sweep) = held.ok_or_else(|| RouterError::Detaching(name.to_string()))?;
                    return self.purge_absent_export(name, &pool, &cs, &sweep, go, run).await;
                }
                return Ok(0);
            }
            Claim::Live(state, sweep_held) => {
                info!("Removing export '{}'...", name);
                if purge {
                    dropped = state.cache.dirty_block_count() + state.cache.syncing_block_count();
                }
                let mark = self.closing_mark(name);
                let task_name = name.to_string();
                let handle = tokio::spawn(async move {
                    // A purge skips draining, but it too must retain a cache
                    // whose last external holder has not released it yet.
                    let t = Self::teardown_export(&task_name, *state, if purge { CloseFor::Discard } else { CloseFor::Detach }, purge, pre_drained, true).await;
                    mark.finish(t)
                });
                (sweep_held, handle)
            }
            Claim::Strand(strand) => {
                info!("Resuming the detach of export '{}'...", name);
                let mark = self.closing_mark(name);
                let task_name = name.to_string();
                let handle = tokio::spawn(async move {
                    let t = Self::close_export(&task_name, None, strand, CloseFor::Detach, false, true).await;
                    mark.finish(t)
                });
                (None, handle)
            }
        };
        let (remaining, _held) = handle
            .await
            .map_err(|e| RouterError::Io(std::io::Error::other(format!("teardown of '{name}' did not finish: {e}"))))?;

        if !crate::block::detach::detach_reported(remaining) {
            let owes = RouterError::DrainIncomplete { name: name.to_string(), remaining, iterations: max_drain_iterations() };
            // The rule of the drain before the device was removed, for what landed since: the mark's drop puts the export back as stranded,
            // and one a newer owner superseded is closed now rather than by the next request.
            drop(_held);
            let stranded = match self.detaching.lock().get(name) {
                Some(Detaching::Stranded(s)) if !purge => Some((Arc::clone(&s.cache), Arc::clone(&s.content_store))),
                _ => None,
            };
            let Some((cache, content_store)) = stranded else { return Err(owes) };
            let superseded = self.superseded_now(name, &cache, &content_store, None).await;
            drop(cache);
            return match superseded {
                Ok(true) => self.close_superseded(name).await,
                Ok(false) => Err(owes),
                Err(e) => {
                    warn!(export = %name, error = %e, "the head could not be read to judge whether the export is superseded");
                    Err(owes)
                }
            };
        }

        if let Some((go, run, pool, cs)) = discard {
            let sweep = sweep_held.ok_or_else(|| RouterError::Detaching(name.to_string()))?;
            self.purge_swept(name, &pool, &cs, &sweep, go, run).await?;
            info!("Purged cache files for export '{}'", name);
        }
        info!("Export '{}' removed", name);
        Ok(dropped)
    }

    /// A purge of a name with no export in this process: clean its local files and sweep its store state. The caller named the pool: that pool's
    /// state is swept, with no pool looked up by name (T4.12). A pool with no head is swept for the volume's snapshots, index entries and manifests
    /// a crashed purge or create left (every step is idempotent), and the index entries are keyed by name alone, so they go too.
    async fn purge_absent_export(&self, name: &str, pool: &str, cs: &ContentStore, sweep: &glidefs_kernels::detach_handoff::SweepHeld, go: glidefs_kernels::purge_plan::Accepted, run: PurgeRun) -> Result<u64, RouterError> {
        // Files left with no export (a volume withheld, or purged on another node): what they had not published is counted before they go.
        let dropped = match std::fs::metadata(self.cache_dir.join(format!("{name}.cache"))) {
            Ok(m) => {
                let block_size = self.withheld.get(name).and_then(|w| w.config.as_ref().map(|c| c.block_size_or(self.block_size))).unwrap_or(self.block_size);
                let config = WriteCacheConfig { cache_dir: self.cache_dir.clone(), device_name: name.to_string(), device_size: m.len(), block_size };
                let dropped = Self::unpublished_in(name, config).await.unwrap_or(0);
                if dropped > 0 {
                    warn!(export = %name, dropped_blocks = dropped, "a purge released files that held unpublished blocks");
                }
                dropped
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(RouterError::Io(e)),
        };
        self.purge_swept(name, pool, cs, sweep, go, run).await?;
        Ok(dropped)
    }

    /// The sweep of a purged export: its local files (under the WAL's purge lock), then what is left of its store state (`finish_purge`), then the
    /// lock released. It runs only under the claim that holds the name `Closing` (`SweepHeld`, minted by `detach_handoff::hold`), so no create of
    /// the name goes live under it and no other teardown or purge runs on it, and only once the head has accepted the purge
    /// (`purge_plan::Accepted`), so a refused purge has discarded nothing.
    async fn purge_swept(&self, name: &str, pool: &str, cs: &ContentStore, _sweep: &glidefs_kernels::detach_handoff::SweepHeld, _accepted: glidefs_kernels::purge_plan::Accepted, run: PurgeRun) -> Result<(), RouterError> {
        let guard = self.remove_local_data(name, None)?;
        // The files a boot withheld are gone: nothing of it is retried.
        self.withheld.remove(name);
        self.finish_purge(name, pool, cs, run).await?;
        guard.finish()?;
        Ok(())
    }

    /// The process is stopping: from here the export map no longer says what this node holds, and the control routes answer by
    /// `stop_answer::answers`. [`Self::shutdown`] calls it; the server calls it earlier, on every path that ends the process (a handoff too).
    pub fn begin_stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }

    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    /// Shutdown all exports gracefully.
    ///
    /// This properly transitions each cache through the typestate:
    /// Active → Draining → finished.
    ///
    /// Returns `Err(ShutdownIncomplete)` if any export had dirty blocks
    /// remaining after drain attempts, indicating potential data loss.
    pub async fn shutdown(&self) -> Result<(), RouterError> {
        info!("Shutting down all exports...");
        // Before the first removal: a request that reads the emptied map is then answered as one of a stopping daemon.
        self.begin_stop();

        // NOTE: Does NOT disconnect kernel block devices. For hot reload,
        // NBD devices must stay alive so the new process can reconfigure them.
        // Caller is responsible for shutdown_devices() when full teardown is needed.

        // Take ownership of all exports. DashMap has no `drain` API
        // — collect names first, then remove each entry. Each remove
        // takes the entry's shard lock briefly; concurrent ops on
        // unrelated keys aren't blocked.
        let names: Vec<String> = self.exports.iter().map(|e| e.key().clone()).collect();
        let export_list: Vec<(String, ExportState)> = names
            .into_iter()
            .filter_map(|name| self.exports.remove(&name))
            .collect();

        use futures::stream::{self, StreamExt};

        // A stranded detach is owed too: its cache is not drained here, the next process takes it up from its directory (`node_debt`).
        let stranded: Vec<(String, u64)> = self
            .detaching
            .lock()
            .iter()
            .filter_map(|(name, d)| match d {
                Detaching::Stranded(s) => Some((name.clone(), (s.cache.dirty_block_count() + s.cache.syncing_block_count()).max(1))),
                Detaching::Closing => None,
            })
            .collect();

        let mut incomplete: Vec<(String, u64)> = stream::iter(export_list)
            .map(|(name, state)| async move {
                info!("Shutting down export '{}'...", name);
                // A process shutdown closes whatever it holds: nothing is retained for a retry that cannot come.
                let retain = false;
                let remaining = Self::teardown_export(&name, state, CloseFor::Detach, false, false, retain).await.owed;
                (name, remaining)
            })
            .buffer_unordered(16)
            .filter_map(|(name, remaining)| async move {
                if remaining > 0 { Some((name, remaining)) } else { None }
            })
            .collect()
            .await;
        incomplete.extend(stranded);

        if !incomplete.is_empty() {
            let details = incomplete
                .iter()
                .map(|(name, remaining)| format!("{name}({remaining} dirty)"))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(RouterError::ShutdownIncomplete {
                incomplete_count: incomplete.len(),
                details,
            });
        }

        info!("All exports shut down");
        Ok(())
    }

    /// Every attached export's cache, for a stop that may have to report what its drain left.
    pub fn caches(&self) -> Vec<(String, Arc<WriteCache<Active>>)> {
        self.exports.iter().map(|e| (e.key().clone(), Arc::clone(&e.value().cache))).collect()
    }

    /// Stop all flush schedulers without draining. Leaves dirty blocks on
    /// the local SSD for WAL-based recovery on next startup.
    ///
    /// Used by crash simulation in tests: a real process crash kills all
    /// tasks instantly, but in an in-process test we need to explicitly
    /// stop the schedulers so they release cache file handles before the
    /// next server opens the same files.
    #[cfg(feature = "test-utils")]
    pub async fn stop_flush_schedulers(&self) {
        let names: Vec<String> = self.exports.iter().map(|e| e.key().clone()).collect();
        let export_list: Vec<(String, ExportState)> = names
            .into_iter()
            .filter_map(|name| self.exports.remove(&name).map(|(k, v)| (k, v)))
            .collect();

        for (name, state) in export_list {
            if let Some(handle) = state.prefetch_handle {
                handle.abort();
                let _ = handle.await;
            }
            let _ = state.flush_shutdown_tx.send(true);
            match state.flush_handle.await {
                Ok(Ok(())) => {}
                Ok(Err(panicked)) => {
                    tracing::warn!("Flush scheduler for '{}' panicked: {}", name, panicked);
                }
                Err(e) => {
                    tracing::warn!("Flush scheduler for '{}' join error: {:?}", name, e);
                }
            }
            // Deliberately NO drain — dirty blocks stay on SSD.
        }
    }

    /// The drain loop: flush to S3 pass by pass until a successful pass leaves nothing dirty, claimed or syncing (`detach::drained`), a newer
    /// fence token supersedes this writer, or the passes run out. Errors back off (100 ms doubling to 5 s) and retry.
    async fn drain_until_clean(
        name: &str,
        cache: &Arc<WriteCache<Active>>,
        content_store: &Arc<ContentStore>,
        pack_index_cache: &Arc<PackIndexCache>,
        volume_manifest: &Arc<parking_lot::RwLock<VolumeManifest>>,
        metrics: &Arc<ExportMetrics>,
    ) -> crate::block::detach::DrainEnd {
        use crate::block::detach::DrainEnd;
        let mut backoff = Duration::from_millis(BACKOFF_START_MS);
        let mut passes = 0u32;
        loop {
            match cache.flush_to_s3(content_store, pack_index_cache, volume_manifest).await {
                Ok(stats) if crate::block::detach::drained(stats.blocks_claimed as u64, cache.dirty_block_count(), cache.syncing_block_count()) => {
                    return DrainEnd::Done;
                }
                Ok(_) => {
                    backoff = Duration::from_millis(BACKOFF_START_MS);
                }
                // A refused publish ends the drain by `manifest_publish::ending_of`, the rule the flush scheduler shares. `Abandon`: a newer
                // fence token owns the volume or the manifest was purged; retrying cannot succeed and the dirty blocks were never committed
                // (correctly dropped); looping here is what held an evacuated source's export for minutes. `Halt`: nothing proves this writer
                // superseded (another version under a lower or no token, a backend that names no version), so its dirty blocks are kept and
                // the drain reports itself incomplete. A different version under the writer's own token is not here: the publish rebases.
                Err(e) if e.publish_ending().is_some() => {
                    metrics.record_flush_error();
                    return match e.publish_ending() {
                        Some(glidefs_kernels::manifest_publish::Ending::Abandon) => {
                            warn!("Teardown drain for '{}' abandoned: {}", name, e);
                            DrainEnd::Fenced
                        }
                        _ => {
                            error!("Teardown drain for '{}' halted, dirty blocks kept: {}", name, e);
                            DrainEnd::Exhausted
                        }
                    };
                }
                // The manifest was purged under this export (a purge claimed it over this holder's token): nothing it holds can ever
                // commit (`manifest_publish::on_conflict` is `Gone` on every retry), so it ends as a superseded holder's drain does, and
                // writes nothing. Retrying held a zombie's release for `attempts::Site::DrainPass` backoffs (about eight minutes).
                Err(e @ CacheError::ContentStore(crate::block::content_store::ContentStoreError::ManifestGone(_))) => {
                    metrics.record_flush_error();
                    warn!("Teardown drain for '{}' abandoned, its manifest was purged: {}", name, e);
                    return DrainEnd::Fenced;
                }
                // Any other failed pass: the kernel decides whether it ends the drain (`detach_handoff::drain_err`). A newer token owns the volume
                // (fenced), or a handoff holds it and refuses every PUT until it ends (held): neither passes by retrying, and each ends the
                // drain owed. A halted drain (`Ending::Halt`) is `Exhausted`: its dirty blocks count as owed, so the export stays for the retry.
                Err(e) => {
                    metrics.record_flush_error();
                    let kind = match &e {
                        CacheError::Fenced { .. } => glidefs_kernels::detach_handoff::DrainErr::Fenced,
                        CacheError::FlushStuck => glidefs_kernels::detach_handoff::DrainErr::Latched,
                        CacheError::HandoffInProgress => glidefs_kernels::detach_handoff::DrainErr::Held,
                        _ => glidefs_kernels::detach_handoff::DrainErr::Other,
                    };
                    if let Some(end) = glidefs_kernels::detach_handoff::drain_err(kind) {
                        warn!("Teardown drain for '{}' ended: {}", name, e);
                        return end;
                    }
                    warn!("Drain error for '{}' (retrying in {:?}): {}", name, backoff, e);
                    tokio::time::sleep(backoff).await;
                    backoff = Duration::from_millis(backoff_after((backoff.as_millis() as u64).min(BACKOFF_CAP_MS)));
                }
            }
            passes += 1;
            if next_try(Site::DrainPass, passes, true) == Next::GiveUp {
                break;
            }
        }
        DrainEnd::Exhausted
    }

    /// Drain dirty blocks, stop flush scheduler, and transition cache through
    /// the Draining typestate. Shared by `remove_export` and `shutdown`.
    ///
    /// `pre_drained`: the caller drained and synced before the device was removed (`remove_export`); the teardown then skips its own drain unless a
    /// block is dirty, syncing or unpublished again (T7.2).
    ///
    /// When `skip_drain` is true, dirty blocks are discarded without flushing
    /// to S3. Used when purging — the S3 data will be deleted anyway, so
    /// draining is wasted work.
    ///
    /// Returns the number of dirty blocks remaining (0 = fully drained or skipped).
    async fn teardown_export(name: &str, state: ExportState, close_for: CloseFor, abort_flush: bool, pre_drained: bool, retain: bool) -> Teardown {
        let ExportState {
            handler,
            cache,
            content_store,
            pack_index_cache,
            volume_manifest,
            metrics,
            flush_shutdown_tx,
            flush_handle,
            prefetch_handle,
            inc,
            ..
        } = state;

        let gate = handler.write_gate();

        // 0. Abort the boot-prefetch task (if running) to release Arc clones.
        if let Some(handle) = prefetch_handle {
            handle.abort();
            let _ = handle.await;
        }

        // 1. Signal flush scheduler to stop
        let _ = flush_shutdown_tx.send(true);

        // 2. Wait for the flush scheduler to exit (releases its Arc clone).
        //
        // The scheduler only checks `shutdown` between iterations of its
        // outer `select!`; once it has committed to a `flush_and_sync`
        // cycle, it runs that cycle to completion. That latency is bounded
        // by the in-flight S3 work (single-pack PUT or multipart upload —
        // typically seconds, occasionally tens of seconds for large packs).
        //
        // For **purge** teardown we abort instead of waiting. The flush is
        // structurally cancellation-safe at the on-disk layer (init.rs
        // recovery converts orphaned SYNCING blocks back to DIRTY whether
        // or not a `.flushing` file is present), and the *in-memory*
        // state inconsistency that would otherwise be observed by the
        // drain loop below is moot here: purge skips the drain and then
        // deletes the cache + WAL + `.flushing` file in the same
        // teardown, so no observer ever sees the partial state. Aborting
        // turns "wait minutes on the current S3 PUT" into an immediate
        // task drop — the correct behavior when the user is throwing
        // away the data.
        //
        // For **non-purge** teardown (and SIGTERM, which routes through
        // `router.shutdown()` with `skip_drain=false`) we must wait. The
        // drain loop below calls `flush_to_s3`, which internally checks
        // for an existing `.flushing` file and returns
        // `FlushStats::default()` ("no dirty blocks") if one is present —
        // meaning if we aborted mid-rotation we'd silently lose the
        // SYNCING blocks' data instead of flushing them. Waiting for the
        // scheduler's current cycle to finish ensures the `.flushing`
        // file is cleaned up before drain runs.
        if abort_flush {
            flush_handle.abort();
        }
        match flush_handle.await {
            Ok(Ok(())) => {}
            Ok(Err(panicked)) => {
                warn!("Flush scheduler for '{}' panicked: {}", name, panicked);
            }
            Err(e) if e.is_cancelled() => {
                debug!("Flush scheduler for '{}' aborted (purge)", name);
            }
            Err(e) => {
                warn!("Flush scheduler for '{}' join error: {:?}", name, e);
            }
        }

        Self::close_export(name, Some(handler), Stranded { cache, content_store, pack_index_cache, volume_manifest, metrics, gate, inc }, close_for, pre_drained, retain).await
    }

    /// The rest of a teardown, once the scheduler is gone: drain, close the handler, close the cache. A detach (`retain`) that owes keeps the cache
    /// (`detach_handoff::teardown_end`) so its retry runs this again with `handler: None`; a process shutdown closes whatever it holds.
    async fn close_export(name: &str, handler: Option<Arc<BlockHandler>>, parts: Stranded, close_for: CloseFor, pre_drained: bool, retain: bool) -> Teardown {
        let Stranded { cache, content_store, pack_index_cache, volume_manifest, metrics, gate, inc } = parts;
        // A writer superseded by a newer token left the volume to it, mark included: it clears nothing.
        let mut fenced_out = false;
        let skip_drain = close_for != CloseFor::Detach;
        // Before the drain the mark's clear rests on: no write is acknowledged from here, so what the drain stores is everything (a ublk queue
        // still delivers to this handler during a stop). `None` (a write still runs): drain what can be, keep the mark.
        let ended = if skip_drain { None } else { end_writes(&gate, &cache).await };
        let remaining = if skip_drain {
            // Purge, or a resize's close: nothing is drained. A purge discards the dirty blocks; a resize keeps them on disk for its open.
            info!("Skipping drain for '{}' (purge, or a close to open again)", name);
            0
        } else if pre_drained && ended.is_some() && glidefs_kernels::detach_kernel::drained(0, cache.dirty_block_count(), cache.syncing_block_count()) && !cache.manifest_ahead(&volume_manifest) {
            // A detach drains once (T7.2): `remove_export` drained and synced before the device went, and nothing is dirty, syncing or unpublished
            // since (`detach_kernel::drained`), so a second drain would only re-publish what is stored. A write that did land in between is dirty
            // and takes the drain below.
            info!("Skipping the second drain for '{}' (drained and synced before the device was removed)", name);
            0
        } else {
            // 3. V2 drain: flush remaining dirty data.
            //    Continue on errors (may be transient S3 failures) instead of
            //    breaking — matches the public ExportState::drain() behavior.
            //    Exponential backoff on consecutive errors prevents tight-looping
            //    when S3 is down (100 rapid retries → log spam + wasted network).
            let end = Self::drain_until_clean(name, &cache, &content_store, &pack_index_cache, &volume_manifest, &metrics).await;
            fenced_out = end == crate::block::detach::DrainEnd::Fenced;

            // Final manifest sync — persists references to any packs that were successfully uploaded. A superseded writer never writes the
            // manifest again. A failure is owed, never logged and reported: a detach whose manifest is not in the store is not a flush.
            let final_sync_ok = if fenced_out {
                true
            } else if let Err(e) = cache.sync_manifest(&content_store, &volume_manifest).await {
                warn!("Final manifest sync for '{}' failed: {} — the detach is not reported", name, e);
                false
            } else {
                true
            };
            let mut remaining = crate::block::detach::remaining_after_drain(end, cache.dirty_block_count(), cache.syncing_block_count(), final_sync_ok);
            if ended.is_none() && !fenced_out {
                error!("Export '{}' still has a write running {}s after its gate closed: the writer mark stays", name, END_WRITES_WAIT.as_secs());
                remaining = remaining.max(1);
            }
            if remaining > 0 {
                warn!("Teardown drain for '{}' incomplete, {} blocks owed", name, remaining);
            }

            remaining
        };

        // 4. Close the handler: every session that holds it ends.
        if let Some(h) = handler {
            h.close();
        }

        // Bug 22: the export drained clean and nothing can write, so the head's writer mark goes and a later fresh attach proceeds
        // (`cache_loss`). A clear the store refuses is owed like a failed final sync: the detach is not reported and the retry clears again.
        // The clear's decision takes the `WritesEnded` of the write gate, so a mark is never cleared under a gate that could admit a write.
        let remaining = if let Some(go) = ended.as_ref().and_then(|ended| {
            glidefs_kernels::cache_loss::clear_go(
                ended,
                remaining,
                skip_drain,
                fenced_out,
                glidefs_kernels::detach_kernel::drained(0, cache.dirty_block_count(), cache.syncing_block_count()),
                cache.manifest_ahead(&volume_manifest),
            )
        }) {
            // Before the mark goes: a drained cache whose local sync failed leaves no state behind for a later open to replay over the store.
            let discarded = if cache.local_sync_failed() { cache.discard_unsynced_state(go.discard_go()).map_err(CacheError::Io) } else { Ok(()) };
            let cleared = match discarded {
                // The id goes only once the clear is acknowledged: from then on no later process asks the store about this directory. A clear
                // that was never sent (a fenced writer) is not owed: the detach is reported and the id stays with the mark.
                Ok(()) => {
                    use glidefs_kernels::local_debt::{ClearAnswer, id_cleared};
                    let answer = cache.clear_writer_mark(go).await;
                    let seen = *answer.as_ref().unwrap_or(&ClearAnswer::Failed);
                    match (id_cleared(seen), answer) {
                        (Some(gone), Ok(_)) => cache.forget_attach_id(gone).map_err(CacheError::Io),
                        (_, answer) => answer.map(drop),
                    }
                }
                Err(e) => Err(e),
            };
            match cleared {
                Ok(()) => 0,
                Err(e) => {
                    warn!("Clearing the writer mark of '{}' failed: {} — the detach is not reported", name, e);
                    1
                }
            }
        } else {
            remaining
        };

        // A cache that owes blocks is not closed by a detach: closing consumes it, and the retry has to drain it (`detach_handoff::may_close`).
        let attempt = glidefs_kernels::detach_handoff::may_close(remaining, retain);
        if !attempt {
            let refs_left = (Arc::strong_count(&cache) as u64).saturating_sub(1);
            warn!("Export '{}' keeps its cache: {} blocks owed, the detach is retried against it", name, remaining);
            return Self::teardown_outcome(remaining, attempt, false, refs_left, retain, Some(cache), gate, inc, content_store, pack_index_cache, volume_manifest, metrics);
        }

        // 5. Wait for the last other reference to the cache to drop, unwrap the Arc and transition through Draining state. A holder that outlives
        //    the teardown could write after the volume reattaches elsewhere, so a cache still held after the wait is owed, never reported, and so
        //    is one whose metadata could not be saved (`export_lifecycle::owed_after_close`): `remove_export` reports a detach only for
        //    `detach_reported(owed)`. A held cache is kept for the retry.
        let mut cache = cache;
        let mut waited = 0u32;
        let (metadata_saved, refs_left, kept) = loop {
            match Arc::try_unwrap(cache) {
                // A close that opens again saves the block map while it holds the cache alone, so no sync runs beside it; a cache that cannot
                // save one is kept, and `close_for_reopen` drains it.
                Ok(owned) if close_for == CloseFor::Reopen => {
                    let map_saved = !owned.local_sync_failed()
                        && owned.save_metadata().inspect_err(|e| warn!("Saving the block map of export '{}' failed: {}", name, e)).is_ok();
                    match glidefs_kernels::export_lifecycle::reopen_close(owned.local_sync_failed(), map_saved) {
                        glidefs_kernels::export_lifecycle::Reopen::Close => break (true, 0u64, None),
                        glidefs_kernels::export_lifecycle::Reopen::Keep => {
                            let owed = (owned.dirty_block_count() + owned.syncing_block_count()).max(1);
                            warn!("Export '{}' keeps its cache: it cannot be opened again from its files, {} blocks are drained first", name, owed);
                            return Self::teardown_outcome(owed, false, false, 0, retain, Some(Arc::new(owned)), gate, inc, content_store, pack_index_cache, volume_manifest, metrics);
                        }
                    }
                }
                Ok(owned) => match owned.shutdown().await {
                    Ok(draining) => {
                        draining.finish();
                        info!("Export '{}' torn down cleanly", name);
                        break (true, 0u64, None);
                    }
                    Err(e) => {
                        warn!("Failed to close the cache of export '{}': {} — the detach is not reported", name, e);
                        break (false, 0u64, None);
                    }
                },
                Err(arc) if waited < CACHE_REF_WAIT_POLLS => {
                    waited += 1;
                    cache = arc;
                    tokio::time::sleep(CACHE_REF_WAIT_POLL).await;
                }
                Err(arc) => {
                    let others = (Arc::strong_count(&arc) as u64).saturating_sub(1).max(1);
                    warn!("Export '{}' cache is still held by {} other reference(s): the detach is not reported", name, others);
                    break (false, others, Some(arc));
                }
            }
        };

        Self::teardown_outcome(remaining, attempt, metadata_saved, refs_left, retain, kept, gate, inc, content_store, pack_index_cache, volume_manifest, metrics)
    }

    /// What a teardown owes and keeps (`detach_handoff::teardown_end`).
    #[allow(clippy::too_many_arguments)]
    fn teardown_outcome(
        remaining: u64,
        attempted: bool,
        metadata_saved: bool,
        refs_left: u64,
        retain: bool,
        kept: Option<Arc<WriteCache<Active>>>,
        gate: Arc<WriteGate>,
        inc: u128,
        content_store: Arc<ContentStore>,
        pack_index_cache: Arc<PackIndexCache>,
        volume_manifest: Arc<parking_lot::RwLock<VolumeManifest>>,
        metrics: Arc<ExportMetrics>,
    ) -> Teardown {
        let end = glidefs_kernels::detach_handoff::teardown_end(remaining, attempted, metadata_saved, refs_left, retain);
        let strand = match (end.loc, kept) {
            (glidefs_kernels::detach_handoff::Loc::Stranded, Some(cache)) => Some(Stranded { cache, content_store, pack_index_cache, volume_manifest, metrics, gate, inc }),
            _ => None,
        };
        Teardown { owed: end.owed, strand }
    }

    /// Create a minimal router for testing protocol handling.
    /// Uses a temporary directory and in-memory S3.
    #[cfg(test)]
    pub(crate) async fn new_for_test() -> Self {
        Self::new_for_test_with_store(Arc::new(object_store::memory::InMemory::new())).await
    }

    /// [`Self::new_for_test`] over a given store: a second node of the same bucket.
    #[cfg(test)]
    pub(crate) async fn new_for_test_with_store(s3: Arc<dyn ObjectStore>) -> Self {
        let temp_dir = tempfile::tempdir().expect("Failed to create test cache dir");
        Self::new_for_test_in(s3, temp_dir.path().to_path_buf(), Some(temp_dir)).await
    }

    #[cfg(test)]
    async fn new_for_test_in(s3: Arc<dyn ObjectStore>, cache_dir: std::path::PathBuf, temp_dir: Option<tempfile::TempDir>) -> Self {
        use crate::block::cache::SimpleBlockCache;

        let mut router = Self::new(RouterConfig {
            object_store: s3,
            db_path: "test".to_string(),
            cache_dir,
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(256 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10_000,
            base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .expect("failed to create test router");

        router._test_temp_dir = temp_dir;
        router
    }

    /// A second router over `store` and `of`'s cache directory: a handoff successor, which finds the token file its predecessor wrote.
    #[cfg(test)]
    pub(crate) async fn new_for_test_beside(s3: Arc<dyn ObjectStore>, of: &Self) -> Self {
        Self::new_for_test_in(s3, of.cache_dir.clone(), None).await
    }

    /// Create and attach at token (1, 1), as instd's `PUT` does: every handoff test hands off volumes attached with a token.
    #[cfg(test)]
    pub(crate) async fn create_attached_for_test(&self, config: crate::config::ExportConfig) {
        let name = config.name.clone();
        self.create_export(config, false, None, None).await.unwrap();
        assert_eq!(self.enforce_attach_fence(&name, 1, 1, None).await.unwrap(), crate::block::fence::Fence::Grant);
    }
}


/// The filesystem uuid of a bless, from the image's manifest digest (as `cli/bless.rs` does): the same image gives the same ext4 bytes and
/// the same content-addressed packs, so a bless run again after a failed cleanup publishes identical manifest content (`publish_base`
/// answers `AlreadyThere`) and succeeds. A random uuid makes the rerun a permanent `BaseConflict` (`mut_bless_uuid_random`).
fn bless_uuid(manifest_digest: &str) -> [u8; 16] {
    if cfg!(feature = "mut_bless_uuid_random") {
        return rand::random();
    }
    crate::oci::ext4_store::deterministic_uuid(manifest_digest)
}

#[cfg(test)]
mod tests {

    /// `mut_pressure_timeout_uncounted`: a pressure flush that outlives its budget is counted, one that finishes is not.
    #[tokio::test]
    async fn a_pressure_flush_that_times_out_is_counted() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        let ok = router.within_pressure_budget(std::time::Duration::from_secs(5), async {}).await;
        assert!(ok && router.pressure_flush_timeouts() == 0);
        let ok = router.within_pressure_budget(std::time::Duration::from_millis(20), std::future::pending()).await;
        assert!(!ok);
        assert_eq!(router.pressure_flush_timeouts(), 1);
    }
    use super::*;
    use crate::block::cache::SimpleBlockCache;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tempfile::TempDir;

    /// OCI-5 (`mut_oci5_today`): a disk or base named like a sidecar of a manifest is refused by the router's name check.
    #[test]
    fn test_a_name_shaped_like_a_sidecar_is_refused() {
        for n in ["x.boot-set", "x.boot-set.meta", "x.runspec", "x.hot-set"] {
            assert!(validate_export_name(n).is_err(), "{n}");
        }
        assert!(validate_export_name("ubuntu-22.04").is_ok());
    }

    /// A purge deletes the image-index entry it read, at the version it read (`delete_own_image_entry`): an entry a promote registered between the plan's
    /// read and the delete is left (`Ok(false)`, and the plan reads it again). Red under `mut_image_entry_delete_unconditional` (main's unconditional
    /// DELETE removes the promote's entry). Liveness partner: at the version read, the entry goes; a read with no ETag is an error, never an
    /// unconditional delete.
    #[tokio::test]
    async fn an_image_entry_registered_after_the_purge_read_is_not_deleted() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.save_image_entry(&ImageEntry::new("vol", "vol", "vol")).await.unwrap();
        let (_, read_etag) = router.load_image_entry_versioned("vol").await.unwrap().expect("the entry is there");
        assert!(read_etag.is_some(), "the in-memory store returns an ETag");
        // A promote registers its entry under the name between the plan's read and the delete.
        let json = serde_json::to_vec(&ImageEntry::new("vol", "elsewhere", "vol")).unwrap();
        router.object_store.put(&router.index_image_path("vol"), json.into()).await.unwrap();
        assert!(!router.delete_own_image_entry("vol", read_etag.as_deref()).await.unwrap(), "another version stands: left");
        let kept = router.load_image_entry("vol").await.unwrap().expect("the promote's entry was not deleted");
        assert_eq!(kept.pool, "elsewhere");
        let (_, current) = router.load_image_entry_versioned("vol").await.unwrap().unwrap();
        assert!(router.delete_own_image_entry("vol", None).await.is_err(), "no ETag, no delete");
        assert!(router.delete_own_image_entry("vol", current.as_deref()).await.unwrap(), "at the version read it goes");
        assert!(router.load_image_entry("vol").await.unwrap().is_none());
        assert!(router.delete_own_image_entry("vol", current.as_deref()).await.unwrap(), "already gone is done");
    }

    /// `readiness_check`: two checks never share a probe file (`mut_readiness_shared_probe`), so one's remove cannot fail the other's.
    #[tokio::test]
    async fn readiness_probes_are_distinct_files() {
        let router = ExportRouter::new_for_test().await;
        assert_ne!(router.readiness_probe().unwrap().file_name(), router.readiness_probe().unwrap().file_name());
    }

    /// `readiness_check`: concurrent checks on a healthy cache directory all report it writable (each probes its own file).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_readiness_checks_all_see_a_writable_cache() {
        let router = Arc::new(ExportRouter::new_for_test().await);
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let r = Arc::clone(&router);
            tasks.push(tokio::spawn(async move {
                let mut unwritable = 0u32;
                for _ in 0..50 {
                    if !r.readiness_check().await.cache_writable {
                        unwritable += 1;
                    }
                }
                unwritable
            }));
        }
        let mut bad = 0;
        for t in tasks {
            bad += t.await.unwrap();
        }
        assert_eq!(bad, 0, "a healthy cache directory was reported unwritable by a racing probe");
    }

    /// OCI-3 (`mut_oci3_today`): a bless that fails leaves no `manifests/bless-oci-{name}` behind in the pool (it would be a live root pinning
    /// the packs the bless uploaded).
    #[tokio::test]
    async fn test_a_failed_bless_removes_its_scratch_manifest() {
        let router = ExportRouter::new_for_test().await;
        let cs = ContentStore::new_for_test(Arc::clone(&router.object_store), "test/exports/pfx");
        cs.put_manifest("bless-oci-img", b"scratch".to_vec(), None).await.unwrap();
        assert!(cs.head_manifest("bless-oci-img").await.unwrap());
        let r = router.run_bless_oci_task("pfx", "img", "127.0.0.1:1/never/there:tag", oci_registry::Credentials::Anonymous, true).await;
        assert!(r.is_err(), "the registry is unreachable");
        assert!(!cs.head_manifest("bless-oci-img").await.unwrap(), "the scratch manifest was left in the pool");
    }

    /// What the node remembers of failed blesses is bounded, holds each name once, and a new try forgets the old failure.
    #[test]
    fn failed_blesses_are_remembered_up_to_a_bound() {
        let status = BlessStatus { state: "pulling".to_string(), oci_image: "i".to_string(), error: None };
        let mut b = Blesses::default();
        for i in 0..FAILED_BLESSES_KEPT + 10 {
            assert!(b.start(&format!("p/{i}"), &status).is_none());
            b.end(&format!("p/{i}"), Some("no".to_string()));
        }
        assert_eq!((b.running.len(), b.failed.len()), (0, FAILED_BLESSES_KEPT));
        assert_eq!(b.failed.front().unwrap().0, "p/10", "the oldest go first");
        assert!(b.start("p/20", &status).is_none());
        assert!(b.start("p/20", &status).is_some(), "it runs already");
        assert!(b.failed.iter().all(|(k, _)| k != "p/20"));
        b.end("p/20", None);
        assert!(b.running.is_empty() && b.failed.iter().all(|(k, _)| k != "p/20"), "a completed bless is in the store, not here");
    }

    /// OCI-8 (`mut_oci8_today`): the HTTP bless checks the name is free when the request arrives and publishes minutes later. A base another
    /// node's bless (other content) or a promote published meanwhile is not replaced; the loser is a conflict. The same content under another
    /// fence stamp is already there.
    #[tokio::test]
    async fn a_bless_never_replaces_a_base_another_writer_published() {
        let router = ExportRouter::new_for_test().await;
        let cs = ContentStore::new_for_test(Arc::clone(&router.object_store), "test/exports/pfx");
        let bytes = |size: u64, generation: u64| {
            let mut vm = VolumeManifest::new(size, 131072);
            vm.generation = generation;
            vm.serialize().unwrap()
        };
        let (a, b) = (bytes(1024 * 1024, 1), bytes(2 * 1024 * 1024, 2));
        ExportRouter::publish_blessed_base(&cs, "img", "bases/img", a.clone(), None).await.unwrap();
        let r = ExportRouter::publish_blessed_base(&cs, "img", "bases/img", b.clone(), None).await;
        assert!(matches!(r, Err(RouterError::BaseConflict(_))), "got {r:?}");
        assert_eq!(cs.get_manifest("bases/img").await.unwrap().unwrap().0, a, "another writer's base was replaced");
        ExportRouter::publish_blessed_base(&cs, "img", "bases/img", bytes(1024 * 1024, 9), None).await.unwrap();
        assert_eq!(cs.get_manifest("bases/img").await.unwrap().unwrap().0, a, "the same content is a no-op");
        ExportRouter::publish_blessed_base(&cs, "other", "bases/other", b.clone(), None).await.unwrap();
        assert_eq!(cs.get_manifest("bases/other").await.unwrap().unwrap().0, b);
    }

    /// OCI-8: every CLI bless publishes its base through `ContentStore::publish_base`, none through a replacing PUT.
    #[test]
    fn every_bless_publishes_its_base_through_the_verdict() {
        let src = include_str!("../cli/bless.rs");
        let prod = src.split("#[cfg(test)]").next().unwrap();
        assert!(!prod.contains("replace_manifest_published(&manifest_key"), "a bless replaces its base");
        assert_eq!(prod.matches("publish_base(&content_store, &name, &manifest_key").count(), 3, "run_bless, run_bless_oci, run_bless_oci_erofs");
    }

    fn fast_test_policy() -> SupervisorPolicy {
        SupervisorPolicy {
            max_consecutive_panics: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(10),
            stable_threshold: Duration::from_secs(60), // never trips in fast tests
        }
    }

    /// Generic supervisor loop survives a single panic and re-spawns the inner
    /// task with the next-attempt closure. After the second attempt completes
    /// cleanly the supervisor exits without marking degraded.
    #[tokio::test]
    async fn supervisor_loop_restarts_after_one_panic() {
        let metrics = Arc::new(ExportMetrics::new());
        let (tx, rx) = watch::channel(false);
        let attempt = Arc::new(AtomicU32::new(0));
        let attempt_clone = Arc::clone(&attempt);
        let metrics_clone = Arc::clone(&metrics);
        let tx_clone = tx.clone();

        run_supervisor_loop(
            "test-restart",
            rx,
            metrics_clone,
            fast_test_policy(),
            move || {
                let attempt = Arc::clone(&attempt_clone);
                let tx = tx_clone.clone();
                async move {
                    let n = attempt.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        panic!("simulated inner panic");
                    }
                    // Second attempt: signal shutdown so the loop exits clean.
                    let _ = tx.send(true);
                }
            },
        )
        .await;

        assert_eq!(
            attempt.load(Ordering::SeqCst),
            2,
            "expected exactly 2 attempts (first panicked, second succeeded)",
        );
        assert_eq!(metrics.flush_task_panics.load(Ordering::Relaxed), 1);
        assert_eq!(
            metrics.flush_degraded.load(Ordering::Relaxed),
            0,
            "should not be degraded after a single panic + recovery",
        );
    }

    /// Supervisor gives up after `max_consecutive_panics` and marks the
    /// export degraded.
    #[tokio::test]
    async fn supervisor_loop_marks_degraded_after_repeated_panics() {
        let metrics = Arc::new(ExportMetrics::new());
        let (_tx, rx) = watch::channel(false);
        let attempt = Arc::new(AtomicU32::new(0));
        let attempt_clone = Arc::clone(&attempt);
        let metrics_clone = Arc::clone(&metrics);

        run_supervisor_loop(
            "test-degraded",
            rx,
            metrics_clone,
            fast_test_policy(),
            move || {
                let attempt = Arc::clone(&attempt_clone);
                async move {
                    attempt.fetch_add(1, Ordering::SeqCst);
                    panic!("always panic");
                }
            },
        )
        .await;

        // 3 attempts (cap=3) before giving up.
        assert_eq!(attempt.load(Ordering::SeqCst), 3);
        assert_eq!(metrics.flush_task_panics.load(Ordering::Relaxed), 3);
        assert_eq!(
            metrics.flush_degraded.load(Ordering::Relaxed),
            1,
            "should mark degraded after exceeding the consecutive panic cap",
        );
    }

    /// Supervisor exits cleanly when the inner returns Ok(()) without
    /// panicking — does not increment counters.
    #[tokio::test]
    async fn supervisor_loop_clean_inner_exit() {
        let metrics = Arc::new(ExportMetrics::new());
        let (tx, rx) = watch::channel(false);
        let metrics_clone = Arc::clone(&metrics);
        let tx_clone = tx.clone();

        run_supervisor_loop(
            "test-clean",
            rx,
            metrics_clone,
            fast_test_policy(),
            move || {
                let tx = tx_clone.clone();
                async move {
                    // Signal shutdown so the supervisor sees the change
                    // alongside our clean Ok(()) return and stops looping.
                    let _ = tx.send(true);
                }
            },
        )
        .await;

        assert_eq!(metrics.flush_task_panics.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.flush_degraded.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn create_export_returns_error_when_at_max() {
        let temp = TempDir::new().unwrap();
        // Build a router with max_exports=2 by going through RouterConfig
        // (the test helper above hardcodes 10_000 for normal tests).
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let router = ExportRouter::new(RouterConfig {
            object_store: s3,
            db_path: "test".to_string(),
            cache_dir: temp.path().to_path_buf(),
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 2,
            base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .unwrap();

        let make = |name: &str| ExportConfig {
            name: name.to_string(),
            size_gb: 0.001,
            s3_prefix: None,
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router.create_export(make("a"), false, None, None).await.unwrap();
        router.create_export(make("b"), false, None, None).await.unwrap();
        let err = router
            .create_export(make("c"), false, None, None)
            .await
            .expect_err("third export must be rejected");
        assert!(
            matches!(err, RouterError::ExportLimitReached { current: 2, max: 2, .. }),
            "expected ExportLimitReached, got {:?}",
            err,
        );

        // Idempotent re-create of an existing name still succeeds.
        router.create_export(make("a"), false, None, None).await.unwrap();
    }

    /// Aborting the supervisor's outer task aborts the in-flight inner via
    /// the `AbortOnDrop` guard.
    #[tokio::test]
    async fn supervisor_loop_abort_propagates_to_inner() {
        let metrics = Arc::new(ExportMetrics::new());
        let (_tx, rx) = watch::channel(false);
        let inner_done = Arc::new(AtomicU32::new(0));
        let inner_done_clone = Arc::clone(&inner_done);
        let metrics_clone = Arc::clone(&metrics);

        let supervisor = task::spawn_supervised("supervisor-abort-test", async move {
            run_supervisor_loop(
                "test-abort",
                rx,
                metrics_clone,
                fast_test_policy(),
                move || {
                    let done = Arc::clone(&inner_done_clone);
                    async move {
                        // Run forever; only exit on abort.
                        std::future::pending::<()>().await;
                        done.fetch_add(1, Ordering::SeqCst);
                    }
                },
            )
            .await;
        });

        // Give the supervisor a moment to spawn its inner task.
        tokio::time::sleep(Duration::from_millis(50)).await;
        supervisor.abort();
        let _ = supervisor.await;

        // The inner future was pending forever; if the abort guard worked,
        // it never ran the `done.fetch_add` line.
        assert_eq!(inner_done.load(Ordering::SeqCst), 0);
    }

    async fn create_test_router(temp_dir: &TempDir) -> ExportRouter {
        create_test_router_on(temp_dir, Arc::new(object_store::memory::InMemory::new())).await
    }

    async fn create_test_router_on(temp_dir: &TempDir, s3: Arc<dyn ObjectStore>) -> ExportRouter {
        ExportRouter::new(RouterConfig {
            object_store: s3,
            db_path: "test".to_string(),
            cache_dir: temp_dir.path().to_path_buf(),
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(256 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10_000,
            base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .expect("failed to create test router")
    }

    // ---- a lost reply holds no attach up (`request_bound`) ------------------------------------------------------------------------------------------------

    /// An in-memory store whose PUTs or GETs of keys containing `needle` stall: the first `times` of them, for `for_secs` (`None`: never answered).
    #[derive(Debug, Default)]
    struct StallStore {
        inner: object_store::memory::InMemory,
        stall: parking_lot::Mutex<Option<Stall>>,
        stalled: tokio::sync::Notify,
    }

    #[derive(Debug, Clone, Copy)]
    struct Stall {
        verb: &'static str,
        needle: &'static str,
        times: u32,
        for_secs: Option<u64>,
    }

    impl StallStore {
        async fn gate(&self, verb: &'static str, key: &object_store::path::Path) {
            let hit = {
                let mut stall = self.stall.lock();
                match stall.as_mut() {
                    Some(s) if s.verb == verb && s.times > 0 && key.as_ref().contains(s.needle) => {
                        s.times -= 1;
                        Some(s.for_secs)
                    }
                    _ => None,
                }
            };
            if let Some(for_secs) = hit {
                self.stalled.notify_one();
                match for_secs {
                    Some(n) => tokio::time::sleep(std::time::Duration::from_secs(n)).await,
                    None => std::future::pending().await,
                }
            }
        }
    }

    impl std::fmt::Display for StallStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("StallStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for StallStore {
        async fn put_opts(&self, l: &object_store::path::Path, p: object_store::PutPayload, o: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            self.gate("put", l).await;
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(&self, l: &object_store::path::Path, o: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &object_store::path::Path, o: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            self.gate("get", l).await;
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(&self, p: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(&self, p: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    /// A router holding `src` with one dirty block, over a store that stalls as `stall` says from here on.
    async fn stalling_setup(temp: &TempDir, stall: Stall) -> (Arc<ExportRouter>, Arc<StallStore>) {
        let store = Arc::new(StallStore::default());
        let router = Arc::new(create_test_router_on(temp, store.clone()).await);
        router.create_export(test_export_config("src"), false, None, None).await.unwrap();
        router.get_handler("src").await.unwrap().write(0, &[0xAA; 4096], false).await.unwrap();
        *store.stall.lock() = Some(stall);
        (router, store)
    }

    /// The reply to a pack PUT made under the flush lock never comes. An attach, which takes that lock, is answered inside the 30 s its caller
    /// waits; the flush fails visibly and the next one publishes the block.
    #[tokio::test]
    async fn an_attach_is_answered_while_a_pack_put_is_never_answered() {
        let temp = TempDir::new().unwrap();
        let (router, store) = stalling_setup(&temp, Stall { verb: "put", needle: "/p/", times: 1, for_secs: None }).await;
        let drain = tokio::spawn({
            let router = Arc::clone(&router);
            async move { router.drain_export("src").await }
        });
        store.stalled.notified().await;
        tokio::time::pause();
        let attach = tokio::time::timeout(std::time::Duration::from_secs(30), router.enforce_attach_fence("src", 1, 1, None)).await;
        assert_eq!(attach.expect("the attach waited past its caller").unwrap(), crate::block::fence::Fence::Grant);
        assert!(drain.await.unwrap().is_err(), "a flush whose upload was given up fails visibly");
        router.drain_export("src").await.expect("the next flush publishes the block");
        assert_eq!(router.exports.get("src").unwrap().cache.dirty_block_count(), 0);
    }

    /// An attach stops an upload and copies nothing: the blocks stay claimed in the flushing file. The guest writes over one of them, a checkpoint
    /// runs, and the next flush uploads what is left from that file and the rest from the active one. Another node reads all of it.
    #[tokio::test]
    async fn a_flush_an_attach_stopped_goes_on_from_the_flushing_file() {
        const BLOCK: usize = 128 * 1024;
        let (temp, elsewhere) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let (router, store) = stalling_setup(&temp, Stall { verb: "put", needle: "/p/", times: 1, for_secs: None }).await;
        let handler = router.get_handler("src").await.unwrap();
        handler.write(BLOCK as u64, &[0xBB; BLOCK], false).await.unwrap();
        let drain = tokio::spawn({
            let router = Arc::clone(&router);
            async move { router.drain_export("src").await }
        });
        store.stalled.notified().await;
        assert_eq!(router.enforce_attach_fence("src", 1, 1, None).await.unwrap(), crate::block::fence::Fence::Grant);
        assert!(drain.await.unwrap().is_err(), "a flush whose upload was given up fails visibly");
        let cache = Arc::clone(&router.exports.get("src").unwrap().cache);
        assert_eq!((cache.dirty_block_count(), cache.syncing_block_count()), (0, 2), "a claimed block was copied back");

        handler.write(BLOCK as u64 + 4096, &[0xCC; 4096], false).await.unwrap();
        cache.checkpoint().await.unwrap();
        assert_eq!((cache.dirty_block_count(), cache.syncing_block_count()), (1, 1));
        let mut wrote = vec![0u8; 2 * BLOCK];
        wrote[..4096].fill(0xAA);
        wrote[BLOCK..].fill(0xBB);
        wrote[BLOCK + 4096..BLOCK + 8192].fill(0xCC);
        assert!(handler.read(0, 2 * BLOCK as u32).await.unwrap()[..] == wrote[..], "a read while the flush is stopped");

        router.drain_export("src").await.expect("the next flush publishes every block");
        assert_eq!((cache.dirty_block_count(), cache.syncing_block_count()), (0, 0));
        assert!(!temp.path().join("src.flushing").exists(), "the flushing file goes once nothing needs it");
        drop((handler, cache));
        router.detach_export("src").await.unwrap();
        let other = create_test_router_on(&elsewhere, store.clone()).await;
        other.create_export(test_export_config("src"), false, None, None).await.unwrap();
        let read = other.get_handler("src").await.unwrap().read(0, 2 * BLOCK as u32).await.unwrap();
        assert!(read[..] == wrote[..], "the store holds what the guest wrote");
    }

    /// A list, or a GET of one export, waits for a superblock the store never answers. It holds no export open: the detach is reported.
    #[tokio::test]
    async fn a_detach_does_not_wait_for_a_list_of_the_exports() {
        for whole_list in [true, false] {
            let (first, second) = (TempDir::new().unwrap(), TempDir::new().unwrap());
            let (writer, store) = stalling_setup(&first, Stall { verb: "get", needle: "/p/", times: 0, for_secs: None }).await;
            writer.detach_export("src").await.expect("the writer's detach");
            let router = Arc::new(create_test_router_on(&second, store.clone()).await);
            router.create_export(test_export_config("src"), false, None, None).await.unwrap();
            *store.stall.lock() = Some(Stall { verb: "get", needle: "/p/", times: u32::MAX, for_secs: None });
            let asked = tokio::spawn({
                let router = Arc::clone(&router);
                async move { if whole_list { router.list_exports().await } else { router.get_export_info("src").await.into_iter().collect() } }
            });
            store.stalled.notified().await;
            tokio::time::pause();
            router.detach_export("src").await.expect("a request that only reads holds no export open");
            let rows = asked.await.unwrap();
            assert_eq!(rows.iter().map(|r| (r.name.as_str(), r.fs_used_bytes)).collect::<Vec<_>>(), [("src", None)]);
            tokio::time::resume();
        }
    }

    /// A link on which a pack PUT takes 25 s, past the bound of its first try: the tries that follow wait longer, and one lands.
    #[tokio::test]
    async fn an_upload_slower_than_its_bound_lands_on_a_later_try() {
        let temp = TempDir::new().unwrap();
        let (router, store) = stalling_setup(&temp, Stall { verb: "put", needle: "/p/", times: u32::MAX, for_secs: Some(25) }).await;
        let drain = tokio::spawn({
            let router = Arc::clone(&router);
            async move {
                let mut failed = 0;
                while router.drain_export("src").await.is_err() {
                    failed += 1;
                    assert!(failed < 4, "the upload never lands");
                }
                failed
            }
        });
        store.stalled.notified().await;
        tokio::time::pause();
        let failed = drain.await.unwrap();
        assert!(failed >= 1, "the first try is given up before 25 s");
        assert_eq!(router.exports.get("src").unwrap().cache.dirty_block_count(), 0);
    }

    /// The reply to the head read an attach makes never comes: the read is sent again, and the attach is answered.
    #[tokio::test]
    async fn an_attach_whose_head_read_is_never_answered_reads_again() {
        let temp = TempDir::new().unwrap();
        let (router, _store) = stalling_setup(&temp, Stall { verb: "get", needle: "/h/", times: 1, for_secs: None }).await;
        tokio::time::pause();
        let attach = tokio::time::timeout(std::time::Duration::from_secs(30), router.enforce_attach_fence("src", 1, 1, None)).await;
        assert_eq!(attach.expect("the attach waited past its caller").unwrap(), crate::block::fence::Fence::Grant);
    }

    fn test_export_config(name: &str) -> ExportConfig {
        ExportConfig {
            name: name.to_string(),
            size_gb: 0.01, // 10MB
            s3_prefix: None,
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

    // ---- a cleared writer mark says the store has everything: nothing is acknowledged after it ----------------------------------------------------------------

    /// A stop drains and clears the writer mark while a ublk queue still holds the handler and keeps delivering the guest's writes. A write after
    /// the clear is not acknowledged; a fresh cache elsewhere attaches and reads exactly what was.
    #[tokio::test]
    async fn bug_repro_a_stop_acknowledges_no_write_after_it_cleared_the_mark() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (da, db) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        a.create_export(test_export_config("vol-stop"), false, None, None).await.unwrap();
        let guest = a.get_handler("vol-stop").await.unwrap();
        guest.write(0, &[0xA0; 4096], false).await.unwrap();
        // Owed only for the reference the guest's queue still holds, as under ublk.
        let _ = a.shutdown().await;
        assert_eq!(head_of(&a, "vol-stop").await.mark, 0, "the stop drained and cleared the mark");

        let late = tokio::time::timeout(Duration::from_secs(2), guest.write(0, &[0xB1; 4096], true)).await;
        let b = create_test_router_on(&db, Arc::clone(&s3)).await;
        b.create_export(test_export_config("vol-stop"), false, None, None).await.unwrap();
        let read = b.get_handler("vol-stop").await.unwrap().read(0, 4096).await.unwrap()[0];
        assert!(!matches!(late, Ok(Ok(()))), "0xb1 was acknowledged after the mark was cleared; another node attached and reads {read:#x}");
        assert_eq!(read, 0xA0);
    }

    /// Writes racing the teardown: every one that was acknowledged is in the store when the mark is gone. A stop and a detach.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bug_repro_a_write_racing_the_teardown_is_in_the_store_or_unacknowledged() {
        for stop in [true, false] {
            let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let (da, db) = (TempDir::new().unwrap(), TempDir::new().unwrap());
            let a = create_test_router_on(&da, Arc::clone(&s3)).await;
            a.create_export(test_export_config("vol-race"), false, None, None).await.unwrap();
            let guest = a.get_handler("vol-race").await.unwrap();
            guest.write(0, &1u64.to_le_bytes().repeat(512), false).await.unwrap();
            let acked = Arc::new(AtomicU64::new(1));
            let writer = tokio::spawn({
                let (guest, acked) = (Arc::clone(&guest), Arc::clone(&acked));
                async move {
                    let mut n = 1u64;
                    loop {
                        n += 1;
                        if guest.write(0, &n.to_le_bytes().repeat(512), false).await.is_err() {
                            break;
                        }
                        acked.store(n, Ordering::SeqCst);
                        // A gap longer than a drain pass, so the detach's drain before the device goes finds the export clean: under writes
                        // that never pause it gives up (`DrainIncomplete`) and the mark stays, which is not the race this test is about.
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            });
            if stop {
                let _ = a.shutdown().await;
            } else {
                let _ = a.detach_export("vol-race").await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            writer.abort();
            let _ = writer.await;
            assert_eq!(head_of(&a, "vol-race").await.mark, 0, "stop={stop}: drained and cleared");
            let b = create_test_router_on(&db, Arc::clone(&s3)).await;
            b.create_export(test_export_config("vol-race"), false, None, None).await.unwrap();
            let read = b.get_handler("vol-race").await.unwrap().read(0, 8).await.unwrap();
            let stored = u64::from_le_bytes(read[..8].try_into().unwrap());
            let acked = acked.load(Ordering::SeqCst);
            assert!(stored >= acked, "stop={stop}: write {acked} was acknowledged, a fresh attach reads write {stored}");
        }
    }

    /// Liveness: a write that never ends holds the stop for a bounded time, and the mark stays, so a fresh cache is refused rather than served
    /// without what the stop could not account for. The write is one held at the gate: a write whose backfill hangs fails at its own deadline
    /// (`ZC_SLOT_WAIT_DEADLINE_MS`), which is as long as [`END_WRITES_WAIT`], so it may end just before the stop gives up on it.
    #[tokio::test]
    async fn a_stop_with_a_write_that_never_ends_finishes_and_keeps_the_mark() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (da, db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&da, store.clone()).await;
        a.create_export(test_export_config("vol-hung"), false, None, None).await.unwrap();
        a.get_handler("vol-hung").await.unwrap().write(0, &[0xA0; 128 * 1024], false).await.unwrap();
        a.detach_export("vol-hung").await.unwrap();
        let b = create_test_router_on(&db, store.clone()).await;
        b.create_export(test_export_config("vol-hung"), false, None, None).await.unwrap();
        let marked = head_of(&b, "vol-hung").await.mark;
        assert_ne!(marked, 0);
        let gate = b.get_handler("vol-hung").await.unwrap().write_gate();
        let _running = gate.enter().unwrap();

        tokio::time::pause();
        let stopped = tokio::time::timeout(Duration::from_secs(25), b.shutdown()).await.expect("the stop is bounded");
        assert!(stopped.is_err(), "the stop says what it could not finish");
        assert_eq!(head_of(&b, "vol-hung").await.mark, marked, "the mark stays");
        let c = create_test_router_on(&dc, store.clone()).await;
        let err = c.create_export(test_export_config("vol-hung"), false, None, None).await.unwrap_err();
        assert!(matches!(&err, RouterError::Cache(CacheError::CacheLost { .. })), "{err}");
    }

    // ---- bug 22: a lost cache is refused, never silently rolled back --------------------------------------------------------------------------------------

    /// The writer mark the store's head of `name` holds (pool = name).
    async fn head_of(router: &ExportRouter, name: &str) -> crate::head::KernelHead {
        let heads = router.content_store_for_prefix(name).heads().unwrap();
        *heads.read(name).await.unwrap().expect("the head exists").head()
    }

    /// The head of `name` in pool `pool`.
    async fn head_in(router: &ExportRouter, pool: &str, name: &str) -> crate::head::KernelHead {
        let heads = router.content_store_for_prefix(pool).heads().unwrap();
        *heads.read(name).await.unwrap().expect("the head exists").head()
    }

    /// A volume `name` attached by a router over `dir` with its writer mark set: created and detached cleanly by another node first, so the head exists
    /// and the attach is the verdict's (a blank create births a head with no mark: see the bug-22 finding in the PR body).
    async fn attached_marked(s3: &Arc<dyn ObjectStore>, dir: &TempDir, name: &str) -> ExportRouter {
        let first = create_test_router_on(&TempDir::new().unwrap(), Arc::clone(s3)).await;
        first.create_export(test_export_config(name), false, None, None).await.unwrap();
        first.detach_export(name).await.unwrap();
        let b = create_test_router_on(dir, Arc::clone(s3)).await;
        b.create_export(test_export_config(name), false, None, None).await.unwrap();
        b
    }

    /// A volume attached on a node whose cache is then lost (a fresh directory attaches the same store) is refused `CacheLost`, with nothing opened and the
    /// refusal counted; the operator's rollback accepts the loss, counts it, and the next attach proceeds. Red under `mut_cache_loss_today` (main opens it).
    #[tokio::test]
    async fn a_fresh_cache_over_an_undrained_head_is_refused_until_the_operator_rolls_back() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (da, db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap(), TempDir::new().unwrap());
        // Node A creates the volume and leaves cleanly: no writer mark.
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        a.create_export(test_export_config("vol-lost"), false, None, None).await.unwrap();
        a.detach_export("vol-lost").await.unwrap();
        assert_eq!(head_of(&a, "vol-lost").await.mark, 0, "a clean detach leaves no mark");
        // Node B attaches (its seize sets its mark) and is lost with its cache before it drains.
        let b = create_test_router_on(&db, Arc::clone(&s3)).await;
        b.create_export(test_export_config("vol-lost"), false, None, None).await.unwrap();
        let marked = head_of(&b, "vol-lost").await;
        assert_ne!(marked.mark, 0, "an attach sets the writer mark");
        assert_eq!(marked.mark_since, marked.ver, "the mark records the head version it was set at");
        assert_eq!(std::fs::read(db.path().join("vol-lost.attach")).unwrap(), crate::block::local_record::seal(&marked.mark.to_le_bytes()), "the id the head holds is the one the directory holds");
        // Node C attaches the same volume with an empty cache.
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        let before = crate::failloud::count(crate::failloud::Leak::CacheLost);
        let err = c.create_export(test_export_config("vol-lost"), false, None, None).await.unwrap_err();
        assert!(
            matches!(&err, RouterError::Cache(CacheError::CacheLost { attach_id, since_version, .. }) if *attach_id == marked.mark && *since_version == marked.mark_since),
            "{err}"
        );
        assert_eq!(crate::failloud::count(crate::failloud::Leak::CacheLost), before + 1, "the refusal is counted (paged)");
        assert!(c.list_exports().await.is_empty(), "nothing was opened");
        assert!(!dc.path().join("vol-lost.attach").exists() && !dc.path().join("vol-lost.cache").exists(), "a refusal touches nothing");
        // The operator accepts the loss: one CAS, idempotent, counted. A live attach elsewhere is not an operator's to roll back.
        assert!(matches!(b.rollback_standing_for_test("vol-lost", "vol-lost").await, Err(RouterError::StillAttached(_))));
        assert_eq!(c.rollback_standing_for_test("vol-lost", "vol-lost").await.unwrap(), 1);
        assert_eq!(c.rollback_standing_for_test("vol-lost", "vol-lost").await.unwrap(), 1, "a second rollback finds nothing to accept");
        let after = head_of(&c, "vol-lost").await;
        assert_eq!((after.mark, after.mark_since, after.rollbacks), (0, 0, 1));
        // The rollback raised the head's token by one (it fences the writer that held the old one): the next placement's attach holds a token at least
        // that high, as a new lease revision does.
        let mut token = [0u8; 16];
        token[8..].copy_from_slice(&(after.tok as u64).to_le_bytes());
        std::fs::write(dc.path().join("vol-lost.token"), crate::block::local_record::seal(&token)).unwrap();
        c.create_export(test_export_config("vol-lost"), false, None, None).await.unwrap();
        assert_ne!(head_of(&c, "vol-lost").await.mark, 0, "the attach after the rollback sets its own mark");
    }

    // ---- a writer that re-opens its cache takes a new name --------------------------------------------------------------------------------------------

    /// A node's daemon dies with `names` attached (no drain, no clear: each head keeps its writer's mark): a new router over its directory.
    async fn crashed_and_restarted(router: ExportRouter, dir: &TempDir, s3: &Arc<dyn ObjectStore>) -> ExportRouter {
        router.stop_flush_schedulers().await;
        drop(router);
        create_test_router_on(dir, Arc::clone(s3)).await
    }

    /// The operator is told of writer `(M, S)`, that writer comes back with its cache intact, and the rollback he then sends is refused: what the
    /// writer acknowledges from then on is not dropped. Red under `mut_reopen_owes_nothing` and `mut_restamp_keeps_name` (the rollback is accepted).
    #[tokio::test]
    async fn a_rollback_named_before_the_writer_came_back_is_refused() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (da, db) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        a.create_export(test_export_config("vol-back"), false, None, None).await.unwrap();
        assert!(!a.exports.get("vol-back").unwrap().cache.restamp_owed(), "a create owes nothing");
        // Another node is refused, and names the writer.
        let b = create_test_router_on(&db, Arc::clone(&s3)).await;
        let err = b.create_export(test_export_config("vol-back"), false, None, None).await.unwrap_err();
        let RouterError::Cache(CacheError::CacheLost { attach_id, since_version, .. }) = err else { panic!("{err}") };

        let a = crashed_and_restarted(a, &da, &s3).await;
        a.create_export(test_export_config("vol-back"), false, None, None).await.unwrap();
        a.await_restamps(None).await;
        assert_eq!(a.restamps_owed(), 0);
        let back = head_of(&a, "vol-back").await;
        assert_eq!(back.mark, attach_id, "the same writer");
        assert!(back.mark_since > since_version, "under a new name: {back:?}");

        let late = b.rollback_export("vol-back", "vol-back", attach_id, since_version).await;
        assert!(matches!(late, Err(RouterError::MarkMoved(_))), "{late:?}");
        // The writer is not fenced: what it writes now is published.
        a.get_handler("vol-back").await.unwrap().write(0, &[7; 4096], false).await.unwrap();
        a.drain_export("vol-back").await.unwrap();
        assert_eq!(head_of(&a, "vol-back").await.mark_since, back.mark_since, "a commit keeps the name");
    }

    /// A store that takes no head write fails no open: every volume serves after one shared wait, is counted as owing, and lands once the store
    /// answers. Its own commit afterwards is not stale.
    #[tokio::test]
    async fn a_restart_over_a_store_that_takes_no_head_write_serves_and_restamps_later() {
        let store = Arc::new(StallStore::default());
        let s3: Arc<dyn ObjectStore> = store.clone();
        let dir = TempDir::new().unwrap();
        let a = create_test_router_on(&dir, Arc::clone(&s3)).await;
        let names = ["r0", "r1", "r2"];
        let mut before = Vec::new();
        for name in names {
            a.create_export(test_export_config(name), false, None, None).await.unwrap();
            before.push(head_of(&a, name).await);
        }
        let a = crashed_and_restarted(a, &dir, &s3).await;
        *store.stall.lock() = Some(Stall { verb: "put", needle: "/h/", times: u32::MAX, for_secs: None });
        let started = std::time::Instant::now();
        for name in names {
            a.create_export(test_export_config(name), false, None, None).await.unwrap();
        }
        a.await_restamps(None).await;
        let waited = started.elapsed();
        assert!(waited < RESTAMP_WAIT * 2, "one bound for all of them, not one each: {waited:?}");
        assert_eq!(a.restamps_owed(), names.len());
        a.get_handler("r0").await.unwrap().write(0, &[9; 4096], false).await.expect("it serves");

        *store.stall.lock() = None;
        let settled = async {
            while a.restamps_owed() != 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        // The hung tries are given up at `HEAD_WRITE_TIMEOUT` and tried again.
        tokio::time::timeout(Duration::from_secs(60), settled).await.expect("the restamps land once the store answers");
        for (name, old) in names.iter().zip(before) {
            let now = head_of(&a, name).await;
            assert_eq!(now.mark, old.mark);
            assert!(now.mark_since > old.mark_since, "{name}: {now:?}");
        }
        a.drain_export("r0").await.expect("the writer's commit after its restamp lands");
    }

    /// A restart adds exactly one head write per marked volume, and its added time is printed (n=30) with the measurement's store.
    #[tokio::test]
    #[ignore = "measurement"]
    async fn measure_restart_restamp() {
        for volumes in [1usize, 100] {
            let mut ms = Vec::new();
            for _ in 0..30 {
                let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
                let dir = TempDir::new().unwrap();
                let a = create_test_router_on(&dir, Arc::clone(&s3)).await;
                for i in 0..volumes {
                    a.create_export(test_export_config(&format!("m{i}")), false, None, None).await.unwrap();
                }
                let a = crashed_and_restarted(a, &dir, &s3).await;
                let started = std::time::Instant::now();
                futures::stream::StreamExt::collect::<Vec<_>>(futures::stream::StreamExt::buffer_unordered(
                    futures::stream::iter((0..volumes).map(|i| a.create_export(test_export_config(&format!("m{i}")), false, None, None))),
                    16,
                ))
                .await
                .into_iter()
                .for_each(|r| r.unwrap());
                a.await_restamps(None).await;
                assert_eq!(a.restamps_owed(), 0);
                ms.push(started.elapsed().as_secs_f64() * 1000.0);
                a.stop_flush_schedulers().await;
            }
            ms.sort_by(f64::total_cmp);
            println!("MEASURE volumes={volumes} n={} restart_ms p50={:.2} p95={:.2}", ms.len(), ms[14], ms[28]);
        }
    }

    /// Bug 29 (finding: not a bug, the refusal is the safe one). `POST /drain` publishes what is dirty and leaves the export attached and writable, so
    /// the head cannot say a later fresh cache lost nothing: a write acked after the drain is unpublished and the head is not touched to say so.
    /// A drain without a detach therefore keeps the writer mark, and a fresh cache over it is refused `CacheLost`; the write below is exactly what the
    /// refusal protects. Only the detach teardown, which quiesces first, clears the mark (`a_detach_clears_the_mark_so_a_fresh_cache_proceeds`).
    #[tokio::test]
    async fn bug_repro_a_drain_without_detach_keeps_the_mark_because_the_export_can_still_write() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let b = attached_marked(&s3, &db, "vol-drain").await;
        let marked = head_of(&b, "vol-drain").await;
        assert_ne!(marked.mark, 0);
        let h = b.get_handler("vol-drain").await.unwrap();
        h.write(0, &[0xAB; 4096], true).await.unwrap();
        b.drain_export("vol-drain").await.unwrap();
        assert_eq!(head_of(&b, "vol-drain").await.mark, marked.mark, "a drain alone leaves the writer mark");
        // The export is still writable: this write is acked, unpublished, and the head says nothing new.
        h.write(4096, &[0xCD; 4096], true).await.unwrap();
        assert_eq!(head_of(&b, "vol-drain").await.mark, marked.mark, "the acked write above is covered by the standing mark");
        // The host is lost with its cache: a fresh cache is refused, so that write is never silently dropped.
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        let err = c.create_export(test_export_config("vol-drain"), false, None, None).await.unwrap_err();
        assert!(matches!(&err, RouterError::Cache(CacheError::CacheLost { attach_id, .. }) if *attach_id == marked.mark), "{err}");
    }

    /// The other half: the detach teardown quiesces, drains and clears the mark, and then a fresh cache proceeds with no rollback.
    #[tokio::test]
    async fn a_detach_clears_the_mark_so_a_fresh_cache_proceeds() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let b = attached_marked(&s3, &db, "vol-detach").await;
        assert_ne!(head_of(&b, "vol-detach").await.mark, 0);
        b.get_handler("vol-detach").await.unwrap().write(0, &[0xAB; 4096], true).await.unwrap();
        b.drain_export("vol-detach").await.unwrap();
        b.detach_export("vol-detach").await.unwrap();
        assert_eq!(head_of(&b, "vol-detach").await.mark, 0, "a detach clears the mark");
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        c.create_export(test_export_config("vol-detach"), false, None, None).await.expect("a fresh cache proceeds over a cleared mark");
        assert_eq!(head_of(&c, "vol-detach").await.rollbacks, 0, "no rollback was needed");
    }

    /// Every writer attach decides through the verdict and sets the mark (bug 22), not only the router's open: an in-place fork (a reconstitute into the
    /// volume's own name) over a fresh cache and an undrained foreign mark is refused `CacheLost`, with the head's mark untouched. Red under
    /// `mut_cache_loss_today` (main seizes it).
    #[tokio::test]
    async fn an_in_place_fork_on_a_fresh_cache_over_a_foreign_mark_is_refused() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let b = attached_marked(&s3, &db, "vol-fork").await;
        let marked = head_of(&b, "vol-fork").await;
        assert_ne!(marked.mark, 0);
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        let err = c.create_export(test_export_config("vol-fork"), false, Some("vol-fork"), None).await.unwrap_err();
        assert!(matches!(&err, RouterError::Cache(CacheError::CacheLost { attach_id, .. }) if *attach_id == marked.mark), "{err}");
        assert_eq!(head_of(&c, "vol-fork").await.mark, marked.mark, "the refusal left the foreign mark where it was");
        assert!(c.list_exports().await.is_empty());
    }

    /// The seize every non-open writer attach uses (`WriteCache::seize_marked`: the create retry's, the in-place fork's, the handoff successor's) refuses
    /// an empty cache over a foreign mark and writes nothing, replays its own mark, and sets its own on a head with none.
    #[tokio::test]
    async fn seize_marked_refuses_an_empty_cache_over_a_foreign_mark() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let b = attached_marked(&s3, &db, "vol-seize").await;
        let marked = head_of(&b, "vol-seize").await;
        let heads = b.content_store_for_prefix("vol-seize").heads().unwrap();
        let config = WriteCacheConfig { cache_dir: dc.path().to_path_buf(), device_name: "vol-seize".into(), device_size: 1 << 20, block_size: 4096 };
        let empty = WriteCache::open_fresh_active(config.clone()).unwrap();
        let (g, l) = empty.held_token();
        let held = crate::block::fence::compose_token(g, l);
        let before = crate::failloud::count(crate::failloud::Leak::CacheLost);
        let read = heads.read("vol-seize").await.unwrap().unwrap();
        let err = empty.seize_marked(&heads, read, Some(held), None).await.map(|_| ()).unwrap_err();
        assert!(matches!(err, CacheError::CacheLost { attach_id, .. } if attach_id == marked.mark), "{err}");
        assert_eq!(crate::failloud::count(crate::failloud::Leak::CacheLost), before + 1);
        assert!(!config.attach_path().exists(), "a refusal persists no id");
        assert_eq!(head_of(&b, "vol-seize").await, marked, "a refusal writes nothing");
        // The directory that owns the mark replays it: no new mark, no write.
        std::fs::write(config.attach_path(), crate::block::local_record::seal(&marked.mark.to_le_bytes())).unwrap();
        let read = heads.read("vol-seize").await.unwrap().unwrap();
        empty.seize_marked(&heads, read, Some(held.max(marked.tok)), None).await.expect("the owner's directory replays its mark");
        assert_eq!(head_of(&b, "vol-seize").await.mark, marked.mark);
    }

    /// A store whose head GETs find nothing until the first create-only PUT of a head arrives (a stale read: the create then loses to the head that
    /// stands), so the router's blank create takes its `Exists` branch, the create retry's.
    struct HidesTheHeadUntilACreate {
        inner: object_store::memory::InMemory,
        hidden: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for HidesTheHeadUntilACreate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "HidesTheHeadUntilACreate")
        }
    }

    impl std::fmt::Debug for HidesTheHeadUntilACreate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "HidesTheHeadUntilACreate")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for HidesTheHeadUntilACreate {
        async fn put_opts(&self, location: &Path, payload: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().contains("/h/") && matches!(opts.mode, object_store::PutMode::Create) {
                self.hidden.store(false, std::sync::atomic::Ordering::SeqCst);
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(&self, location: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            if location.as_ref().contains("/h/") && self.hidden.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::NotFound { path: location.to_string(), source: "hidden".into() });
            }
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// The create retry's attach (`Created::Exists` of a blank create, router.rs) decides through the verdict like every writer attach: a retry whose
    /// create loses to a head that stands, over a mark its directory does not own, is refused `CacheLost` and the head is untouched. Red under
    /// `mut_cache_loss_today` (main seizes it).
    #[tokio::test]
    async fn a_create_retry_over_a_foreign_mark_is_refused() {
        let store = Arc::new(HidesTheHeadUntilACreate { inner: object_store::memory::InMemory::new(), hidden: std::sync::atomic::AtomicBool::new(false) });
        let s3: Arc<dyn ObjectStore> = store.clone();
        let (db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let b = create_test_router_on(&db, Arc::clone(&s3)).await;
        b.create_export(test_export_config("vol-retry"), false, None, None).await.unwrap();
        let theirs = head_of(&b, "vol-retry").await;
        assert_ne!(theirs.mark, 0);
        store.hidden.store(true, std::sync::atomic::Ordering::SeqCst);
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        let err = c.create_export(test_export_config("vol-retry"), false, None, None).await.unwrap_err();
        assert!(matches!(&err, RouterError::Cache(CacheError::CacheLost { attach_id, .. }) if *attach_id == theirs.mark), "{err}");
        assert!(!store.hidden.load(std::sync::atomic::Ordering::SeqCst), "the create lost to the head that stands (the retry's branch ran)");
        assert_eq!(head_of(&b, "vol-retry").await, theirs, "the refusal left the head as it was");
        assert!(c.list_exports().await.is_empty());
    }

    /// Bug 26 (bug 22's class): the fork-into-a-new-name retry (`Created::Exists` of a fork's create, router.rs) decides through the verdict like every
    /// writer attach. A retry whose create loses to a head that stands, over a mark its directory does not own, is refused `CacheLost` and the head is
    /// untouched (it used to attach with mark `0`, which keeps the foreign mark). Red while that attach carries no verdict.
    #[tokio::test]
    async fn a_fork_retry_over_a_foreign_mark_is_refused() {
        let store = Arc::new(HidesTheHeadUntilACreate { inner: object_store::memory::InMemory::new(), hidden: std::sync::atomic::AtomicBool::new(false) });
        let s3: Arc<dyn ObjectStore> = store.clone();
        let (da, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        let mut src = test_export_config("vol-fsrc");
        src.s3_prefix = Some("fk".to_string());
        a.create_export(src, false, None, None).await.unwrap();
        let snap = a.snapshot_export("vol-fsrc", None).await.unwrap();
        assert!(a.promote_snapshot_to_base("vol-fsrc", snap.sequence, "fkbase", None).await.unwrap());
        let fork = || ExportConfig { s3_prefix: Some("fk".to_string()), ..test_export_config("vol-fchild") };
        a.create_export(fork(), false, Some("bases/fkbase"), None).await.unwrap();
        let theirs = head_in(&a, "fk", "vol-fchild").await;
        assert_ne!(theirs.mark, 0, "the fork child is born holding its writer's mark");
        store.hidden.store(true, std::sync::atomic::Ordering::SeqCst);
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        let err = c.create_export(fork(), false, Some("bases/fkbase"), None).await.unwrap_err();
        assert!(matches!(&err, RouterError::Cache(CacheError::CacheLost { attach_id, .. }) if *attach_id == theirs.mark), "{err}");
        assert!(!store.hidden.load(std::sync::atomic::Ordering::SeqCst), "the create lost to the head that stands (the retry's branch ran)");
        assert_eq!(head_in(&a, "fk", "vol-fchild").await, theirs, "the refusal left the head as it was");
    }

    /// Bug 23: a head is BORN with its writer mark, so the volume's first session is covered like every later one. A blank create writes, flushes and
    /// loses its cache before any drain: the next attach on an empty directory is refused `CacheLost`. Red while a create births a head with no mark.
    #[tokio::test]
    async fn a_blank_create_births_a_head_with_the_writer_mark() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (da, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        a.create_export(test_export_config("vol-born"), false, None, None).await.unwrap();
        let h = a.get_handler("vol-born").await.unwrap();
        h.write(0, &[0xCD; 4096], false).await.unwrap();
        h.flush().unwrap();
        let born = head_of(&a, "vol-born").await;
        assert_ne!(born.mark, 0, "the create's own CAS carried the mark");
        assert_eq!(std::fs::read(da.path().join("vol-born.attach")).unwrap(), crate::block::local_record::seal(&born.mark.to_le_bytes()), "the directory owns the id the head was born with");
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        let err = c.create_export(test_export_config("vol-born"), false, None, None).await.unwrap_err();
        assert!(matches!(&err, RouterError::Cache(CacheError::CacheLost { attach_id, .. }) if *attach_id == born.mark), "{err}");
    }

    /// The rollback fences: it raises the head's token, so the writer that was live on another node when the operator rolled back is `Fenced` at its next
    /// commit and can never publish over the rollback (the local `StillAttached` check cannot see another node's writer). Red under `mut_rollback_no_fence`.
    #[tokio::test]
    async fn a_rollback_fences_a_writer_live_on_another_node() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let b = attached_marked(&s3, &db, "vol-race").await;
        let live = head_of(&b, "vol-race").await;
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        assert_eq!(c.rollback_standing_for_test("vol-race", "vol-race").await.unwrap(), 1, "c cannot see b's attach");
        let after = head_of(&c, "vol-race").await;
        assert_eq!((after.mark, after.tok), (0, live.tok + 1), "the rollback cleared the mark and raised the token");
        // b is still attached and acknowledges a write it can never publish: the rollback gave its session up, so the detach releases the export
        // (`cache_loss::superseded`) and says what it dropped.
        b.get_handler("vol-race").await.unwrap().write(0, &[0xAB; 4096], false).await.unwrap();
        assert_eq!(b.release_export("vol-race", None, None, None).await.unwrap(), 1, "the fenced writer's write is dropped, and said");
        let end = head_of(&c, "vol-race").await;
        assert_eq!((end.mark, end.rollbacks, end.published), (0, 1, after.published), "nothing the fenced writer held was published");
    }

    /// The re-PUT of an attached export (`enforce_attach_fence`, api.rs) after a rollback and another node's attach: the export is superseded (the
    /// head's token passed the one its directory holds), so nothing is seized and the foreign mark stays; the API closes it and attaches again, which
    /// decides the cache-loss verdict.
    #[tokio::test]
    async fn a_reput_at_a_higher_lease_over_a_foreign_mark_is_refused() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (da, db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        a.create_export(test_export_config("vol-reput"), false, None, None).await.unwrap();
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        assert_eq!(c.rollback_standing_for_test("vol-reput", "vol-reput").await.unwrap(), 1, "the operator accepts a's undrained session");
        let rolled = head_of(&c, "vol-reput").await;
        // Node B attaches the rolled-back head at the token the rollback raised it to, and sets its own mark.
        let mut token = [0u8; 16];
        token[8..].copy_from_slice(&(rolled.tok as u64).to_le_bytes());
        std::fs::write(db.path().join("vol-reput.token"), crate::block::local_record::seal(&token)).unwrap();
        let b = create_test_router_on(&db, Arc::clone(&s3)).await;
        b.create_export(test_export_config("vol-reput"), false, None, None).await.unwrap();
        let theirs = head_of(&b, "vol-reput").await;
        assert_ne!(theirs.mark, 0);
        // Node A, still attached with its old cache, is re-PUT at a higher lease.
        let err = a.enforce_attach_fence("vol-reput", 1000, 0, None).await.unwrap_err();
        assert!(matches!(&err, RouterError::Superseded(_)), "{err}");
        assert_eq!(head_of(&b, "vol-reput").await, theirs, "a refusal writes nothing");
    }

    /// A writer a rollback fenced detaches with nothing owed (everything it acknowledged was published) and never clears, or touches, the mark of the
    /// node that took the volume over: its clear is refused by the fence (`HeadHandle::clear_mark`, `Clear` passes only a token at least the head's), or
    /// finds no mark to clear, and never reaches the head as an owner's write.
    #[tokio::test]
    async fn a_fenced_writers_clear_leaves_the_new_owners_mark() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (da, db, dc) = (TempDir::new().unwrap(), TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        a.create_export(test_export_config("vol-clr"), false, None, None).await.unwrap();
        let c = create_test_router_on(&dc, Arc::clone(&s3)).await;
        assert_eq!(c.rollback_standing_for_test("vol-clr", "vol-clr").await.unwrap(), 1);
        let rolled = head_of(&c, "vol-clr").await;
        let mut token = [0u8; 16];
        token[8..].copy_from_slice(&(rolled.tok as u64).to_le_bytes());
        std::fs::write(db.path().join("vol-clr.token"), crate::block::local_record::seal(&token)).unwrap();
        let b = create_test_router_on(&db, Arc::clone(&s3)).await;
        b.create_export(test_export_config("vol-clr"), false, None, None).await.unwrap();
        let theirs = head_of(&b, "vol-clr").await;
        assert_ne!(theirs.mark, 0);
        let _ = a.detach_export("vol-clr").await;
        assert_eq!(head_of(&b, "vol-clr").await, theirs, "the fenced writer's detach wrote nothing over the new owner's head");
    }

    /// The drain that publishes everything clears the mark: a clean detach leaves a head any later attach proceeds on, with no rollback (the liveness
    /// partner of the refusal above).
    #[tokio::test]
    async fn a_clean_detach_lets_a_fresh_cache_attach() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (da, db) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        a.create_export(test_export_config("vol-clean"), false, None, None).await.unwrap();
        a.detach_export("vol-clean").await.unwrap();
        let b = create_test_router_on(&db, Arc::clone(&s3)).await;
        b.create_export(test_export_config("vol-clean"), false, None, None).await.unwrap();
        assert_ne!(head_of(&b, "vol-clean").await.mark, 0);
        b.detach_export("vol-clean").await.unwrap();
        assert_eq!(head_of(&b, "vol-clean").await.mark, 0, "the detach's drain cleared the mark");
        let c = create_test_router_on(&TempDir::new().unwrap(), Arc::clone(&s3)).await;
        c.create_export(test_export_config("vol-clean"), false, None, None).await.expect("a drained volume attaches on an empty cache");
    }

    /// A restart on the same cache directory owns its mark: the verdict is `Replay`, the head is not written again, and the directory keeps its id.
    #[tokio::test]
    async fn a_restart_on_the_same_cache_replays_its_own_mark() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let da = TempDir::new().unwrap();
        let a = create_test_router_on(&da, Arc::clone(&s3)).await;
        a.create_export(test_export_config("vol-restart"), false, None, None).await.unwrap();
        a.detach_export("vol-restart").await.unwrap();
        let config = WriteCacheConfig { cache_dir: da.path().to_path_buf(), device_name: "vol-restart".into(), device_size: 1 << 20, block_size: 4096 };
        let head = |mark: u128| crate::head::KernelHead { mark, mark_since: 3, ..head_defaults() };
        // The directory holds id 7 (written before the seize that set it); the head's mark is 7: replay, nothing to set.
        std::fs::write(config.attach_path(), crate::block::local_record::seal(&7u128.to_le_bytes())).unwrap();
        assert_eq!(WriteCache::attach_go_on("vol-restart", &config, &head(7)).unwrap().mark(), 0, "a replay sets no mark");
        // Another attach's mark, or none in the directory, is refused.
        assert!(matches!(WriteCache::attach_go_on("vol-restart", &config, &head(8)), Err(CacheError::CacheLost { attach_id: 8, since_version: 3, .. })));
        std::fs::remove_file(config.attach_path()).unwrap();
        assert!(matches!(WriteCache::attach_go_on("vol-restart", &config, &head(7)), Err(CacheError::CacheLost { .. })));
        // No mark: proceed and mint an id.
        assert_ne!(WriteCache::attach_go_on("vol-restart", &config, &head(0)).unwrap().mark(), 0, "a proceeding attach sets its own mark");
        // A directory file that is not an id is an error, never "absent".
        std::fs::write(config.attach_path(), b"short").unwrap();
        assert!(matches!(WriteCache::attach_go_on("vol-restart", &config, &head(0)), Err(CacheError::LocalDamaged { .. })));
    }

    fn head_defaults() -> crate::head::KernelHead {
        use glidefs_kernels::head_kernel::{Class, FMT, Life, Manifest};
        crate::head::KernelHead {
            fmt: FMT,
            vol: 1,
            inc: 1,
            ver: 1,
            tok: 1,
            life: Life::Live,
            def: 0,
            published: 0,
            cut_hw: 0,
            indexed: false,
            manifest: Manifest::Inline(0),
            holder: 0,
            class: Class::Instance,
            mark: 0,
            mark_since: 0,
            rollbacks: 0,
        }
    }

    #[tokio::test]
    async fn test_create_export_success() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        let result = router
            .create_export(test_export_config("vol1"), false, None, None)
            .await;
        assert!(result.is_ok(), "Should create export successfully");

        let exports = router.list_exports().await;
        assert_eq!(exports.len(), 1);
        assert_eq!(exports[0].name, "vol1");
    }

    #[tokio::test]
    async fn test_create_export_idempotent() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create export twice
        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();
        let result = router
            .create_export(test_export_config("vol1"), false, None, None)
            .await;

        // Second create should succeed (idempotent)
        assert!(result.is_ok(), "Second create should succeed (idempotent)");

        // Should still have only one export
        let exports = router.list_exports().await;
        assert_eq!(exports.len(), 1);
    }

    #[tokio::test]
    async fn test_create_export_readonly() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), true, None, None)
            .await
            .unwrap();

        let exports = router.list_exports().await;
        assert_eq!(exports.len(), 1);
        assert!(exports[0].readonly, "Export should be readonly");
    }

    #[tokio::test]
    async fn test_get_handler_existing() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        let handler = router.get_handler("vol1").await;
        assert!(
            handler.is_some(),
            "Should return handler for existing export"
        );
    }

    #[tokio::test]
    async fn test_get_handler_nonexistent() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        let handler = router.get_handler("nonexistent").await;
        assert!(
            handler.is_none(),
            "Should return None for nonexistent export"
        );
    }

    #[tokio::test]
    async fn test_list_exports_empty() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        let exports = router.list_exports().await;
        assert!(exports.is_empty(), "Should return empty list");
    }

    #[tokio::test]
    async fn test_list_exports_multiple() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();
        router
            .create_export(test_export_config("vol2"), true, None, None)
            .await
            .unwrap();
        router
            .create_export(test_export_config("vol3"), false, None, None)
            .await
            .unwrap();

        let exports = router.list_exports().await;
        assert_eq!(exports.len(), 3);

        let names: Vec<_> = exports.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"vol1"));
        assert!(names.contains(&"vol2"));
        assert!(names.contains(&"vol3"));
    }

    #[tokio::test]
    async fn test_drain_export_success() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        // Write some data through the handler
        let handler = router.get_handler("vol1").await.unwrap();
        let data = vec![0xAB; 4096];
        handler.write(0, &data, false).await.unwrap();

        // Drain should succeed
        let result = router.drain_export("vol1").await;
        assert!(result.is_ok(), "Drain should succeed");
    }

    #[tokio::test]
    async fn test_drain_export_nonexistent() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        let result = router.drain_export("nonexistent").await;
        assert!(result.is_err(), "Drain should fail for nonexistent export");

        match result.unwrap_err() {
            RouterError::ExportNotFound(name) => assert_eq!(name, "nonexistent"),
            e => panic!("Expected ExportNotFound, got {:?}", e),
        }
    }

    #[tokio::test]
    async fn test_remove_export_success() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();
        assert_eq!(router.list_exports().await.len(), 1);

        let result = router.detach_export("vol1").await;
        assert!(result.is_ok(), "Remove should succeed");

        assert_eq!(router.list_exports().await.len(), 0);
    }

    /// Red under `mut_failed_sync_forgotten`: after a failed sync no FLUSH succeeds, the drain still publishes, the detach leaves no local state
    /// behind, and the volume opened again serves what was drained and flushes.
    #[tokio::test]
    async fn a_failed_sync_still_drains_and_detaches_and_reopens_from_the_store() {
        use crate::block::local_sync::SyncOf;
        for of in [SyncOf::Data, SyncOf::Wal] {
            let temp_dir = TempDir::new().unwrap();
            let router = create_test_router(&temp_dir).await;
            router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
            let handler = router.get_handler("vol1").await.unwrap();
            handler.write(0, &[0xAA; 4096], false).await.unwrap();
            handler.flush().unwrap();
            handler.write(128 * 1024, &[0xBB; 4096], false).await.unwrap();
            router.exports_map().get("vol1").unwrap().cache.fail_next_sync(of);
            assert!(handler.flush().is_err(), "{of:?}");
            assert!(handler.flush().is_err(), "{of:?}");
            assert!(handler.write(4096, &[0xCC; 4096], true).await.is_err(), "{of:?}: a FUA write");
            drop(handler);

            router.drain_export("vol1").await.expect("the drain publishes");
            router.drain_export("vol1").await.expect("and can be repeated with nothing left to flush");
            router.detach_export("vol1").await.expect("the detach is reported");
            for ext in ["cache", "meta", "wal", "flushing"] {
                assert!(!temp_dir.path().join(format!("vol1.{ext}")).exists(), "{of:?}: {ext} is older than the store and is gone");
            }

            router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
            let handler = router.get_handler("vol1").await.unwrap();
            for (offset, byte) in [(0, 0xAA), (4096, 0xCC), (128 * 1024, 0xBB)] {
                assert_eq!(handler.read(offset, 4096).await.unwrap().as_ref(), &[byte; 4096][..], "{of:?} at {offset}");
            }
            handler.flush().expect("opened anew, the cache flushes");
        }
    }

    /// Every file of a cache directory, copied: taken after a FLUSH it is what the disk holds (nothing after it is synced); taken later, what the
    /// page cache of the running machine holds.
    fn image_of(dir: &TempDir) -> TempDir {
        let out = TempDir::new().unwrap();
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                match std::fs::copy(entry.path(), out.path().join(entry.file_name())) {
                    // A temporary renamed or removed since it was listed.
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    copied => drop(copied.unwrap()),
                }
            }
        }
        out
    }

    /// The next open is another boot's.
    fn power_off(dir: &TempDir, name: &str) {
        std::fs::remove_file(dir.path().join(format!("{name}.boot"))).unwrap();
    }

    async fn opened(dir: &TempDir, s3: &Arc<dyn ObjectStore>) -> (ExportRouter, Arc<BlockHandler>) {
        let router = create_test_router_on(dir, Arc::clone(s3)).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        let handler = router.get_handler("vol1").await.unwrap();
        (router, handler)
    }

    async fn holds_at(handler: &BlockHandler, offset: u64, byte: u8, what: &str) {
        let got = handler.read(offset, 4096).await.unwrap()[0];
        assert_eq!(got, byte, "{what} at {offset}: got {got:#x}");
    }

    /// A drain that succeeds after a failed sync delivers newer bytes than the disk holds. After a power loss the disk's are not put back over
    /// them (seed 94500), neither here nor on a node that reads the store; after a plain restart the page cache's later writes are still there;
    /// and the volume then flushes and keeps what it flushes across another power loss. Red under `mut_publish_ahead_unmarked`,
    /// `mut_behind_files_replayed` and `mut_renewed_dir_stays_behind`.
    #[tokio::test]
    async fn a_power_loss_after_a_drain_past_a_failed_sync_keeps_what_was_drained() {
        use crate::block::local_sync::SyncOf;
        // A store to each case: an open that removes files takes the plain mark again.
        for (of, restart_first) in [SyncOf::Data, SyncOf::Wal, SyncOf::Rotated].into_iter().flat_map(|of| [(of, false), (of, true)]) {
            let what = format!("{of:?}, restart first: {restart_first}");
            let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let dir = TempDir::new().unwrap();
            let (router, handler) = opened(&dir, &s3).await;
            handler.write(0, &[0xAA; 4096], false).await.unwrap();
            handler.write(256 * 1024, &[0xEE; 4096], false).await.unwrap();
            handler.flush().unwrap();
            let synced = image_of(&dir);
            handler.write(0, &[0xBB; 4096], false).await.unwrap();
            handler.trim(256 * 1024, 128 * 1024, false).await.unwrap();
            let cache = Arc::clone(&router.exports_map().get("vol1").unwrap().cache);
            cache.fail_next_sync(of);
            // A FLUSH reaches a rotated file only when a rotation left one: the drain's own sync meets that fault.
            if of != SyncOf::Rotated {
                assert!(handler.flush().is_err(), "{what}");
            }
            router.drain_export("vol1").await.expect("the drain publishes");
            assert!(cache.local_sync_failed(), "{what}");
            // Not flushed: the page cache has it, the disk and the store do not.
            handler.write(128 * 1024, &[0xCC; 4096], false).await.unwrap();

            let after_loss = if restart_first {
                // The same machine: nothing is removed, and a power loss after the restart is handled like any other.
                let restarted = image_of(&dir);
                let (alive, handler) = opened(&restarted, &s3).await;
                holds_at(&handler, 0, 0xBB, &what).await;
                holds_at(&handler, 128 * 1024, 0xCC, &what).await;
                assert!(handler.flush().is_err(), "{what}: the failure is remembered");
                let again = image_of(&restarted);
                drop(alive);
                again
            } else {
                // What the power cut leaves: the rotation's rename, the rotated file as of the FLUSH, an empty new data file.
                let cut = image_of(&dir);
                assert!(cut.path().join("vol1.flushing").exists(), "{what}: the premise: the drain's rotated file stays");
                std::fs::copy(synced.path().join("vol1.cache"), cut.path().join("vol1.flushing")).unwrap();
                std::fs::File::create(cut.path().join("vol1.cache")).unwrap().set_len(cache.device_size()).unwrap();
                std::fs::copy(synced.path().join("vol1.wal"), cut.path().join("vol1.wal")).unwrap();
                cut
            };
            power_off(&after_loss, "vol1");

            let (_back, handler) = opened(&after_loss, &s3).await;
            holds_at(&handler, 0, 0xBB, &what).await;
            holds_at(&handler, 256 * 1024, 0, &format!("{what}: trimmed, and drained as empty")).await;
            handler.write(4096, &[0xDD; 4096], false).await.unwrap();
            handler.flush().expect("opened from the store, the cache flushes");
            let second = image_of(&after_loss);
            power_off(&second, "vol1");
            let (_second, handler) = opened(&second, &s3).await;
            holds_at(&handler, 0, 0xBB, &what).await;
            holds_at(&handler, 256 * 1024, 0, &what).await;
            holds_at(&handler, 4096, 0xDD, &format!("{what}: a FLUSHed write survives the second loss")).await;
        }
    }

    #[tokio::test]
    async fn test_cleanup_failed_create_removes_in_memory_state() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Successful create_export puts the export in self.exports.
        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();
        assert_eq!(router.list_exports().await.len(), 1);

        // Simulate "save_export failed" by directly calling cleanup_failed_create.
        // (In real life this is called from api.rs after save_export returns Err.)
        router.cleanup_failed_create(&router.hold_attach("vol1").unwrap(), "nbd").await;

        // Export must be gone from in-memory state. The bug it fixes:
        // without this, the entry stays in self.exports, create_export's
        // idempotency check makes every retry a no-op success, but the
        // export.json is never written and the export is lost on restart.
        assert_eq!(
            router.list_exports().await.len(),
            0,
            "cleanup_failed_create must remove the in-memory entry"
        );

        // After cleanup, a retry of create_export should re-run from scratch
        // (not be silently no-op'd by idempotency).
        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();
        assert_eq!(router.list_exports().await.len(), 1);
    }

    #[tokio::test]
    async fn test_cleanup_failed_create_idempotent_when_export_absent() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Calling cleanup on an export that was never created should be a no-op.
        // (e.g., create_export itself failed before reaching the exports map insert.)
        router.cleanup_failed_create(&router.hold_attach("never-existed").unwrap(), "nbd").await;

        assert_eq!(router.list_exports().await.len(), 0);
    }

    #[tokio::test]
    async fn test_remove_export_idempotent() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Remove nonexistent export should succeed (idempotent)
        let result = router.detach_export("nonexistent").await;
        assert!(
            result.is_ok(),
            "Remove nonexistent should succeed (idempotent)"
        );
    }

    /// Theorem D (`export_lifecycle::unwind_removes_local_files`, `mut_unwind_removes_recovered_wal`): the unwind of a failed create does not
    /// delete the WAL of acked writes the store lacks; a retry replays them. The flush threshold is out of reach, so the write is still dirty.
    #[tokio::test]
    async fn test_cleanup_failed_create_keeps_the_acked_writes_a_retry_replays() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        let handler = router.get_handler("vol1").await.unwrap();
        handler.write(0, &[0xAB; 4096], false).await.unwrap();
        drop(handler);

        router.cleanup_failed_create(&router.hold_attach("vol1").unwrap(), "nbd").await;
        assert_eq!(router.list_exports().await.len(), 0);

        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        let handler = router.get_handler("vol1").await.unwrap();
        let back = handler.read(0, 4096).await.unwrap();
        assert_eq!(&back[..], &[0xAB; 4096][..], "the acked write survived the unwind");
    }

    /// A node `b` that opened `name` over a head another node detached, then failed its attach at `(5, 2)` where the seize landed and the token's
    /// install did not (`{name}.token.tmp` is a directory, so the write fails as a full or broken disk does).
    async fn seized_but_not_installed(s3: &Arc<dyn ObjectStore>, db: &TempDir, name: &str) -> ExportRouter {
        let a = create_test_router_on(&TempDir::new().unwrap(), Arc::clone(s3)).await;
        a.create_export(test_export_config(name), false, None, None).await.unwrap();
        a.detach_export(name).await.unwrap();
        let b = create_test_router_on(db, Arc::clone(s3)).await;
        b.create_export(test_export_config(name), false, None, None).await.unwrap();
        let block = db.path().join(format!("{name}.token.tmp"));
        std::fs::create_dir(&block).unwrap();
        b.enforce_attach_fence(name, 5, 2, None).await.expect_err("the token cannot be installed");
        std::fs::remove_dir(&block).unwrap();
        let head = head_of(&b, name).await;
        assert!(head.mark != 0 && head.tok == crate::block::fence::compose_token(5, 2), "the seize landed: {head:?}");
        b
    }

    /// The same attach, repeated: it is granted, and a clean detach leaves no mark.
    async fn attaches_again_and_detaches(router: &ExportRouter, name: &str) {
        router.create_export(test_export_config(name), false, None, None).await.expect("the directory still owns the head's mark");
        assert_eq!(router.enforce_attach_fence(name, 5, 2, None).await.expect("the repeated attach"), crate::block::fence::Fence::Grant);
        router.detach_export(name).await.unwrap();
        assert_eq!(head_of(router, name).await.mark, 0);
    }

    /// The unwind of that attach keeps the only proof that the head's mark is this directory's (`cache_loss::may_remove_failed_create`,
    /// `mut_unwind_removes_own_mark`): the writer's clear is refused `Fenced` by its own newer seize, which says nothing about the mark.
    #[tokio::test]
    async fn the_unwind_of_a_seize_that_was_not_installed_keeps_its_own_mark_proof() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let db = TempDir::new().unwrap();
        let b = seized_but_not_installed(&s3, &db, "vol-unwind").await;
        b.cleanup_failed_create(&b.hold_attach("vol-unwind").unwrap(), "nbd").await;
        assert!(db.path().join("vol-unwind.attach").exists());
        assert_eq!(b.cleanup_failures(), 1, "kept files are counted");
        attaches_again_and_detaches(&b, "vol-unwind").await;
    }

    /// A process that dies between the seize and the install: the restart opens at the old token, so the cache is latched fenced and holds no
    /// head handle. An attach at the old token is refused and its unwind keeps the files; the attach at the new token is granted.
    #[tokio::test]
    async fn a_crash_between_the_seize_and_the_install_keeps_the_mark_proof() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let db = TempDir::new().unwrap();
        let b = seized_but_not_installed(&s3, &db, "vol-crash").await;
        b.forget_export("vol-crash", false).await;
        drop(b);
        let again = create_test_router_on(&db, Arc::clone(&s3)).await;
        again.create_export(test_export_config("vol-crash"), false, None, None).await.expect("the restart opens it");
        assert_eq!(again.enforce_attach_fence("vol-crash", 0, 1, None).await.unwrap(), crate::block::fence::Fence::Reject);
        again.cleanup_failed_create(&again.hold_attach("vol-crash").unwrap(), "nbd").await;
        assert!(db.path().join("vol-crash.attach").exists());
        attaches_again_and_detaches(&again, "vol-crash").await;
    }

    /// A head the unwind cannot read says nothing about the mark: the files stay (`mut_unwind_removes_unread`).
    #[tokio::test]
    async fn an_unwind_that_cannot_read_the_head_keeps_the_files() {
        let store = Arc::new(ManifestFailingStore {
            inner: object_store::memory::InMemory::new(),
            fail_manifest: std::sync::atomic::AtomicBool::new(false),
            manifest_puts: std::sync::atomic::AtomicUsize::new(0),
            fail_from: std::sync::atomic::AtomicUsize::new(usize::MAX),
        });
        let s3: Arc<dyn ObjectStore> = store.clone();
        let dir = TempDir::new().unwrap();
        let router = create_test_router_on(&dir, s3).await;
        router.create_export(test_export_config("vol-unread"), false, None, None).await.unwrap();
        store.fail_manifest.store(true, Ordering::SeqCst);
        router.cleanup_failed_create(&router.hold_attach("vol-unread").unwrap(), "nbd").await;
        assert!(dir.path().join("vol-unread.attach").exists());
        assert!(router.cleanup_failures() >= 1);
        store.fail_manifest.store(false, Ordering::SeqCst);
        router.create_export(test_export_config("vol-unread"), false, None, None).await.expect("the directory still owns the head's mark");
        router.cleanup_failed_create(&router.hold_attach("vol-unread").unwrap(), "nbd").await;
        assert!(!dir.path().join("vol-unread.attach").exists(), "a clear that landed lets the files go");
    }

    /// Theorem W, the claim (`export_lifecycle::thm_no_attach_after_a_purge_claim`): once a purge claimed the volume, no attach or promote is
    /// admitted, whatever its token, and the purge itself resumes.
    #[tokio::test]
    async fn test_a_purge_claim_refuses_every_later_attach_and_promote() {
        use glidefs_kernels::export_lifecycle::Mutation;
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        assert_eq!(router.enforce_attach_fence("vol1", 5, 2, None).await.unwrap(), crate::block::fence::Fence::Grant);

        // A cut volume (`cut_hw > 0`) takes the slow path, which claims; an uncut one is deleted by one conditional DELETE and claims nothing.
        router.snapshot_export("vol1", None).await.unwrap();
        router.admit_mutation(Mutation::Purge, "vol1", 5, 2).await.unwrap();

        assert_eq!(router.enforce_attach_fence("vol1", 6, 0, None).await.unwrap(), crate::block::fence::Fence::Reject, "a higher token is refused after the claim");
        assert!(matches!(router.promote_export("vol1", 9, 9).await, Err(RouterError::Fenced { .. })));
        router.admit_mutation(Mutation::Purge, "vol1", 1, 1).await.expect("an interrupted purge resumes");
        router.purge_export("vol1", 5, 2).await.unwrap();
    }

    /// Liveness of the detach (`export_lifecycle::owed_after_close`): a session holding the handler ends when the export is torn down
    /// (`BlockHandler::closed`), so the last reference to the cache drops and the detach is reported.
    #[tokio::test]
    async fn test_a_session_holding_the_handler_ends_with_the_teardown() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("held"), false, None, None).await.unwrap();
        let handler = router.get_handler("held").await.unwrap();
        handler.write(0, &[0xAB; 4096], false).await.unwrap();
        // The session loop of `NBDSession::request_reader_loop`: holds the handler until the export closes.
        let session = tokio::spawn(async move {
            handler.closed().cancelled().await;
            drop(handler);
        });
        router.detach_export("held").await.unwrap();
        session.await.unwrap();
        assert_eq!(router.list_exports().await.len(), 0);
    }

    /// Theorem W, the stamp: an attach is `head_kernel`'s conditional write on the head it read, so it cannot overwrite the Purging head a purge
    /// sealed after the attach read it.
    #[tokio::test]
    async fn test_an_attach_stamp_cannot_overwrite_a_purge_claim() {
        use glidefs_kernels::export_lifecycle::Mutation;
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        assert_eq!(router.enforce_attach_fence("vol1", 5, 2, None).await.unwrap(), crate::block::fence::Fence::Grant);
        router.snapshot_export("vol1", None).await.unwrap(); // cut first: only a head with cuts is claimed
        router.admit_mutation(Mutation::Purge, "vol1", 5, 2).await.unwrap();

        assert_eq!(router.enforce_attach_fence("vol1", 9, 0, None).await.unwrap(), crate::block::fence::Fence::Reject);
        assert!(matches!(router.promote_export("vol1", 9, 9).await, Err(RouterError::Fenced { .. })), "the record is still Purging");
    }

    /// Fail closed per export (`export_lifecycle::boot_fate`): a fork whose manifest is lost is withheld with a typed 410 answer, not served,
    /// and the router's other exports are untouched.
    #[tokio::test]
    async fn test_boot_withholds_an_export_it_could_not_recover() {
        use glidefs_kernels::export_lifecycle::Fate;
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("good"), false, None, None).await.unwrap();
        router.detach_export("good").await.unwrap();
        assert_eq!(router.boot_recover(test_export_config("good")).await, Fate::Serve);
        let mut lost = test_export_config("lost");
        lost.source = Some("volume:gone".to_string());
        assert_eq!(router.boot_recover(lost).await, Fate::Withhold410);
        assert_eq!(router.list_exports().await.len(), 1, "only the recovered export serves");
        assert!(matches!(router.withheld_answer("lost"), Some((Fate::Withhold410, _))));
        assert!(router.withheld_answer("good").is_none());
    }

    #[tokio::test]
    async fn test_remove_export_with_purge() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        // Write some data to create cache files
        let handler = router.get_handler("vol1").await.unwrap();
        handler.write(0, &[0xAB; 4096], false).await.unwrap();

        // Remove with purge (a holder of the handler would keep the cache alive past the teardown)
        drop(handler);
        router.purge_export("vol1", 0, 0).await.unwrap();

        // Cache files should be deleted (we can verify by trying to re-create)
        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();
        // Should succeed without "file exists" errors
    }

    #[tokio::test]
    async fn test_promote_export_success() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create readonly export
        router
            .create_export(test_export_config("vol1"), true, None, None)
            .await
            .unwrap();

        let exports = router.list_exports().await;
        assert!(exports[0].readonly, "Should be readonly initially");

        // Promote to read-write
        let result = router.promote_export("vol1", 0, 0).await;
        assert!(result.is_ok(), "Promote should succeed");

        let exports = router.list_exports().await;
        assert!(!exports[0].readonly, "Should be read-write after promote");
    }

    #[tokio::test]
    async fn test_promote_export_nonexistent() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        let result = router.promote_export("nonexistent", 0, 0).await;
        assert!(
            result.is_err(),
            "Promote should fail for nonexistent export"
        );
    }

    #[tokio::test]
    async fn test_get_export_metrics() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        // Write some data
        let handler = router.get_handler("vol1").await.unwrap();
        handler.write(0, &[0xAB; 4096], false).await.unwrap();

        let metrics = router.get_export_metrics("vol1").await;
        assert!(metrics.is_some(), "Should return metrics");

        let m = metrics.unwrap();
        assert!(m.guest_write_ops >= 1, "Should have recorded write");
    }

    #[tokio::test]
    async fn test_get_export_metrics_nonexistent() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        let metrics = router.get_export_metrics("nonexistent").await;
        assert!(metrics.is_none(), "Should return None for nonexistent");
    }

    #[tokio::test]
    async fn test_shutdown_all_exports() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();
        router
            .create_export(test_export_config("vol2"), false, None, None)
            .await
            .unwrap();

        let result = router.shutdown().await;
        assert!(result.is_ok(), "Shutdown should succeed");

        // After shutdown, list should be empty
        let exports = router.list_exports().await;
        assert!(exports.is_empty(), "Should have no exports after shutdown");
    }

    #[tokio::test]
    async fn test_export_isolation() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();
        router
            .create_export(test_export_config("vol2"), false, None, None)
            .await
            .unwrap();

        let handler1 = router.get_handler("vol1").await.unwrap();
        let handler2 = router.get_handler("vol2").await.unwrap();

        // Write different data to each export
        handler1.write(0, &[0x11; 4096], false).await.unwrap();
        handler2.write(0, &[0x22; 4096], false).await.unwrap();

        // Read back and verify isolation
        let data1 = handler1.read(0, 4096).await.unwrap();
        let data2 = handler2.read(0, 4096).await.unwrap();

        assert!(data1.iter().all(|&b| b == 0x11), "vol1 should have 0x11");
        assert!(data2.iter().all(|&b| b == 0x22), "vol2 should have 0x22");
    }

    // =========================================================================
    // Export persistence tests
    // =========================================================================

    /// A create and a purge of one name exclude each other (`mut_create_unclaimed`, glidefs-create-purge-same-name-race): a purge that starts while
    /// a create holds the name (its files open, not yet in `exports`) is refused, not reported done over the create; a create that starts while a
    /// purge sweeps the name is refused; once each ends the other runs.
    #[tokio::test]
    async fn a_purge_of_a_name_being_created_is_refused_and_the_create_goes_live() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);
        let gate = Arc::new(LifecycleGate::default());
        *router.create_gate.lock() = Some(Arc::clone(&gate));

        let creating = {
            let router = Arc::clone(&router);
            tokio::spawn(async move { router.create_export(test_export_config("racer"), false, None, None).await })
        };
        gate.reached.notified().await; // the create holds the name, has not inserted into `exports`
        let purge = router.purge_export("racer", 0, 0).await;
        assert!(matches!(purge, Err(RouterError::Detaching(_))), "a purge over a create in flight is refused: {purge:?}");
        let detach = router.detach_export("racer").await;
        assert!(matches!(detach, Err(RouterError::Detaching(_))), "a detach over a create in flight is refused and changes nothing: {detach:?}");
        assert!(router.get_handler("racer").await.is_none(), "the refused requests left the name for the create");
        let second = router.create_export(test_export_config("racer"), false, None, None).await;
        assert!(matches!(second, Err(RouterError::Detaching(_))), "a second create of the name is refused: {second:?}");

        gate.release.notify_one();
        creating.await.unwrap().expect("the create finishes");
        *router.create_gate.lock() = None;
        assert!(router.get_handler("racer").await.is_some(), "the create went live");
        router.purge_export("racer", 0, 0).await.expect("the purge runs once the create is done");
        assert!(router.get_handler("racer").await.is_none());

        // The other way: a create meeting a purge of an absent name that is mid-sweep is refused too.
        let claim = router.claim_export(glidefs_kernels::detach_handoff::Op::Purge, "swept");
        assert!(matches!(claim, Claim::Absent(Some(_))), "a purge of an absent name holds it");
        let c = router.create_export(test_export_config("swept"), false, None, None).await;
        assert!(matches!(c, Err(RouterError::Detaching(_))), "no create under a purge's sweep: {c:?}");
        drop(claim);
        router.create_export(test_export_config("swept"), false, None, None).await.expect("the sweep ended");
    }

    /// `device_teardown::leaves_after_device` (`mut_device_removal_forgiven`): an export whose kernel device cannot be removed stays in the map with
    /// its handler open (a closed handler under a live device fails the guest's I/O and leaks the device), the detach returns the error, and the
    /// retry that removes the device detaches it. The unwind of a failed create cannot keep the export: it counts the device it left.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_export_whose_device_cannot_be_removed_stays_and_the_retry_removes_it() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("dev-stuck"), false, None, None).await.unwrap();

        router.device_fault.store(true, Ordering::Relaxed);
        router.detach_export("dev-stuck").await.expect_err("the device removal failed: the detach fails");
        assert!(router.get_handler("dev-stuck").await.is_some(), "the export stays in the map");

        router.device_fault.store(false, Ordering::Relaxed);
        router.detach_export("dev-stuck").await.expect("the retry removes the device and detaches");
        assert!(router.get_handler("dev-stuck").await.is_none(), "the export left once its device was gone");

        router.create_export(test_export_config("dev-unwind"), false, None, None).await.unwrap();
        router.device_fault.store(true, Ordering::Relaxed);
        assert_eq!(router.cleanup_failures(), 0);
        router.cleanup_failed_create(&router.hold_attach("dev-unwind").unwrap(), "nbd").await;
        assert_eq!(router.cleanup_failures(), 1, "a device the unwind could not remove is counted");
        router.device_fault.store(false, Ordering::Relaxed);
    }

    /// `mut_ublk_forgets_failed_unregister`: a ublk device whose unregister failed is owed: the retry's removal is settled only once the kernel
    /// says the device is gone, never on "nothing taken".
    #[tokio::test]
    async fn a_ublk_device_whose_unregister_failed_is_not_reported_gone_until_the_kernel_says_so() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.ublk_teardown_settled("u", |_| false).expect("nothing owed: settled");
        router.owe_ublk_teardown("u", 12);
        router.ublk_teardown_settled("u", |id| id != 12).expect_err("the kernel still has the device: not settled");
        router.ublk_teardown_settled("u", |_| false).expect_err("and again: the record is kept");
        router.ublk_teardown_settled("u", |id| id == 12).expect("the kernel says it is gone");
        router.ublk_teardown_settled("u", |_| false).expect("the record was dropped");
    }

    #[tokio::test]
    async fn live_purge_holds_name_during_store_cleanup_and_releases_it_on_cancellation() {
        let dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&dir).await);
        router.create_export(test_export_config("pending"), false, None, None).await.unwrap();
        // A cut: the head is claimed and stands until the sweep ends (a clean head's purge is its one DELETE).
        router.snapshot_export("pending", None).await.unwrap();
        let gate = Arc::new(LifecycleGate::default());
        *router.purge_gate.lock() = Some(Arc::clone(&gate));
        let sweep = {
            let router = Arc::clone(&router);
            tokio::spawn(async move { router.purge_export("pending", 0, 0).await })
        };
        tokio::time::timeout(Duration::from_secs(10), gate.reached.notified()).await.unwrap();
        assert!(!dir.path().join("pending.wal").exists());
        assert!(matches!(router.claim_for_create("pending"), Err(RouterError::Detaching(_))));
        assert!(matches!(router.detach_export("pending").await, Err(RouterError::Detaching(_))));
        sweep.abort();
        assert!(sweep.await.unwrap_err().is_cancelled());
        assert!(router.read_definition("pending", "pending").await.unwrap().is_some());
        router.purge_export("pending", 0, 0).await.unwrap();
        assert!(!dir.path().join("pending.wal.lock").exists());
        assert!(!dir.path().join("pending.wal.handoff.lock").exists());
        router.create_export(test_export_config("pending"), false, None, None).await.unwrap();
    }

    /// A volume attached at token (1,1) holding one acknowledged, flushed, unpublished write, whose head another attach then stamped (3,1) without
    /// installing it here (a lost reply, a failed sync after the stamp).
    async fn resident_behind_its_head(s3: &Arc<dyn ObjectStore>, dir: &TempDir) -> ExportRouter {
        let router = create_test_router_on(dir, Arc::clone(s3)).await;
        router.create_export(test_export_config("v"), false, None, None).await.unwrap();
        assert_eq!(router.enforce_attach_fence("v", 1, 1, None).await.unwrap(), crate::block::fence::Fence::Grant);
        let guest = router.get_handler("v").await.unwrap();
        guest.write(0, &[0xD1; 4096], false).await.unwrap();
        guest.flush().unwrap();
        router.content_store_for_prefix("v").heads().unwrap().attach("v", crate::block::fence::compose_token(3, 1)).await.unwrap();
        router
    }

    /// The export is served, its files stand, and after the newer attach the write is published and read by another node.
    async fn assert_nothing_was_discarded(s3: &Arc<dyn ObjectStore>, dir: &TempDir, router: &ExportRouter) {
        assert!(dir.path().join("v.wal").exists() && dir.path().join("v.cache").exists(), "the local files stand");
        let guest = router.get_handler("v").await.expect("the export is still served");
        assert_eq!(guest.read(0, 4096).await.unwrap().as_ref(), &[0xD1; 4096]);
        drop(guest);
        assert_eq!(router.enforce_attach_fence("v", 3, 1, None).await.unwrap(), crate::block::fence::Fence::Grant);
        router.detach_export("v").await.expect("the acknowledged write is published");
        let other = create_test_router_on(&TempDir::new().unwrap(), Arc::clone(s3)).await;
        other.create_export(test_export_config("v"), false, None, None).await.unwrap();
        assert_eq!(other.get_handler("v").await.unwrap().read(0, 4096).await.unwrap().as_ref(), &[0xD1; 4096]);
    }

    /// A DELETE answered 409 `fenced` has changed nothing: the unpublished writes of the export are not destroyed by it.
    /// Red under `mut_discard_before_accept`.
    #[tokio::test]
    async fn a_refused_purge_discards_nothing() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let dir = TempDir::new().unwrap();
        let router = resident_behind_its_head(&s3, &dir).await;
        let refused = router.purge_export("v", 1, 1).await;
        assert!(matches!(refused, Err(RouterError::Fenced { .. })), "{refused:?}");
        assert_nothing_was_discarded(&s3, &dir, &router).await;
    }

    /// The head moves between the purge's admission and its write to the head (no claim on a clean head: the conditional DELETE is the answer).
    #[tokio::test]
    async fn a_purge_whose_head_moved_after_admission_discards_nothing() {
        let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router_on(&dir, Arc::clone(&s3)).await);
        router.create_export(test_export_config("v"), false, None, None).await.unwrap();
        assert_eq!(router.enforce_attach_fence("v", 1, 1, None).await.unwrap(), crate::block::fence::Fence::Grant);
        let guest = router.get_handler("v").await.unwrap();
        guest.write(0, &[0xD1; 4096], false).await.unwrap();
        guest.flush().unwrap();
        drop(guest);
        let gate = Arc::new(LifecycleGate::default());
        *router.accept_gate.lock() = Some(Arc::clone(&gate));
        let purge = {
            let router = Arc::clone(&router);
            tokio::spawn(async move { router.purge_export("v", 1, 1).await })
        };
        tokio::time::timeout(Duration::from_secs(10), gate.reached.notified()).await.unwrap();
        assert!(router.get_handler("v").await.is_some(), "served until the head accepts");
        assert!(matches!(router.claim_for_create("v"), Ok(_) | Err(RouterError::Detaching(_))));
        assert!(matches!(router.detach_export("v").await, Err(RouterError::Detaching(_))), "the name is held");
        router.content_store_for_prefix("v").heads().unwrap().attach("v", crate::block::fence::compose_token(3, 1)).await.unwrap();
        gate.release.notify_one();
        let refused = purge.await.unwrap();
        assert!(matches!(refused, Err(RouterError::Fenced { .. })), "{refused:?}");
        assert_nothing_was_discarded(&s3, &dir, &router).await;
    }

    /// A request cancelled before the head answered leaves the export served and the name free.
    #[tokio::test]
    async fn a_purge_cancelled_before_the_head_answers_changes_nothing() {
        let dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&dir).await);
        router.create_export(test_export_config("v"), false, None, None).await.unwrap();
        let gate = Arc::new(LifecycleGate::default());
        *router.accept_gate.lock() = Some(Arc::clone(&gate));
        let purge = {
            let router = Arc::clone(&router);
            tokio::spawn(async move { router.purge_export("v", 0, 0).await })
        };
        tokio::time::timeout(Duration::from_secs(10), gate.reached.notified()).await.unwrap();
        purge.abort();
        assert!(purge.await.unwrap_err().is_cancelled());
        assert!(router.get_handler("v").await.is_some());
        assert_eq!(router.loc_of("v"), glidefs_kernels::detach_handoff::Loc::Serving);
        assert!(router.purge_claims.lock().is_empty() && router.purge_clean_reads.lock().is_empty(), "nothing is left for a later purge");
        assert!(router.purge_held.lock().is_empty() && router.purge_incs.lock().is_empty(), "nothing is left for a later purge");
        router.purge_export("v", 0, 0).await.unwrap();
    }

    /// `v` is created, purged, and created again. Returns both incarnations; `v` is served as the second.
    async fn recreated(router: &ExportRouter) -> (u128, u128) {
        router.create_export(test_export_config("v"), false, None, None).await.unwrap();
        let a = router.export_inc("v").unwrap();
        router.detach_export("v").await.unwrap();
        router.purge_export("v", 0, 0).await.unwrap();
        router.create_export(test_export_config("v"), false, None, None).await.unwrap();
        let b = router.export_inc("v").unwrap();
        assert_ne!(a, b);
        let guest = router.get_handler("v").await.unwrap();
        guest.write(0, &[0xB2; 4096], false).await.unwrap();
        guest.flush().unwrap();
        (a, b)
    }

    async fn assert_v_is(router: &ExportRouter, inc: u128) {
        let head = router.content_store_for_prefix("v").heads().unwrap().read("v").await.unwrap().expect("the head stands");
        assert_eq!(head.head().inc, inc);
        assert_eq!(head.head().life, crate::head::HeadLife::Live, "nobody claimed it");
    }

    /// The route gate admitted the DELETE of A before B took the name: the purge of A finds B served and takes nothing of it.
    #[tokio::test]
    async fn a_purge_of_a_gone_incarnation_never_takes_a_served_successor() {
        let dir = TempDir::new().unwrap();
        let router = create_test_router(&dir).await;
        let (a, b) = recreated(&router).await;
        let refused = router.purge_releasing("v", "v", 0, 0, None, Some(a)).await;
        assert!(matches!(refused, Err(RouterError::StaleRecord { .. })), "{refused:?}");
        assert!(dir.path().join("v.wal").exists() && dir.path().join("v.cache").exists(), "B's files stand");
        assert_eq!(router.get_handler("v").await.expect("B is served").read(0, 4096).await.unwrap().as_ref(), &[0xB2; 4096]);
        assert_v_is(&router, b).await;
        assert_eq!(router.owed_cleanups(), 0);
    }

    /// The same with B not served: the head names B, so the files here may be B's and stay. B has a cut, so its head is one a purge claims.
    #[tokio::test]
    async fn a_purge_of_a_gone_incarnation_leaves_an_unserved_successors_files() {
        let dir = TempDir::new().unwrap();
        let router = create_test_router(&dir).await;
        let (a, b) = recreated(&router).await;
        router.snapshot_export("v", None).await.unwrap();
        router.detach_export("v").await.unwrap();
        assert!(dir.path().join("v.wal").exists(), "a detach keeps the files");
        router.purge_releasing("v", "v", 0, 0, None, Some(a)).await.expect("A is gone: its purge is done");
        assert!(dir.path().join("v.wal").exists() && dir.path().join("v.cache").exists(), "B's files stand");
        assert_v_is(&router, b).await;
        assert_eq!(router.owed_cleanups(), 0);
        router.create_export(test_export_config("v"), false, None, None).await.unwrap();
        assert_eq!(router.get_handler("v").await.unwrap().read(0, 4096).await.unwrap().as_ref(), &[0xB2; 4096]);
    }

    /// The claim or the fast delete landed and nothing local was discarded (its answer lost, or a crash in between): the repeated DELETE
    /// finishes the purge, on the node that served and on one that restarted.
    #[tokio::test]
    async fn a_purge_the_head_already_accepted_is_finished_by_its_repeat() {
        for claimed in [true, false] {
            for restarted in [false, true] {
                let s3: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
                let dir = TempDir::new().unwrap();
                let mut router = create_test_router_on(&dir, Arc::clone(&s3)).await;
                router.create_export(test_export_config("v"), false, None, None).await.unwrap();
                router.get_handler("v").await.unwrap().write(0, &[0xD1; 4096], false).await.unwrap();
                let heads = router.content_store_for_prefix("v").heads().unwrap();
                let inc = head_in(&router, "v", "v").await.inc;
                if claimed {
                    heads.claim("v", inc).await.unwrap();
                } else {
                    assert!(heads.delete_clean("v", inc, 0).await.unwrap());
                }
                if restarted {
                    router = crashed_and_restarted(router, &dir, &s3).await;
                }
                router.purge_export("v", 0, 0).await.unwrap_or_else(|e| panic!("claimed {claimed}, restarted {restarted}: {e}"));
                assert!(router.get_handler("v").await.is_none());
                assert!(!dir.path().join("v.wal").exists() && !dir.path().join("v.cache").exists());
                assert!(router.read_definition("v", "v").await.unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn wal_ownership_absent_router_cannot_purge_live_volume() {
        use std::os::unix::fs::MetadataExt;
        let dir = TempDir::new().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let owner = create_test_router_on(&dir, store.clone()).await;
        let other = create_test_router_on(&dir, store).await;
        owner.create_export(test_export_config("busy"), false, None, None).await.unwrap();
        let path = dir.path().join("busy.wal");
        let ino = path.metadata().unwrap().ino();
        assert!(matches!(other.purge_export("busy", 0, 0).await, Err(RouterError::Cache(CacheError::Locked(_)))));
        assert_eq!(path.metadata().unwrap().ino(), ino);
        assert_eq!(head_in(&other, "busy", "busy").await.life, crate::head::HeadLife::Live, "a refused purge claimed and deleted nothing");
        owner.detach_export("busy").await.unwrap();
        other.purge_export("busy", 0, 0).await.unwrap();
        assert!(!path.exists());
    }

    #[tokio::test(start_paused = true)]
    async fn wal_ownership_purge_keeps_a_retained_cache_until_retry() {
        let dir = TempDir::new().unwrap();
        let router = create_test_router(&dir).await;
        router.create_export(test_export_config("busy"), false, None, None).await.unwrap();
        let held = Arc::clone(&router.exports.get("busy").unwrap().cache);
        let result = router.purge_export("busy", 0, 0).await;
        assert!(dir.path().join("busy.wal").exists());
        assert!(dir.path().join("busy.wal.lock").exists());
        // The head accepted (a clean head: its one DELETE), so what is left is owed, not forgotten.
        assert!(router.read_definition("busy", "busy").await.unwrap().is_none());
        assert!(matches!(result, Err(RouterError::DrainIncomplete { .. })));
        assert_eq!(router.owed_cleanups(), 1);
        assert!(matches!(router.claim_for_create("busy"), Err(RouterError::Detaching(_))));
        assert!(matches!(router.purge_export("busy", 0, 0).await, Err(RouterError::Detaching(_))));
        assert!(dir.path().join("busy.wal").exists());
        drop(held);
        router.purge_export("busy", 0, 0).await.unwrap();
        assert!(!dir.path().join("busy.wal").exists());
        assert_eq!(router.owed_cleanups(), 0);
    }

    /// A purge reports done only with every local file gone (`export_lifecycle::local_files_done`, `mut_local_remove_forgiven`): a file that
    /// cannot be removed fails the purge, which the head has already accepted, so it is owed; the retry that finds the file removable
    /// finishes it. The failure of a path that returns nothing (the unwind) is counted.
    #[tokio::test]
    async fn a_purge_with_an_unremovable_local_file_fails_and_the_retry_completes() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        let config = test_export_config("stuck-file");
        router.create_export(config.clone(), false, None, None).await.unwrap();
        router.create_export(config.clone(), false, None, None).await.unwrap();

        // `remove_file` on a directory fails with a kind that is not NotFound.
        let stuck = temp_dir.path().join("stuck-file.token.tmp");
        std::fs::create_dir(&stuck).unwrap();
        let err = router.purge_export("stuck-file", 0, 0).await.expect_err("a file that stays fails the purge");
        assert!(err.to_string().contains("stuck-file.token.tmp"), "the error names the file: {err}");
        assert!(temp_dir.path().join("stuck-file.boot").exists(), "the boot record goes only after every other file: it remembers a failed sync");
        assert!(temp_dir.path().join("stuck-file.pool").exists(), "so does the pool record: without it the leftovers are a volume's never served here");
        assert_eq!(router.owed_cleanups(), 1, "the head accepted the purge: what is left is owed");

        // The counted path (a failed-create unwind or a handoff forget) cannot return it: it counts.
        assert_eq!(router.local_file_remove_failures(), 0);
        router.remove_local_files_counted("stuck-file");
        assert_eq!(router.local_file_remove_failures(), 1, "a file left behind on a path that returns nothing is counted");

        std::fs::remove_dir(&stuck).unwrap();
        router.purge_export("stuck-file", 0, 0).await.expect("the retry finds every file removable");
        assert!(router.read_definition("stuck-file", "stuck-file").await.unwrap().is_none());
        assert_eq!(router.owed_cleanups(), 0);
    }

    /// A purge is answered only once the removal of the local files is on disk. Without the sync a hard reset seconds after the DELETE was
    /// answered brought the files back over a head that was gone, and the node withheld the volume for ever (`head_absent`).
    #[tokio::test]
    async fn a_purge_is_not_done_until_the_removal_of_its_files_is_synced() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("vol"), false, None, None).await.unwrap();

        router.dir_sync_fault.store(true, Ordering::Relaxed);
        for _ in 0..2 {
            // The second try finds no file to remove, and still may not answer without the sync.
            router.purge_export("vol", 0, 0).await.expect_err("the removal is not on disk");
            assert!(!temp_dir.path().join("vol.cache").exists());
            assert_eq!(router.owed_cleanups(), 1, "what is left of the purge is owed");
        }
        router.dir_sync_fault.store(false, Ordering::Relaxed);
        router.purge_export("vol", 0, 0).await.expect("the retry finishes the purge");
        assert_eq!(router.owed_cleanups(), 0);
    }

    /// A purge leaves none of the files the code creates for an export (`LOCAL_FILE_EXTS` and the `meta.tmp.{id}` checkpoint temporaries), and
    /// leaves another export's files alone, one whose name begins with this one's temporary prefix included.
    #[tokio::test]
    async fn a_purge_of_local_files_leaves_none_of_the_files_the_code_creates() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        let dir = temp_dir.path();
        let mut mine: Vec<String> = LOCAL_FILE_EXTS.iter().map(|e| format!("vol.{e}")).collect();
        mine.extend(["vol.meta.tmp.0", "vol.meta.tmp.17"].map(String::from));
        // The files a real create and checkpoint make, so a file added to the code without a place in the list is red here.
        let others = ["vol.meta.tmp.1.cache", "vol.meta.tmp.1.meta", "vol2.cache", "vol2.meta.tmp.3", "xvol.wal", "vol"];
        for f in mine.iter().map(String::as_str).chain(others) {
            std::fs::write(dir.join(f), b"x").unwrap();
        }
        router.remove_local_files("vol").unwrap();
        for f in &mine {
            assert!(!dir.join(f).exists(), "{f} survived the purge");
        }
        for f in others {
            assert!(dir.join(f).exists(), "{f} belongs to another export and must stay");
        }

        // The files a real create, write and checkpoint leave: none survives its purge.
        router.create_export(test_export_config("real-vol"), false, None, None).await.unwrap();
        let handler = router.get_handler("real-vol").await.unwrap();
        handler.write(0, &[0xCC; 4096], false).await.unwrap();
        router.drain_export("real-vol").await.unwrap();
        drop(handler);
        router.purge_export("real-vol", 0, 0).await.unwrap();
        let left: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|f| f.starts_with("real-vol."))
            .collect();
        assert!(left.is_empty(), "a purge left {left:?}");
    }

    /// The head register lives in the daemon's metadata store (`with_metastore`), whichever backend it is, and nowhere else: a DynamoDB-shaped store
    /// holds every head from create (and a fork's child, a drain's commit) to purge, the collector's root scan finds them there, and the object
    /// store holds no `h/` key at any step. Red under `mut_heads_in_object_store` (the head register ignores the store and writes the object store).
    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn heads_land_in_the_metastore_and_never_in_the_object_store() {
        use crate::metastore::MemMetaStore;
        let temp = TempDir::new().unwrap();
        let objects = Arc::new(object_store::memory::InMemory::new());
        let meta = Arc::new(MemMetaStore::default());
        let router = create_test_router_on(&temp, objects.clone()).await.with_metastore(meta.clone());
        let no_h_in_objects = || async {
            let keys: Vec<String> = futures::StreamExt::collect::<Vec<_>>(objects.list(None)).await.into_iter().map(|m| m.unwrap().location.to_string()).collect();
            assert!(!keys.iter().any(|k| k.contains("/h/")), "a head is in the object store: {keys:?}");
        };

        router.create_export(test_export_config("src"), false, None, None).await.unwrap();
        router.get_handler("src").await.unwrap().write(0, &[0xAA; 4096], false).await.unwrap();
        router.drain_export("src").await.unwrap();
        let src = format!("exports/src/{}", crate::head::key_of("src"));
        assert_eq!(meta.keys(), vec![src.clone()], "the volume's head is in the metadata store");
        no_h_in_objects().await;

        router.create_export(fork_child_config(), false, Some("src"), None).await.unwrap();
        let child = format!("exports/src/{}", crate::head::key_of("child"));
        let mut both = vec![src.clone(), child.clone()];
        both.sort();
        assert_eq!(meta.keys(), both, "the fork's head is in the metadata store");
        assert!(meta.grants_checked() > 0, "a create goes through the store's before_grant gate (CE-D1) via the scoped view");
        no_h_in_objects().await;

        // The collector's root scan reads the heads from the metadata store: both volumes' packs are named.
        let cs = ContentStore::new_for_test(objects.clone(), "test/exports/src").with_metastore(Some(meta.clone()));
        assert_eq!(cs.heads().unwrap().names().await.unwrap().len(), 2);
        assert_eq!(crate::cli::gc::scan_heads_for_test(&cs).await, (true, 2), "the root scan read both heads from the metadata store");

        router.purge_export("child", 0, 0).await.unwrap();
        assert_eq!(meta.keys(), vec![src], "the purge deleted the child's head from the metadata store");
        no_h_in_objects().await;
    }

    #[tokio::test]
    async fn test_discover_local_exports_only_mapped() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // S3 holds three exports (as if created across the shared bucket)...
        for name in ["local-a", "local-b", "global-c"] {
            router.create_export(test_export_config(name).clone(), false, None, None).await.unwrap();
        }
        // `global-c` was served here and detached: nothing of it is owed, so no map is needed to leave it alone.
        router.detach_export("global-c").await.unwrap();

        // ...but THIS node's device maps own only local-a (ublk) + local-b
        // (nbd), plus a stale "ghost" entry whose export.json was purged.
        std::fs::write(temp_dir.path().join("ublk_devices.json"), crate::block::local_record::seal(br#"{"local-a":1,"ghost":99}"#)).unwrap();
        std::fs::write(temp_dir.path().join("nbd_devices.json"), crate::block::local_record::seal(br#"{"local-b":0}"#)).unwrap();

        let discovered = router.discover_local_exports().await.unwrap().configs;
        let mut names: Vec<_> = discovered.iter().map(|c| c.name.clone()).collect();
        names.sort();
        // Only mapped exports with an export.json: not global-c (in S3 but not
        // owned here), not ghost (mapped but no export.json).
        assert_eq!(names, vec!["local-a".to_string(), "local-b".to_string()]);
    }

    /// A grow whose close failed leaves the head at the larger size and the device at the old one. A size between the two is a shrink of the
    /// volume; the recorded size repeated finishes the grow.
    #[tokio::test]
    async fn a_resize_between_the_device_and_the_recorded_size_never_shrinks_the_volume() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);
        router.create_export(test_export_config("vol"), false, None, None).await.unwrap();
        let start = router.get_export_info("vol").await.unwrap().size;
        let gb = |bytes: u64| bytes as f64 / 1_073_741_824.0;
        let (big, between) = (start * 4, start * 2);
        router.device_fault.store(true, Ordering::Relaxed);
        router.resize_export("vol", gb(big)).await.expect_err("the close fails");
        router.device_fault.store(false, Ordering::Relaxed);
        assert_eq!(router.get_export_info("vol").await.unwrap().size, start, "the device kept the old size");
        let answered = router.resize_export("vol", gb(between)).await;
        assert!(matches!(answered, Err(RouterError::CannotShrink { .. })), "a size under the recorded one: {answered:?}");
        router.resize_export("vol", gb(big)).await.expect("the recorded size repeated");
        assert_eq!(router.get_export_info("vol").await.unwrap().size, big);
    }

    /// Boot recovers a mapped export from the pool this node recorded for it (`{name}.pool`) and the head there, and only from them: a mapped
    /// name with no pool record recovers nothing (counted by its warning, never guessed to live in the pool of its own name), and the
    /// record of another pool is read at that pool (red under `mut_boot_guesses_pool`).
    #[tokio::test]
    async fn a_device_with_no_pool_record_recovers_nothing_and_never_guesses_the_pool() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        let mut custom = test_export_config("in-pool");
        custom.s3_prefix = Some("poolx".to_string());
        router.create_export(custom, false, None, None).await.unwrap();
        router.create_export(test_export_config("by-name"), false, None, None).await.unwrap();
        std::fs::write(temp_dir.path().join("ublk_devices.json"), crate::block::local_record::seal(br#"{"in-pool":1,"by-name":2}"#)).unwrap();

        let mut names: Vec<_> = router.discover_local_exports().await.unwrap().configs.into_iter().map(|c| c.name).collect();
        names.sort();
        assert_eq!(names, ["by-name", "in-pool"], "the pool records name the heads");

        // The record of `by-name` is lost: its head stands in the pool of its own name, which no record says.
        std::fs::remove_file(temp_dir.path().join("by-name.pool")).unwrap();
        let local = router.discover_local_exports().await.unwrap();
        let names: Vec<_> = local.configs.into_iter().map(|c| c.name).collect();
        assert_eq!(names, ["in-pool"], "a pool is never guessed from the name");
        // Not served and not treated as purged: a loud, counted error that withholds it.
        assert_eq!(local.load_failed.len(), 1, "{:?}", local.load_failed);
        assert_eq!(local.load_failed[0].0, "by-name");
        assert!(local.load_failed[0].1.starts_with("pool_record_missing:"), "{}", local.load_failed[0].1);
        assert_eq!(router.pool_record_missing(), 1, "counted");
        // The retry pass of the next start, which serves nothing yet, keeps it withheld instead of dropping it as a purged volume.
        let next = Arc::new(create_test_router(&temp_dir).await);
        next.withhold_unreadable("by-name", local.load_failed[0].1.clone());
        next.retry_withheld().await;
        assert_eq!(next.withheld_count(), 1, "still withheld, never silently dropped");
    }

    /// A restart finds what the maps recorded: both device maps written by the atomic writer (`device_map::write_file`, the ublk and the
    /// nbd manager's), with a temporary file a crashed write left beside them, recover exactly their exports.
    #[tokio::test]
    async fn a_restart_recovers_the_exports_the_atomic_device_maps_name() {
        use crate::block::device_map::write_file;
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        for name in ["u-a", "u-b", "n-a"] {
            router.create_export(test_export_config(name).clone(), false, None, None).await.unwrap();
        }
        write_file(&temp_dir.path().join("ublk_devices.json"), &[("u-a".to_string(), 1), ("u-b".to_string(), 2)]).unwrap();
        write_file(&temp_dir.path().join("nbd_devices.json"), &[("n-a".to_string(), 0)]).unwrap();
        std::fs::write(temp_dir.path().join("ublk_devices.json.1.0.tmp"), b"{\"torn").unwrap();

        let local = router.discover_local_exports().await.unwrap();
        let mut names: Vec<_> = local.configs.iter().map(|c| c.name.clone()).collect();
        names.sort();
        assert_eq!(names, vec!["n-a".to_string(), "u-a".to_string(), "u-b".to_string()]);
    }

    #[tokio::test]
    async fn test_discover_local_exports_empty_without_maps() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        // A head in the store and nothing owed here, with no device maps: the node recovers nothing (it attaches on demand instead).
        router
            .create_export(test_export_config("orphan").clone(), false, None, None)
            .await
            .unwrap();
        router.detach_export("orphan").await.unwrap();
        let discovered = router.discover_local_exports().await.unwrap().configs;
        assert!(discovered.is_empty());
    }

    #[tokio::test]
    async fn test_create_export_persists_to_s3() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create export and persist to S3
        let config = test_export_config("auto-persist");
        router
            .create_export(config.clone(), false, None, None)
            .await
            .unwrap();
        router.create_export(config.clone(), false, None, None).await.unwrap();

        // Verify it was persisted
        let loaded = router.read_definition("auto-persist", "auto-persist").await.unwrap();
        assert!(loaded.is_some(), "Export should be persisted to S3");
    }

    #[tokio::test]
    async fn test_remove_export_with_purge_deletes_from_s3() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create export and persist
        let config = test_export_config("purge-vol");
        router
            .create_export(config.clone(), false, None, None)
            .await
            .unwrap();
        router.create_export(config.clone(), false, None, None).await.unwrap();

        // Verify persisted
        let loaded = router.read_definition("purge-vol", "purge-vol").await.unwrap();
        assert!(loaded.is_some(), "Should be persisted");

        // Remove with purge
        router.purge_export("purge-vol", 0, 0).await.unwrap();

        // Verify deleted from S3
        let loaded = router.read_definition("purge-vol", "purge-vol").await.unwrap();
        assert!(loaded.is_none(), "Should be deleted from S3");
    }

    #[tokio::test]
    async fn test_purge_deletes_manifest_from_s3() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create export, write data, flush to create a manifest in S3
        let config = test_export_config("purge-manifest");
        router
            .create_export(config.clone(), false, None, None)
            .await
            .unwrap();
        let handler = router.get_handler("purge-manifest").await.unwrap();
        handler.write(0, &[0xAA; 4096], false).await.unwrap();
        router.drain_export("purge-manifest").await.unwrap();

        // Manifest should exist
        assert!(
            router
                .head_manifest("purge-manifest", "purge-manifest")
                .await
                .unwrap(),
            "manifest should exist after drain"
        );

        // Purge
        drop(handler);
        router.purge_export("purge-manifest", 0, 0).await.unwrap();

        // Manifest should be gone
        assert!(
            !router
                .head_manifest("purge-manifest", "purge-manifest")
                .await
                .unwrap(),
            "manifest should be deleted after purge"
        );
    }

    #[tokio::test]
    async fn test_purge_when_already_gone_cleans_s3() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create export, persist config to S3, write + drain to create manifest
        let config = test_export_config("gone-purge");
        router
            .create_export(config.clone(), false, None, None)
            .await
            .unwrap();
        router.create_export(config.clone(), false, None, None).await.unwrap();
        let handler = router.get_handler("gone-purge").await.unwrap();
        handler.write(0, &[0xBB; 4096], false).await.unwrap();
        router.drain_export("gone-purge").await.unwrap();

        // Verify manifest + export definition exist
        assert!(router.head_manifest("gone-purge", "gone-purge").await.unwrap());
        assert!(router.read_definition("gone-purge", "gone-purge").await.unwrap().is_some());

        // Remove WITHOUT purge (simulates shutdown drain)
        drop(handler);
        router.detach_export("gone-purge").await.unwrap();

        // Export is gone from memory, but S3 artifacts remain
        assert!(router.head_manifest("gone-purge", "gone-purge").await.unwrap());
        assert!(router.read_definition("gone-purge", "gone-purge").await.unwrap().is_some());

        // Now purge the already-gone export
        router.purge_export("gone-purge", 0, 0).await.unwrap();

        // S3 artifacts should be cleaned up
        assert!(
            !router
                .head_manifest("gone-purge", "gone-purge")
                .await
                .unwrap(),
            "manifest should be deleted after purge-when-gone"
        );
        assert!(
            router.read_definition("gone-purge", "gone-purge").await.unwrap().is_none(),
            "export definition should be deleted after purge-when-gone"
        );
    }

    // =========================================================================
    // Snapshot + Fork tests
    // =========================================================================

    #[tokio::test]
    async fn test_snapshot_export() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("snap-vol"), false, None, None)
            .await
            .unwrap();

        // Write some data
        let handler = router.get_handler("snap-vol").await.unwrap();
        handler.write(0, &[0xAA; 4096], false).await.unwrap();
        handler.write(128 * 1024, &[0xBB; 4096], false).await.unwrap();

        // Take snapshot
        let result = router.snapshot_export("snap-vol", None).await;
        assert!(
            result.is_ok(),
            "Snapshot should succeed: {:?}",
            result.err()
        );

        let snap = result.unwrap();
        assert!(snap.sequence > 0, "Snapshot sequence should be > 0");
    }

    /// A cut under an owner tag is listed by the tag, and the same cut retried with the same tag is one sequence.
    #[tokio::test]
    async fn test_owned_snapshot_is_listed_by_owner_and_idempotent() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("own-vol"), false, None, None)
            .await
            .unwrap();
        let handler = router.get_handler("own-vol").await.unwrap();
        handler.write(0, &[0xAA; 4096], false).await.unwrap();

        let first = router.snapshot_export_owned("own-vol", None, Some("cap-a")).await.unwrap();
        // The retry answers the same sequence even though the disk has moved on.
        handler.write(4096, &[0xBB; 4096], false).await.unwrap();
        let retry = router.snapshot_export_owned("own-vol", None, Some("cap-a")).await.unwrap();
        assert_eq!(retry.sequence, first.sequence, "the same owner's retry is the same cut");
        assert_eq!(router.list_export_snapshots("own-vol").await.unwrap(), vec![first.sequence]);
        assert_eq!(
            router.list_export_snapshots_owned("own-vol", Some("cap-a")).await.unwrap(),
            vec![first.sequence]
        );

        // Another owner's cut after a write is its own sequence, and each lists only its own.
        let other = router.snapshot_export_owned("own-vol", None, Some("cap-b")).await.unwrap();
        assert_ne!(other.sequence, first.sequence);
        assert_eq!(
            router.list_export_snapshots_owned("own-vol", Some("cap-b")).await.unwrap(),
            vec![other.sequence]
        );
        assert!(router.list_export_snapshots_owned("own-vol", Some("cap-c")).await.unwrap().is_empty());

        // An untagged cut belongs to no owner.
        handler.write(8192, &[0xCC; 4096], false).await.unwrap();
        let bare = router.snapshot_export("own-vol", None).await.unwrap();
        assert_eq!(router.list_export_snapshots("own-vol").await.unwrap().len(), 3);
        assert!(!router.list_export_snapshots_owned("own-vol", Some("cap-a")).await.unwrap().contains(&bare.sequence));

        // Deleting the sequence clears the owner's listing; the delete is idempotent.
        router.delete_export_snapshot("own-vol", first.sequence).await.unwrap();
        router.delete_export_snapshot("own-vol", first.sequence).await.unwrap();
        assert!(router.list_export_snapshots_owned("own-vol", Some("cap-a")).await.unwrap().is_empty());
        assert_eq!(
            router.list_export_snapshots_owned("own-vol", Some("cap-b")).await.unwrap(),
            vec![other.sequence],
            "another owner's sequence stays"
        );
    }

    /// A closed owner tag refuses a cut that cut nothing, still answers a cut that landed, and `close` is idempotent. The late cut of a timed-out
    /// request is this refusal: after the close returns, the tag's listing never gains a sequence.
    #[tokio::test]
    async fn test_a_closed_owner_refuses_a_late_cut() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("fence-vol"), false, None, None)
            .await
            .unwrap();
        // A tag that cut nothing is refused once closed, twice (idempotent), and lists nothing.
        router.close_snapshot_owner("fence-vol", "cap-late").await.unwrap();
        router.close_snapshot_owner("fence-vol", "cap-late").await.unwrap();
        let late = router.snapshot_export_owned("fence-vol", None, Some("cap-late")).await;
        assert!(matches!(late, Err(RouterError::Cache(CacheError::OwnerClosed(_)))), "{late:?}");
        assert!(router.list_export_snapshots_owned("fence-vol", Some("cap-late")).await.unwrap().is_empty());
        // A tag that cut before the close still answers that cut.
        let cut = router.snapshot_export_owned("fence-vol", None, Some("cap-done")).await.unwrap();
        router.close_snapshot_owner("fence-vol", "cap-done").await.unwrap();
        let again = router.snapshot_export_owned("fence-vol", None, Some("cap-done")).await.unwrap();
        assert_eq!(again.sequence, cut.sequence);
        // Another tag is unaffected.
        router.snapshot_export_owned("fence-vol", None, Some("cap-other")).await.unwrap();
    }

    /// A relocated volume (the same store, a node with no local state file or WAL, so a write counter that restarts) cuts above every slot the
    /// first node cut: a snapshot is named by its W-cut's `published`, never by the WAL counter (`head_kernel::cut_slot`; red under
    /// `mut_cut_names_by_wal_counter`, DESIGN-v5.2-delta T2.2a). A cut with no dirty block still has its own slot (CE-11).
    #[tokio::test]
    async fn a_relocated_volume_cuts_above_every_earlier_slot() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (dir_a, dir_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_on(&dir_a, store.clone()).await;
        node_a.create_export(test_export_config("move-vol"), false, None, None).await.unwrap();
        let handler = node_a.get_handler("move-vol").await.unwrap();
        handler.write(0, &[0xAA; 4096], false).await.unwrap();
        let first = node_a.snapshot_export_owned("move-vol", None, Some("cap-a")).await.unwrap();
        drop(handler);
        node_a.detach_export("move-vol").await.unwrap();

        let node_b = create_test_router_on(&dir_b, store).await;
        node_b.create_export(test_export_config("move-vol"), false, None, None).await.unwrap();
        let handler = node_b.get_handler("move-vol").await.unwrap();
        handler.write(4096, &[0xBB; 4096], false).await.unwrap();
        let second = node_b.snapshot_export_owned("move-vol", None, Some("cap-b")).await.unwrap();
        assert!(second.sequence > first.sequence, "{} must be above {}", second.sequence, first.sequence);
        let empty = node_b.snapshot_export_owned("move-vol", None, Some("cap-c")).await.unwrap();
        assert!(empty.sequence > second.sequence, "an empty cut still takes its own slot: {} must be above {}", empty.sequence, second.sequence);
        assert_eq!(node_b.list_export_snapshots("move-vol").await.unwrap(), vec![first.sequence, second.sequence, empty.sequence]);
    }

    /// An owned cut whose request is older than the bound writes no marker and no manifest, so a closed tag's marker can expire.
    #[tokio::test]
    async fn test_an_expired_owned_cut_writes_nothing() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("exp-vol"), false, None, None)
            .await
            .unwrap();
        let old = std::time::Instant::now()
            - std::time::Duration::from_secs(glidefs_kernels::snapshot_owner::OWNED_CUT_REQUEST_BOUND_SECS + 1);
        let late = router.snapshot_export_owned_at("exp-vol", None, Some("cap-old"), old).await;
        assert!(matches!(late, Err(RouterError::Cache(CacheError::OwnedCutExpired))), "{late:?}");
        assert!(router.list_export_snapshots_owned("exp-vol", Some("cap-old")).await.unwrap().is_empty(), "no marker");
        assert!(router.list_export_snapshots("exp-vol").await.unwrap().is_empty(), "no manifest");
        // A young one cuts.
        router.snapshot_export_owned("exp-vol", None, Some("cap-new")).await.unwrap();
    }

    /// A volume that was never cut, closed and then purged, leaves no object under `so/`: the close takes one W-cut, so the purge lists
    /// the markers and does not delete only the head. Both purges: of the attached volume and of the detached one. Red under
    /// `mut_marker_before_any_cut`.
    #[tokio::test]
    async fn test_a_purge_leaves_no_closed_marker_of_a_volume_never_cut() {
        use futures::TryStreamExt;
        let dir = TempDir::new().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let router = create_test_router_on(&dir, store.clone()).await;
        let markers = || async {
            let all: Vec<String> = store.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
            all.into_iter().filter(|k| k.ends_with("/closed")).collect::<Vec<_>>()
        };
        for (name, detach) in [("attached-vol", false), ("detached-vol", true)] {
            router.create_export(test_export_config(name), false, None, None).await.unwrap();
            router.close_snapshot_owner(name, "cap-a").await.unwrap();
            router.close_snapshot_owner(name, "cap-b").await.unwrap();
            assert_eq!(markers().await.len(), 2, "{name}: both tags are closed");
            let late = router.snapshot_export_owned(name, None, Some("cap-a")).await;
            assert!(matches!(late, Err(RouterError::Cache(CacheError::OwnerClosed(_)))), "{name}: {late:?}");
            if detach {
                router.detach_export(name).await.unwrap();
            }
            router.purge_export(name, 0, 0).await.unwrap();
            assert_eq!(markers().await, Vec::<String>::new(), "{name}: the purge left a closed marker");
        }
    }

    /// A closed marker goes only when older than the request bound, and goes with its export.
    #[tokio::test]
    async fn test_a_closed_marker_is_removed_only_when_older_than_the_request_bound() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("gc-vol"), false, None, None)
            .await
            .unwrap();
        let cs = Arc::clone(&router.exports.get("gc-vol").unwrap().value().content_store);
        let hold = crate::block::cut_hold::CutLock::new();
        router.close_snapshot_owner("gc-vol", "cap-a").await.unwrap();
        // Fresh marker: kept at the real bound, removed at a zero bound.
        assert_eq!(cs.gc_closed_owners(&hold.lock().await.hold(), "gc-vol", router.export_inc("gc-vol").unwrap(), glidefs_kernels::snapshot_owner::CLOSED_MARKER_KEEP_SECS).await.unwrap(), 0);
        assert!(cs.owner_closed("gc-vol", router.export_inc("gc-vol").unwrap(), "cap-a").await.unwrap());
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        assert_eq!(cs.gc_closed_owners(&hold.lock().await.hold(), "gc-vol", router.export_inc("gc-vol").unwrap(), 0).await.unwrap(), 1);
        assert!(!cs.owner_closed("gc-vol", router.export_inc("gc-vol").unwrap(), "cap-a").await.unwrap());
        // The marker goes with its export.
        router.close_snapshot_owner("gc-vol", "cap-b").await.unwrap();
        cs.delete_all_snapshots("test", &cs.owner_markers_prefix("gc-vol", router.export_inc("gc-vol").unwrap())).await.unwrap();
        assert!(!cs.owner_closed("gc-vol", router.export_inc("gc-vol").unwrap(), "cap-b").await.unwrap());
    }

    /// A retry answers the highest sequence the owner has a manifest for (an owner can hold two after a crashed cut and a
    /// later cut whose sequence a peer's cut had already manifested).
    #[tokio::test]
    async fn test_retry_answers_the_highest_manifested_sequence() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("high-vol"), false, None, None)
            .await
            .unwrap();
        let cs = Arc::clone(&router.exports.get("high-vol").unwrap().value().content_store);
        for seq in [3u64, 9, 5] {
            cs.put_snapshot_owner(&crate::block::cut_hold::CutLock::new().lock().await.hold(), glidefs_kernels::purge_plan::markers_swept(1).unwrap(), "high-vol", router.export_inc("high-vol").unwrap(), "cap-a", seq).await.unwrap();
            cs.put_snapshot(&crate::block::cut_hold::CutLock::new().lock().await.hold(), "high-vol", router.export_inc("high-vol").unwrap(), seq, vec![1, 2, 3]).await.unwrap();
            // An indexed snapshot passed its cut's recheck: the retry answers it as it stands (one with no entry is rechecked first, `cut_plan::retry_plan`).
            let inc = router.export_inc("high-vol").unwrap();
            router
                .save_snapshot_entry(&crate::block::registry::SnapshotEntry {
                    id: crate::block::registry::snapshot_id("high-vol", inc, seq),
                    pool: test_export_config("high-vol").s3_prefix().to_string(),
                    volume: "high-vol".to_string(),
                    inc,
                    sequence: seq,
                    label: None,
                    parent: None,
                })
                .await
                .unwrap();
        }
        let answer = router.snapshot_export_owned("high-vol", None, Some("cap-a")).await.unwrap();
        assert_eq!(answer.sequence, 9);
    }

    /// Two same-owner cuts in flight at once (a timed-out cut and its retry) are one cut: the retry's check runs under the
    /// flush lock, so it waits for the first and answers it, even while writes move the sequence on. Checked outside the
    /// lock (`mut_owner_check_outside_lock`), both pass the check and cut two sequences.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_owned_cuts_answer_one_sequence() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);
        router
            .create_export(test_export_config("race-vol"), false, None, None)
            .await
            .unwrap();
        let handler = router.get_handler("race-vol").await.unwrap();
        for round in 0..12u64 {
            let owner = format!("cap-{round}");
            let writer = {
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    for i in 0..40u64 {
                        handler.write((round * 40 + i) * 4096, &[0xDD; 4096], false).await.unwrap();
                    }
                })
            };
            let (a, b) = tokio::join!(
                {
                    let (router, owner) = (Arc::clone(&router), owner.clone());
                    tokio::spawn(async move { router.snapshot_export_owned("race-vol", None, Some(&owner)).await.unwrap() })
                },
                {
                    let (router, owner) = (Arc::clone(&router), owner.clone());
                    tokio::spawn(async move { router.snapshot_export_owned("race-vol", None, Some(&owner)).await.unwrap() })
                },
            );
            writer.await.unwrap();
            let (a, b) = (a.unwrap(), b.unwrap());
            assert_eq!(a.sequence, b.sequence, "round {round}: one tag, one sequence");
            assert_eq!(
                router.list_export_snapshots_owned("race-vol", Some(&owner)).await.unwrap(),
                vec![a.sequence],
                "round {round}: the tag lists exactly the one cut"
            );
        }
    }

    /// A cut that crashed after its owner marker and before its manifest is still listed by the owner, and its
    /// delete clears it; the owner's retry then cuts afresh.
    #[tokio::test]
    async fn test_owner_marker_without_manifest_is_listed_and_clears() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("crash-vol"), false, None, None)
            .await
            .unwrap();
        let cs = Arc::clone(&router.exports.get("crash-vol").unwrap().value().content_store);
        cs.put_snapshot_owner(&crate::block::cut_hold::CutLock::new().lock().await.hold(), glidefs_kernels::purge_plan::markers_swept(1).unwrap(), "crash-vol", router.export_inc("crash-vol").unwrap(), "cap-a", 7).await.unwrap();
        assert!(cs.list_snapshots("crash-vol", router.export_inc("crash-vol").unwrap()).await.unwrap().is_empty(), "no manifest was written");
        assert_eq!(router.list_export_snapshots_owned("crash-vol", Some("cap-a")).await.unwrap(), vec![7]);

        // The retry does not mistake the bare marker for a finished cut.
        let retry = router.snapshot_export_owned("crash-vol", None, Some("cap-a")).await.unwrap();
        let listed = router.list_export_snapshots_owned("crash-vol", Some("cap-a")).await.unwrap();
        assert!(listed.contains(&7) && listed.contains(&retry.sequence));
        assert!(
            cs.get_snapshot("crash-vol", router.export_inc("crash-vol").unwrap(), retry.sequence).await.unwrap().is_some(),
            "the answer is a sequence with a manifest, never the bare marker"
        );

        for seq in listed {
            router.delete_export_snapshot("crash-vol", seq).await.unwrap();
        }
        assert!(router.list_export_snapshots_owned("crash-vol", Some("cap-a")).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_delete_snapshot_removes_its_index_entry() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("snap-idx"), false, None, None)
            .await
            .unwrap();
        let handler = router.get_handler("snap-idx").await.unwrap();
        handler.write(0, &[0xAA; 4096], false).await.unwrap();
        let snap = router.snapshot_export("snap-idx", None).await.unwrap();
        let id = crate::block::registry::snapshot_id("snap-idx", router.export_inc("snap-idx").unwrap(), snap.sequence);
        assert!(
            router.load_snapshot_entry(&id).await.unwrap().is_some(),
            "the snapshot's index entry exists"
        );

        router.delete_export_snapshot("snap-idx", snap.sequence).await.unwrap();
        assert!(
            router.load_snapshot_entry(&id).await.unwrap().is_none(),
            "deleting the snapshot deletes its index entry"
        );
        // Idempotent.
        router.delete_export_snapshot("snap-idx", snap.sequence).await.unwrap();
    }

    /// An object store whose snapshot-index PUTs fail while `fail_index` is set: the snapshot manifest and the packs are stored, the index
    /// entry that `snapshot:<id>` resolves through is not.
    #[derive(Debug)]
    struct IndexFailingStore {
        inner: object_store::memory::InMemory,
        fail_index: std::sync::atomic::AtomicBool,
        /// The image index's PUTs fail while set (`index/images/`).
        fail_images: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for IndexFailingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "IndexFailingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for IndexFailingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let down = (location.as_ref().contains("/ix/") && self.fail_index.load(Ordering::SeqCst))
                || (location.as_ref().contains("index/images/") && self.fail_images.load(Ordering::SeqCst));
            if down {
                return Err(object_store::Error::Generic {
                    store: "IndexFailingStore",
                    source: Box::new(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "simulated index PUT outage")),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// P.snapshot.a-snapshot-taken-on-one-node-is-obtainable-on-a-second-node, on one store with two routers (two nodes, two cache dirs): a cut
    /// whose index entry could not be saved is not reported persisted (`snapshot_objects::snapshot_reported`; its
    /// `mut_report_without_index` is red in the kernels group (`kernels/tests/snapshot_objects.rs`): the cut now fails loud on an unsaved entry, so this call's `indexed` is always true) and the second node cannot resolve it; the owner's retry answers the same sequence, saves the entry, and the
    /// second node resolves the snapshot.
    #[tokio::test]
    async fn test_a_snapshot_is_obtainable_on_a_second_node_only_once_it_is_reported_and_outlives_its_source() {
        use crate::block::registry::FromRef;
        let store = Arc::new(IndexFailingStore {
            inner: object_store::memory::InMemory::new(),
            fail_index: std::sync::atomic::AtomicBool::new(false),
            fail_images: std::sync::atomic::AtomicBool::new(false),
        });
        let (dir_a, dir_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_on(&dir_a, store.clone()).await;
        let node_b = create_test_router_on(&dir_b, store.clone()).await;

        node_a.create_export(test_export_config("source"), false, None, None).await.unwrap();
        let data = vec![0xAB; 128 * 1024];
        node_a.get_handler("source").await.unwrap().write(0, &data, false).await.unwrap();

        store.fail_index.store(true, Ordering::SeqCst);
        // The index entry is part of the cut (P7d, T2.2): its PUT failing past the bound tombs the snapshot and the cut fails loud, so a snapshot with
        // no index entry is never reported and never a root.
        let first = node_a.snapshot_export_owned("source", None, Some("cap-a")).await;
        assert!(matches!(first, Err(RouterError::Cache(CacheError::CutRefused { .. }))), "{first:?}");

        // The store recovers: the owner's retry finds its marker's snapshot tombed (absent) and cuts anew, reported persisted.
        store.fail_index.store(false, Ordering::SeqCst);
        let retry = node_a.snapshot_export_owned("source", None, Some("cap-a")).await.unwrap();
        assert!(retry.snapshot_persisted, "the retry saved the index entry and is reported persisted");
        let first = &retry;

        let src = node_b.resolve_source(&FromRef::Snapshot(retry.snapshot_id.clone()), None).await.unwrap();
        assert_eq!(src.snapshot_sequence, Some((node_a.export_inc("source").unwrap(), first.sequence)), "the second node resolves the snapshot from the store alone");
    }

    /// OCI-9: a base whose `image:<name>` index entry could not be written is not published as a success. The base's manifest is durable, the
    /// promote answers an error, a second node cannot resolve the image, and the retry (the base now holds the snapshot's bytes: `AlreadyThere`)
    /// writes the entry, after which the second node resolves it. (A bless publishes through the same `index_image`, whose error it returns.)
    #[tokio::test]
    async fn test_a_base_whose_image_index_entry_failed_is_not_a_success_and_the_retry_registers_it() {
        use crate::block::registry::FromRef;
        let store = Arc::new(IndexFailingStore {
            inner: object_store::memory::InMemory::new(),
            fail_index: std::sync::atomic::AtomicBool::new(false),
            fail_images: std::sync::atomic::AtomicBool::new(false),
        });
        let (dir_a, dir_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_on(&dir_a, store.clone()).await;
        let node_b = create_test_router_on(&dir_b, store.clone()).await;
        node_a.create_export(test_export_config("source"), false, None, None).await.unwrap();
        node_a.get_handler("source").await.unwrap().write(0, &vec![0xAB; 128 * 1024], false).await.unwrap();
        let snap = node_a.snapshot_export("source", None).await.unwrap();

        store.fail_images.store(true, Ordering::SeqCst);
        let failed = node_a.promote_snapshot_to_base("source", snap.sequence, "img", Some("req-1")).await;
        assert!(failed.is_err(), "an index write that failed must fail the promote, got {failed:?}");
        assert!(node_a.head_manifest("source", "bases/img").await.unwrap(), "the base's bytes are durable");
        assert!(
            matches!(node_b.resolve_source(&FromRef::Image("img".into()), None).await, Err(RouterError::SourceNotFound(_))),
            "the second node cannot resolve an image with no index entry"
        );

        store.fail_images.store(false, Ordering::SeqCst);
        assert!(!node_a.promote_snapshot_to_base("source", snap.sequence, "img", Some("req-1")).await.unwrap(), "the retry (same request id) finds its own base and indexes it");
        node_b.resolve_source(&FromRef::Image("img".into()), None).await.unwrap();
    }

    /// P.snapshot.a-sandbox-created-from-a-filesystem-snapshot-has-the-files-the-snapshot-captured-after-the-source-is-gone: the clone, taken on the
    /// second node, holds what the snapshot captured (not the write after it) once the first node purges the source (its manifest, snapshots,
    /// snapshot index entries and definition go; no pack does).
    #[tokio::test]
    async fn test_a_clone_on_a_second_node_reads_the_snapshot_after_the_source_is_purged() {
        use crate::block::registry::FromRef;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (dir_a, dir_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_on(&dir_a, store.clone()).await;
        let node_b = create_test_router_on(&dir_b, store.clone()).await;

        node_a.create_export(test_export_config("source"), false, None, None).await.unwrap();
        let data = vec![0xAB; 128 * 1024];
        node_a.get_handler("source").await.unwrap().write(0, &data, false).await.unwrap();
        let snap = node_a.snapshot_export_owned("source", None, Some("cap-a")).await.unwrap();
        assert!(snap.snapshot_persisted);
        // A write after the cut is not in the snapshot.
        node_a.get_handler("source").await.unwrap().write(0, &[0xCD; 4096], false).await.unwrap();

        let src = node_b.resolve_source(&FromRef::Snapshot(snap.snapshot_id.clone()), None).await.unwrap();
        let clone_config = ExportConfig { s3_prefix: src.pool.clone(), ..test_export_config("clone") };
        node_b
            .create_export(clone_config, false, src.manifest_name.as_deref(), src.snapshot_sequence)
            .await
            .unwrap();

        node_a.purge_export("source", 0, 0).await.unwrap();

        let got = node_b.get_handler("clone").await.unwrap().read(0, 128 * 1024).await.unwrap();
        assert_eq!(got.as_ref(), &data[..], "the clone holds the files the snapshot captured, with the source gone");
    }

    /// The two places `snapshot_objects`'s model takes from the code. (1) A cut is reported persisted only through `snapshot_reported`, fed by
    /// whether its index entry was saved: `indexed` becomes true in the `Ok` arm of the entry's save and nowhere else, and no other
    /// `snapshot_persisted` is built. (2) A fork from a snapshot copies the snapshot's manifest as the child's own and puts it in the store before
    /// `create_export` returns, reading the source only from the store (the snapshot's manifest, or the cache of that immutable object), never
    /// from this node's disk.
    /// The first local-disk marker in the part of a fork that handles the source, if any.
    fn fork_source_reads_local_disk(span: &str) -> Option<&'static str> {
        ["std::fs", "tokio::fs", "File::open", "cache_dir"].into_iter().find(|m| span.contains(m))
    }

    /// The pin can fail: a local read placed BEFORE the store read is seen, one after the copy is not the source's.
    #[test]
    fn snapshot_objects_structure_pin_goes_red_on_a_local_read_before_the_store_read() {
        let before = "let b = std::fs::read(path); let s = get_snapshot(manifest_name, 0x7e57u128, seq); let mut vm = fork_vm;";
        let clean = "let s = get_snapshot(manifest_name, 0x7e57u128, seq); let mut vm = fork_vm;";
        let copy = |t: &str| t.find("let mut vm = fork_vm;").unwrap();
        assert_eq!(fork_source_reads_local_disk(&before[..copy(before)]), Some("std::fs"));
        assert_eq!(fork_source_reads_local_disk(&clean[..copy(clean)]), None);
    }

    #[test]
    fn snapshot_objects_structure() {
        fn body<'a>(src: &'a str, head: &str) -> &'a str {
            let start = src.find(head).unwrap_or_else(|| panic!("no {head}"));
            let rest = &src[start..];
            &rest[..rest.find("\n    }\n").unwrap_or_else(|| panic!("no end of {head}"))]
        }
        let src = include_str!("router.rs");
        let cut = body(src, "async fn snapshot_export_owned_inner");
        assert_eq!(cut.matches("snapshot_reported(").count(), 1, "one verdict on the report");
        assert_eq!(cut.matches("snapshot_persisted:").count(), 1, "one place builds the response's snapshot_persisted");
        assert!(
            cut.contains("snapshot_persisted: glidefs_kernels::snapshot_objects::snapshot_reported(result.snapshot_persisted, indexed)"),
            "the response's snapshot_persisted is the kernel's verdict"
        );
        assert!(cut.contains("let indexed = result.snapshot_persisted;"), "indexed is the cut's own verdict: the index entry is part of the cut (P7d, T2.2)");
        assert!(!cut.contains("save_snapshot_entry"), "the cut writes no second index entry after the recheck");
        assert!(!cut.contains("publish_tag("), "a tag is a pointer to the snapshot, never a manifest copy (CT 3.5)");

        // The types are the proof that a fork reads only the store (`tests/store_object.rs`, compile-fail); these name where it is used.
        assert!(
            src.contains("base_cache: Arc<crate::block::base_cache::BaseCache>,"),
            "the only manifest cache is the revalidated base cache"
        );
        assert!(body(src, "pub async fn resolve_source(").contains("fork_entry("), "a snapshot resolves through the fork's entry intake");
        let create = body(src, "async fn create_export_cutting(");
        assert!(create.contains("let fork_vm = fork_manifest(source);"), "a fork takes its source manifest through the fork's manifest intake");
        let fork = &create[create.find("// Fork path: load VolumeManifest").unwrap()..create.find("created from manifest (fork)").unwrap()];
        let read = fork.find("get_snapshot_object(manifest_name, snap_inc, seq)").expect("the fork reads the snapshot from the store");
        let copy = fork.find("let mut vm = fork_vm;").expect("the child's manifest is a copy of the snapshot's");
        let put = fork.find("let created = match intake.grant.take()").expect("the child's head is created in the store");
        assert!(read < copy && copy < put, "the order is: read the snapshot, copy it, store the copy");
        // Everything from the fork's start to the copy sees the source; the child's own fresh cache (`cache_dir`) opens after it.
        let bad = fork_source_reads_local_disk(&fork[..copy]);
        assert!(bad.is_none(), "the fork must not read the source from this node's disk: {bad:?}");
    }

    #[tokio::test]
    async fn test_snapshot_nonexistent_export() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        let result = router.snapshot_export("nonexistent", None).await;
        assert!(
            result.is_err(),
            "Snapshot should fail for nonexistent export"
        );
        match result.unwrap_err() {
            RouterError::ExportNotFound(name) => assert_eq!(name, "nonexistent"),
            e => panic!("Expected ExportNotFound, got {:?}", e),
        }
    }

    /// D29: a fork of a snapshot into the volume's own name is refused, attached or not, and nothing is written; a fork to a new name works.
    #[tokio::test]
    async fn test_restore_in_place_is_refused() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        let snap = router.snapshot_export("vol1", None).await.unwrap();
        let before = router.get_export_info("vol1").await.unwrap().size;
        let r = router.create_export(test_export_config("vol1"), false, Some("vol1"), Some((router.export_inc("vol1").unwrap(), snap.sequence))).await;
        assert!(matches!(r, Err(RouterError::RestoreInPlace(ref n)) if n == "vol1"), "{r:?}");
        assert_eq!(router.get_export_info("vol1").await.unwrap().size, before, "the volume is untouched");
        let mut fork = test_export_config("vol2");
        fork.s3_prefix = Some("vol1".to_string()); // the source's pool, as the API gives a fork
        router.create_export(fork, false, Some("vol1"), Some((router.export_inc("vol1").unwrap(), snap.sequence))).await.expect("a restore to a new name");
    }

    #[tokio::test]
    async fn test_fork_from_snapshot() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create source export and write data
        router
            .create_export(test_export_config("source"), false, None, None)
            .await
            .unwrap();
        let handler = router.get_handler("source").await.unwrap();
        let data = vec![0xCC; 128 * 1024]; // one full block
        handler.write(0, &data, false).await.unwrap();

        // Snapshot source
        let snap = router.snapshot_export("source", None).await.unwrap();
        assert!(snap.sequence > 0);

        // Fork from snapshot
        let fork_config = ExportConfig {
            name: "fork1".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("source".to_string()), // same S3 prefix as source
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(fork_config, false, Some("source"), None)
            .await
            .unwrap();

        // Read from fork — should get the same data that was written to source
        let fork_handler = router.get_handler("fork1").await.unwrap();
        let fork_data = fork_handler.read(0, 128 * 1024).await.unwrap();
        assert_eq!(
            fork_data.as_ref(),
            &data[..],
            "Fork should read source's data"
        );
    }

    /// N4: while a resize holds an export no create, attach, detach, purge or promote of it runs (`resize_claim::op_admits`; `mut_n4_today` admits
    /// them all and this test goes red), a second resize is refused, and the refusal ends with the claim.
    #[tokio::test]
    async fn test_no_operation_runs_inside_a_resize() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        {
            let _claim = router.claim_for_resize("vol1").unwrap();
            assert!(matches!(router.claim_for_resize("vol1"), Err(RouterError::Resizing(_))), "a second resize is refused");
            assert!(matches!(router.remove_export("vol1", None).await, Err(RouterError::Resizing(_))), "a detach is refused");
            assert!(matches!(router.purge_export("vol1", 0, 0).await, Err(RouterError::Resizing(_))), "a purge is refused");
            assert!(matches!(router.promote_export("vol1", 0, 0).await, Err(RouterError::Resizing(_))), "a promote is refused");
            assert!(matches!(router.enforce_attach_fence("vol1", 1, 1, None).await, Err(RouterError::Resizing(_))), "an attach is refused");
            assert!(
                matches!(router.create_export(test_export_config("vol1"), false, None, None).await, Err(RouterError::Resizing(_))),
                "a create is refused"
            );
            // Another name is untouched.
            router.create_export(test_export_config("vol2"), false, None, None).await.unwrap();
        }
        // The claim released: operations run again, and a resize still works end to end and releases its claim.
        router.promote_export("vol1", 0, 0).await.unwrap();
        router.resize_export("vol1", 2.0).await.unwrap();
        assert!(router.claim_for_resize("vol1").is_ok(), "a finished resize released its claim");
    }

    /// N6: a tag naming another defined export is refused (it would replace that export's manifest); a fresh tag is published.
    #[tokio::test]
    async fn test_a_tag_naming_another_export_is_refused() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        // vol2 lives in vol1's pool (a head there), so a tag of that name would replace its manifest.
        router.create_export(ExportConfig { s3_prefix: Some("vol1".to_string()), ..test_export_config("vol2") }, false, None, None).await.unwrap();
        let err = router.tag_export("vol1", "vol2").await.unwrap_err();
        assert!(matches!(err, RouterError::ExportExists(_)), "{err}");
        router.tag_export("vol1", "release-1").await.unwrap();
    }

    /// A tag is never a create source (`resolve_source`): an entry a release before this one wrote for a tag is refused as one, and a base is a source.
    /// `mut_tag_source_accepted` forks from it.
    #[tokio::test]
    async fn a_tag_is_not_a_create_source() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("src"), false, None, None).await.unwrap();
        router.save_image_entry(&ImageEntry::new("old", "src", "old")).await.unwrap();
        let err = router.resolve_source(&FromRef::Image("old".into()), None).await.unwrap_err();
        assert!(matches!(err, RouterError::InvalidFromRef(_)), "{err}");
        router.save_image_entry(&ImageEntry::with_base("b", "src", "bases/b", crate::block::volume_manifest::VolumeManifest::new(1 << 20, 4096).serialize().unwrap())).await.unwrap();
        assert!(router.resolve_source(&FromRef::Image("b".into()), None).await.is_ok(), "a base is a source");
    }

    /// An in-memory store that logs every PUT and DELETE in order, tells whether the export's flush lock was held at each PUT (`probe`), fails
    /// and can delete a key as another key is PUT.
    #[derive(Default)]
    struct CopyStore {
        inner: object_store::memory::InMemory,
        log: parking_lot::Mutex<Vec<String>>,
        probe: parking_lot::Mutex<Option<Arc<dyn Fn() -> bool + Send + Sync>>>,
        held: parking_lot::Mutex<Vec<(String, bool)>>,
        /// Capture (head bytes, snapshot bytes) as a snapshot PUT lands.
        capture_at_snapshot: std::sync::atomic::AtomicBool,
        at_snapshot: parking_lot::Mutex<Option<(Vec<u8>, Vec<u8>)>>,
        /// When a key ending in `.0` is PUT, delete the key `.1`.
        vanish_on_put: parking_lot::Mutex<Option<(String, String)>>,
        /// A GET of a key containing this answers with one bit flipped (in the manifest's device size: only its checksum tells).
        damage: parking_lot::Mutex<Option<String>>,
    }

    impl CopyStore {
        fn puts(&self) -> Vec<String> {
            self.log.lock().iter().filter(|l| l.starts_with("PUT ")).cloned().collect()
        }
        fn position(&self, line: &str) -> Option<usize> {
            self.log.lock().iter().position(|l| l.ends_with(line))
        }
        fn held_at(&self, suffix: &str) -> Option<bool> {
            self.held.lock().iter().find(|(k, _)| k.ends_with(suffix)).map(|(_, h)| *h)
        }
        async fn keys(&self) -> Vec<String> {
            use futures::TryStreamExt;
            let all: Vec<object_store::ObjectMeta> = self.inner.list(None).try_collect().await.unwrap();
            all.into_iter().map(|m| m.location.to_string()).collect()
        }
    }

    impl std::fmt::Debug for CopyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CopyStore")
        }
    }

    impl std::fmt::Display for CopyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CopyStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CopyStore {
        async fn put_opts(&self, location: &Path, payload: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            let key = location.as_ref().to_string();
            let probe = self.probe.lock().clone();
            if let Some(probe) = probe {
                self.held.lock().push((key.clone(), probe()));
            }
            self.log.lock().push(format!("PUT {key}"));
            let snap = (key.contains("/s/") && self.capture_at_snapshot.load(Ordering::SeqCst)).then(|| bytes::Bytes::from(payload.clone()));
            let put = self.inner.put_opts(location, payload, opts).await;
            if let Some(snap) = snap.filter(|_| put.is_ok()) {
                use futures::TryStreamExt;
                let head_key = crate::head::key_of("src");
                let all: Vec<object_store::ObjectMeta> = self.inner.list(None).try_collect().await.unwrap();
                let at = all.into_iter().find(|m| m.location.as_ref().ends_with(&head_key)).expect("the head is stored");
                let head = self.inner.get(&at.location).await.unwrap().bytes().await.unwrap();
                *self.at_snapshot.lock() = Some((head.to_vec(), snap.to_vec()));
            }
            let vanish = self.vanish_on_put.lock().clone();
            if let Some((when, victim)) = vanish {
                if key.ends_with(&when) {
                    self.inner.delete(&Path::from(victim)).await.unwrap();
                }
            }
            put
        }
        async fn put_multipart_opts(&self, location: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            let got = self.inner.get_opts(location, options).await?;
            if !self.damage.lock().as_ref().is_some_and(|d| location.as_ref().contains(d.as_str())) {
                return Ok(got);
            }
            let (meta, range, attributes) = (got.meta.clone(), got.range.clone(), got.attributes.clone());
            let mut bytes = got.bytes().await?.to_vec();
            bytes[18] ^= 1;
            let body = futures::stream::once(async move { Ok(bytes::Bytes::from(bytes)) });
            Ok(object_store::GetResult { payload: object_store::GetResultPayload::Stream(Box::pin(body)), meta, range, attributes })
        }
        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.log.lock().push(format!("DELETE {}", location.as_ref()));
            // The in-memory store never yields: let a delete loop that never ends reach its caller's timeout.
            tokio::task::yield_now().await;
            self.inner.delete(location).await
        }
        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    async fn copy_setup(temp: &TempDir) -> (ExportRouter, Arc<CopyStore>) {
        let store = Arc::new(CopyStore::default());
        let router = create_test_router_on(temp, store.clone()).await;
        router.create_export(test_export_config("src"), false, None, None).await.unwrap();
        router.get_handler("src").await.unwrap().write(0, &[0xAA; 4096], false).await.unwrap();
        router.drain_export("src").await.unwrap();
        // The probe: is the export's flush lock held right now?
        let cache = Arc::clone(&router.exports.get("src").unwrap().cache);
        *store.probe.lock() = Some(Arc::new(move || cache.flush_lock().try_lock().is_err()));
        store.log.lock().clear();
        store.held.lock().clear();
        (router, store)
    }

    /// O5: a cut's snapshot lands under the head's flush lock, so no head flush interleaves between the cut's read of the head and its landing
    /// (`gc_scan`: the pass reads the heads, then the snapshots; a head that dropped a pack after a snapshot named it would lose the pack to it).
    /// Red under `mut_hop_cut_unlocked`.
    #[tokio::test]
    async fn a_cut_lands_its_snapshot_under_the_flush_lock() {
        let temp = TempDir::new().unwrap();
        let (router, store) = copy_setup(&temp).await;
        let snap = router.snapshot_export("src", None).await.unwrap();
        let landed = format!("/src/{:032x}/{:020}", router.export_inc("src").unwrap(), snap.sequence);
        assert!(store.position(&landed).is_some(), "the cut put its snapshot: {:?}", store.puts());
        assert_eq!(store.held_at(&landed), Some(true), "the snapshot landed without the flush lock");
        assert!(store.position("/copy.epoch").is_none(), "a cut wrote a copy epoch: {:?}", store.puts());
    }

    /// A tag is a pointer, not a manifest copy (DESIGN-v5.2-delta CT 3.5/4.8): `tag_export` of another name is a cut plus an image-index entry
    /// `snap/{vol}@{inc}@{seq}` of kind Tag, and no `manifests/{tag}` is written. A retag moves the entry; a tag never replaces a base; a tag is still no create
    /// source. Red under `mut_tag_source_accepted`. (`mut_image_kind_unchecked` is pinned by the registry tests, not here: this test never builds a wrongly-kinded entry.)
    #[tokio::test]
    async fn a_tag_is_a_pointer_to_a_snapshot_not_a_manifest_copy() {
        let temp = TempDir::new().unwrap();
        let (router, store) = copy_setup(&temp).await;
        let inc = router.export_inc("src").unwrap();
        router.tag_export("src", "rel").await.unwrap();
        let keys = store.keys().await;
        assert!(!keys.iter().any(|k| k.contains("/manifests/rel")), "a tag copied a manifest: {keys:?}");
        let first = router.load_image_entry("rel").await.unwrap().expect("the tag's pointer");
        assert_eq!(first.kind, crate::block::registry::ImageKind::Tag);
        let (vol, entry_inc, seq) = crate::block::registry::parse_snapshot_id(first.manifest.strip_prefix("snap/").expect("a pointer names a snapshot")).expect("a snapshot id");
        assert_eq!((vol, entry_inc), ("src", inc));
        assert!(router.load_snapshot_entry(&crate::block::registry::snapshot_id("src", inc, seq)).await.unwrap().is_some(), "the pointer names an indexed snapshot");
        // A retag moves the entry to the newer cut.
        router.tag_export("src", "rel").await.unwrap();
        let second = router.load_image_entry("rel").await.unwrap().unwrap();
        assert_ne!(second.manifest, first.manifest, "a retag moves the pointer");
        // A snapshot cut with a tag points the same way, and the tag of the export's own name is no pointer (it is the live manifest).
        let snap = router.snapshot_export("src", Some("rel2")).await.unwrap();
        assert_eq!(router.load_image_entry("rel2").await.unwrap().unwrap().manifest, format!("snap/{}", snap.snapshot_id));
        router.tag_export("src", "src").await.unwrap();
        assert!(router.load_image_entry("src").await.unwrap().is_none(), "the self-tag writes no entry");
        // A tag is no create source, and never replaces a base.
        let err = router.resolve_source(&FromRef::Image("rel".into()), None).await.unwrap_err();
        assert!(matches!(err, RouterError::InvalidFromRef(_)), "{err}");
        router.save_image_entry(&ImageEntry::with_base("b", "src", "bases/b", crate::block::volume_manifest::VolumeManifest::new(1 << 20, 4096).serialize().unwrap())).await.unwrap();
        let err = router.tag_export("src", "b").await.unwrap_err();
        assert!(matches!(err, RouterError::BaseConflict(_)), "{err}");
        assert_eq!(router.load_image_entry("b").await.unwrap().unwrap().manifest, "bases/b", "the base's entry is untouched");
    }

    /// A snapshot delete is a tomb (DESIGN-v5.1 s7.2, CT 4.6): the tomb is PUT, the index entry and the owner markers go, and the snapshot object is NEVER
    /// deleted (the collector removes it). The snapshot is gone to a list and to a fork, a second delete is success, and a delete that crashed after its tomb is
    /// finished by the retry. Red under `mut_snapshot_delete_ix_before_tomb` and `mut_snapshot_delete_markers_before_ix` (its steps cycle: the delete never ends, the bounded call fails). (A failing step needs a fault store this test lacks: `mut_snapshot_delete_error_is_done` is the kernel test's.)
    #[tokio::test]
    async fn a_deleted_snapshot_is_tombed_and_its_object_stays() {
        let temp = TempDir::new().unwrap();
        let (router, store) = copy_setup(&temp).await;
        let inc = router.export_inc("src").unwrap();
        let owned = router.snapshot_export_owned("src", None, Some("o1")).await.unwrap();
        let kept = router.snapshot_export("src", None).await.unwrap();
        let object = crate::block::manifest::snapshot_s3_key("src", inc, owned.sequence);
        store.log.lock().clear();

        // Bounded: a delete whose steps cycle (`mut_snapshot_delete_markers_before_ix`: entry, markers, entry, ...) never ends, and must fail here, not hang.
        tokio::time::timeout(std::time::Duration::from_secs(10), router.delete_export_snapshot("src", owned.sequence)).await.expect("the delete ends").unwrap();
        let keys = store.keys().await;
        assert!(keys.iter().any(|k| k.ends_with(&crate::block::manifest::snapshot_tomb_s3_key("src", inc, owned.sequence))), "the tomb is put: {keys:?}");
        assert!(keys.iter().any(|k| k.ends_with(&object)), "the snapshot object stays for the collector");
        assert!(!store.log.lock().iter().any(|l| l.starts_with("DELETE ") && l.ends_with(&object)), "a snapshot delete deleted the object: {:?}", store.log.lock());
        assert!(router.load_snapshot_entry(&owned.snapshot_id).await.unwrap().is_none(), "the index entry is gone: no fork resolves the id");
        assert!(!keys.iter().any(|k| k.contains("/so/") && k.contains(&format!("{:020}", owned.sequence))), "the owner markers are gone: {keys:?}");
        let listed = router.list_export_snapshots("src").await.unwrap();
        assert!(!listed.iter().any(|s| *s == owned.sequence) && listed.iter().any(|s| *s == kept.sequence), "a tombed snapshot is not listed: {listed:?}");
        let tomb_at = store.position(&crate::block::manifest::snapshot_tomb_s3_key("src", inc, owned.sequence)).expect("the tomb PUT is logged");
        let entry_at = store.position(&format!("/ix/src/{inc:032x}/{:020}", owned.sequence));
        assert!(entry_at.is_none_or(|e| tomb_at < e), "the tomb comes before the entry's delete");

        // Idempotent, and a delete that crashed after its tomb finishes.
        router.delete_export_snapshot("src", owned.sequence).await.unwrap();
        let cs = Arc::clone(&router.exports.get("src").unwrap().content_store);
        cs.put_snapshot_tomb("src", inc, kept.sequence).await.unwrap();
        router.delete_export_snapshot("src", kept.sequence).await.unwrap();
        assert!(router.load_snapshot_entry(&kept.snapshot_id).await.unwrap().is_none(), "the retry cleared the entry the crashed delete left");
    }

    /// A cut's snapshot names only packs the stored head names at the instant the snapshot lands: the head commits first, so no head
    /// publish can drop a pack a landed snapshot names before the pass (heads, then snapshots) has read the snapshot. The store captures the
    /// head it stores as the snapshot lands. Red under `mut_hop_snapshot_before_head` (the cut lands its snapshot before the head commits).
    #[tokio::test]
    async fn a_snapshot_that_lands_names_only_packs_the_stored_head_names() {
        let temp = TempDir::new().unwrap();
        let (router, store) = copy_setup(&temp).await;
        router.get_handler("src").await.unwrap().write(4096, &[0xBB; 4096], false).await.unwrap();
        store.capture_at_snapshot.store(true, Ordering::SeqCst);
        router.snapshot_export("src", None).await.unwrap();
        let (head_bytes, snap_bytes) = store.at_snapshot.lock().clone().expect("the snapshot PUT was seen");
        let (_, body) = crate::head::decode("head", &bytes::Bytes::from(head_bytes)).expect("the stored head decodes");
        let stored = crate::block::volume_manifest::VolumeManifest::deserialize(&body.manifest).unwrap();
        let snapshot = crate::block::volume_manifest::VolumeManifest::deserialize(&snap_bytes).unwrap();
        let named: Vec<_> = stored.all_pack_ids().iter().map(|p| format!("{p:?}")).collect();
        let cut = snapshot.all_pack_ids();
        assert!(!cut.is_empty());
        for p in cut {
            assert!(named.contains(&format!("{p:?}")), "the landed snapshot names {p:?}, which the stored head did not name");
        }
    }

    /// The cut's recheck (`copy_verdict::cut_recheck`, T2.2 (5)): the head is read fresh after the snapshot lands, and a head that is gone refuses the cut. The
    /// snapshot is tombed (`PUT s/.../{seq}.tomb`), never indexed, nothing is tagged, and the call is an error: no unindexed snapshot is acknowledged. Red under
    /// `mut_cut_reports_without_recheck`, `mut_cut_plan_refused_cut_indexed`, `mut_cut_plan_index_without_recheck`.
    #[tokio::test]
    async fn a_cut_whose_head_vanished_before_the_recheck_is_tombed_and_not_indexed() {
        let temp = TempDir::new().unwrap();
        let (router, store) = copy_setup(&temp).await;
        // A cut's sequence is its own W-cut's slot, and every cut takes the next one (CE-11), even with no write between: the probe's cut is the
        // slot before, so the next cut's snapshot key is known once the probe is cut.
        let probe = router.snapshot_export("src", None).await.unwrap();
        let (inc, seq) = (router.export_inc("src").unwrap(), probe.sequence + 1);
        let head = store.keys().await.into_iter().find(|k| k.ends_with(&crate::head::key_of("src"))).expect("the head is stored");
        *store.vanish_on_put.lock() = Some((crate::block::manifest::snapshot_s3_key("src", inc, seq), head));
        let err = router.snapshot_export("src", Some("rel2")).await.expect_err("a cut whose head is gone is not acknowledged");
        assert!(err.to_string().contains("refused"), "{err}");
        let keys = store.keys().await;
        assert!(keys.iter().any(|k| k.ends_with(&crate::block::manifest::snapshot_tomb_s3_key("src", inc, seq))), "the refused snapshot is tombed: {keys:?}");
        assert!(keys.iter().any(|k| k.ends_with(&crate::block::manifest::snapshot_s3_key("src", inc, seq))), "the object stays for the collector");
        let id = crate::block::registry::snapshot_id("src", inc, seq);
        assert!(router.load_snapshot_entry(&id).await.unwrap().is_none(), "a refused cut is never indexed");
        assert!(router.load_image_entry("rel2").await.unwrap().is_none(), "nothing is tagged by a refused cut");
    }

    /// A cut writes its index entry after the snapshot and after the recheck of the head: the order is `snapshot PUT < index PUT`, and a cut that landed
    /// is acknowledged persisted (`cut_plan::Next::PutIx`). The recheck's own mutant (`mut_cut_plan_index_without_recheck`) leaves this order alone and stays green here; `a_cut_whose_head_vanished_before_the_recheck_is_tombed_and_not_indexed` is red under it.
    #[tokio::test]
    async fn a_cut_indexes_its_snapshot_only_after_the_recheck() {
        let temp = TempDir::new().unwrap();
        let (router, store) = copy_setup(&temp).await;
        let snap = router.snapshot_export("src", None).await.unwrap();
        assert!(snap.snapshot_persisted, "a landed, rechecked and indexed cut is persisted");
        let (inc, seq) = (router.export_inc("src").unwrap(), snap.sequence);
        let landed = store.position(&crate::block::manifest::snapshot_s3_key("src", inc, seq)).expect("the cut put its snapshot");
        
        let log_pos = store.log.lock().iter().position(|l| l.starts_with("PUT ") && l.contains("/ix/src/")).expect("the index PUT is logged");
        assert!(landed < log_pos, "the index entry was put before the snapshot landed: {:?}", store.puts());
        assert!(router.load_snapshot_entry(&snap.snapshot_id).await.unwrap().is_some(), "the entry the cut wrote is the one a fork resolves");
        assert!(!store.keys().await.iter().any(|k| k.ends_with(".tomb")), "a cut that stands writes no tomb");
    }

    /// CE-7a: a promote to a name a tag's index entry holds is refused (409) and the entry still names the tag. Before `promote_plan::index_plan`,
    /// `index_image` wrote the base's entry over the tag's, so `image:img` forked the base and the tag was unreachable.
    #[tokio::test]
    async fn a_promote_never_replaces_a_tags_index_entry() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("composed"), false, None, None).await.unwrap();
        let handler = router.get_handler("composed").await.unwrap();
        handler.write(0, &vec![0xDD; 128 * 1024], false).await.unwrap();
        let snap = router.snapshot_export("composed", None).await.unwrap();
        router.save_image_entry(&ImageEntry::new("img", "composed", "img")).await.unwrap(); // a tag entry a release before this one indexed
        let before = router.load_image_entry("img").await.unwrap().unwrap();
        assert_eq!(before.manifest, "img", "the tag's entry names the tag");

        let promoted = router.promote_snapshot_to_base("composed", snap.sequence, "img", None).await;
        assert!(matches!(promoted, Err(RouterError::BaseConflict(_))), "the promote is refused: {promoted:?}");
        let after = router.load_image_entry("img").await.unwrap().unwrap();
        assert_eq!((after.pool, after.manifest), (before.pool, before.manifest), "the tag's entry was replaced by the base's");
    }

    /// An unindexed base with another attempt's nonce (or none: a bless) is held: the promote answers 409, never indexes it (its writer may be about
    /// to roll it back) and never deletes it (its writer may be about to index it). A retry under the request id that wrote the base resumes.
    #[tokio::test]
    async fn a_promote_never_indexes_or_deletes_another_attempts_base() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("composed"), false, None, None).await.unwrap();
        let handler = router.get_handler("composed").await.unwrap();
        handler.write(0, &vec![0xDD; 128 * 1024], false).await.unwrap();
        let snap = router.snapshot_export("composed", None).await.unwrap();
        let cs = ContentStore::new_for_test(Arc::clone(&router.object_store), "test/exports/composed");
        let bytes = cs.get_snapshot("composed", router.export_inc("composed").unwrap(), snap.sequence).await.unwrap().unwrap();
        // Another attempt's base: same manifest, its own nonce, no index entry.
        let theirs = crate::block::base_trailer::derived_nonce("composed", "held", "their-request");
        assert!(matches!(cs.create_base("bases/held", &crate::block::volume_manifest::VerifiedManifest::new(bytes).unwrap(), &theirs, &crate::block::base_trailer::Source { vol: "src".into(), inc: 1, seq: 1 }).await.unwrap(), BaseCreate::Landed(_)));

        let held = router.promote_snapshot_to_base("composed", snap.sequence, "held", Some("my-request")).await;
        assert!(matches!(held, Err(RouterError::BaseHeld(_))), "the content is the same: {held:?}");
        assert!(router.load_image_entry("held").await.unwrap().is_none(), "never indexed");
        let (_, nonce, _) = cs.get_base_object("bases/held").await.unwrap().expect("never deleted");
        assert_eq!(nonce, Some(theirs), "the other attempt's base is untouched");
        assert_eq!(router.unindexed_bases(), 0);

        // The attempt that wrote it resumes and indexes it.
        assert!(!router.promote_snapshot_to_base("composed", snap.sequence, "held", Some("their-request")).await.unwrap());
        assert_eq!(router.load_image_entry("held").await.unwrap().unwrap().manifest, "bases/held");
    }

    /// A refused promote whose store has no conditional DELETE cannot remove its base: it fails loud (the refusal) and counts the base.
    #[tokio::test]
    async fn a_refused_promote_without_a_conditional_delete_counts_its_base() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await.with_cond_delete(None);
        router.create_export(test_export_config("composed"), false, None, None).await.unwrap();
        let handler = router.get_handler("composed").await.unwrap();
        handler.write(0, &vec![0xDD; 128 * 1024], false).await.unwrap();
        let snap = router.snapshot_export("composed", None).await.unwrap();
        router.save_image_entry(&ImageEntry::new("img", "composed", "img")).await.unwrap(); // a tag entry a release before this one indexed
        assert!(matches!(router.promote_snapshot_to_base("composed", snap.sequence, "img", Some("r")).await, Err(RouterError::BaseConflict(_))));
        assert_eq!(router.unindexed_bases(), 1);
        assert!(router.head_manifest("composed", "bases/img").await.unwrap(), "the base stays, counted");
    }

    /// A promote whose index write is refused deletes the base its own PUT wrote (`promote_plan`'s `Delete`, at the ETag of that PUT): nothing is left
    /// unindexed, and a promote of the same snapshot under a free name is indexed.
    #[tokio::test]
    async fn a_refused_promote_deletes_its_own_base() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router.create_export(test_export_config("composed"), false, None, None).await.unwrap();
        let handler = router.get_handler("composed").await.unwrap();
        handler.write(0, &vec![0xDD; 128 * 1024], false).await.unwrap();
        let snap = router.snapshot_export("composed", None).await.unwrap();
        router.save_image_entry(&ImageEntry::new("img", "composed", "img")).await.unwrap(); // a tag entry a release before this one indexed
        assert!(router.promote_snapshot_to_base("composed", snap.sequence, "img", None).await.is_err());
        assert_eq!(router.unindexed_bases(), 0, "the rollback removed the base");
        assert!(!router.head_manifest("composed", "bases/img").await.unwrap(), "the refused promote's base was deleted");
        assert!(router.load_image_entry("img").await.unwrap().unwrap().manifest == "img");
        // Another snapshot name is free: it is promoted and indexed as a base.
        assert!(router.promote_snapshot_to_base("composed", snap.sequence, "img2", None).await.unwrap());
        let entry = router.load_image_entry("img2").await.unwrap().unwrap();
        assert_eq!(entry.manifest, "bases/img2");
    }

    #[tokio::test]
    async fn test_promote_snapshot_to_base() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Compose: create export, write data, snapshot (the instd staging flow).
        router
            .create_export(test_export_config("composed"), false, None, None)
            .await
            .unwrap();
        let handler = router.get_handler("composed").await.unwrap();
        let data = vec![0xDD; 128 * 1024];
        handler.write(0, &data, false).await.unwrap();
        let snap = router.snapshot_export("composed", None).await.unwrap();

        // Promote the snapshot to a base manifest.
        let promoted = router
            .promote_snapshot_to_base("composed", snap.sequence, "rootfs-abc123", None)
            .await
            .unwrap();
        assert!(promoted, "first promote should publish the base");
        assert!(
            router
                .head_manifest("composed", "bases/rootfs-abc123")
                .await
                .unwrap(),
            "promoted base manifest should exist"
        );

        // Idempotent: a second promote is a no-op.
        let again = router
            .promote_snapshot_to_base("composed", snap.sequence, "rootfs-abc123", None)
            .await
            .unwrap();
        assert!(!again, "second promote should skip");

        // OCI-10 (`mut_oci10_today`): a promote of a DIFFERENT snapshot under the same name is a conflict, not a success that published nothing.
        handler.write(0, &vec![0xEE; 128 * 1024], false).await.unwrap();
        let snap2 = router.snapshot_export("composed", None).await.unwrap();
        assert!(snap2.sequence != snap.sequence);
        let clash = router.promote_snapshot_to_base("composed", snap2.sequence, "rootfs-abc123", None).await;
        assert!(matches!(clash, Err(RouterError::BaseConflict(_))), "got {clash:?}");

        // The promoted base forks like a blessed one and serves the data.
        let fork_config = ExportConfig {
            name: "vm-clone".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("composed".to_string()), // share the parent's prefix
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(fork_config, false, Some("bases/rootfs-abc123"), None)
            .await
            .unwrap();
        let fork_handler = router.get_handler("vm-clone").await.unwrap();
        let fork_data = fork_handler.read(0, 128 * 1024).await.unwrap();
        assert_eq!(
            fork_data.as_ref(),
            &data[..],
            "fork of the promoted base should read the composed data"
        );
    }

    /// A promoted base's trailer names the snapshot it was read from: the export's own name, the incarnation in the snapshot's key (never `0`), and the
    /// sequence promoted (DESIGN-v5.2-delta CT 3.11). Red under `mut_promote_trailer_source_inc_zero`.
    #[tokio::test]
    async fn a_promoted_base_names_the_snapshot_it_was_read_from() {
        let temp = TempDir::new().unwrap();
        let (router, _store) = copy_setup(&temp).await;
        let snap = router.snapshot_export("src", None).await.unwrap();
        assert!(router.promote_snapshot_to_base("src", snap.sequence, "named", None).await.unwrap());
        let inc = router.export_inc("src").unwrap();
        let (bytes, _, _) = router.exports.get("src").unwrap().content_store.get_base_object("bases/named").await.unwrap().expect("the base");
        let (_, trailer) = crate::block::base_trailer::split(&bytes);
        let source = trailer.expect("a promoted base carries its trailer").source;
        assert_eq!((source.vol.as_str(), source.inc, source.seq), ("src", inc, snap.sequence));
        assert_ne!(source.inc, 0, "a trailer never names incarnation 0");
    }

    /// A damaged reply to the promote's snapshot read fails the promote with nothing written; so does a damaged read of the base already at
    /// the name, which is not a conflict. The retry, on an undamaged reply, succeeds.
    #[tokio::test]
    async fn a_damaged_snapshot_is_never_promoted() {
        let temp = TempDir::new().unwrap();
        let (router, store) = copy_setup(&temp).await;
        let snap = router.snapshot_export("src", None).await.unwrap();
        let before = store.puts().len();

        *store.damage.lock() = Some("/s/".to_string());
        let failed = router.promote_snapshot_to_base("src", snap.sequence, "img", Some("r")).await;
        assert!(matches!(&failed, Err(RouterError::PromoteGaveUp(why)) if why.contains("damaged")), "{failed:?}");
        assert_eq!(store.puts().len(), before, "nothing was written: {:?}", store.puts());

        *store.damage.lock() = None;
        assert!(router.promote_snapshot_to_base("src", snap.sequence, "img", Some("r")).await.unwrap(), "the retry promotes");
        let cs = Arc::clone(&router.exports.get("src").unwrap().content_store);
        let (base, _) = cs.get_manifest("bases/img").await.unwrap().expect("the base");
        VolumeManifest::deserialize(&base).expect("the base decodes");

        *store.damage.lock() = Some("manifests/bases/img".to_string());
        let again = router.promote_snapshot_to_base("src", snap.sequence, "img", Some("r")).await;
        assert!(matches!(&again, Err(RouterError::PromoteGaveUp(why)) if why.contains("damaged")), "a damaged read is no conflict: {again:?}");
        *store.damage.lock() = None;
        assert!(!router.promote_snapshot_to_base("src", snap.sequence, "img", Some("r")).await.unwrap());
    }

    #[tokio::test]
    async fn test_promote_missing_snapshot_fails() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("composed2"), false, None, None)
            .await
            .unwrap();
        // No snapshot taken — promote must refuse rather than publish garbage.
        let err = router
            .promote_snapshot_to_base("composed2", 1, "rootfs-missing", None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, RouterError::SnapshotNotFound(..)),
            "expected SnapshotNotFound for missing snapshot, got {err:?}"
        );
        assert!(
            !router
                .head_manifest("composed2", "bases/rootfs-missing")
                .await
                .unwrap()
        );

        // Unknown export.
        let err = router
            .promote_snapshot_to_base("no-such-export", 1, "rootfs-x", None)
            .await
            .unwrap_err();
        assert!(matches!(err, RouterError::ExportNotFound(_)));
    }

    #[tokio::test]
    async fn test_fork_isolation() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create and snapshot source
        router
            .create_export(test_export_config("src"), false, None, None)
            .await
            .unwrap();
        let src_handler = router.get_handler("src").await.unwrap();
        src_handler.write(0, &[0xAA; 128 * 1024], false).await.unwrap();
        router.snapshot_export("src", None).await.unwrap();

        // Fork
        let fork_config = ExportConfig {
            name: "fork-iso".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("src".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(fork_config, false, Some("src"), None)
            .await
            .unwrap();

        // Write to fork
        let fork_handler = router.get_handler("fork-iso").await.unwrap();
        fork_handler.write(0, &[0xFF; 128 * 1024], false).await.unwrap();

        // Source should still see original data
        let src_data = src_handler.read(0, 128 * 1024).await.unwrap();
        assert!(
            src_data.iter().all(|&b| b == 0xAA),
            "Source should be unaffected by fork writes"
        );

        // Fork should see new data
        let fork_data = fork_handler.read(0, 128 * 1024).await.unwrap();
        assert!(
            fork_data.iter().all(|&b| b == 0xFF),
            "Fork should see its own writes"
        );
    }

    #[tokio::test]
    async fn test_fork_reads_unmodified_parent_blocks() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create source and write two blocks
        router
            .create_export(test_export_config("src"), false, None, None)
            .await
            .unwrap();
        let src_handler = router.get_handler("src").await.unwrap();
        src_handler.write(0, &[0xAA; 128 * 1024], false).await.unwrap();
        src_handler
            .write(128 * 1024, &[0xBB; 128 * 1024], false)
            .await
            .unwrap();
        router.snapshot_export("src", None).await.unwrap();

        // Fork
        let fork_config = ExportConfig {
            name: "fork-read".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("src".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(fork_config, false, Some("src"), None)
            .await
            .unwrap();

        // Read both blocks from fork WITHOUT writing anything to the fork
        let fork_handler = router.get_handler("fork-read").await.unwrap();
        let block0 = fork_handler.read(0, 128 * 1024).await.unwrap();
        assert!(
            block0.iter().all(|&b| b == 0xAA),
            "fork should transparently serve parent's block 0"
        );
        let block1 = fork_handler.read(128 * 1024, 128 * 1024).await.unwrap();
        assert!(
            block1.iter().all(|&b| b == 0xBB),
            "fork should transparently serve parent's block 1"
        );
    }

    #[tokio::test]
    async fn test_fork_from_missing_manifest() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        let config = ExportConfig {
            name: "bad-fork".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("nonexistent-source".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };

        let result = router
            .create_export(config, false, Some("does-not-exist"), None)
            .await;
        assert!(result.is_err(), "Fork from missing manifest should fail");
    }

    /// Fork B from A's snapshot, then fork C from B's snapshot.
    /// C should read A's data through two levels of manifest inheritance.
    ///
    /// All forks share the same S3 prefix ("a") because packs are content-
    /// addressed and shared. Each fork has its own manifest key under that
    /// prefix: manifests/a, manifests/b, manifests/c.
    #[tokio::test]
    async fn test_fork_of_fork_reads_grandparent_blocks() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // A: write 0xAA and snapshot
        router
            .create_export(test_export_config("a"), false, None, None)
            .await
            .unwrap();
        let a_handler = router.get_handler("a").await.unwrap();
        a_handler.write(0, &[0xAA; 128 * 1024], false).await.unwrap();
        router.snapshot_export("a", None).await.unwrap();

        // B: fork from A's manifest, same S3 prefix so packs are shared.
        // Write 0xBB to block 1 (leave block 0 from A untouched) and snapshot.
        let b_config = ExportConfig {
            name: "b".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("a".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(b_config, false, Some("a"), None)
            .await
            .unwrap();
        let b_handler = router.get_handler("b").await.unwrap();
        b_handler
            .write(128 * 1024, &[0xBB; 128 * 1024], false)
            .await
            .unwrap();
        router.snapshot_export("b", None).await.unwrap();

        // C: fork from B's manifest (same S3 prefix).
        let c_config = ExportConfig {
            name: "c".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("a".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(c_config, false, Some("b"), None)
            .await
            .unwrap();

        // C should read A's block 0 (0xAA) and B's block 1 (0xBB)
        let c_handler = router.get_handler("c").await.unwrap();
        let block0 = c_handler.read(0, 128 * 1024).await.unwrap();
        assert!(
            block0.iter().all(|&b| b == 0xAA),
            "fork-of-fork block 0 should read grandparent A's data (0xAA)"
        );
        let block1 = c_handler.read(128 * 1024, 128 * 1024).await.unwrap();
        assert!(
            block1.iter().all(|&b| b == 0xBB),
            "fork-of-fork block 1 should read parent B's data (0xBB)"
        );
    }

    // =========================================================================
    // Resize tests
    // =========================================================================

    #[tokio::test]
    async fn test_resize_export_grow() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        let before = router.list_exports().await;
        let old_size = before[0].size;

        // Resize to 0.02 GB (double the 0.01 GB default)
        router.resize_export("vol1", 0.02).await.unwrap();

        let after = router.list_exports().await;
        assert_eq!(after.len(), 1);
        assert!(after[0].size > old_size, "Export should have grown");
    }

    #[tokio::test]
    async fn test_resize_export_same_size_noop() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        // Resize to same size — should succeed as no-op
        let result = router.resize_export("vol1", 0.01).await;
        assert!(result.is_ok(), "Same-size resize should be idempotent");
    }

    #[tokio::test]
    async fn test_resize_export_shrink_rejected() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);

        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        let result = router.resize_export("vol1", 0.001).await;
        assert!(result.is_err(), "Shrink should be rejected");
        match result.unwrap_err() {
            RouterError::CannotShrink { .. } => {}
            e => panic!("Expected CannotShrink, got {:?}", e),
        }
    }

    #[tokio::test]
    async fn test_resize_export_nonexistent() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);

        let result = router.resize_export("nonexistent", 0.02).await;
        assert!(result.is_err(), "Resize of nonexistent should fail");
        match result.unwrap_err() {
            RouterError::ExportNotFound(_) => {}
            e => panic!("Expected ExportNotFound, got {:?}", e),
        }
    }

    // =========================================================================
    // Fork isolation end-to-end (snapshot fork, verify parent unchanged)
    // =========================================================================

    #[tokio::test]
    async fn test_fork_snapshot_does_not_modify_parent_manifest() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create source, write data, snapshot
        router
            .create_export(test_export_config("parent"), false, None, None)
            .await
            .unwrap();
        let parent_handler = router.get_handler("parent").await.unwrap();
        parent_handler.write(0, &[0xAA; 128 * 1024], false).await.unwrap();
        let _parent_snap = router.snapshot_export("parent", None).await.unwrap();

        // Fork from parent
        let fork_config = ExportConfig {
            name: "child".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("parent".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(fork_config, false, Some("parent"), None)
            .await
            .unwrap();

        // Write different data to the fork
        let fork_handler = router.get_handler("child").await.unwrap();
        fork_handler.write(0, &[0xFF; 128 * 1024], false).await.unwrap();
        fork_handler
            .write(128 * 1024, &[0xDD; 128 * 1024], false)
            .await
            .unwrap();

        // Snapshot the fork
        router.snapshot_export("child", None).await.unwrap();

        // Re-snapshot the parent — its manifest should be unchanged
        let _parent_snap2 = router.snapshot_export("parent", None).await.unwrap();
        // No new writes to parent, so sequence should be the same or
        // flushed blocks should be 0
        // The important thing: parent data is unaffected
        let parent_data = parent_handler.read(0, 128 * 1024).await.unwrap();
        assert!(
            parent_data.iter().all(|&b| b == 0xAA),
            "parent data should be unmodified after fork snapshot"
        );

        // Fork should have its own data
        let fork_data = fork_handler.read(0, 128 * 1024).await.unwrap();
        assert!(
            fork_data.iter().all(|&b| b == 0xFF),
            "fork should see its own writes"
        );

        let fork_data2 = fork_handler.read(128 * 1024, 128 * 1024).await.unwrap();
        assert!(fork_data2.iter().all(|&b| b == 0xDD), "fork second block");
    }

    // =========================================================================
    // Resize with active I/O
    // =========================================================================

    #[tokio::test]
    async fn test_resize_grows_export_and_allows_writes() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);

        router
            .create_export(test_export_config("resize-vol"), false, None, None)
            .await
            .unwrap();

        let old_size = {
            let exports = router.list_exports().await;
            exports
                .iter()
                .find(|e| e.name == "resize-vol")
                .unwrap()
                .size
        };

        // Resize to double
        router.resize_export("resize-vol", 0.02).await.unwrap();

        let new_size = {
            let exports = router.list_exports().await;
            exports
                .iter()
                .find(|e| e.name == "resize-vol")
                .unwrap()
                .size
        };
        assert!(new_size > old_size, "export should have grown");

        // Write to new region (beyond original size) should succeed
        let handler = router.get_handler("resize-vol").await.unwrap();
        let write_offset = old_size - 128 * 1024; // near old boundary
        handler
            .write(write_offset, &[0xDD; 128 * 1024], false)
            .await
            .unwrap();

        // Idempotent: resize to same size should be a no-op
        router.resize_export("resize-vol", 0.02).await.unwrap();

        // Shrink should fail
        let err = router.resize_export("resize-vol", 0.005).await;
        assert!(err.is_err(), "shrinking should fail");
    }

    #[tokio::test]
    async fn test_resize_preserves_readonly_flag() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);

        // Create as readonly
        router
            .create_export(test_export_config("ro-resize"), true, None, None)
            .await
            .unwrap();

        // Resize
        router.resize_export("ro-resize", 0.02).await.unwrap();

        // Should still be readonly
        let exports = router.list_exports().await;
        let export = exports.iter().find(|e| e.name == "ro-resize").unwrap();
        assert!(export.readonly, "readonly flag should survive resize");
    }

    // =========================================================================
    // Pack upload partial failure (manifest fails after packs succeed)
    // =========================================================================

    #[tokio::test]
    async fn test_flush_retry_after_manifest_failure() {
        // This tests at the WriteCache level: first flush succeeds (packs + manifest),
        // write more data, second flush succeeds — verifying the pack index correctly
        // deduplicates across flushes and manifests accumulate.
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        router
            .create_export(test_export_config("retry-vol"), false, None, None)
            .await
            .unwrap();
        let handler = router.get_handler("retry-vol").await.unwrap();

        // First write + drain
        handler.write(0, &[0x11; 128 * 1024], false).await.unwrap();
        router.drain_export("retry-vol").await.unwrap();

        // Second write + drain with different data
        handler
            .write(128 * 1024, &[0x22; 128 * 1024], false)
            .await
            .unwrap();
        router.drain_export("retry-vol").await.unwrap();

        // Both blocks should be readable
        let data1 = handler.read(0, 128 * 1024).await.unwrap();
        assert!(data1.iter().all(|&b| b == 0x11), "first block after retry");

        let data2 = handler.read(128 * 1024, 128 * 1024).await.unwrap();
        assert!(data2.iter().all(|&b| b == 0x22), "second block after retry");

        // Snapshot should capture both blocks
        let snap = router.snapshot_export("retry-vol", None).await.unwrap();
        assert!(snap.sequence > 0);
    }

    // =========================================================================
    // Resize with dirty blocks
    // =========================================================================

    /// Resize with unflushed dirty blocks: the drain→remove→recreate cycle
    /// should flush dirty data to S3, grow the device, and allow writes to
    /// the new region.
    ///
    /// NOTE: Data preservation across resize is not tested here because
    /// the v2 block_map (.blockmap) is not persisted during save_metadata,
    /// so after the drain→truncate WAL→recreate cycle the block_map is empty
    /// and old blocks read as zeros. This is a known gap — the data exists
    /// in S3 but the local hash mapping is lost.
    #[tokio::test]
    async fn test_resize_with_dirty_blocks() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);

        router
            .create_export(test_export_config("resize-dirty"), false, None, None)
            .await
            .unwrap();

        let handler = router.get_handler("resize-dirty").await.unwrap();

        // Write dirty blocks before resize
        handler.write(0, &[0xAA; 128 * 1024], false).await.unwrap();
        handler
            .write(128 * 1024, &[0xBB; 128 * 1024], false)
            .await
            .unwrap();

        let old_size = {
            let exports = router.list_exports().await;
            exports
                .iter()
                .find(|e| e.name == "resize-dirty")
                .unwrap()
                .size
        };

        // Resize doubles the device — this calls drain_export first, so dirty
        // blocks get flushed to S3 before the remove/recreate cycle.
        drop(handler);
        router.resize_export("resize-dirty", 0.02).await.unwrap();

        let new_size = {
            let exports = router.list_exports().await;
            exports
                .iter()
                .find(|e| e.name == "resize-dirty")
                .unwrap()
                .size
        };
        assert!(new_size > old_size, "export should have grown");

        // Re-acquire handler after resize (old handler is invalidated)
        let handler = router.get_handler("resize-dirty").await.unwrap();

        // Write to the new region (beyond old device boundary)
        let new_region_offset = old_size; // first byte of new space
        handler
            .write(new_region_offset, &[0xCC; 128 * 1024], false)
            .await
            .unwrap();

        let data_new = handler.read(new_region_offset, 128 * 1024).await.unwrap();
        assert!(
            data_new.iter().all(|&b| b == 0xCC),
            "new region should be writable"
        );
    }

    #[test]
    fn test_validate_export_name() {
        // Valid names
        assert!(validate_export_name("vol1").is_ok());
        assert!(validate_export_name("my-export.v2").is_ok());
        assert!(validate_export_name("a").is_ok());
        assert!(validate_export_name("vm_ubuntu-22.04").is_ok());
        assert!(validate_export_name(&"a".repeat(128)).is_ok());

        // Empty / too long
        assert!(validate_export_name("").is_err());
        assert!(validate_export_name(&"a".repeat(129)).is_err());

        // Must start with alphanumeric
        assert!(validate_export_name("-leading-hyphen").is_err());
        assert!(validate_export_name(".leading-dot").is_err());
        assert!(validate_export_name("_leading-underscore").is_err());

        // Path traversal / invalid characters
        assert!(validate_export_name("../etc/passwd").is_err());
        assert!(validate_export_name("foo/bar").is_err());
        assert!(validate_export_name("foo bar").is_err());
        assert!(validate_export_name("name\0null").is_err());
    }

    /// A volume name may not be the first segment of a family (s1): `thm_no_volume_name_collides_with_a_family` holds for every name
    /// `validate_export_name` admits. An owner tag is never a first segment and keeps the plain rules.
    #[test]
    fn a_volume_named_for_a_key_family_is_refused() {
        for fam in ["h", "m", "p", "s", "so", "manifests", "index", "chunks", "gc.pass", "gc.lease", "store.pair", "ix"] {
            assert!(validate_export_name(fam).is_err(), "{fam} is a family's first segment");
            assert!(validate_owner_name(fam).is_ok(), "{fam} is a fine owner tag");
        }
        for ok in ["ixx", "hh", "pp", "manifests2", "gc", "store", "h.p", "S", "P"] {
            assert!(validate_export_name(ok).is_ok(), "{ok}");
        }
    }

    /// The production path: a create of a volume named for a family is refused before anything is written.
    #[tokio::test]
    async fn create_export_refuses_a_family_name() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        for fam in ["h", "p", "ix", "manifests"] {
            let r = router.create_export(test_export_config(fam), false, None, None).await;
            assert!(matches!(r, Err(RouterError::InvalidExportName(_))), "{fam}: {r:?}");
        }
        assert!(router.list_exports().await.is_empty());
    }

    // =========================================================================
    // Per-export flush config tests
    // =========================================================================

    #[tokio::test]
    async fn test_manual_mode_export_no_auto_flush() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create export with flush_mode = "manual"
        let config = ExportConfig {
            name: "manual-vm".to_string(),
            size_gb: 0.01,
            s3_prefix: None,
            block_size: None,
            flush_threshold: None,
            flush_mode: Some("manual".to_string()),
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router.create_export(config, false, None, None).await.unwrap();

        // Write many blocks — well above DEFAULT_FLUSH_THRESHOLD
        let handler = router.get_handler("manual-vm").await.unwrap();
        // 50 blocks × 128KB = 6.4MB (within our 10MB device)
        for i in 0..50u64 {
            handler
                .write(i * 128 * 1024, &[0xAA; 128 * 1024], false)
                .await
                .unwrap();
        }

        // Wait briefly — in auto mode, the flush scheduler would drain dirty blocks.
        // In manual mode, they should accumulate.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let metrics = router.get_export_metrics("manual-vm").await.unwrap();
        let dirty = metrics.dirty_blocks.unwrap();
        assert!(
            dirty > 0,
            "manual mode should accumulate dirty blocks without auto-flush (dirty={dirty})",
        );

        // Explicit drain should still work
        router.drain_export("manual-vm").await.unwrap();

        let metrics_after = router.get_export_metrics("manual-vm").await.unwrap();
        assert_eq!(
            metrics_after.dirty_blocks.unwrap(),
            0,
            "drain should flush all dirty blocks even in manual mode"
        );
    }

    #[tokio::test]
    async fn test_pressure_flush_works_in_manual_mode() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;

        // Create manual-mode export
        let config = ExportConfig {
            name: "manual-pressure".to_string(),
            size_gb: 0.01,
            s3_prefix: None,
            block_size: None,
            flush_threshold: None,
            flush_mode: Some("manual".to_string()),
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router.create_export(config, false, None, None).await.unwrap();

        // Write some dirty blocks
        let handler = router.get_handler("manual-pressure").await.unwrap();
        for i in 0..10u64 {
            handler
                .write(i * 128 * 1024, &[0xBB; 128 * 1024], false)
                .await
                .unwrap();
        }

        let dirty_before = router
            .get_export_metrics("manual-pressure")
            .await
            .unwrap()
            .dirty_blocks
            .unwrap();
        assert!(dirty_before > 0);

        // Pressure flush should still work (safety valve for SSD capacity)
        router.pressure_flush().await;

        // Pressure flush flushes packs but doesn't drain to zero — it flushes
        // one batch. Verify it ran without error (the important thing is it
        // doesn't skip manual-mode exports).
        // The actual dirty count may or may not decrease depending on timing.
    }

    #[tokio::test]
    async fn test_flush_threshold_config_resolution() {
        // Verify ExportConfig.flush_threshold_or() cascade:
        // 1. flush_mode = "manual" → 0
        // 2. export override → export value
        // 3. fallback → global default
        let manual = ExportConfig {
            name: "m".to_string(),
            size_gb: 1.0,
            s3_prefix: None,
            block_size: None,
            flush_threshold: Some(1000),
            flush_mode: Some("manual".to_string()),
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        assert_eq!(
            manual.flush_threshold_or(500),
            0,
            "manual mode always returns 0"
        );

        let custom = ExportConfig {
            name: "c".to_string(),
            size_gb: 1.0,
            s3_prefix: None,
            block_size: None,
            flush_threshold: Some(1000),
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        assert_eq!(custom.flush_threshold_or(500), 1000, "export override wins");

        let default = ExportConfig {
            name: "d".to_string(),
            size_gb: 1.0,
            s3_prefix: None,
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        assert_eq!(
            default.flush_threshold_or(500),
            500,
            "falls back to global default"
        );
    }

    /// The per-export cooldown knob must survive the persistence boundary:
    /// The create writes the ExportConfig into the head (`head.def`), the boot reads it back from there. A daemon restart must not silently lose it.
    #[tokio::test]
    async fn test_compaction_cooldown_persists_across_discover() {
        let router = ExportRouter::new_for_test().await;
        let config = ExportConfig {
            name: "cooldown-export".to_string(),
            size_gb: 0.01,
            s3_prefix: None,
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: Some(8),
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router.create_export(config.clone(), false, None, None).await.unwrap();

        // The definition is the head's, independent of in-memory state: what a fresh daemon reads on restart.
        let found = router.read_definition("cooldown-export", "cooldown-export").await.unwrap().expect("the head holds the definition");
        assert_eq!(
            found.compaction_cooldown,
            Some(8),
            "cooldown must persist in the head's definition"
        );
        assert_eq!(found.compaction_cooldown(), 8);
    }

    // =========================================================================
    // Device management / transport tests
    // =========================================================================

    #[test]
    fn test_device_available_on_current_platform() {
        // On macOS: no kernel device support
        // On Linux: NBD available, ublk depends on feature flag
        if cfg!(target_os = "linux") {
            assert!(ExportRouter::device_available("nbd"));
        } else {
            assert!(!ExportRouter::device_available("nbd"));
        }

        if cfg!(all(target_os = "linux", feature = "ublk")) {
            assert!(ExportRouter::device_available("ublk"));
        } else {
            assert!(!ExportRouter::device_available("ublk"));
        }

        // Invalid transport is never available
        assert!(!ExportRouter::device_available("scsi"));
        assert!(!ExportRouter::device_available(""));
    }

    #[tokio::test]
    async fn test_get_device_path_returns_none_without_registration() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        // Without explicit device registration, get_device_path returns None.
        assert!(router.get_device_path("vol1").await.is_none());
        assert!(router.get_device_path("nonexistent").await.is_none());
        // The batch answers one slot per name, in order, and agrees with the single lookup.
        let paths = router.get_device_paths(["vol1", "nonexistent", "vol1"]).await;
        assert_eq!(paths, vec![None, None, None]);
        assert!(router.get_device_paths([]).await.is_empty());
    }

    #[tokio::test]
    async fn test_export_transport_defaults_to_nbd() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        router
            .create_export(test_export_config("vol1"), false, None, None)
            .await
            .unwrap();

        let exports = router.list_exports().await;
        assert_eq!(exports.len(), 1);
        assert_eq!(exports[0].transport, "nbd");
        assert!(exports[0].device.is_none());
    }

    #[tokio::test]
    async fn test_export_transport_preserved_through_resize() {
        let temp_dir = TempDir::new().unwrap();
        let router = Arc::new(create_test_router(&temp_dir).await);

        // Create export with explicit transport
        let mut config = test_export_config("vol1");
        config.transport = Some("nbd".to_string());
        router.create_export(config, false, None, None).await.unwrap();

        // Resize (internally removes + recreates)
        router.resize_export("vol1", 0.02).await.unwrap();

        // Transport should be preserved
        let exports = router.list_exports().await;
        assert_eq!(exports[0].transport, "nbd");
    }

    // =========================================================================
    // Stale export.json discovery tests
    // =========================================================================

    // =========================================================================
    // Partial block / async sub-block backfill tests
    // =========================================================================

    /// Helper: set up a parent export with block_size bytes of 0xAA flushed to
    /// S3, then return a freshly forked child router on the same InMemory store.
    async fn setup_parent_fork(
        temp_dir: &TempDir,
        parent_fill: u8,
    ) -> (ExportRouter, Arc<dyn object_store::ObjectStore>) {
        let s3: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let router = ExportRouter::new(RouterConfig {
            object_store: Arc::clone(&s3),
            db_path: "test".to_string(),
            cache_dir: temp_dir.path().join("parent"),
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(256 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10_000,
            base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .unwrap();

        router
            .create_export(test_export_config("parent"), false, None, None)
            .await
            .unwrap();
        let parent = router.get_handler("parent").await.unwrap();
        // Write one full block of parent_fill
        parent
            .write(0, &vec![parent_fill; 128 * 1024], false)
            .await
            .unwrap();
        let cut = router.snapshot_export("parent", None).await.unwrap();
        let cut = Some((router.export_inc("parent").unwrap(), cut.sequence));
        drop(parent);

        let fork_router = ExportRouter::new(RouterConfig {
            object_store: Arc::clone(&s3),
            db_path: "test".to_string(),
            cache_dir: temp_dir.path().join("child"),
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(256 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10_000,
            base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .unwrap();

        let fork_config = ExportConfig {
            name: "child".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("parent".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        fork_router
            .create_export(fork_config, false, Some("parent"), cut)
            .await
            .unwrap();

        (fork_router, s3)
    }

    /// Multiple sub-block writes to the same 128KB block must all be preserved.
    ///
    /// Writes 4KB at offsets 0, 16384, and 122880 within the same block (which
    /// has parent data 0xAA in S3). Reads back all three regions and the
    /// unwritten regions — all must be correct.
    #[tokio::test]
    async fn test_multiple_sub_block_writes_same_block() {
        let temp_dir = TempDir::new().unwrap();
        let (router, _s3) = setup_parent_fork(&temp_dir, 0xAA).await;
        let child = router.get_handler("child").await.unwrap();

        let block_size = 128 * 1024usize;
        let sub = 4096usize;

        // Three non-overlapping 4KB writes within block 0
        child.write(0, &[0xBB; 4096], false).await.unwrap();
        child.write(16384, &[0xCC; 4096], false).await.unwrap();
        child.write(122880, &[0xDD; 4096], false).await.unwrap();

        // Allow background backfill to complete
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // Read the full block
        let full = child.read(0, block_size as u32).await.unwrap();
        assert_eq!(full.len(), block_size);

        // Offset 0..4096: 0xBB (written)
        assert!(full[0..sub].iter().all(|&b| b == 0xBB), "sub-region 0 should be 0xBB");
        // Offset 4096..16384: 0xAA (parent, unwritten)
        assert!(full[sub..16384].iter().all(|&b| b == 0xAA), "gap 1 should be 0xAA");
        // Offset 16384..20480: 0xCC (written)
        assert!(full[16384..20480].iter().all(|&b| b == 0xCC), "sub-region 4 should be 0xCC");
        // Offset 20480..122880: 0xAA (parent, unwritten)
        assert!(full[20480..122880].iter().all(|&b| b == 0xAA), "gap 2 should be 0xAA");
        // Offset 122880..126976: 0xDD (written)
        assert!(full[122880..126976].iter().all(|&b| b == 0xDD), "sub-region 30 should be 0xDD");
        // Offset 126976..131072: 0xAA (parent, unwritten)
        assert!(full[126976..].iter().all(|&b| b == 0xAA), "tail should be 0xAA");
    }

    /// Sub-block write + flush to S3 + cold wake must serve correct merged data.
    ///
    /// Writes 4KB of 0xBB to a forked block (parent is 0xAA), flushes to S3,
    /// then a cold reader must see: [0xBB; 4KB] + [0xAA; 124KB].
    #[tokio::test]
    async fn test_sub_block_write_flush_cold_wake() {
        let temp_dir = TempDir::new().unwrap();
        let (router, s3) = setup_parent_fork(&temp_dir, 0xAA).await;
        let child = router.get_handler("child").await.unwrap();
        let block_size = 128 * 1024u32;

        // Sub-block write: only the first 4KB
        child.write(0, &[0xBB; 4096], false).await.unwrap();

        // Wait for background backfill to complete before flushing
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        // Flush child to S3
        router.drain_export("child").await.unwrap();
        drop(child);
        // The writer leaves cleanly (its drain cleared the head's writer mark), so the cold reader's empty directory is not a lost cache (bug 22).
        router.detach_export("child").await.unwrap();

        // Cold reader from a fresh directory
        let reader_dir = TempDir::new().unwrap();
        let cold_router = ExportRouter::new(RouterConfig {
            object_store: Arc::clone(&s3),
            db_path: "test".to_string(),
            cache_dir: reader_dir.path().to_path_buf(),
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(256 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10_000,
            base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        })
        .await
        .unwrap();
        cold_router
            .create_export(
                ExportConfig {
                    name: "child".to_string(),
                    size_gb: 0.01,
                    s3_prefix: Some("parent".to_string()),
                    block_size: None,
                    flush_threshold: None,
                    flush_mode: None,
                    transport: None,
                    compaction_cooldown: None,
                    source: None,
                    kind: None,
                    ublk_queues: None,
                },
                false,
                Some("child"),
                None,
            )
            .await
            .unwrap();
        let cold_handler = cold_router.get_handler("child").await.unwrap();

        let data = cold_handler.read(0, block_size).await.unwrap();
        assert_eq!(data.len(), block_size as usize);
        assert!(
            data[..4096].iter().all(|&b| b == 0xBB),
            "cold wake: first 4KB should be 0xBB"
        );
        assert!(
            data[4096..].iter().all(|&b| b == 0xAA),
            "cold wake: rest should be 0xAA"
        );
    }

    /// Concurrent sub-block writes to different sub-regions of the same block.
    ///
    /// 4 tasks each write 4KB to a distinct sub-region. After all complete
    /// and backfill runs, each written sub-region must have the task's data
    /// and all other sub-regions must have parent data (0xAA).
    #[tokio::test]
    async fn test_concurrent_sub_block_writes_same_block() {
        let temp_dir = TempDir::new().unwrap();
        let (router, _s3) = setup_parent_fork(&temp_dir, 0xAA).await;
        let child = Arc::new(router.get_handler("child").await.unwrap());

        // Write to 4 distinct sub-regions concurrently using different task data
        let offsets_and_fills: Vec<(u64, u8)> = vec![
            (0, 0xB1),
            (8192, 0xB2),
            (32768, 0xB3),
            (65536, 0xB4),
        ];

        let mut handles = Vec::new();
        for (offset, fill) in offsets_and_fills.clone() {
            let child_clone = Arc::clone(&child);
            handles.push(tokio::spawn(async move {
                child_clone
                    .write(offset, &[fill; 4096], false)
                    .await
                    .unwrap();
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        // Allow background backfill to settle
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let block_size = 128 * 1024u32;
        let data = child.read(0, block_size).await.unwrap();

        for (offset, fill) in &offsets_and_fills {
            let start = *offset as usize;
            let end = start + 4096;
            assert!(
                data[start..end].iter().all(|&b| b == *fill),
                "sub-region at offset {} should be 0x{:02X}",
                offset,
                fill
            );
        }

        // Verify unwritten sub-regions have parent data
        // Check middle of the gaps
        assert_eq!(data[4096], 0xAA, "gap at 4096 should be 0xAA");
        assert_eq!(data[16384], 0xAA, "gap at 16384 should be 0xAA");
        assert_eq!(data[40960], 0xAA, "gap at 40960 should be 0xAA");
        assert_eq!(data[73728], 0xAA, "gap at 73728 should be 0xAA");
    }

    /// Sub-block write to a forked export must NOT destroy unwritten portions
    /// of the same write-cache block.
    ///
    /// Scenario: parent block is 128KB of 0xAA in S3. Fork writes only the
    /// first 4KB with 0xBB. Reading the second 4KB must still return 0xAA
    /// (parent data), not 0x00 (uninitialised data file).
    ///
    /// This reproduces the corruption seen when VMs do sub-block writes
    /// (e.g., ext4 4KB filesystem blocks) against our 128KB write-cache blocks
    /// on a forked/restored export.
    #[tokio::test]
    async fn test_sub_block_write_preserves_unwritten_portions_of_s3_block() {
        let temp_dir = TempDir::new().unwrap();
        let router = create_test_router(&temp_dir).await;
        let block_size = 128 * 1024; // 128KB write-cache block

        // --- Parent: write a full 128KB block of 0xAA, then snapshot ---
        router
            .create_export(test_export_config("parent"), false, None, None)
            .await
            .unwrap();
        let parent = router.get_handler("parent").await.unwrap();
        parent.write(0, &vec![0xAA; block_size], false).await.unwrap();
        router.snapshot_export("parent", None).await.unwrap();

        // --- Fork: fresh cache, data only in S3 ---
        let fork_config = ExportConfig {
            name: "child".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("parent".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        router
            .create_export(fork_config, false, Some("parent"), None)
            .await
            .unwrap();
        let child = router.get_handler("child").await.unwrap();

        // Sanity: reading the full block from the fork returns parent data.
        let pre_write = child.read(0, block_size as u32).await.unwrap();
        assert!(
            pre_write.iter().all(|&b| b == 0xAA),
            "fork should serve parent data before any writes"
        );

        // --- Sub-block write: overwrite only the first 4KB with 0xBB ---
        child.write(0, &[0xBB; 4096], false).await.unwrap();

        // The written portion must reflect the new data.
        let first_4k = child.read(0, 4096).await.unwrap();
        assert!(
            first_4k.iter().all(|&b| b == 0xBB),
            "written sub-block should return new data"
        );

        // The UN-written portion (bytes 4096..8192) must still return parent
        // data (0xAA), NOT zeros.
        let second_4k = child.read(4096, 4096).await.unwrap();
        assert!(
            second_4k.iter().all(|&b| b == 0xAA),
            "unwritten portion of block should return parent S3 data (0xAA), \
             got 0x{:02x} — sub-block write destroyed unwritten data",
            second_4k[0],
        );
    }

    // ── A detach is reported only when the data is durable (P.volume.a-glidefs-detach-flushes-the-device-to-the-store) ──

    /// An object store whose manifest PUTs fail while `fail_manifest` is set: pack uploads succeed, so a flush gets the data into S3 but
    /// cannot publish the manifest that names it.
    #[derive(Debug)]
    struct ManifestFailingStore {
        inner: object_store::memory::InMemory,
        fail_manifest: std::sync::atomic::AtomicBool,
        /// Manifest PUTs seen so far (attempts, failed or not), and the 1-based count from which they fail (`usize::MAX`: never).
        manifest_puts: std::sync::atomic::AtomicUsize,
        fail_from: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for ManifestFailingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ManifestFailingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ManifestFailingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let is_manifest = location.as_ref().contains("/h/");
            let nth = if is_manifest { self.manifest_puts.fetch_add(1, Ordering::SeqCst) + 1 } else { 0 };
            if is_manifest && (self.fail_manifest.load(Ordering::SeqCst) || nth >= self.fail_from.load(Ordering::SeqCst)) {
                return Err(object_store::Error::Generic {
                    store: "ManifestFailingStore",
                    source: Box::new(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "simulated manifest PUT outage")),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            // The outage covers manifest reads too: a PUT that errored and cannot be re-read stays an error (`manifest_publish::on_ambiguous`
            // adopts only what the store shows; identical bytes already in the store are the manifest the writer wanted, so a readable store
            // would make the failed PUT a success).
            if location.as_ref().contains("/h/")
                && (self.fail_manifest.load(Ordering::SeqCst) || self.manifest_puts.load(Ordering::SeqCst) >= self.fail_from.load(Ordering::SeqCst))
            {
                return Err(object_store::Error::Generic {
                    store: "ManifestFailingStore",
                    source: Box::new(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "simulated manifest outage")),
                });
            }
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// A bless that drains in time and crosses `SCRATCH_MARKER_TTL_MS` before its manifest PUT is refused at the publish step, loudly and counted:
    /// the collector may have reclaimed its markers. Red under `mut_scratch_reclaim_unexpired` (every bless reads as expired).
    #[test]
    fn a_bless_that_crosses_the_ttl_between_drain_and_publish_is_refused() {
        use crate::failloud::{Leak, count};
        let ttl = glidefs_kernels::gc_liveness::SCRATCH_MARKER_TTL_MS;
        let born = 1_000_000_000u64;
        let token = (born << 16) | 1;
        assert!(ExportRouter::bless_may_publish_at("img", token, born + ttl - 1).is_ok(), "still inside the TTL at the publish");
        let before = count(Leak::BlessExpired);
        let refused = ExportRouter::bless_may_publish_at("img", token, born + ttl);
        assert!(matches!(refused, Err(RouterError::Manifest(ref m)) if m.contains("ran longer")), "{refused:?}");
        assert_eq!(count(Leak::BlessExpired), before + 1, "the refusal is counted");
    }

    /// An object store whose head reads take a few milliseconds, so a task that holds something across a head read is overtaken by the others.
    #[derive(Debug)]
    struct SlowHeadReads {
        inner: object_store::memory::InMemory,
    }

    impl std::fmt::Display for SlowHeadReads {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SlowHeadReads")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for SlowHeadReads {
        async fn put_opts(&self, location: &Path, payload: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(&self, location: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            if location.as_ref().contains("/h/") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// The r200 hang (`w1-cutover` 1a953980): `purge_s3_state` held the `purge_claims` guard across a head read, so under concurrent deletes every
    /// runtime thread parked on the guard while its holder waited for a thread to be woken on: the API stopped, every thread idle. A purge that
    /// holds a synchronous lock across an await deadlocks a runtime with fewer threads than purges; this runs 16 purges on 2 threads and must end.
    /// The runtime is on its own thread so a hang fails the test (it cannot be timed out from inside the stuck runtime).
    #[test]
    fn concurrent_purges_of_head_less_names_do_not_deadlock_a_small_runtime() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let temp = TempDir::new().unwrap();
                let store = Arc::new(SlowHeadReads { inner: object_store::memory::InMemory::new() });
                let router = Arc::new(create_test_router_on(&temp, store.clone()).await);
                let cs = Arc::new(ContentStore::new_for_test(store, "test/exports/p"));
                let tasks: Vec<_> = (0..16)
                    .map(|i| {
                        let (router, cs) = (Arc::clone(&router), Arc::clone(&cs));
                        tokio::spawn(async move { router.purge_s3_state(&format!("v{i}"), "p", &cs).await })
                    })
                    .collect();
                for t in tasks {
                    t.await.unwrap().unwrap();
                }
            });
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(60)).expect("16 concurrent purges on 2 runtime threads deadlocked");
    }

    /// A write, then every manifest PUT fails: the detach is NOT reported (`DrainIncomplete`), and once the store recovers the same detach is
    /// reported and a fresh router reads the written data from the store. The drain's backoff sleeps run on a paused clock.
    #[tokio::test(start_paused = true)]
    async fn test_a_detach_is_not_reported_while_the_manifest_cannot_be_published() {
        let temp_dir = TempDir::new().unwrap();
        let store = Arc::new(ManifestFailingStore {
            inner: object_store::memory::InMemory::new(),
            fail_manifest: std::sync::atomic::AtomicBool::new(false),
            manifest_puts: std::sync::atomic::AtomicUsize::new(0),
            fail_from: std::sync::atomic::AtomicUsize::new(usize::MAX),
        });
        let mk = |dir: &TempDir, store: Arc<dyn ObjectStore>| {
            let cfg = RouterConfig {
                object_store: store,
                db_path: "test".to_string(),
                cache_dir: dir.path().to_path_buf(),
                block_size: 128 * 1024,
                clean_cache: Arc::new(SimpleBlockCache::new(256 * 1024 * 1024)),
                pack_index_cache: None,
                max_s3_uploads: 0,
                max_s3_downloads: 0,
                default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
                ublk_nr_queues: 1,
                ublk_max_devices: None,
                nbd_dead_conn_timeout: 0,
                max_exports: 10_000,
                base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
                profile: None,
            };
            async move { ExportRouter::new(cfg).await.expect("router") }
        };
        let router = mk(&temp_dir, store.clone()).await;
        router.create_export(test_export_config("durable"), false, None, None).await.unwrap();
        let handler = router.get_handler("durable").await.unwrap();
        handler.write(0, &[0xAB; 128 * 1024], false).await.unwrap();
        drop(handler);

        store.fail_manifest.store(true, Ordering::SeqCst);
        let first = router.detach_export("durable").await;
        assert!(first.is_err(), "the manifest could not be published, so the detach must not be reported: {first:?}");

        // The export is still attached: the failed detach lost nothing, and the retry has its dirty blocks.
        assert!(router.get_export_info("durable").await.is_some(), "a detach that was not reported leaves the export to retry");

        // The store recovers; the S3 circuit breaker (opened by the outage) half-opens after its 30 s real-time reset.
        store.fail_manifest.store(false, Ordering::SeqCst);
        std::thread::sleep(Duration::from_secs(31));
        let again = router.detach_export("durable").await;
        assert!(again.is_ok(), "the retried detach is reported once the store recovers: {again:?}");

        // Another node attaching the volume reads what was written.
        let temp2 = TempDir::new().unwrap();
        let other = mk(&temp2, store.clone()).await;
        other.create_export(test_export_config("durable"), false, None, None).await.unwrap();
        let h = other.get_handler("durable").await.unwrap();
        let got = h.read(0, 4096).await.unwrap();
        assert_eq!(&got[..4], &[0xAB; 4], "the written block is in the store for the next attach");
    }

    /// T7.2: a detach after a write lands it. The detach drains once and elides every commit that would change nothing, so the one commit a dirty volume
    /// owes must be the one that is written: the next node's attach reads the block. A volume detached clean after that writes no head at all. Red
    /// under `mut_commit_elided_when_manifest_moved` (the drain's manifest is a changed manifest and is dropped).
    #[tokio::test]
    async fn a_detach_after_a_write_lands_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let temp = TempDir::new().unwrap();
        let router = create_test_router_on(&temp, store.clone()).await;
        router.create_export(test_export_config("landed"), false, None, None).await.unwrap();
        let handler = router.get_handler("landed").await.unwrap();
        handler.write(0, &[0xCD; 4096], false).await.unwrap();
        drop(handler);
        router.detach_export("landed").await.unwrap();

        let temp2 = TempDir::new().unwrap();
        let other = create_test_router_on(&temp2, store.clone()).await;
        other.create_export(test_export_config("landed"), false, None, None).await.unwrap();
        let got = other.get_handler("landed").await.unwrap().read(0, 4096).await.unwrap();
        assert_eq!(&got[..4], &[0xCD; 4], "the block written before the detach is in the store for the next attach");
        // A clean detach of the volume the second node attached adds no commit (`published`): the writer mark's own writes (the attach's seize, the
        // drain's clear) move `ver`, not the chain of commits.
        let head = |r: &ExportRouter| {
            let cs = Arc::clone(&r.exports.get("landed").unwrap().value().content_store);
            async move { cs.heads().unwrap().read("landed").await.unwrap().unwrap().head().published }
        };
        let before = head(&other).await;
        other.detach_export("landed").await.unwrap();
        let temp3 = TempDir::new().unwrap();
        let third = create_test_router_on(&temp3, store.clone()).await;
        third.create_export(test_export_config("landed"), false, None, None).await.unwrap();
        assert_eq!(head(&third).await, before, "a clean detach committed nothing");
    }

    /// A holder of the cache (a handoff clone, a snapshot, a bless) outlives the teardown's wait: the detach is owed, not reported, and the retry
    /// is resumed against the cache the router kept (`detach_handoff`; on origin/main the export had already left the map, so the retry found
    /// nothing and answered `Ok`). While the cache is open a create of the name is refused, a second detach is refused (never `Ok`), and once the
    /// holder is gone the retry closes the cache and is reported. Every wait runs on a paused clock.
    #[tokio::test(start_paused = true)]
    async fn test_a_detach_held_by_a_clone_is_resumed_not_reported() {
        let router = ExportRouter::new_for_test().await;
        router.create_export(test_export_config("held"), false, None, None).await.unwrap();
        let clone = router.exports.get("held").map(|e| Arc::clone(&e.value().cache)).unwrap();

        let first = tokio::time::timeout(Duration::from_secs(600), router.detach_export("held")).await.expect("the detach ends");
        assert!(matches!(first, Err(RouterError::DrainIncomplete { .. })), "a held cache is owed, not reported: {first:?}");
        assert!(router.exports.get("held").is_none(), "the export left the map (device and scheduler gone)");

        let create = router.create_export(test_export_config("held"), false, None, None).await;
        assert!(matches!(create, Err(RouterError::Detaching(_))), "no create over an open cache: {create:?}");

        let retry = tokio::time::timeout(Duration::from_secs(600), router.detach_export("held")).await.expect("the retry ends");
        assert!(retry.is_err(), "the clone still holds the cache, so the retry is not reported: {retry:?}");

        drop(clone);
        let done = tokio::time::timeout(Duration::from_secs(600), router.detach_export("held")).await.expect("the retry ends");
        assert!(done.is_ok(), "the holder is gone: the retry closes the cache and is reported: {done:?}");
        router.create_export(test_export_config("held"), false, None, None).await.expect("the name is free again");
    }

    /// A second detach that arrives while the first one's teardown runs is refused: it never answers `Ok` for a teardown that has not ended.
    #[tokio::test(start_paused = true)]
    async fn test_a_detach_during_a_teardown_is_refused() {
        let router = ExportRouter::new_for_test().await;
        router.create_export(test_export_config("busy"), false, None, None).await.unwrap();
        let clone = router.exports.get("busy").map(|e| Arc::clone(&e.value().cache)).unwrap();
        let (first, second) = tokio::time::timeout(
            Duration::from_secs(600),
            async { tokio::join!(router.detach_export("busy"), async { tokio::time::sleep(Duration::from_secs(1)).await; router.detach_export("busy").await }) },
        )
        .await
        .expect("both end");
        assert!(first.is_err(), "the first is owed: {first:?}");
        assert!(matches!(second, Err(RouterError::Detaching(_))), "the second sees the teardown: {second:?}");
        drop(clone);
    }

    /// A purge can discard a stranded record only once the last external holder has released the cache.
    #[tokio::test(start_paused = true)]
    async fn test_a_purge_drops_a_stranded_detach() {
        let router = ExportRouter::new_for_test().await;
        router.create_export(test_export_config("gone"), false, None, None).await.unwrap();
        let clone = router.exports.get("gone").map(|e| Arc::clone(&e.value().cache)).unwrap();
        assert!(router.detach_export("gone").await.is_err());
        assert!(matches!(router.purge_export("gone", 0, 0).await, Err(RouterError::Detaching(_))));
        assert!(matches!(router.detaching.lock().get("gone"), Some(Detaching::Stranded(_))));
        assert!(matches!(router.claim_for_create("gone"), Err(RouterError::Detaching(_))));
        drop(clone);
        router.purge_export("gone", 0, 0).await.expect("the purge drops the unheld stranded record");
        assert!(router.detaching.lock().get("gone").is_none(), "no record is left for a purged volume");
        assert!(router.detach_export("gone").await.is_ok(), "nothing to resume");
    }

    /// A drain pass a handoff refuses (its flush gate is frozen) ends the drain at once, owed, with the export still in the map: it does not loop
    /// 100 passes with backoff (minutes) against a gate that admits none; the detach is reported once the handoff ended.
    #[tokio::test(start_paused = true)]
    async fn test_a_detach_during_a_frozen_handoff_is_owed_at_once() {
        let router = ExportRouter::new_for_test().await;
        router.create_export(test_export_config("frozen"), false, None, None).await.unwrap();
        let handler = router.get_handler("frozen").await.unwrap();
        handler.write(0, &[0xCD; 128 * 1024], false).await.unwrap();
        drop(handler);
        let cache = router.exports.get("frozen").map(|e| Arc::clone(&e.value().cache)).unwrap();
        cache.freeze_flushes();

        let began = tokio::time::Instant::now();
        let first = tokio::time::timeout(Duration::from_secs(600), router.detach_export("frozen")).await.expect("the detach ends");
        assert!(first.is_err(), "no PUT is admitted while the handoff holds the gate: {first:?}");
        assert!(began.elapsed() < Duration::from_secs(10), "a refused pass ends the drain, it is not retried for minutes: {:?}", began.elapsed());
        assert!(router.exports.get("frozen").is_some(), "the export stays for the retry");

        cache.unfreeze_flushes(true);
        drop(cache);
        let done = tokio::time::timeout(Duration::from_secs(600), router.detach_export("frozen")).await.expect("the retry ends");
        assert!(done.is_ok(), "the handoff ended: the retry flushes and is reported: {done:?}");
    }

    /// A detach drains once and its final sync commits nothing (T7.2: the manifest is the one the drain's commit stored), so a dirty detach is ONE head
    /// PUT. When that PUT fails the detach is not reported, the export is still in the map, and the retry resumes it and is reported
    /// (P.volume.a-glidefs-detach-flushes-the-device-to-the-store; Verus: `detach_kernel::leaves_the_map`). The final-sync failure this test used to inject
    /// is not reachable from a drained export any more: there is no PUT left to fail.
    #[tokio::test(start_paused = true)]
    async fn test_a_failed_final_sync_keeps_the_export_for_the_retry() {
        let temp_dir = TempDir::new().unwrap();
        let store = Arc::new(ManifestFailingStore {
            inner: object_store::memory::InMemory::new(),
            fail_manifest: std::sync::atomic::AtomicBool::new(false),
            manifest_puts: std::sync::atomic::AtomicUsize::new(0),
            fail_from: std::sync::atomic::AtomicUsize::new(usize::MAX),
        });
        let cfg = RouterConfig {
            object_store: store.clone(),
            db_path: "test".to_string(),
            cache_dir: temp_dir.path().to_path_buf(),
            block_size: 128 * 1024,
            clean_cache: Arc::new(SimpleBlockCache::new(256 * 1024 * 1024)),
            pack_index_cache: None,
            max_s3_uploads: 0,
            max_s3_downloads: 0,
            default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10_000,
            base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        };
        let router = ExportRouter::new(cfg).await.unwrap();
        // Probe: how many manifest PUTs one detach of one written block makes: the drain's commit, and nothing after it.
        router.create_export(test_export_config("probe"), false, None, None).await.unwrap();
        router.get_handler("probe").await.unwrap().write(0, &[0x11; 128 * 1024], false).await.unwrap();
        let before = store.manifest_puts.load(Ordering::SeqCst);
        router.detach_export("probe").await.unwrap();
        let per_detach = store.manifest_puts.load(Ordering::SeqCst) - before;
        assert_eq!(per_detach, 2, "a detach drains once (its commit) and clears the writer mark the head was born with (bug 23); its final sync and the teardown's pass commit nothing (T7.2): {per_detach} manifest PUTs");

        router.create_export(test_export_config("durable"), false, None, None).await.unwrap();
        router.get_handler("durable").await.unwrap().write(0, &[0xCD; 128 * 1024], false).await.unwrap();
        // The drain's commit and everything after it fails.
        let start = store.manifest_puts.load(Ordering::SeqCst);
        store.fail_from.store(start + 1, Ordering::SeqCst);
        let first = router.detach_export("durable").await;
        assert!(first.is_err(), "the manifest commit failed, so the detach must not be reported: {first:?}");
        assert!(router.get_export_info("durable").await.is_some(), "the export stays in the map so the retry finds it");

        store.fail_from.store(usize::MAX, Ordering::SeqCst);
        let again = router.detach_export("durable").await;
        assert!(again.is_ok(), "the retry resumes the owed flush and is reported: {again:?}");
        assert!(router.get_export_info("durable").await.is_none());
    }

    // ── Object ownership: a failed fork or create leaves no manifest behind (`object_owner`) ──

    /// An object store for the fork's failure ends. Each knob is a count of faults left to inject, on the child's manifest
    /// (`.../h/{h}/child`) unless noted:
    /// * `land_then_fail`: the next PUTs land and answer with an error (a 503 whose PUT was applied);
    /// * `vanish_source_on_child_put`: after the child's PUT lands, the source's snapshot (the fork's source) is deleted (the source changed before the recheck);
    /// * `fail_source_head`: the recheck's HEAD of the source (`.../h/{h}/src`) fails once the child is in the store;
    /// * `fail_child_deletes`, `fail_child_gets`: the next deletes / GETs of the child fail.
    /// The object keys of the fork tests' heads: the child's and the source's (both live in the source's pool `test/exports/src`).
    fn child_head_key() -> String {
        format!("test/exports/src/{}", crate::head::key_of("child"))
    }
    fn src_head_key() -> String {
        format!("test/exports/src/{}", crate::head::key_of("src"))
    }

    #[derive(Debug, Default)]
    struct ForkFaultStore {
        inner: object_store::memory::InMemory,
        land_then_fail: AtomicU32,
        vanish_source_on_child_put: AtomicU32,
        fail_source_head: AtomicU32,
        fail_child_deletes: AtomicU32,
        fail_child_gets: AtomicU32,
        child_in_store: std::sync::atomic::AtomicBool,
    }

    impl ForkFaultStore {
        fn take(counter: &AtomicU32) -> bool {
            counter.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok()
        }
        fn injected(what: &'static str) -> object_store::Error {
            object_store::Error::Generic { store: "ForkFaultStore", source: Box::new(std::io::Error::other(what)) }
        }
        async fn keys(&self) -> std::collections::BTreeSet<String> {
            use futures::TryStreamExt;
            let all: Vec<object_store::ObjectMeta> = self.inner.list(None).try_collect().await.unwrap();
            all.into_iter().map(|m| m.location.to_string()).collect()
        }
    }

    impl std::fmt::Display for ForkFaultStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ForkFaultStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ForkFaultStore {
        async fn put_opts(&self, location: &Path, payload: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            let child = location.as_ref() == child_head_key();
            let put = self.inner.put_opts(location, payload, opts).await;
            if child && put.is_ok() {
                self.child_in_store.store(true, Ordering::SeqCst);
                if Self::take(&self.vanish_source_on_child_put) {
                    use futures::TryStreamExt;
                    let cut: Vec<object_store::ObjectMeta> = self.inner.list(Some(&Path::from("test/exports/src/s"))).try_collect().await.unwrap();
                    for m in cut {
                        self.inner.delete(&m.location).await.unwrap();
                    }
                }
                if Self::take(&self.land_then_fail) {
                    return Err(Self::injected("503 SlowDown: the PUT was applied"));
                }
            }
            put
        }
        async fn put_multipart_opts(&self, location: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            let key = location.as_ref();
            if key == src_head_key() && self.child_in_store.load(Ordering::SeqCst) && Self::take(&self.fail_source_head) {
                return Err(Self::injected("500: the recheck's HEAD failed"));
            }
            if !options.head && key == child_head_key() && Self::take(&self.fail_child_gets) {
                return Err(Self::injected("500: the rollback's read failed"));
            }
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            if location.as_ref() == child_head_key() && Self::take(&self.fail_child_deletes) {
                return Err(Self::injected("500: the rollback's delete failed"));
            }
            self.inner.delete(location).await
        }
        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// A router over a `ForkFaultStore` holding a flushed source `src`, and the keys in the store before any fork.
    async fn fork_fault_setup(temp: &TempDir) -> (ExportRouter, Arc<ForkFaultStore>, std::collections::BTreeSet<String>) {
        let store = Arc::new(ForkFaultStore::default());
        let router = create_test_router_on(temp, store.clone()).await;
        router.create_export(test_export_config("src"), false, None, None).await.unwrap();
        router.get_handler("src").await.unwrap().write(0, &[0xAA; 4096], false).await.unwrap();
        router.drain_export("src").await.unwrap();
        assert!(router.head_manifest("src", "src").await.unwrap(), "the source is in the store");
        // These tests fork a snapshot of `src` (a fork of a live volume is a cut and a fork of that snapshot, `cut_for_fork`): the cut is
        // taken here, so what is left after a failed fork is compared against a store that holds it. They are about the fork's own steps.
        router.snapshot_export("src", None).await.unwrap();
        let before = store.keys().await;
        (router, store, before)
    }

    /// The cut of `src` that `fork_fault_setup` took, as a fork source.
    async fn src_cut(router: &ExportRouter) -> Option<(u128, u64)> {
        Some((router.export_inc("src").unwrap(), *router.list_export_snapshots("src").await.unwrap().last().expect("the setup's cut")))
    }

    fn fork_child_config() -> ExportConfig {
        ExportConfig { s3_prefix: Some("src".to_string()), ..test_export_config("child") }
    }

    /// A fork whose child-manifest PUT lands and then errors (a 503 after the write) leaves nothing: the failed create removes the manifest it
    /// wrote, which no definition names and no later purge can find (it is a GC root: it would pin every pack it names for ever). The retry
    /// then creates the child afresh. (The `Sent` rollback decision, `mut_rollback_keeps_sent`, is the kernel test's: this path reads the child as unread, not sent.)
    #[tokio::test]
    async fn a_fork_that_fails_after_its_put_leaves_no_manifest() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;

        // The re-read after the 503 also fails (the outage): the PUT is not known to have landed, so the fork fails and rolls the child back.
        store.land_then_fail.store(1, Ordering::SeqCst);
        store.fail_child_gets.store(1, Ordering::SeqCst); // the publish's re-read after the 503
        let failed = router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await;
        assert!(failed.is_err(), "the child's PUT answered with an error: {failed:?}");
        assert!(store.child_in_store.load(Ordering::SeqCst), "the PUT landed");
        assert_eq!(store.keys().await, before, "a failed fork left objects in the store");
        assert_eq!(router.fork_rollback_failures(), 0);

        router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await.expect("the retry creates the child afresh");
    }

    /// The child's PUT lands and answers 503 and the store is readable: the publish re-reads, finds exactly the bytes it sent, and owns the
    /// child (`manifest_publish::on_ambiguous`), so the fork goes through and leaves exactly what a fork leaves (no leaked manifest: the
    /// definition names it and a purge deletes it).
    #[tokio::test]
    async fn a_fork_whose_put_landed_and_errored_is_owned_and_completes() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;

        store.land_then_fail.store(1, Ordering::SeqCst);
        router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await.expect("the landed PUT is the fork's own");
        assert!(store.child_in_store.load(Ordering::SeqCst));
        assert_eq!(router.fork_rollback_failures(), 0);
        router.create_export(fork_child_config().clone(), false, None, None).await.unwrap();
        router.purge_export("child", 0, 0).await.unwrap();
        assert_eq!(store.keys().await, before, "nothing of the fork is left after the purge");
    }

    /// The same end when the recheck of the source cannot run (its HEAD errors): the child goes, and the error is the HEAD's.
    #[tokio::test]
    async fn a_fork_whose_recheck_errored_leaves_no_manifest() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;

        store.fail_source_head.store(1, Ordering::SeqCst);
        let failed = router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await;
        assert!(matches!(failed, Err(RouterError::ContentStore(_))), "the HEAD's error is the fork's: {failed:?}");
        assert_eq!(store.keys().await, before, "a failed fork left objects in the store");
    }

    /// A deferred fork leaves its child head `Creating` in the store, in the map, and its name held (`is_going_live`) until the caller makes it
    /// `Live`: the caller's `Live` PUT is the one transition the recheck gates, run later and exactly once. Dropping the pending releases the name.
    #[tokio::test]
    async fn a_deferred_fork_holds_its_name_until_live_is_acknowledged() {
        let temp = TempDir::new().unwrap();
        let (router, store, _before) = fork_fault_setup(&temp).await;
        let stored_life = || async {
            let bytes = store.inner.get(&Path::from(child_head_key())).await.unwrap().bytes().await.unwrap();
            crate::head::decode(&crate::head::key_of("child"), &bytes).unwrap().0.head().life
        };

        let hold = router.hold_attach("child").unwrap();
        let pending = router.create_export_deferred(fork_child_config(), false, Some("src"), src_cut(&router).await, Default::default(), None, None, &hold).await.unwrap().expect("a fork into a new name is deferred");
        assert!(router.is_going_live("child"), "the name is held from before the export is visible");
        assert!(router.get_handler("child").await.is_some(), "the export is in the map");
        assert_eq!(stored_life().await, crate::head::HeadLife::Creating, "the recheck passed and the head is still Creating");
        pending.go_live().await.expect("the Live PUT");
        assert_eq!(stored_life().await, crate::head::HeadLife::Live);
        assert!(router.is_going_live("child"), "released by the attach's end, not by the PUT");
        drop((pending, hold));
        assert!(!router.is_going_live("child"));
    }

    /// The same end when the source went away before the recheck (`ForkSourceChanged`): the child goes.
    #[tokio::test]
    async fn a_fork_whose_source_changed_leaves_no_manifest() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;

        store.vanish_source_on_child_put.store(1, Ordering::SeqCst);
        let failed = router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await;
        assert!(matches!(failed, Err(RouterError::ForkSourceChanged { .. })), "{failed:?}");
        let mut expected = before.clone();
        expected.retain(|k| !k.contains("/s/"));
        assert_eq!(store.keys().await, expected, "a failed fork left its child in the store");
    }

    /// A fork of a snapshot reads its source's head (CT 3.3): a source whose head is `Purging` is refused (`ForkSourceChanged`) and the child goes, where
    /// the fabricated read (a live head of the source's incarnation, whatever the store held) committed it. A live head forks as before. Red under
    /// `mut_fork_source_read_fabricated`.
    #[tokio::test]
    async fn a_fork_of_a_purging_source_is_refused() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router_on(&temp, Arc::new(object_store::memory::InMemory::new())).await;
        router.create_export(test_export_config("src"), false, None, None).await.unwrap();
        router.get_handler("src").await.unwrap().write(0, &[0xAA; 4096], false).await.unwrap();
        let snap = router.snapshot_export("src", None).await.unwrap();
        let live = router.create_export(ExportConfig { s3_prefix: Some("src".to_string()), ..test_export_config("child-live") }, false, Some("src"), Some((router.export_inc("src").unwrap(), snap.sequence))).await;
        assert!(live.is_ok(), "a live source forks: {live:?}");

        let content_store = Arc::clone(&router.exports.get("src").unwrap().value().content_store);
        let heads = content_store.heads().unwrap();
        let inc = heads.read("src").await.unwrap().unwrap().head().inc;
        heads.claim("src", inc).await.unwrap();
        let refused = router.create_export(ExportConfig { s3_prefix: Some("src".to_string()), ..test_export_config("child-purging") }, false, Some("src"), Some((router.export_inc("src").unwrap(), snap.sequence))).await;
        assert!(matches!(refused, Err(RouterError::ForkSourceChanged { .. })), "a Purging source is not forked: {refused:?}");
        assert!(heads.read("child-purging").await.unwrap().is_none(), "the refused fork's child head is rolled back");
    }

    /// The pass never replays a cleanup against a name that is live in this process (a re-attached volume is its owner's): the entry leaves the
    /// books and the export is untouched. Red under `mut_owed_sweeps_live` (the pass purges the live volume).
    #[tokio::test]
    async fn the_owed_pass_leaves_a_live_name_alone() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router_on(&temp, Arc::new(object_store::memory::InMemory::new())).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        router.create_export(test_export_config("vol1").clone(), false, None, None).await.unwrap();
        router.book(crate::block::owed::Cleanup { name: "vol1".to_string(), kind: CleanupKind::Purge, pool: "vol1".to_string(), generation: 0, lease_revision: 0, nonce: 0 }, glidefs_kernels::object_owner::Owed::Failed);
        assert_eq!(router.owed_cleanups(), 1);

        router.settle_owed().await;
        assert!(router.get_handler("vol1").await.is_some(), "the pass purged a live export");
        assert_eq!(router.owed_cleanups(), 0, "a live name's entry leaves the books: its owner decides");
    }

    /// A failed create's unwind is still owed when a restart recovers the name. From the recovery on the volume is served, so a caller
    /// that attaches it is told it is theirs: a detach and then the sweep must not delete it. Red under `mut_recover_keeps_owed`.
    #[tokio::test]
    async fn a_recovered_volume_is_not_deleted_by_an_unwind_owed_from_before() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let router = create_test_router_on(&temp, store.clone()).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        let attempt = router.begin_unsaved("vol1", "vol1", 0, 0);
        router.stamp_writer("vol1", &attempt);
        router.get_handler("vol1").await.unwrap().write(0, &[0x5A; 4096], false).await.unwrap();
        router.snapshot_export("vol1", None).await.unwrap();
        // The create failed and the store would not take its unwind; the process then ends.
        router.book(ExportRouter::unwind_cleanup(&attempt.intent), glidefs_kernels::object_owner::Owed::Failed);
        drop(router);

        let restarted = create_test_router_on(&temp, store.clone()).await;
        assert_eq!(restarted.owed_cleanups(), 1, "the journal holds the unwind");
        assert_eq!(restarted.boot_recover(test_export_config("vol1")).await, glidefs_kernels::export_lifecycle::Fate::Serve);
        restarted.detach_export("vol1").await.unwrap();
        restarted.settle_owed().await;

        let again = restarted.create_export(test_export_config("vol1"), false, None, None).await;
        assert!(again.is_ok(), "{again:?}");
        let read = restarted.get_handler("vol1").await.unwrap().read(0, 4096).await.unwrap();
        assert!(read.iter().all(|&b| b == 0x5A), "the sweep deleted the volume: read {:#04x}", read[0]);
    }

    /// A name can owe a purge of one generation and an unwind of a later attempt at once: neither replaces the other (`Cleanup::key`), and a
    /// pass settles both. Red under `mut_owed_keyed_by_name` (the second overwrites the first, and its store state leaks).
    #[tokio::test]
    async fn a_purge_and_an_unwind_owed_for_one_name_both_settle() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let router = create_test_router_on(&temp, store.clone()).await;
        router.create_export(test_export_config("vol1"), false, None, None).await.unwrap();
        router.create_export(test_export_config("vol1").clone(), false, None, None).await.unwrap();
        router.detach_export("vol1").await.unwrap();
        let purge = crate::block::owed::Cleanup { name: "vol1".into(), kind: CleanupKind::Purge, pool: "vol1".into(), generation: 0, lease_revision: 0, nonce: 0 };
        let unwind = crate::block::owed::Cleanup { name: "vol1".into(), kind: CleanupKind::Unwind, pool: "vol1".into(), generation: 0, lease_revision: 0, nonce: 42 };
        router.book(purge, glidefs_kernels::object_owner::Owed::Failed);
        router.book(unwind, glidefs_kernels::object_owner::Owed::Failed);
        assert_eq!(router.owed_cleanups(), 2, "the later obligation replaced the earlier one");

        router.settle_owed().await;
        assert_eq!(router.owed_cleanups(), 0);
        let left: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(store.list(None)).await.unwrap();
        assert!(left.is_empty(), "the purge's store state leaked: {left:?}");
        assert_eq!(router.owed_journal_failures(), 0);
    }

    /// A rollback whose delete fails is loud, not the bare cause: `ForkRollbackFailed` names both, the failure is counted, and the child
    /// remains in the store and is owed. The retry of the same fork settles it first (the name holds exactly the bytes the earlier fork sent),
    /// then creates the child afresh, and a purge of the child leaves the store as it was. (Today's `let _ = delete(..)` returned
    /// `ForkSourceChanged` and said nothing.)
    #[tokio::test]
    async fn a_fork_rollback_that_cannot_delete_reports_it_and_the_retry_finishes_it() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;

        store.land_then_fail.store(1, Ordering::SeqCst);
        store.fail_child_gets.store(1, Ordering::SeqCst); // the publish's re-read after the 503
        store.fail_child_deletes.store(100, Ordering::SeqCst); // an outage: past the delete's bounded retry
        let failed = router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await;
        match &failed {
            Err(RouterError::ForkRollbackFailed { name, rollback, .. }) => {
                assert_eq!(name, "child");
                assert!(rollback.contains("delete failed"), "{rollback}");
            }
            other => panic!("a rollback that could not delete must say so: {other:?}"),
        }
        assert_eq!(router.fork_rollback_failures(), 1);
        assert!(store.keys().await.contains(&child_head_key()), "the manifest remains, loudly");

        assert_eq!(router.owed_fork_children(), 1, "the leftover is owed, not forgotten");
        // The cleanup: the next create of the name deletes the owed child, then the fork goes through and is purged like any volume.
        store.fail_child_deletes.store(0, Ordering::SeqCst); // the outage ends
        router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await.expect("the retry settles the owed child and creates afresh");
        assert_eq!(router.owed_fork_children(), 0);
        router.create_export(fork_child_config().clone(), false, None, None).await.unwrap();
        router.purge_export("child", 0, 0).await.unwrap();
        assert_eq!(store.keys().await, before, "nothing of the fork is left after the retry and the purge");
    }

    /// A fork fails, its rollback delete fails, and the process restarts: the in-memory owed list is gone, and the child's `Creating` head pins its
    /// packs as a GC root. The collector reclaims it once it is stale (`gc_liveness::creating_head_reapable`): not before. Red under
    /// `mut_creating_reaped_early` (a young `Creating` head, whose create may still be running, is deleted).
    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn a_failed_forks_forgotten_creating_head_is_reaped_once_stale() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;
        store.land_then_fail.store(1, Ordering::SeqCst);
        store.fail_child_gets.store(1, Ordering::SeqCst);
        store.fail_child_deletes.store(100, Ordering::SeqCst); // the rollback cannot delete
        let failed = router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await;
        assert!(matches!(failed, Err(RouterError::ForkRollbackFailed { .. })), "{failed:?}");
        assert_eq!(router.owed_fork_children(), 1);
        // The restart: a new process on the same store knows nothing of the owed child.
        drop(router);
        store.fail_child_deletes.store(0, Ordering::SeqCst);
        let temp2 = TempDir::new().unwrap();
        let restarted = create_test_router_on(&temp2, store.clone()).await;
        assert_eq!(restarted.owed_fork_children(), 0, "the owed list died with the process");
        assert!(store.keys().await.contains(&child_head_key()), "the child's head still pins its packs");

        let cs = ContentStore::new_for_test(store.clone(), "test/exports/src");
        // Two collector runs (`glidefs gc` is one run per process): the first sees the head and records it in the state file, the second, a
        // margin later, reads that record and reaps it (`a_creating_head_first_seen_by_one_run_is_reaped_by_a_later_one` runs it through the file).
        let now = crate::cli::gc::now_ms();
        let mut state = crate::cli::gc::GcState::default();
        let (reaped, failed, seen) = crate::cli::gc::reap_stale_creating_heads_at(&cs, &state, now, None).await;
        assert_eq!((reaped, failed), (0, 0), "a Creating head inside the margin may be a create still running");
        state.apply_delta(seen);
        assert!(store.keys().await.contains(&child_head_key()));
        let stale = now + glidefs_kernels::gc_liveness::CREATING_REAP_MS;
        let (reaped, failed, _) = crate::cli::gc::reap_stale_creating_heads_at(&cs, &state, stale, None).await;
        assert_eq!((reaped, failed), (1, 0));
        assert_eq!(store.keys().await, before, "the stale child head is reclaimed");
    }

    /// A rollback that cannot read the child (to compare it with what it sent) is `ForkRollbackFailed`, never a quiet success
    /// (`mut_rollback_forgives_unread`).
    #[tokio::test]
    async fn a_fork_rollback_that_cannot_read_the_child_reports_it() {
        let temp = TempDir::new().unwrap();
        let (router, store, _) = fork_fault_setup(&temp).await;

        store.land_then_fail.store(1, Ordering::SeqCst);
        store.fail_child_gets.store(2, Ordering::SeqCst); // the publish's re-read after the 503, then the rollback's read
        let failed = router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await;
        match &failed {
            Err(RouterError::ForkRollbackFailed { rollback, .. }) => assert!(rollback.contains("could not be read"), "{rollback}"),
            other => panic!("an unreadable child must be reported: {other:?}"),
        }
        assert_eq!(router.fork_rollback_failures(), 1);
    }

    /// A create-only PUT that is refused (another writer's volume holds the name, with no definition) leaves that volume: the rollback compares
    /// the name with the bytes it sent and deletes only those (`mut_rollback_deletes_other`).
    #[tokio::test]
    async fn a_fork_whose_publish_was_refused_never_deletes_another_writers_manifest() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;

        // Another writer's volume under the child's name (a different definition), held at a token above the fork's.
        let foreign = crate::block::volume_manifest::VolumeManifest::new(4 << 20, 131072).serialize().unwrap();
        let cs = ContentStore::new_for_test(store.clone(), "test/exports/src");
        let made = cs.heads().unwrap().create_unheld("child", crate::block::fence::compose_token(7, 1), crate::head::HeadLife::Live, bytes::Bytes::from_static(br#"{"foreign":true}"#), foreign.clone().into()).await.unwrap();
        assert!(matches!(made, crate::head::Created::Created(..)));
        let theirs = store.inner.get(&Path::from(child_head_key())).await.unwrap().bytes().await.unwrap();

        let failed = router.create_export(fork_child_config(), false, Some("src"), src_cut(&router).await).await;
        assert!(failed.is_err(), "the create-only PUT was refused: {failed:?}");
        let held = store.inner.get(&Path::from(child_head_key())).await.expect("another writer's volume was deleted by a failed fork").bytes().await.unwrap();
        assert_eq!(held, theirs, "another writer's head was changed");
        let mut expected = before.clone();
        expected.insert(child_head_key());
        assert_eq!(store.keys().await, expected);
    }

    /// Two creators of one name with one definition from one source are one create to the head register: the loser finds the winner's head by
    /// its `def` and adopts it, and nothing it does afterwards deletes the volume the winner holds (a rollback deletes only a `Creating` head of
    /// its own incarnation; this one is `Live`). A creator with another definition is refused (`a_fork_whose_publish_was_refused_...`).
    #[tokio::test]
    async fn two_creators_of_one_name_never_delete_each_others_manifest() {
        let temp = TempDir::new().unwrap();
        let (winner, store, _before) = fork_fault_setup(&temp).await;
        let temp2 = TempDir::new().unwrap();
        let loser = create_test_router_on(&temp2, store.clone()).await;
        let child = Path::from(child_head_key());
        let cut = src_cut(&winner).await;

        winner.create_export(fork_child_config(), false, Some("src"), cut).await.expect("the winner creates the child");
        let held = store.inner.get(&child).await.unwrap().bytes().await.unwrap();

        // The winner's directory owns the head's writer mark and the loser's does not: the loser is refused (bug 26), and nothing it did deleted or changed
        // the volume the winner holds.
        let refused = loser.create_export(fork_child_config(), false, Some("src"), cut).await;
        assert!(matches!(&refused, Err(RouterError::Cache(CacheError::CacheLost { .. }))), "the loser's directory does not own the winner's mark: {refused:?}");
        let after = store.inner.get(&child).await.expect("the loser deleted the winner's head").bytes().await.unwrap();
        assert_eq!(after, held, "the winner's head changed");
        // Once the winner leaves cleanly (its drain clears the mark) the same create again is the same volume: the loser adopts the winner's head, and the
        // definition and manifest it holds are the winner's.
        let heads = ContentStore::new_for_test(store.clone(), "test/exports/src").heads().unwrap();
        let winners = heads.read("child").await.unwrap().expect("the winner's head");
        winner.detach_export("child").await.unwrap();
        let second = loser.create_export(fork_child_config(), false, Some("src"), cut).await;
        assert!(second.is_ok(), "the same create again is the same volume: {second:?}");
        let adopted = heads.read("child").await.unwrap().expect("the loser deleted the winner's head");
        assert_eq!((&adopted.body.def, &adopted.body.manifest), (&winners.body.def, &winners.body.manifest), "the winner's head changed");
        assert_eq!(loser.fork_rollback_failures(), 0);
    }

    /// A fork of a live volume is a cut of it and a fork of that snapshot (DESIGN-v5.2 CT 3.5): the child has the source's data, the cut is
    /// deleted when the fork ends (the source lists no snapshot, none leaked), and nothing copies the source's head.
    #[tokio::test]
    async fn a_fork_of_a_live_volume_is_a_cut_and_a_fork_of_that_snapshot() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(ForkFaultStore::default());
        let router = create_test_router_on(&temp, store.clone()).await;
        router.create_export(test_export_config("src"), false, None, None).await.unwrap();
        router.get_handler("src").await.unwrap().write(0, &[0xAA; 4096], false).await.unwrap();
        // Dirty, not drained: the cut flushes it, so the fork has every write acknowledged before it.
        assert!(router.list_export_snapshots("src").await.unwrap().is_empty());
        router.create_export(fork_child_config(), false, Some("src"), None).await.unwrap();
        let data = router.get_handler("child").await.unwrap().read(0, 4096).await.unwrap();
        assert!(data.iter().all(|&b| b == 0xAA), "the child reads what the source had acknowledged");
        assert!(router.list_export_snapshots("src").await.unwrap().is_empty(), "the fork's cut is deleted with the fork");
        assert_eq!(router.fork_cuts_leaked(), 0);
        // The source's tomb says the cut is gone; its object stays for the collector, which is the only deleter.
        let keys = store.keys().await;
        assert!(keys.iter().any(|k| k.contains("/s/") && k.ends_with(".tomb")), "the cut is tombed: {keys:?}");
    }

    /// The cut goes with the fork even when the source was closed meanwhile (a resize closes and opens it, sim seed 980285): deleted through the
    /// export, it was "not found" and stayed a snapshot of the source for ever.
    #[tokio::test]
    async fn a_forks_cut_is_deleted_though_its_source_was_closed() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;
        let cs = Arc::clone(&router.exports.get("src").unwrap().value().content_store);
        let (inc, sequence) = router.cut_for_fork(&cs, "src").await.unwrap().expect("a live source is cut");
        router.detach_export("src").await.unwrap();
        router.drop_fork_cut("src", ForkCut { store: cs, inc, sequence }).await;
        assert_eq!(router.fork_cuts_leaked(), 0);
        let left: Vec<String> = store.keys().await.difference(&before).filter(|k| k.ends_with(".tomb") || k.contains("/ix/")).cloned().collect();
        assert!(matches!(&left[..], [tomb] if tomb.ends_with(".tomb")), "the cut is tombed and no longer listed: {left:?}");
    }

    /// A tag on a node that still serves a volume purged elsewhere is told the volume is gone, not a failure to retry for ever (sim seed 970229).
    #[tokio::test]
    async fn a_tag_of_a_volume_purged_elsewhere_says_it_is_gone() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;
        let head = before.iter().find(|k| k.contains("/h/") && k.ends_with("/src")).expect("the source's head");
        store.inner.delete(&Path::from(head.as_str())).await.unwrap();
        let refused = router.tag_export("src", "rel").await;
        assert!(matches!(refused, Err(RouterError::ContentStore(crate::block::content_store::ContentStoreError::ManifestGone(_)))), "{refused:?}");
    }

    /// A fork into a new name is a snapshot or a base: a name with no head is a tag (a pointer) or nothing, and is no source (CT 3.5).
    #[tokio::test]
    async fn a_fork_of_a_name_with_no_head_is_refused() {
        let temp = TempDir::new().unwrap();
        let (router, store, before) = fork_fault_setup(&temp).await;
        let refused = router.create_export(ExportConfig { s3_prefix: Some("src".to_string()), ..test_export_config("child") }, false, Some("gone"), None).await;
        assert!(matches!(refused, Err(RouterError::SourceNotFound(ref s)) if s == "volume:gone"), "{refused:?}");
        assert_eq!(store.keys().await, before, "a refused fork wrote nothing");
    }

    /// Only the holder cuts: a fork of a volume this node does not hold is refused (`SourceNotHeld`, 409), and nothing is written for it: no
    /// child head, no cut. (A snapshot of the volume forks from any node.)
    #[tokio::test]
    async fn a_fork_of_a_volume_this_node_does_not_hold_is_refused_and_writes_nothing() {
        let temp = TempDir::new().unwrap();
        let (holder, store, before) = fork_fault_setup(&temp).await;
        let temp2 = TempDir::new().unwrap();
        let other = create_test_router_on(&temp2, store.clone()).await;
        let refused = other.create_export(fork_child_config(), false, Some("src"), None).await;
        assert!(matches!(refused, Err(RouterError::SourceNotHeld(ref s)) if s == "src"), "{refused:?}");
        assert_eq!(store.keys().await, before, "a refused fork wrote nothing");
        assert!(other.get_export_info("child").await.is_none());
        // The same fork from the snapshot is served by the node that does not hold the volume.
        let cut = src_cut(&holder).await;
        other.create_export(fork_child_config(), false, Some("src"), cut).await.unwrap();
    }

    /// A create that failed before it saved a definition leaves a manifest in its own pool (a blank volume's pool is its name). A purge of
    /// the name finds it: with no definition the pool is unknown, so the one a blank create uses is read, the purge is admitted against that
    /// manifest's token like any other, and the manifest and its snapshots go (`mut_orphan_purge_skips_pool` swept index entries only).
    #[tokio::test]
    async fn a_purge_of_a_name_with_no_definition_removes_the_manifest_a_failed_create_left() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(ForkFaultStore::default());
        let router = create_test_router_on(&temp, store.clone()).await;
        let before = store.keys().await;

        // The create that left it: a blank volume's manifest in its own pool, and no export.json.
        router.create_export(test_export_config("orphan"), false, None, None).await.unwrap();
        router.get_handler("orphan").await.unwrap().write(0, &[0xCC; 4096], false).await.unwrap();
        router.drain_export("orphan").await.unwrap();
        router.detach_export("orphan").await.unwrap();
        assert!(router.head_manifest("orphan", "orphan").await.unwrap());

        // A stale token is refused: the manifest is fenced at a newer one.
        let fenced = {
            let cs = ContentStore::new_for_test(store.clone(), "test/exports/orphan");
            cs.heads().unwrap().attach("orphan", crate::block::fence::compose_token(9, 9)).await.unwrap();
            router.purge_export("orphan", 1, 1).await
        };
        assert!(matches!(fenced, Err(RouterError::Fenced { .. })), "a stale holder cannot purge a manifest it does not hold: {fenced:?}");
        assert!(router.head_manifest("orphan", "orphan").await.unwrap(), "the refused purge deleted nothing");

        router.purge_export("orphan", 9, 9).await.unwrap();
        assert!(!router.head_manifest("orphan", "orphan").await.unwrap(), "the purge found the manifest");
        let left: Vec<String> = store.keys().await.difference(&before).filter(|k| k.contains("/manifests/") || k.contains("/h/")).cloned().collect();
        assert!(left.is_empty(), "manifests left: {left:?}");

        // Idempotent: the purge of a name with nothing at all is a no-op.
        router.purge_export("orphan", 0, 0).await.unwrap();
    }

    /// A bless whose scratch manifest could not be removed is run again: the uuid (so the manifest content) is the image's, the republish is
    /// `AlreadyThere`, and the rerun removes the scratch manifest and succeeds (`mut_bless_uuid_random`: the uuid differs per run).
    #[tokio::test]
    async fn a_bless_run_again_after_a_failed_cleanup_succeeds_and_leaves_no_scratch_manifest() {
        use crate::failloud::{settle, Leak, test_store::DeleteFailing};
        assert_eq!(bless_uuid("sha256:abc"), bless_uuid("sha256:abc"), "the same image, the same uuid");
        assert_ne!(bless_uuid("sha256:abc"), bless_uuid("sha256:def"));
        let fail = Arc::new(DeleteFailing::new("bless-oci-"));
        let cs = ContentStore::new_for_test(Arc::clone(&fail) as Arc<dyn ObjectStore>, "db/exports/pfx");
        let data = VolumeManifest::new(1 << 20, 4096).serialize().unwrap();
        async fn run(cs: &ContentStore, data: &[u8]) -> Result<(), String> {
            cs.put_manifest("bless-oci-img", b"scratch".to_vec(), None).await.ok();
            let outcome = ExportRouter::publish_blessed_base(cs, "img", "bases/img", data.to_vec(), None).await.map_err(|e| e.to_string());
            let cleanup = cs.delete_manifest("db", "bless-oci-img").await.map_err(|e| e.to_string());
            settle(outcome, cleanup, Leak::ScratchManifest, "img")
        }
        assert!(run(&cs, &data).await.is_err(), "the base is published but the scratch manifest stays: the bless fails");
        assert!(cs.head_manifest("bless-oci-img").await.unwrap(), "the scratch manifest is still there");
        fail.heal();
        run(&cs, &data).await.expect("the rerun publishes the same content (AlreadyThere) and removes the scratch manifest");
        assert!(!cs.head_manifest("bless-oci-img").await.unwrap(), "no scratch manifest is left");
    }

    /// The router-level protocol of `ublk_reserve_kernel`, with the register replaced by the `RegisterFault` seam (no kernel device needed): a register
    /// that fails releases its reservation (slots, name, counter); a second add of the name is refused at once; a delete of the name waits for the
    /// commit; a delete or server swap waits for idle (or for a device being torn down) and fails loudly at its deadline; a dropped reservation is released.
    /// Red under `mut_failed_register_keeps_slots`, `mut_delete_ignores_pending`, `mut_wait_never_gives_up`.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    mod ublk_reserve {
        use super::*;
        use std::sync::atomic::Ordering::Relaxed;
        use std::time::Duration;

        async fn router_with_export(temp: &TempDir, name: &str) -> Arc<ExportRouter> {
            let router = Arc::new(create_test_router(temp).await);
            router.create_export(test_export_config(name), false, None, None).await.unwrap();
            router
        }

        async fn until(mut ok: impl FnMut() -> bool) {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while !ok() {
                assert!(tokio::time::Instant::now() < deadline, "condition not reached in 10s");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        async fn pending(router: &ExportRouter) -> usize {
            router.ublk_server.lock().await.pending_count()
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn ublk_reserve_a_failed_register_releases_and_a_delete_waits_for_it() {
            let temp = TempDir::new().unwrap();
            let router = router_with_export(&temp, "a").await;
            let fault = router.ublk_server.lock().await.register_fault();
            fault.mode.store(1, Relaxed);
            let releases = crate::block::ublk::RESERVATION_RELEASES.load(Relaxed);

            let r1 = Arc::clone(&router);
            let add = tokio::spawn(async move { r1.register_device("a", "ublk").await });
            until(|| router.ublk_server.try_lock().map(|u| u.pending_count() == 1).unwrap_or(false)).await;
            assert_eq!(router.ublk_server.lock().await.queues_held(), 1, "the reservation counts its slots at once");

            // A second add of the name is refused at once, not queued behind the first.
            let second = tokio::time::timeout(Duration::from_secs(5), router.register_device("a", "ublk")).await.expect("refused at once");
            assert!(second.unwrap_err().to_string().contains("being registered"), "a second add of a pending name is refused");
            assert!(router.get_device_path("a").await.is_none(), "a pending name has no device path");

            // A delete of the name waits for the register to settle.
            let r2 = Arc::clone(&router);
            let mut del = tokio::spawn(async move { r2.take_ublk_device("a").await.expect("woken before the deadline").is_none() });
            assert!(tokio::time::timeout(Duration::from_millis(200), &mut del).await.is_err(), "a delete passed a pending name");

            fault.gate.add_permits(1);
            let err = add.await.unwrap().unwrap_err();
            assert!(err.to_string().contains("injected register failure"), "the creator gets the register's own error: {err}");
            assert!(tokio::time::timeout(Duration::from_secs(5), del).await.expect("woken by the commit").unwrap(), "nothing left to take");
            assert_eq!(pending(&router).await, 0, "the reservation is gone");
            assert_eq!(router.ublk_server.lock().await.queues_held(), 0, "its slots are back");
            assert!(crate::block::ublk::RESERVATION_RELEASES.load(Relaxed) > releases, "the release is counted");
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn ublk_reserve_a_panicking_register_is_a_failed_register() {
            let temp = TempDir::new().unwrap();
            let router = router_with_export(&temp, "pv").await;
            let fault = router.ublk_server.lock().await.register_fault();
            fault.mode.store(2, Relaxed);
            fault.gate.add_permits(1);
            let err = router.register_device("pv", "ublk").await.unwrap_err();
            assert!(err.to_string().contains("panicked"), "{err}");
            assert_eq!(pending(&router).await, 0, "the reservation is released");
            assert_eq!(router.ublk_server.lock().await.queues_held(), 0);
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn ublk_reserve_the_server_is_swapped_only_when_idle() {
            let temp = TempDir::new().unwrap();
            let router = router_with_export(&temp, "sv").await;
            // Idle: swapped at once.
            drop(router.replace_ublk_server_idle(crate::block::ublk::UblkServer::new()).await.expect("idle swap"));
            let fault = router.ublk_server.lock().await.register_fault();
            fault.mode.store(1, Relaxed);
            let r1 = Arc::clone(&router);
            let add = tokio::spawn(async move { r1.register_device("sv", "ublk").await });
            until(|| router.ublk_server.try_lock().map(|u| u.pending_count() == 1).unwrap_or(false)).await;

            // A swap with a register running waits, and fails loudly at its deadline.
            let err = router
                .replace_ublk_server_within(crate::block::ublk::UblkServer::new(), Duration::from_millis(150))
                .await
                .err()
                .expect("a swap under a running register fails at its deadline");
            assert!(err.to_string().contains("still running"), "{err}");
            assert_eq!(pending(&router).await, 1, "the failed swap left the server and its reservation alone");

            // And proceeds once the register commits.
            let r2 = Arc::clone(&router);
            let mut swap = tokio::spawn(async move { r2.replace_ublk_server_idle(crate::block::ublk::UblkServer::new()).await.map(drop) });
            assert!(tokio::time::timeout(Duration::from_millis(150), &mut swap).await.is_err(), "swapped under a running register");
            fault.gate.add_permits(1);
            add.await.unwrap().unwrap_err();
            tokio::time::timeout(Duration::from_secs(5), swap).await.expect("woken by the commit").unwrap().expect("swap");
        }

        /// A reservation dropped without a settle (the register's future was cancelled) gives its name and slots back: the next operation on the
        /// table reaps it, and a waiting delete is woken.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn ublk_reserve_a_dropped_reservation_releases_its_name() {
            let temp = TempDir::new().unwrap();
            let router = router_with_export(&temp, "d").await;
            let handler = router.get_handler("d").await.unwrap();
            let abandoned = crate::block::ublk::RESERVATIONS_ABANDONED.load(Relaxed);
            let reservation = router.ublk_server.lock().await.reserve_device("d", Arc::clone(&handler), None, &router.ublk_settled).await.unwrap();
            assert_eq!(pending(&router).await, 1);

            let r2 = Arc::clone(&router);
            let del = tokio::spawn(async move { r2.take_ublk_device("d").await.expect("woken before the deadline").is_none() });
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!del.is_finished(), "a delete passed a pending name");

            drop(reservation);
            assert!(tokio::time::timeout(Duration::from_secs(5), del).await.expect("woken by the drop").unwrap(), "nothing left to take");
            assert_eq!(router.ublk_server.lock().await.blockers(), 0, "the name is released");
            assert_eq!(router.ublk_server.lock().await.queues_held(), 0, "its slots are back");
            assert!(crate::block::ublk::RESERVATIONS_ABANDONED.load(Relaxed) > abandoned, "the abandonment is counted");
            let again = router.ublk_server.lock().await.reserve_device("d", handler, None, &router.ublk_settled).await;
            assert!(again.is_ok(), "the name can be reserved again");
        }

        /// A register that does not return (a hung kernel call) fails the add loudly at its deadline and is counted, but its name stays reserved: nothing
        /// can add or take the name under the running register. When the register returns late, its name is released and counted
        /// (`glidefs_ublk_late_register_cleanups_total`). Red under `mut_wait_ignores_deadline` (no deadline) and `mut_release_before_late_register_returns`.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn ublk_reserve_a_late_register_holds_its_name_until_it_returns() {
            let temp = TempDir::new().unwrap();
            let router = router_with_export(&temp, "hv").await;
            let fault = router.ublk_server.lock().await.register_fault();
            fault.mode.store(1, Relaxed); // the gate stays shut: the register hangs
            let handler = router.get_handler("hv").await.unwrap();
            let (expired, late) = (crate::block::ublk::ADD_DEADLINES_EXPIRED.load(Relaxed), crate::block::ublk::LATE_REGISTER_CLEANUPS.load(Relaxed));
            let err = tokio::time::timeout(Duration::from_secs(10), router.register_ublk("hv", Arc::clone(&handler), None, 200))
                .await
                .expect("the add is bounded by its deadline")
                .unwrap_err();
            assert!(err.to_string().contains("did not finish"), "{err}");
            assert!(!err.to_string().contains("late_step answered"), "a running register is held: {err}");
            assert!(crate::block::ublk::ADD_DEADLINES_EXPIRED.load(Relaxed) > expired, "the expiry is counted");
            assert_eq!(pending(&router).await, 1, "the name stays reserved while the register runs");
            assert_eq!(router.ublk_server.lock().await.queues_held(), 1, "and so do its slots");
            let again = router.ublk_server.lock().await.reserve_device("hv", Arc::clone(&handler), None, &router.ublk_settled).await;
            assert!(again.is_err(), "no one else can take the name");

            fault.gate.add_permits(1); // the register returns late (a failure here; a built device is torn down by the same path)
            until(|| crate::block::ublk::LATE_REGISTER_CLEANUPS.load(Relaxed) > late).await;
            assert_eq!(pending(&router).await, 0, "the name is released once the register has returned");
            assert_eq!(router.ublk_server.lock().await.queues_held(), 0, "its slots are back");
            fault.mode.store(0, Relaxed);
            let again = router.ublk_server.lock().await.reserve_device("hv", handler, None, &router.ublk_settled).await;
            assert!(again.is_ok(), "the name can be reserved again");
        }

        /// A delete of a name whose register never settles waits at most its deadline, then fails loudly (no hang), and leaves the reservation.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn ublk_reserve_a_delete_waits_a_bounded_time() {
            let temp = TempDir::new().unwrap();
            let router = router_with_export(&temp, "w").await;
            let fault = router.ublk_server.lock().await.register_fault();
            fault.mode.store(1, Relaxed);
            let r1 = Arc::clone(&router);
            let add = tokio::spawn(async move { r1.register_device("w", "ublk").await });
            until(|| router.ublk_server.try_lock().map(|u| u.pending_count() == 1).unwrap_or(false)).await;

            let err = router.take_ublk_device_flush("w", Duration::from_millis(150)).await.err().expect("a delete under a stuck register gives up");
            assert!(err.to_string().contains("still being created or torn down"), "{err}");
            assert_eq!(pending(&router).await, 1, "the reservation is untouched");
            fault.gate.add_permits(1);
            add.await.unwrap().unwrap_err();
        }

        /// A name whose device is being torn down is not created until the teardown ends: the create is refused, a delete waits, and both go
        /// ahead when `finish_teardown` runs.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn ublk_reserve_a_closing_name_is_not_created_until_its_teardown_ends() {
            let temp = TempDir::new().unwrap();
            let router = router_with_export(&temp, "c").await;
            let handler = router.get_handler("c").await.unwrap();
            router.ublk_server.lock().await.mark_closing("c");

            let refused = router.ublk_server.lock().await.reserve_device("c", Arc::clone(&handler), None, &router.ublk_settled).await;
            assert!(refused.err().expect("refused").to_string().contains("being torn down"));
            let err = router.take_ublk_device_flush("c", Duration::from_millis(150)).await.err().expect("a delete waits, then gives up");
            assert!(err.to_string().contains("still being created or torn down"), "{err}");
            assert_eq!(router.ublk_server.lock().await.blockers(), 1, "a teardown blocks a swap");

            router.ublk_server.lock().await.finish_teardown("c");
            assert!(router.take_ublk_device("c").await.unwrap().is_none(), "nothing left to take");
            let ok = router.ublk_server.lock().await.reserve_device("c", handler, None, &router.ublk_settled).await;
            assert!(ok.is_ok(), "the name is free once the teardown ended");
        }
    }
}
