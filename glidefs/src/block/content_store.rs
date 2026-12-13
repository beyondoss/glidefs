//! Content-addressed S3 storage for packs and manifests.
//!
//! Thin wrapper around `ObjectStore` providing typed PUT/GET for packs
//! (shared across exports) and manifests (per-export).

use crate::circuit_breaker::CircuitBreaker;
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{
    GetOptions, GetRange, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    UpdateVersion,
};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Semaphore;
use tracing::{debug, instrument, warn};

use super::manifest::{
    manifest_s3_key, snapshot_owner_closed_s3_key, snapshot_owner_s3_key, snapshot_owners_prefix,
    snapshot_prefix, snapshot_s3_key, snapshot_tomb_s3_key,
};
use super::pack_ref::PackRef;
use super::volume_manifest::VolumeManifest;
use glidefs_kernels::attempts::{Next, Site, next_try};
use glidefs_kernels::gc_liveness::{
    HeadVerdict, Slot, UploadVerdict, head_verdict, upload_verdict,
};
use glidefs_kernels::marker_release;
use glidefs_kernels::snapshot_put::{PutAction, PutEvent, PutState, put_step};

#[derive(Error, Debug)]
pub enum ContentStoreError {
    #[error("S3 operation failed: {0}")]
    ObjectStore(object_store::Error),

    #[error("S3 precondition failed (ETag mismatch): {0}")]
    PreconditionFailed(object_store::Error),

    #[error("S3 circuit breaker is open (service temporarily unavailable)")]
    CircuitOpen,

    #[error("S3 concurrency semaphore closed")]
    SemaphoreClosed,

    /// A root this head landed has not been covered by the copy epoch and the epoch cannot be moved: nothing is published (`gc_hop::publish_fence`).
    #[error("a landed copy is not covered by the copy epoch and the epoch cannot be moved: {0}")]
    CopyUnfenced(String),

    #[error("purge refused to delete {0}: {1}")]
    PurgeRefused(String, &'static str),

    #[error("object in the store does not decode: {0}")]
    Undecodable(String),

    /// A manifest publish the kernel refused: the object exists and the backend returned no ETag to name the version read
    /// (`manifest_publish::publish_mode`: `Refuse`). Nothing was written.
    #[error(
        "manifest '{0}' exists and the store returned no ETag for it: refusing to replace a version that cannot be named"
    )]
    ManifestUnversioned(String),

    /// The manifest was deleted (a purge) after this writer read it: nothing was written.
    #[error("manifest '{0}' no longer exists: not republishing a deleted volume")]
    ManifestGone(String),

    /// A bless scratch may no longer publish its base: its token passed `SCRATCH_MARKER_TTL_MS` before the PUT (`scratch_marker_expired`), the PUT
    /// did not end within [`SCRATCH_PUBLISH_BUDGET`] (it may still land: the bless is told to run again, and a rerun is idempotent), or its claim on the
    /// name is gone (the collector reaped it, `promote_base::Put::Refused`, or the store refused the `If-Match` PUT). A PUT that outlives the claim is
    /// refused by the store (`If-Match` on the claim), whenever it lands: the checks and the budget bound how long a bless works, not what lands.
    #[error("bless scratch of '{0}' may not publish its base: {1}")]
    ScratchMayNotPublish(String, &'static str),

    /// A bless could not take the name `{0}`: another bless's claim holds it (`promote_base::Claim::Taken`).
    #[error(
        "base name '{0}' is held by another bless's claim (it is reaped once that bless is dead, or `glidefs gc --abandon-bless`)"
    )]
    BaseClaimed(String),

    /// Every attempt to rebase onto the writer's own newer version was refused again (`manifest_publish::Resolution::Rebase`): something
    /// keeps replacing the manifest under this writer's own token. Not a conflict with another holder: the writer retries.
    #[error("manifest '{0}' kept changing under this writer's own token; retry")]
    ManifestRaced(String),

    /// A strictly newer fence token owns the manifest (`manifest_publish::on_conflict`: `Fenced`).
    #[error("manifest fenced by generation {generation} lease {lease_revision}")]
    ManifestFenced {
        generation: u64,
        lease_revision: u64,
    },

    #[error("pack {chunk_idx:04}/{pack_id:016x} is claimed by the collector: retry the flush")]
    PackClaimed { chunk_idx: u32, pack_id: u64 },

    /// The pack was gone at the HEAD after its claims listing, every time it was uploaded (`gc_liveness::head_verdict`): a collector deleted it
    /// each time. Nothing names it; the marker is removed.
    #[error(
        "pack {chunk_idx:04}/{pack_id:016x} was deleted by a collector after each of its uploads: retry the flush"
    )]
    PackMissing { chunk_idx: u32, pack_id: u64 },

    /// A claim already stands under the collector's token (two passes hold one token): nothing was written or deleted at the key.
    #[error(
        "pack {chunk_idx:04}/{pack_id:016x} already has a claim under token {token}: two collector passes hold one token"
    )]
    PackClaimStanding {
        chunk_idx: u32,
        pack_id: u64,
        token: u64,
    },

    #[error("snapshot {0} is already published with other bytes")]
    SnapshotConflict(String),

    /// A conditional PUT of a small JSON object was refused and the key then read absent: a concurrent DELETE won (S3 answers a create-only PUT
    /// with a 409 in that case). Nothing was written and the key was not re-created.
    #[error("{0} was deleted while it was being written: nothing written, not re-created")]
    DeletedDuringPut(String),

    #[error("purge incomplete: {0}")]
    PurgeIncomplete(&'static str),

    /// The metadata store failed a head call (an ambiguous answer, or a refused value): the head is as it was, or the caller reads it again.
    #[error("head store: {0}")]
    HeadStore(String),

    /// The head kernel refused the step (a pack name outside the slot window, a bad life, a stale incarnation).
    #[error("the head kernel refused: {0}")]
    HeadRefused(String),
}

/// What [`ContentStore::create_base`] answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseCreate {
    /// The base is at the name, at this version (`None`: the backend named none).
    Landed(Option<String>),
    /// An object is at the name.
    Refused,
    /// No answer: the PUT may or may not have landed.
    Ambiguous,
}

/// What a writer last read of a manifest object: absent, at an ETag, or present with no ETag. Built only by [`ManifestSeen::read`], through
/// `manifest_publish::seen_of`; [`ContentStore::publish_manifest`] decides its PUT from it (`manifest_publish::publish_mode`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManifestSeen {
    Absent,
    At(String),
    Unversioned,
}

impl ManifestSeen {
    /// What a read of the object returned: `exists`, and its ETag if the backend gave one.
    pub fn read(exists: bool, etag: Option<String>) -> Self {
        match (
            glidefs_kernels::manifest_publish::seen_of(exists, etag.is_some()),
            etag,
        ) {
            (glidefs_kernels::manifest_publish::Seen::Versioned, Some(e)) => Self::At(e),
            (glidefs_kernels::manifest_publish::Seen::Absent, _) => Self::Absent,
            _ => Self::Unversioned,
        }
    }

    pub fn kind(&self) -> glidefs_kernels::manifest_publish::Seen {
        match self {
            Self::Absent => glidefs_kernels::manifest_publish::Seen::Absent,
            Self::At(_) => glidefs_kernels::manifest_publish::Seen::Versioned,
            Self::Unversioned => glidefs_kernels::manifest_publish::Seen::Unversioned,
        }
    }

    /// The ETag held, if any.
    pub fn etag(&self) -> Option<&str> {
        match self {
            Self::At(e) => Some(e),
            _ => None,
        }
    }
}

/// How many pack ids one upload tries before it gives up (a claim retires a key; a fresh id is the same bytes under another name).
const MAX_PACK_ID_ATTEMPTS: u32 = 8;

/// How long a bless scratch's publish PUT may run: half of `REAP_MARGIN_MS`. The check that lets the PUT start (`scratch_may_publish`) passes only
/// while the token is under `SCRATCH_MARKER_TTL_MS`; the budget keeps the bless from waiting on a PUT past the margin and reports it loudly. It does
/// not cancel the request: a dropped future leaves the PUT in flight, and one that lands after the collector reaped the scratch's claim is refused by
/// the store (`If-Match` on the claim, `promote_base::bless_put`), so what the PUT names is never a deleted pack.
const SCRATCH_PUBLISH_BUDGET: std::time::Duration =
    std::time::Duration::from_millis(glidefs_kernels::gc_liveness::REAP_MARGIN_MS / 2);

/// A base's content for comparison: its fence stamp (generation and lease, which a bless takes) is not content.
fn base_content(bytes: &[u8]) -> Vec<u8> {
    match VolumeManifest::deserialize(bytes) {
        Ok(mut vm) => {
            vm.generation = 0;
            vm.lease_revision = 0;
            vm.serialize().unwrap_or_else(|_| bytes.to_vec())
        }
        Err(_) => bytes.to_vec(),
    }
}

/// What a name holds, as `promote_base::Slot`: a claim (`base_trailer::claim_token`), or a base, `same` as `ours` by `bless_verdict`.
fn slot_of(
    read: &Option<(Vec<u8>, Option<String>)>,
    ours: &[u8],
) -> glidefs_kernels::promote_base::Slot {
    use glidefs_kernels::promote_base::{Promote, Slot, bless_verdict};
    match read {
        None => Slot::Free,
        Some((bytes, _)) => match super::base_trailer::claim_token(bytes) {
            Some(token) => Slot::Claimed(token),
            None => Slot::Base {
                same: bless_verdict(Some(&base_content(bytes)), &base_content(ours))
                    == Promote::AlreadyThere,
            },
        },
    }
}

/// A scratch's claim on its name is gone: counted (`bless_expired`), and the bless fails visibly.
fn claim_gone(name: &str, why: &'static str) -> ContentStoreError {
    crate::failloud::record(crate::failloud::Leak::BlessExpired, name, &why);
    ContentStoreError::ScratchMayNotPublish(name.to_string(), why)
}

/// The kernel's `scratch_marker_expired` for a bless scratch's token at `now_ms`, as the error a publish returns (counted: `failloud` `bless_expired`).
fn scratch_may_publish(name: &str, token: u64, now_ms: u64) -> Result<(), ContentStoreError> {
    if !glidefs_kernels::gc_liveness::scratch_marker_expired(token, now_ms) {
        return Ok(());
    }
    let why = "its token outlived the scratch TTL: the collector may have reclaimed its markers; run it again";
    crate::failloud::record(crate::failloud::Leak::BlessExpired, name, &why);
    Err(ContentStoreError::ScratchMayNotPublish(
        name.to_string(),
        why,
    ))
}

/// The id an upload uses on its `attempt`-th try: the content id itself first, then fresh ones.
pub fn fresh_pack_id(pack_id: super::pack::PackId, attempt: u32) -> super::pack::PackId {
    pack_id.wrapping_add(u64::from(attempt).wrapping_mul(0x9E37_79B9_7F4A_7C15))
}

/// The outcome of a bulk delete, per key: `gone` the store confirmed (a 404 counts), `failed` it did not (still in the store as far as the
/// caller knows); `errors` are the store's errors, which a whole-request failure cannot tie to one key.
#[derive(Debug, Default)]
pub struct BulkDelete {
    pub gone: Vec<(u32, super::pack::PackId)>,
    pub failed: Vec<(u32, super::pack::PackId)>,
    /// Keys no request was sent for (the circuit breaker is open): nothing of theirs is in flight.
    pub unsent: Vec<(u32, super::pack::PackId)>,
    pub errors: Vec<String>,
}

impl BulkDelete {
    fn not_sent(keys: &[(u32, super::pack::PackId)], why: &str) -> Self {
        tracing::error!(keys = keys.len(), why, "a bulk delete was not sent");
        Self {
            unsent: keys.to_vec(),
            errors: vec![why.to_string()],
            ..Self::default()
        }
    }
}

/// How a collector's claim PUT ended.
pub enum ClaimEnd {
    /// The claim is the collector's.
    Held,
    /// "Already exists" and not ours (another pass's body, or a body that could not be read): refused, counted and logged at error by the
    /// caller; the key is left as it is.
    Standing,
    /// The PUT failed: the claim may have landed.
    Failed(object_store::Error),
}

/// Put the claim `path` with `token` as its body, create-if-absent. The store's client re-sends a PUT whose response was a 5xx, so a claim
/// that landed can come back as "already exists": the body is read, and one that is this token's is the pass's own claim
/// (`object_owner::claim_fate`: `StandingOurs` is held); another token's is a collision, and an unreadable body is refused: the key is never
/// deleted unless the PUT itself failed. `mode` is `PutMode::Create` (the mutations pass `Overwrite`).
pub async fn put_claim(
    store: &Arc<dyn ObjectStore>,
    path: &ObjectPath,
    token: u64,
    mode: PutMode,
) -> ClaimEnd {
    use glidefs_kernels::object_owner::{ClaimFate, ClaimPut, claim_fate};
    // Create-if-absent is the one production mode; `Overwrite` is the mutation's.
    let opts = match mode {
        PutMode::Create => PutOptions::from(PutMode::Create),
        other => PutOptions::from(other),
    };
    let mut failed = None;
    let put = match store
        .put_opts(path, PutPayload::from(token.to_string()), opts)
        .await
    {
        Ok(_) => ClaimPut::Created,
        Err(object_store::Error::AlreadyExists { .. }) => match store.get(path).await {
            Ok(r) => match r.bytes().await {
                Ok(b) if b.as_ref() == token.to_string().as_bytes() => ClaimPut::StandingOurs,
                Ok(_) => ClaimPut::StandingOther,
                Err(e) => {
                    tracing::error!(key = %path, error = %e, "a claim already stands and its body could not be read: refused");
                    ClaimPut::StandingUnread
                }
            },
            Err(e) => {
                tracing::error!(key = %path, error = %e, "a claim already stands and could not be read: refused");
                ClaimPut::StandingUnread
            }
        },
        Err(e) => {
            failed = Some(e);
            ClaimPut::Failed
        }
    };
    match (claim_fate(put), failed) {
        (ClaimFate::Hold, _) => ClaimEnd::Held,
        (ClaimFate::Refuse, _) => ClaimEnd::Standing,
        (ClaimFate::TakeBack, Some(e)) => ClaimEnd::Failed(e),
        (ClaimFate::TakeBack, None) => ClaimEnd::Failed(object_store::Error::Generic {
            store: "put_claim",
            source: "a standing claim was judged taken back".into(),
        }),
    }
}

/// Who a pack upload is for: the volume (or base, or layer pool) whose manifest will name it, under the fence token it holds. Its marker
/// (`{pack}.pack.{volume}@{gen}.{lease}.mk`) stands from before the upload until that manifest is published.
#[derive(Clone, Debug)]
pub struct PublishOwner {
    pub volume: String,
    pub generation: u64,
    pub lease: u64,
}

impl PublishOwner {
    pub fn new(volume: &str, generation: u64, lease: u64) -> Self {
        Self {
            volume: volume.to_string(),
            generation,
            lease,
        }
    }

    /// The marker's owner segment: the volume name in hex (one safe path segment whatever the name holds), `@`, the fence token.
    pub fn token(&self) -> String {
        let hex: String = self.volume.bytes().map(|b| format!("{b:02x}")).collect();
        format!("{hex}@{:x}.{:x}", self.generation, self.lease)
    }
}

/// The `(chunk, pack)` pairs a manifest about to be published names (the markers its publish releases). A manifest this store cannot decode
/// is never published: an empty set would release no marker and the bytes would be one a reader refuses.
fn named_packs(data: &[u8]) -> Result<Vec<(u32, PackRef)>, ContentStoreError> {
    VolumeManifest::deserialize(data)
        .map(|vm| vm.all_pack_ids())
        .map_err(|e| ContentStoreError::Undecodable(e.to_string()))
}

/// Markers of uploads whose manifest is not yet published; taken before the manifest is serialized, removed once it is in the store.
#[derive(Debug)]
pub struct PublishTicket {
    keys: Vec<(ObjectPath, u32, u64)>,
    home: Arc<parking_lot::Mutex<Vec<(ObjectPath, u32, u64)>>>,
}

impl PublishTicket {
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

impl Drop for PublishTicket {
    /// A ticket dropped without `end_publish` (the publish failed or returned early) gives its markers back.
    fn drop(&mut self) {
        if !self.keys.is_empty() {
            self.home.lock().append(&mut self.keys);
        }
    }
}

/// An object the store returned from a GET, or acknowledged on a PUT, and nothing else: its field is private to this module and only
/// [`ContentStore::get_manifest_object`], [`ContentStore::get_snapshot_object`], [`ContentStore::put_snapshot`]'s [`PutAcked`] and
/// [`get_json_object`] build one. A fork reads its index entry and its manifest only as `StoreObject`s ([`fork_entry`], [`fork_manifest`]),
/// and the base cache holds only `StoreObject`s, so a fork on any node reads nothing a node holds alone (compile-fail:
/// `glidefs/tests/ui/*.rs`, run by `tests/store_object.rs`).
///
/// Code outside this module cannot build one (the field is private, E0451):
///
/// ```compile_fail,E0451
/// use glidefs::block::content_store::StoreObject;
/// let _ = StoreObject { inner: 1u8 };
/// ```
#[derive(Clone, Debug)]
pub struct StoreObject<T> {
    inner: T,
    /// The ETag of the object as the store returned it (`None`: the store gave none, or the object was built from an index entry).
    version: Option<String>,
}

impl<T> StoreObject<T> {
    /// An object as a store returned it: `version` is its ETag.
    pub fn new(inner: T, version: Option<String>) -> Self {
        Self { inner, version }
    }

    pub fn get(&self) -> &T {
        &self.inner
    }

    /// The ETag the store returned with the object: what a fork compares its source against after it PUTs the child.
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }
}

/// What a HEAD of a manifest object returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreHead {
    Absent,
    NoEtag,
    Etag(String),
}

/// The store's answer to a conditional GET ([`ContentStore::get_if_none_match`]).
#[derive(Debug)]
pub enum Conditional {
    /// 304: the object still has the ETag the GET named.
    NotModified,
    /// 200: the body and the ETag it carries (`None`: the backend names no version).
    Body(Vec<u8>, Option<String>),
    Absent,
}

/// A snapshot manifest PUT the store acknowledged: its ETag and the manifest as the store now holds it.
pub struct PutAcked {
    pub etag: Option<String>,
    /// `None` only if the bytes just acknowledged do not decode (a manifest the store holds and a fork could not use).
    pub manifest: Option<StoreObject<Arc<VolumeManifest>>>,
}

/// What a fork copied its child manifest from.
#[derive(Clone, Copy, Debug)]
pub enum ForkSource<'a> {
    /// A base's manifest object (`manifests/bases/{n}`).
    Manifest(&'a str),
    /// A volume's head (`h/{h}/{vol}`): its version is the head's ETag.
    Head(&'a str),
    /// A snapshot: the volume, its incarnation, the sequence.
    Snapshot(&'a str, u128, u64),
}

pub use glidefs_kernels::copy_verdict::{SourceHead, fork_source_read, object_source_read};

/// The recheck of a fork of a manifest object (a base or a tag, no head governs it): `copy_verdict::copy_verdict` over [`object_source_read`].
pub fn fork_source_verdict(
    read_version: Option<&str>,
    now: &Option<Option<String>>,
) -> glidefs_kernels::copy_verdict::Verdict {
    use glidefs_kernels::copy_verdict::{Phase, Via, copy_verdict};
    copy_verdict(
        Via::Snapshot,
        Phase::Recheck,
        object_source_read(read_version, now),
    )
}

/// The fork's intake of a snapshot's index entry: only an entry the store returned.
pub fn fork_entry<T>(obj: StoreObject<T>) -> T {
    obj.inner
}

/// The fork's intake of a source manifest: only a manifest the store returned or acknowledged.
pub fn fork_manifest(obj: StoreObject<Arc<VolumeManifest>>) -> VolumeManifest {
    Arc::try_unwrap(obj.inner).unwrap_or_else(|shared| VolumeManifest::clone(&shared))
}

/// PUT a small JSON object of the store (an export definition, an image or snapshot index entry) create-or-If-Match: HEAD the key, then
/// `manifest_publish::publish_mode` picks create-only (absent), `If-Match` (at an ETag) or a refusal (no ETag to name). A writer that raced
/// this one makes the PUT fail with [`ContentStoreError::PreconditionFailed`]; nothing it wrote is replaced unread. A refusal whose re-read
/// finds exactly the bytes sent is the caller's own landed write (the client re-sent after a 5xx): `Ok`; a refusal over a key that reads absent is a
/// concurrent delete ([`ContentStoreError::DeletedDuringPut`]); a 5xx that may have landed is read back too (`manifest_publish::json_fate`).
pub async fn put_json_guarded(
    store: &dyn ObjectStore,
    path: &ObjectPath,
    json: Vec<u8>,
) -> Result<(), ContentStoreError> {
    use glidefs_kernels::manifest_publish::{
        JsonFate, Mode, PutErr, json_fate, publish_mode, reread_after,
    };
    let seen = match store.head(path).await {
        Ok(meta) => ManifestSeen::read(true, meta.e_tag),
        Err(object_store::Error::NotFound { .. }) => ManifestSeen::Absent,
        Err(e) => return Err(e.into()),
    };
    let opts = match publish_mode(seen.kind()) {
        Mode::Refuse => return Err(ContentStoreError::ManifestUnversioned(path.to_string())),
        Mode::CreateOnly => PutOptions::from(PutMode::Create),
        Mode::Conditional => PutOptions::from(PutMode::Update(UpdateVersion {
            e_tag: seen.etag().map(str::to_string),
            version: None,
        })),
        Mode::Overwrite => PutOptions::default(),
    };
    let json = bytes::Bytes::from(json);
    let e = match store
        .put_opts(path, PutPayload::from(json.clone()), opts)
        .await
    {
        Ok(_) => return Ok(()),
        Err(e) => e,
    };
    // The client re-sends a PUT after a 5xx; when the first attempt had landed the re-send meets its own write (`AlreadyExists` for a
    // create-only PUT, `Precondition` for an If-Match one), and a 5xx that outlasts the retries may have landed too. The kernel decides
    // which errors are read back (`reread_after`) and, from the key's bytes, what the failure means (`json_fate`).
    let kind = match &e {
        object_store::Error::Precondition { .. } | object_store::Error::AlreadyExists { .. } => {
            PutErr::Refused
        }
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. }
        | object_store::Error::NotSupported { .. }
        | object_store::Error::InvalidPath { .. } => PutErr::Definite,
        _ => PutErr::Ambiguous,
    };
    let stored = if reread_after(kind) {
        match store.get(path).await {
            Ok(got) => Some(got.bytes().await?),
            Err(object_store::Error::NotFound { .. }) => None,
            // The key cannot be read: whether the PUT landed is unknown, so the original failure stands (and says so).
            Err(reread) => {
                tracing::warn!(path = %path, error = %e, %reread, "JSON PUT failed and the re-read failed: whether it landed is unknown");
                return Err(e.into());
            }
        }
    } else {
        None
    };
    match json_fate(kind, stored.as_deref(), &json) {
        JsonFate::Done => {
            tracing::warn!(path = %path, error = %e, "JSON PUT was refused or errored but landed; adopted");
            Ok(())
        }
        JsonFate::Conflict => Err(e.into()),
        // S3 answers a create-only PUT with a 409 when a concurrent DELETE succeeded first, and a refused key that reads absent was deleted
        // after the refusal: nothing is written and the key is not re-created (a purge's delete is not undone by a late save).
        JsonFate::Deleted => Err(ContentStoreError::DeletedDuringPut(path.to_string())),
        JsonFate::Failed => Err(e.into()),
    }
}

/// PUT a small JSON object of the store that the caller read as absent: create-only, no HEAD first (`publish_mode(Absent)` is create-only, the
/// mode [`put_json_guarded`] takes for an absent key). A writer that created the key since makes the PUT fail with
/// [`ContentStoreError::PreconditionFailed`] and nothing is replaced: the caller decides again with a read.
pub async fn put_json_create(
    store: &dyn ObjectStore,
    path: &ObjectPath,
    json: Vec<u8>,
) -> Result<(), ContentStoreError> {
    use glidefs_kernels::manifest_publish::{Mode, publish_mode};
    let opts = match publish_mode(ManifestSeen::Absent.kind()) {
        Mode::CreateOnly => PutOptions::from(PutMode::Create),
        Mode::Conditional | Mode::Refuse | Mode::Overwrite => {
            return Err(ContentStoreError::ManifestUnversioned(path.to_string()));
        }
    };
    store.put_opts(path, PutPayload::from(json), opts).await?;
    Ok(())
}

/// GET a JSON object of the store (the snapshot index entry).
pub async fn get_json_object<T: serde::de::DeserializeOwned>(
    store: &dyn ObjectStore,
    path: &ObjectPath,
) -> Result<Option<StoreObject<T>>, ContentStoreError> {
    match store.get(path).await {
        Ok(result) => {
            let data = result.bytes().await?;
            let v = serde_json::from_slice(&data)
                .map_err(|e| ContentStoreError::Undecodable(e.to_string()))?;
            Ok(Some(StoreObject {
                inner: v,
                version: None,
            }))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

impl ContentStoreError {
    /// How a refused manifest publish failed (`manifest_publish::Failure`), or `None` for any other error (a transient store error: retry). The
    /// one mapping the ending (`ending_of`) and the fence latch (`latches_fence`) both read.
    pub fn publish_failure(&self) -> Option<glidefs_kernels::manifest_publish::Failure> {
        use glidefs_kernels::manifest_publish::Failure;
        match self {
            ContentStoreError::ManifestFenced { .. } => Some(Failure::Fenced),
            // A refused conditional PUT over a key that then read absent: a concurrent delete won (`put_json_guarded`). Retrying would re-create
            // what a purge removed, so it ends the writer as a purged manifest does, never as a transient error.
            ContentStoreError::ManifestGone(_) | ContentStoreError::DeletedDuringPut(_) => {
                Some(Failure::Gone)
            }
            ContentStoreError::PreconditionFailed(_) => Some(Failure::Conflict),
            ContentStoreError::ManifestUnversioned(_) => Some(Failure::Unversioned),
            ContentStoreError::ManifestRaced(_) => Some(Failure::Raced),
            _ => None,
        }
    }
}

/// A head register refusal as the manifest publish's failure (`manifest_publish::Failure`), the one taxonomy the flush ending and the fence latch
/// read: a newer holder or a lost slot is a conflict the writer cannot commit through, a purged head is gone, a lost rebase race is `Raced`.
impl From<crate::head::Error> for ContentStoreError {
    fn from(e: crate::head::Error) -> Self {
        use crate::head::Error as H;
        match e {
            H::Fenced { stored } => Self::ManifestFenced {
                generation: (stored >> 64) as u64,
                lease_revision: stored as u64,
            },
            H::HaltConflict | H::Refused(crate::head::Refusal::Fenced) => Self::ManifestFenced {
                generation: 0,
                lease_revision: 0,
            },
            H::Gone | H::NotFound => Self::ManifestGone("head".to_string()),
            H::Raced => Self::ManifestRaced("head".to_string()),
            H::LivePeer | H::Exists => {
                Self::PreconditionFailed(object_store::Error::Precondition {
                    path: "head".to_string(),
                    source: e.to_string().into(),
                })
            }
            H::Store(f) => Self::HeadStore(f.to_string()),
            H::Corrupt { key, why } => Self::Undecodable(format!("head {key}: {why}")),
            // `HeadHandle::commit` is the only call that returns it, and `WriteCache::commit_head` takes it before this conversion.
            H::SlotLost(_) => Self::HeadRefused(
                "a slot-lost commit reached a caller that does not restage".to_string(),
            ),
            H::Refused(r) => Self::HeadRefused(format!("{r:?}")),
        }
    }
}

impl From<object_store::Error> for ContentStoreError {
    fn from(e: object_store::Error) -> Self {
        match e {
            e @ (object_store::Error::Precondition { .. }
            | object_store::Error::AlreadyExists { .. }) => Self::PreconditionFailed(e),
            e => Self::ObjectStore(e),
        }
    }
}

/// Returns true for errors that indicate S3 connectivity failure (network,
/// timeout, 5xx). NotFound, Precondition, etc. are valid S3 responses and
/// prove the backend is reachable — everything else is assumed to be a
/// connectivity problem.
fn is_connectivity_error(e: &object_store::Error) -> bool {
    !matches!(
        e,
        object_store::Error::NotFound { .. }
            | object_store::Error::AlreadyExists { .. }
            | object_store::Error::Precondition { .. }
            | object_store::Error::NotModified { .. }
            | object_store::Error::NotSupported { .. }
    )
}

/// Markers of failed uploads whose delete the store has not confirmed, over every `ContentStore` of the process: each pins its pack until a
/// publish deletes it (`object_owner::marker_fate`). Exported as the gauge `glidefs_owed_markers`; a value that stays above zero is a store
/// that will not delete.
static OWED_MARKERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The process's owed markers (`glidefs_owed_markers`).
pub fn owed_markers() -> u64 {
    OWED_MARKERS.load(std::sync::atomic::Ordering::Relaxed)
}

pub struct ContentStore {
    object_store: Arc<dyn ObjectStore>,
    base_path: String,
    circuit_breaker: Option<Arc<CircuitBreaker>>,
    /// Global S3 upload concurrency limit shared across all exports (background flush).
    upload_semaphore: Option<Arc<Semaphore>>,
    /// Global S3 download concurrency limit shared across all exports (read path).
    download_semaphore: Option<Arc<Semaphore>>,
    /// Markers of this store's uploads not yet released by a published manifest.
    pending_markers: Arc<parking_lot::Mutex<Vec<(ObjectPath, u32, u64)>>>,
    /// Keys whose PUT errored (so it may have landed) and whose take-back DELETE failed too: still owed a delete (a collector claim; a failed upload's
    /// marker is `stranded_markers`). Retried before every claim PUT and every `end_publish`.
    owed_takebacks: Arc<parking_lot::Mutex<Vec<ObjectPath>>>,
    /// Markers of uploads that failed whose delete failed too: a writer that cannot remove its marker keeps it here and deletes it again at
    /// the next publish (`object_owner::marker_fate`), so a marker never outlives its failed upload by more than the store's outage.
    stranded_markers: Arc<parking_lot::Mutex<Vec<ObjectPath>>>,
    /// The store's conditional DELETE (S3's `If-Match` DELETE): the pool's head register (`heads`) and a base claim (`drop_base_claim`) need it. Every
    /// constructor passes one: a store without it is refused where it is built, not at its first use.
    cond_delete: Arc<dyn crate::metastore::CondDelete>,
    /// The pool's view of the daemon's metadata store (`heads`): the one store opened at startup (S3 Standard or DynamoDB), scoped to this pool.
    /// Production sets it with `with_metastore`; a store without one cannot make a head register (`NoMetastore`). Tests get an object-store
    /// stand-in under the pool prefix.
    meta: Option<Arc<dyn crate::metastore::MetaStore>>,
    /// This head owes the copy epoch a bump (`gc_hop::unfenced_after_cut`, `unfenced_on_open`): a root it landed may not be covered. Its next
    /// manifest publish moves the epoch first, and publishes nothing if it cannot, so the head cannot drop a pack that root names.
    unfenced: Arc<std::sync::atomic::AtomicBool>,
    /// The base names this store's bless holds a claim on (`claim_base`), with its scratch token: dropped by `end_scratch` before the markers go.
    scratch_claims: Arc<parking_lot::Mutex<Vec<(String, u64)>>>,
}

/// Take-back DELETEs that failed (process-wide, `glidefs_take_back_failed_total`): each one left a key owed, never dropped.
static TAKE_BACKS_FAILED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Writers fenced because a `SlotLost` stored manifest could not be read (process-wide, `glidefs_slot_lost_unreadable_total`).
static SLOT_LOST_UNREADABLE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Count one unreadable slot-lost manifest.
pub(crate) fn count_slot_lost_unreadable() {
    SLOT_LOST_UNREADABLE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// Total unreadable slot-lost manifests since start.
pub fn slot_lost_unreadable() -> u64 {
    SLOT_LOST_UNREADABLE.load(std::sync::atomic::Ordering::Relaxed)
}

/// A refused cut's snapshot whose tomb could not be written (`cut_plan::Fail::TombOwed`): counted, never silent.
static TOMBS_OWED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn note_tombs_owed() {
    TOMBS_OWED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

pub fn tombs_owed() -> u64 {
    TOMBS_OWED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Total failed take-back DELETEs since start.
pub fn take_backs_failed() -> u64 {
    TAKE_BACKS_FAILED.load(std::sync::atomic::Ordering::Relaxed)
}

/// The refusal a conditional manifest PUT got, from the store's HTTP status. `object_store` reports a 412 as `Precondition`, and on a create-only
/// PUT re-wraps that 412 (or a 304) as `AlreadyExists` with the `Precondition` / `NotModified` as its source (`aws/mod.rs`, `PutMode::Create`):
/// both are `KeyExisted`. An `AlreadyExists` whose source is anything else is the 409 (`client/retry.rs`: `StatusCode::CONFLICT`).
fn refusal_of(e: &object_store::Error) -> glidefs_kernels::manifest_publish::Refusal {
    use glidefs_kernels::manifest_publish::Refusal;
    match e {
        object_store::Error::Precondition { .. } => Refusal::KeyExisted,
        object_store::Error::AlreadyExists { source, .. }
            if matches!(
                source.downcast_ref::<object_store::Error>(),
                Some(
                    object_store::Error::Precondition { .. }
                        | object_store::Error::NotModified { .. }
                )
            ) =>
        {
            Refusal::KeyExisted
        }
        _ => Refusal::CreateConflict,
    }
}

/// Publishes abandoned because the manifest key was deleted under them (a purge or fork rollback), by refusal: index 0 = 412, 1 = 409
/// (`glidefs_manifest_publish_abandoned_total{cause}`).
static PUBLISH_DELETE_RACE: [std::sync::atomic::AtomicU64; 2] = [
    std::sync::atomic::AtomicU64::new(0),
    std::sync::atomic::AtomicU64::new(0),
];
/// Publishes that lost every rebase attempt (`glidefs_manifest_publish_raced_total`): terminal (`Failure::Raced` is `Halt`).
static MANIFEST_RACED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Total abandoned publishes since start: `(412, 409)`.
pub fn publish_delete_race() -> (u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (
        PUBLISH_DELETE_RACE[0].load(Relaxed),
        PUBLISH_DELETE_RACE[1].load(Relaxed),
    )
}

/// Total rebase-exhausted publishes since start.
pub fn manifest_raced() -> u64 {
    MANIFEST_RACED.load(std::sync::atomic::Ordering::Relaxed)
}

/// A name under `manifests/` that is a sidecar of a manifest (boot set, boot-set metadata, run spec, legacy hot set), not a manifest. The one
/// filter every lister of manifests uses, the collector's scan included (`glidefs_kernels::manifest_names`).
pub fn is_manifest_sidecar(relative: &str) -> bool {
    glidefs_kernels::manifest_names::manifest_sidecar(relative.as_bytes())
}

/// The stand-in conditional DELETE over `object_store` that tests pass to [`ContentStore::new`].
#[cfg(any(test, feature = "test-utils"))]
pub fn test_cond_delete(
    object_store: &Arc<dyn ObjectStore>,
) -> Arc<dyn crate::metastore::CondDelete> {
    Arc::new(crate::metastore::StoreCondDelete(Arc::clone(object_store)))
}

impl ContentStore {
    /// A store over `object_store` at `base_path`. `cond_delete` is the store's own conditional DELETE (`parse_object_store::s3_conditional_delete`):
    /// the daemon, the collector and every CLI pass S3's, a test passes [`test_cond_delete`]. There is one constructor and no default.
    pub fn new(
        object_store: Arc<dyn ObjectStore>,
        base_path: &str,
        cond_delete: Arc<dyn crate::metastore::CondDelete>,
    ) -> Self {
        Self {
            object_store: Arc::clone(&object_store),
            base_path: base_path.trim_end_matches('/').to_string(),
            circuit_breaker: None,
            upload_semaphore: None,
            download_semaphore: None,
            pending_markers: Arc::new(parking_lot::Mutex::new(Vec::new())),
            owed_takebacks: Arc::new(parking_lot::Mutex::new(Vec::new())),
            stranded_markers: Arc::new(parking_lot::Mutex::new(Vec::new())),
            cond_delete,
            #[cfg(any(test, feature = "test-utils"))]
            meta: Some(Arc::new(crate::metastore::objects::ObjectMetaStore::new(
                Arc::clone(&object_store),
                Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&object_store))),
                ObjectPath::from(base_path.trim_end_matches('/')),
            ))),
            #[cfg(not(any(test, feature = "test-utils")))]
            meta: None,
            unfenced: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            scratch_claims: Arc::new(parking_lot::Mutex::new(Vec::new())),
        }
    }

    /// [`ContentStore::new`] with the test stand-in conditional DELETE (HEAD, compare, DELETE: not atomic, which is why only tests build it).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new_for_test(object_store: Arc<dyn ObjectStore>, base_path: &str) -> Self {
        let cd = test_cond_delete(&object_store);
        Self::new(object_store, base_path, cd)
    }

    /// The daemon's metadata store, which this pool's heads live in (`ExportRouter::with_metastore`). The pool's keys sit under its scope: the
    /// path below `{db}` (`exports/{pool}`), so pools sharing one store never share a key. The scope deliberately omits `db_path`: pool (volume)
    /// names are globally unique, and a volume's head must be found from any node (cross-node wake), whatever `db_path` that node runs under.
    /// `None` keeps what the store has (the test stand-in).
    pub fn with_metastore(mut self, store: Option<Arc<dyn crate::metastore::MetaStore>>) -> Self {
        if let Some(store) = store {
            let base = self.base_path.trim_matches('/');
            let scope = match base.rsplit_once("/exports/") {
                Some((_, pool)) => format!("exports/{pool}"),
                None => base.to_string(),
            };
            self.meta = Some(Arc::new(crate::metastore::Scoped::new(store, &scope)));
        }
        self
    }

    /// The pool's view of the daemon's metadata store (`None`: a test stand-in with none).
    pub fn meta(&self) -> Option<&Arc<dyn crate::metastore::MetaStore>> {
        self.meta.as_ref()
    }

    /// The head register of this pool: `h/{h}/{vol}` in the daemon's metadata store (DESIGN-v5.1 s1, s10). One path for every backend: a store
    /// built without a metadata store has no register, and says so (never an object-store default).
    pub fn heads(&self) -> Result<crate::head::HeadRegister, ContentStoreError> {
        // Mutation `mut_heads_in_object_store`: the head register ignores the metadata store and writes S3 (the object store), as before the wiring.
        #[cfg(feature = "mut_heads_in_object_store")]
        {
            let cd = Arc::new(crate::metastore::StoreCondDelete(Arc::clone(
                &self.object_store,
            )));
            let meta = crate::metastore::objects::ObjectMetaStore::new(
                Arc::clone(&self.object_store),
                cd,
                ObjectPath::from(self.base_path.as_str()),
            );
            return Ok(crate::head::HeadRegister::new(Arc::new(meta)));
        }
        #[cfg(not(feature = "mut_heads_in_object_store"))]
        {
            let meta = self.meta.clone().ok_or(ContentStoreError::PurgeIncomplete(
                "no metadata store: the head register lives in the daemon's [metastore]",
            ))?;
            Ok(crate::head::HeadRegister::new(meta))
        }
    }

    /// Attach an existing head at `held`. The process that held it may have died between landing a cut and moving the copy epoch, so the
    /// store is opened on an existing head (`opened_on_head`) by the same call: no attach path can forget it.
    pub async fn attach_head(
        &self,
        name: &str,
        held: u128,
    ) -> Result<crate::head::HeadHandle, crate::head::Error> {
        self.attach_head_as(name, held, None).await
    }

    /// [`Self::attach_head`] as `who` (an API attach, T4.14 r17): the head is written when the token rose or its holder is not `who`.
    pub async fn attach_head_as(
        &self,
        name: &str,
        held: u128,
        who: Option<crate::head::Holder>,
    ) -> Result<crate::head::HeadHandle, crate::head::Error> {
        let handle = self
            .heads()
            .map_err(|e| {
                crate::head::Error::Store(crate::metastore::Failure::Refused(e.to_string()))
            })?
            .attach_on(name, held, None, who)
            .await?;
        self.opened_on_head(true);
        Ok(handle)
    }

    /// Attach a shared circuit breaker for S3 calls.
    pub fn with_circuit_breaker(mut self, cb: Arc<CircuitBreaker>) -> Self {
        self.circuit_breaker = Some(cb);
        self
    }

    /// Attach a shared semaphore to limit concurrent S3 uploads across all exports.
    pub fn with_upload_semaphore(mut self, sem: Arc<Semaphore>) -> Self {
        self.upload_semaphore = Some(sem);
        self
    }

    /// Attach a shared semaphore to limit concurrent S3 downloads across all exports.
    pub fn with_download_semaphore(mut self, sem: Arc<Semaphore>) -> Self {
        self.download_semaphore = Some(sem);
        self
    }

    /// Check circuit breaker before an S3 call.
    #[inline]
    fn check_circuit(&self) -> Result<(), ContentStoreError> {
        if let Some(cb) = &self.circuit_breaker {
            cb.allow().map_err(|_| ContentStoreError::CircuitOpen)?;
        }
        Ok(())
    }

    /// Record the outcome of an S3 call to the circuit breaker.
    #[inline]
    fn record_s3_result<T>(&self, result: &Result<T, object_store::Error>) {
        if let Some(cb) = &self.circuit_breaker {
            match result {
                Ok(_) => cb.record_success(),
                Err(e) if is_connectivity_error(e) => cb.record_failure(),
                Err(_) => cb.record_success(), // NotFound/Precondition = S3 is reachable
            }
        }
    }

    /// Record an S3 error from a streaming list operation to the circuit breaker.
    #[inline]
    fn record_s3_list_error(&self, error: &object_store::Error) {
        if let Some(cb) = &self.circuit_breaker {
            if is_connectivity_error(error) {
                cb.record_failure();
            } else {
                cb.record_success();
            }
        }
    }

    /// Publish a manifest: replace the version of the object `seen` names, and no other. `seen` is what the writer last read of it (or wrote:
    /// the ETag a previous publish returned). `manifest_publish::publish_mode` picks the PUT: create-only for an absent object, `If-Match` for
    /// a versioned one, a refusal ([`ContentStoreError::ManifestUnversioned`]) for an object the backend gave no ETag. When the store refuses
    /// the PUT, `manifest_publish::on_conflict` decides from a re-read: the store holds the bytes just sent (the PUT landed and its response was
    /// lost) -> the publish is done and the store's ETag is adopted; a strictly newer token owns it -> [`ContentStoreError::ManifestFenced`];
    /// the object is gone -> [`ContentStoreError::ManifestGone`]; a different version under the writer's own token (its earlier PUT landed, the
    /// response was lost, and these bytes are newer) -> rebase: take the store's ETag and PUT again; any other version ->
    /// [`ContentStoreError::PreconditionFailed`], nothing replaced. `held_token` is the writer's composite fence token (0: unfenced). Returns what the writer now holds.
    #[instrument(skip(self, data, seen), fields(name = %name, size = data.len()))]
    pub async fn publish_manifest(
        &self,
        name: &str,
        data: Vec<u8>,
        seen: &ManifestSeen,
        held_token: u128,
    ) -> Result<ManifestSeen, ContentStoreError> {
        use glidefs_kernels::manifest_publish::{
            AbsentVerdict, Landing, Mode, Refusal, Resolution, absent_after_refusal, on_ambiguous,
            on_conflict, publish_mode,
        };
        self.check_circuit()?;
        self.fence_before_publish().await?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let path = ObjectPath::from(key);
        let opts = match publish_mode(seen.kind()) {
            Mode::Refuse => return Err(ContentStoreError::ManifestUnversioned(name.to_string())),
            Mode::CreateOnly => PutOptions::from(PutMode::Create),
            Mode::Conditional => PutOptions::from(PutMode::Update(UpdateVersion {
                e_tag: seen.etag().map(str::to_string),
                version: None,
            })),
            Mode::Overwrite => PutOptions::default(),
        };
        // `bytes::Bytes` shares: the PUT and the conflict re-read compare the same allocation.
        let data = bytes::Bytes::from(data);
        let mut opts = opts;
        // A `Rebase` takes the store's version (the writer's own earlier PUT, its response lost) and publishes again. Bounded by the
        // kernel (`attempts::Site::ManifestRebase`): a store that keeps changing the manifest under this token is reported, not spun on.
        let mut rebased = 0u32;
        loop {
            let result = self
                .object_store
                .put_opts(&path, PutPayload::from(data.clone()), opts.clone())
                .await;
            self.record_s3_result(&result);
            match result {
                Ok(put) => {
                    debug!("published manifest");
                    return Ok(ManifestSeen::read(true, put.e_tag));
                }
                Err(
                    e @ (object_store::Error::Precondition { .. }
                    | object_store::Error::AlreadyExists { .. }),
                ) => {
                    let (store, store_etag, store_token) = match self.get_bless_slot(name).await? {
                        Some((bytes, etag)) => {
                            let token = VolumeManifest::deserialize(&bytes)
                                .map(|vm| {
                                    glidefs_kernels::fence_kernel::compose_token(
                                        vm.generation,
                                        vm.lease_revision,
                                    )
                                })
                                .unwrap_or(0);
                            (Some(bytes), etag, token)
                        }
                        None => (None, None, 0),
                    };
                    match on_conflict(store.as_deref(), &data, store_token, held_token) {
                        Resolution::Adopt => return Ok(ManifestSeen::read(true, store_etag)),
                        Resolution::Rebase => {
                            // The version replaced next is the store's, which is this writer's own.
                            let seen = ManifestSeen::read(true, store_etag);
                            match publish_mode(seen.kind()) {
                                Mode::Conditional => {
                                    opts = PutOptions::from(PutMode::Update(UpdateVersion {
                                        e_tag: seen.etag().map(str::to_string),
                                        version: None,
                                    }));
                                }
                                _ => {
                                    return Err(ContentStoreError::ManifestUnversioned(
                                        name.to_string(),
                                    ));
                                }
                            }
                            rebased += 1;
                            if next_try(Site::ManifestRebase, rebased, true) == Next::GiveUp {
                                MANIFEST_RACED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                return Err(ContentStoreError::ManifestRaced(name.to_string()));
                            }
                        }
                        Resolution::Gone => {
                            // An absent re-read after a refusal is a DELETE that won (the S3 conditional-writes documentation: a create-only 409 means a
                            // concurrent DELETE succeeded first): a purge or a fork rollback. The writer is abandoned, never retried, because a retry
                            // would re-create a purged volume. Counted by cause.
                            let refusal = refusal_of(&e);
                            return match absent_after_refusal(refusal) {
                                AbsentVerdict::Purged => {
                                    PUBLISH_DELETE_RACE[refusal as usize]
                                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                    warn!(
                                        name,
                                        ?refusal,
                                        "manifest publish abandoned: the key was deleted under it (a purge or a rollback)"
                                    );
                                    Err(ContentStoreError::ManifestGone(name.to_string()))
                                }
                                AbsentVerdict::Retry => continue,
                            };
                        }
                        Resolution::Fenced => {
                            let vm = store
                                .as_deref()
                                .and_then(|b| VolumeManifest::deserialize(b).ok());
                            return Err(ContentStoreError::ManifestFenced {
                                generation: vm.as_ref().map_or(0, |v| v.generation),
                                lease_revision: vm.as_ref().map_or(0, |v| v.lease_revision),
                            });
                        }
                        Resolution::Conflict => {
                            return Err(ContentStoreError::PreconditionFailed(e));
                        }
                    }
                }
                Err(e) => {
                    // Neither success nor a refusal (503, timeout, reset): the PUT may have taken effect with its response lost. The store's
                    // bytes decide (`on_ambiguous`): a landed PUT is the writer's (it holds the store's version and the caller owns the object);
                    // any other outcome, or a re-read that fails too, surfaces the original error.
                    match self.get_bless_slot(name).await {
                        Ok(read) => {
                            let (bytes, etag) = match read {
                                Some((bytes, etag)) => (Some(bytes), etag),
                                None => (None, None),
                            };
                            if on_ambiguous(bytes.as_deref(), &data) == Landing::Landed {
                                warn!(name, error = %e, "manifest PUT errored but landed; adopted");
                                return Ok(ManifestSeen::read(true, etag));
                            }
                        }
                        Err(reread) => {
                            warn!(name, error = %e, %reread, "manifest PUT errored and the re-read failed: whether it landed is unknown")
                        }
                    }
                    return Err(e.into());
                }
            }
        }
    }

    /// Publish a manifest whose packs this store just uploaded (a bless, a layer): read the object's version, replace exactly it, and the
    /// markers of the packs the manifest names go once it is in the store (`begin_publish`/`end_publish`, the collector's publish ticket).
    pub async fn replace_manifest_published(
        &self,
        name: &str,
        data: Vec<u8>,
    ) -> Result<ManifestSeen, ContentStoreError> {
        let ticket = self.begin_publish();
        let named = named_packs(&data)?;
        let seen = self.replace_manifest(name, data).await?;
        self.end_publish(ticket, &named).await;
        Ok(seen)
    }

    /// Publish a blessed base (`bases/{name}`), whose packs this store just uploaded, without replacing another writer's base. A bless
    /// reads its base minutes after it started: the name may have been taken since by another node's bless or a promote.
    /// `promote_base::bless_verdict` decides from what the store holds now (a base is compared by content: its fence stamp, the generation
    /// and lease a bless takes, is not part of it): a free name is a create-only PUT (a base that lands between the read and the PUT is a
    /// conflict too), the same content is already there, any other content is a conflict and nothing is written. The markers of the packs
    /// the manifest names go once it is in the store. Returns the verdict and the version the store holds of the base afterwards.
    pub async fn publish_base(
        &self,
        name: &str,
        data: Vec<u8>,
    ) -> Result<(glidefs_kernels::promote_base::Promote, Option<String>), ContentStoreError> {
        self.publish_base_as(name, data, None).await
    }

    /// [`Self::publish_base`] for a bless scratch whose token is `scratch_token` (`now_ms << 16 | n`, taken once, never renewed), which holds a claim on
    /// the name ([`Self::claim_base`]). `promote_base::bless_put` decides from what the name holds: a scratch publishes `If-Match` on its own claim and
    /// nothing else, so a PUT that lands after the collector reaped the claim (before it reclaimed the scratch's markers and deleted the packs this base
    /// names) is refused by the store, whenever it lands. The caller's `bless_may_publish` runs before this reads the name; here the kernel's
    /// `scratch_marker_expired` is asked again immediately before the PUT, and the PUT (with its conflict re-reads and retries) runs under
    /// [`SCRATCH_PUBLISH_BUDGET`]: a publish that has not ended by then is abandoned, loudly (it may still land, and then it is valid: its claim stood).
    /// `None`: a base with no scratch (`bless` of a plain image): no claim, a create-only PUT into a free name.
    pub async fn publish_base_as(
        &self,
        name: &str,
        data: Vec<u8>,
        scratch_token: Option<u64>,
    ) -> Result<(glidefs_kernels::promote_base::Promote, Option<String>), ContentStoreError> {
        use glidefs_kernels::promote_base::{Promote, Put, bless_put};
        let existing = self.get_bless_slot(name).await?;
        let slot = slot_of(&existing, &data);
        let etag = existing.and_then(|(_, etag)| etag);
        let seen = match bless_put(slot, scratch_token) {
            Put::AlreadyThere => return Ok((Promote::AlreadyThere, etag)),
            Put::Conflict => return Ok((Promote::Conflict, None)),
            // The claim is gone: the collector reaped it (the scratch's markers may be reclaimed, its packs deleted). Nothing is written.
            Put::Refused => {
                return Err(claim_gone(
                    name,
                    "its claim on the name is gone: the collector reaped it; run it again",
                ));
            }
            Put::CreateOnly => Some(ManifestSeen::Absent),
            Put::IfMatchClaim => Some(ManifestSeen::read(true, etag)),
            // Mutant `mut_bless_put_plain`: the PUT is not conditional on the claim.
            Put::Overwrite => None,
        };
        let ticket = self.begin_publish();
        let named = named_packs(&data)?;
        let published = match (scratch_token, seen) {
            (None, Some(seen)) => self.publish_manifest(name, data, &seen, 0).await,
            (Some(token), seen) => {
                if !cfg!(feature = "mut_bless_publish_ungated") {
                    scratch_may_publish(name, token, crate::block::lease::now_ms())?;
                }
                let put = async {
                    match seen {
                        Some(seen) => self.publish_manifest(name, data, &seen, 0).await,
                        None => self.put_plain(name, data).await,
                    }
                };
                let landed = if cfg!(feature = "mut_bless_publish_unbounded") {
                    put.await
                } else {
                    match tokio::time::timeout(SCRATCH_PUBLISH_BUDGET, put).await {
                        Ok(r) => r,
                        Err(_) => {
                            let why = "its PUT did not end within half the reap margin: it may still land, so the bless is not reported published; run it again";
                            crate::failloud::record(
                                crate::failloud::Leak::BlessExpired,
                                name,
                                &why,
                            );
                            return Err(ContentStoreError::ScratchMayNotPublish(
                                name.to_string(),
                                why,
                            ));
                        }
                    }
                };
                match landed {
                    // The `If-Match` on the claim failed: the claim was deleted (404) or replaced (412). Nothing was written.
                    Err(
                        ContentStoreError::PreconditionFailed(_)
                        | ContentStoreError::ManifestGone(_)
                        | ContentStoreError::ObjectStore(object_store::Error::NotFound { .. }),
                    ) => {
                        return Err(claim_gone(
                            name,
                            "the store refused its PUT: its claim on the name is gone; run it again",
                        ));
                    }
                    other => other,
                }
            }
            (None, None) => return Err(ContentStoreError::ManifestUnversioned(name.to_string())),
        };
        match published {
            Ok(done) => {
                self.end_publish(ticket, &named).await;
                Ok((Promote::Publish, done.etag().map(str::to_string)))
            }
            Err(ContentStoreError::PreconditionFailed(_)) => Ok((Promote::Conflict, None)),
            Err(e) => Err(e),
        }
    }

    /// The mutant's publish (`mut_bless_put_plain`): a PUT over whatever is at the name. Nothing else calls it.
    async fn put_plain(
        &self,
        name: &str,
        data: Vec<u8>,
    ) -> Result<ManifestSeen, ContentStoreError> {
        #[cfg(any(test, feature = "test-utils"))]
        {
            let etag = self.seed_manifest(name, data).await?;
            Ok(ManifestSeen::read(true, etag))
        }
        #[cfg(not(any(test, feature = "test-utils")))]
        {
            let _ = data;
            Err(ContentStoreError::ManifestUnversioned(name.to_string()))
        }
    }

    /// What `manifests/{name}` holds as a bless sees it: a base's manifest (its trailer taken off) or a bless's claim (`base_trailer::claim_bytes`), and
    /// the object's ETag. Every other reader goes through [`Self::get_manifest`], which answers "no base" for a claim.
    #[allow(clippy::type_complexity)]
    pub async fn get_bless_slot(
        &self,
        name: &str,
    ) -> Result<Option<(Vec<u8>, Option<String>)>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let result = self.object_store.get(&ObjectPath::from(key)).await;
        self.record_s3_result(&result);
        match result {
            Ok(response) => {
                let etag = response.meta.e_tag.clone();
                let mut bytes = response.bytes().await?.to_vec();
                if super::base_trailer::claim_token(&bytes).is_none() {
                    let len = super::base_trailer::split(&bytes).0.len();
                    bytes.truncate(len);
                }
                Ok(Some((bytes, etag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// A scratch bless takes its base name before it uploads anything: a claim (`base_trailer::claim_bytes(token)`), create-only, into a free name
    /// (`promote_base::claim_verdict`). A name held by another bless's claim is [`ContentStoreError::BaseClaimed`]; a base needs no claim (a rerun of a
    /// published bless is a no-op); the bless's own claim (a retry whose answer was lost) is already there. [`Self::end_scratch`] drops it; the collector reaps it once the bless is dead
    /// (`gc_liveness::claim_reapable`) and before it reclaims the scratch's markers. Idempotent.
    pub async fn claim_base(&self, name: &str, token: u64) -> Result<(), ContentStoreError> {
        use glidefs_kernels::promote_base::{Claim, claim_verdict};
        let existing = self.get_bless_slot(name).await?;
        match claim_verdict(slot_of(&existing, &[]), token) {
            Claim::Taken => return Err(ContentStoreError::BaseClaimed(name.to_string())),
            // A base stands: this bless can never write the name, so it needs no claim (its publish is `AlreadyThere` or `Conflict`).
            Claim::Settled => return Ok(()),
            Claim::Resume => {}
            Claim::Create => match self
                .publish_manifest(
                    name,
                    super::base_trailer::claim_bytes(token),
                    &ManifestSeen::Absent,
                    0,
                )
                .await
            {
                Ok(_) => {}
                Err(ContentStoreError::PreconditionFailed(_)) => {
                    return Err(ContentStoreError::BaseClaimed(name.to_string()));
                }
                Err(e) => return Err(e),
            },
        }
        let mut claims = self.scratch_claims.lock();
        if !claims.iter().any(|(n, t)| n == name && *t == token) {
            claims.push((name.to_string(), token));
        }
        Ok(())
    }

    /// Delete the claim of scratch `token` on `name`, `If-Match` on the version read (`promote_base::reap_verdict`): a base, another bless's claim or
    /// no object is left as it is. Idempotent. The bless's own end and the collector's reap-before-reclaim both call it: only after it returns `Ok` may
    /// the scratch's markers go, because a PUT of the base that lands later is then refused by the store. A version that changes under the delete (the
    /// base landed, or another bless took the name) is read again; rounds are bounded (`ManifestRaced`).
    pub async fn drop_base_claim(&self, name: &str, token: u64) -> Result<bool, ContentStoreError> {
        use glidefs_kernels::promote_base::{Reap, reap_verdict};
        let cd = Arc::clone(&self.cond_delete);
        let mut tries = 0u32;
        loop {
            let existing = self.get_bless_slot(name).await?;
            match reap_verdict(slot_of(&existing, &[]), token) {
                Reap::Leave => return Ok(false),
                Reap::Delete => {
                    let etag = existing
                        .and_then(|(_, etag)| etag)
                        .ok_or_else(|| ContentStoreError::ManifestUnversioned(name.to_string()))?;
                    if self
                        .delete_base_if(
                            cd.as_ref(),
                            name,
                            glidefs_kernels::promote_plan::Guard::IfEtag,
                            &etag,
                        )
                        .await?
                    {
                        return Ok(true);
                    }
                }
            }
            // The version changed under the delete: read it again, a bounded number of times (the kernel's, as a manifest rebase is).
            tries += 1;
            if next_try(Site::ManifestRebase, tries, true) == Next::GiveUp {
                return Err(ContentStoreError::ManifestRaced(name.to_string()));
            }
        }
    }

    /// What the store holds of a manifest object now: one HEAD.
    pub async fn head_manifest_seen(&self, name: &str) -> Result<ManifestSeen, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let result = self.object_store.head(&ObjectPath::from(key)).await;
        self.record_s3_result(&result);
        match result {
            Ok(meta) => Ok(ManifestSeen::read(true, meta.e_tag)),
            Err(object_store::Error::NotFound { .. }) => Ok(ManifestSeen::Absent),
            Err(e) => Err(e.into()),
        }
    }

    /// Replace a manifest the caller owns by name (a tag, a base, a layer manifest): read the object's version, then publish over exactly it.
    /// A concurrent writer between the read and the PUT makes the PUT fail, never overwrites.
    pub async fn replace_manifest(
        &self,
        name: &str,
        data: Vec<u8>,
    ) -> Result<ManifestSeen, ContentStoreError> {
        let seen = self.head_manifest_seen(name).await?;
        self.publish_manifest(name, data, &seen, 0).await
    }

    /// The test-only spelling of an arranged manifest PUT that older tests use: no ETag puts whatever the object is ([`Self::seed_manifest`]); an
    /// ETag replaces that version ([`Self::publish_manifest`]).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn put_manifest(
        &self,
        name: &str,
        data: Vec<u8>,
        expected_etag: Option<&str>,
    ) -> Result<Option<String>, ContentStoreError> {
        match expected_etag {
            None => self.seed_manifest(name, data).await,
            Some(e) => Ok(self
                .publish_manifest(name, data, &ManifestSeen::At(e.to_string()), 0)
                .await?
                .etag()
                .map(str::to_string)),
        }
    }

    /// The test-only spelling #166's collector tests use: a manifest put inside the collector's publish ticket (no ETag: whatever the object is).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn put_manifest_published(
        &self,
        name: &str,
        data: Vec<u8>,
        expected_etag: Option<&str>,
    ) -> Result<Option<String>, ContentStoreError> {
        let ticket = self.begin_publish();
        let named = named_packs(&data)?;
        let etag = self.put_manifest(name, data, expected_etag).await?;
        self.end_publish(ticket, &named).await;
        Ok(etag)
    }

    /// Put a manifest whatever the object is. Tests that arrange a store's contents only.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn seed_manifest(
        &self,
        name: &str,
        data: Vec<u8>,
    ) -> Result<Option<String>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let put = self
            .object_store
            .put_opts(
                &ObjectPath::from(key),
                PutPayload::from(data),
                PutOptions::default(),
            )
            .await?;
        Ok(put.e_tag)
    }

    /// Delete a manifest from S3 (idempotent). `db` is the store's `db_path`: the key passes `glidefs_kernels::purge_gate::purge_gate` first, which
    /// refuses a pack's key (a purge deletes no pack).
    #[instrument(skip(self), fields(name = %name))]
    pub async fn delete_manifest(&self, db: &str, name: &str) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let target = glidefs_kernels::purge_gate::purge_gate(db, &key).ok_or_else(|| {
            ContentStoreError::PurgeRefused(
                key.clone(),
                glidefs_kernels::purge_gate::purge_refusal(db, &key),
            )
        })?;
        let path = ObjectPath::from(target.key());
        let result = self.object_store.delete(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Check if a manifest exists in S3 (HEAD request, no data transfer).
    #[instrument(skip(self), fields(name = %name))]
    pub async fn head_manifest(&self, name: &str) -> Result<bool, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let path = ObjectPath::from(key);
        let result = self.object_store.head(&path).await;
        self.record_s3_result(&result);
        match result {
            // An object the size of a claim may be one (a bless that holds the name has published no base): read it to tell.
            Ok(meta) if super::base_trailer::is_claim_size(meta.size as usize) => {
                Ok(self.get_manifest(name).await?.is_some())
            }
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Download a manifest from S3. Returns `(data, etag)` or None if not found.
    /// A promoted base's attempt trailer (`base_trailer`) is taken off: every decoder sees the manifest alone.
    #[allow(clippy::type_complexity)]
    #[instrument(skip(self), fields(name = %name))]
    pub async fn get_manifest(
        &self,
        name: &str,
    ) -> Result<Option<(Vec<u8>, Option<String>)>, ContentStoreError> {
        Ok(self
            .get_base_object(name)
            .await?
            .map(|(mut bytes, _, etag)| {
                let (manifest, _) = super::base_trailer::split(&bytes);
                let len = manifest.len();
                bytes.truncate(len);
                (bytes, etag)
            }))
    }

    /// The object at a manifest name as stored: its bytes (a promoted base's trailer included), the nonce of the attempt that wrote it (`None`: a
    /// manifest without a trailer) and its ETag.
    #[allow(clippy::type_complexity)]
    pub async fn get_base_object(
        &self,
        name: &str,
    ) -> Result<
        Option<(Vec<u8>, Option<super::base_trailer::Nonce>, Option<String>)>,
        ContentStoreError,
    > {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let path = ObjectPath::from(key);
        let result = self.object_store.get(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(response) => {
                let etag = response.meta.e_tag.clone();
                let bytes = response.bytes().await?.to_vec();
                // A bless's claim is not a base: no reader sees one (`promote_base::Slot::Claimed`).
                if super::base_trailer::claim_token(&bytes).is_some() {
                    return Ok(None);
                }
                let nonce = super::base_trailer::split(&bytes).1.map(|t| t.nonce);
                Ok(Some((bytes, nonce, etag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// PUT a promoted base create-only: `manifest` and the attempt's trailer. `Landed` carries the ETag of this PUT (the version only this attempt may
    /// delete); `Refused` is the store's answer that an object is at the name; any other failure is `Ambiguous` (the PUT may have landed).
    pub async fn create_base(
        &self,
        name: &str,
        manifest: &[u8],
        nonce: &super::base_trailer::Nonce,
        source: &super::base_trailer::Source,
    ) -> Result<BaseCreate, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let data = bytes::Bytes::from(super::base_trailer::attach(manifest, nonce, source));
        let opts =
            match glidefs_kernels::manifest_publish::publish_mode(ManifestSeen::Absent.kind()) {
                glidefs_kernels::manifest_publish::Mode::CreateOnly => {
                    PutOptions::from(PutMode::Create)
                }
                _ => return Err(ContentStoreError::ManifestUnversioned(name.to_string())),
            };
        let result = self
            .object_store
            .put_opts(&ObjectPath::from(key), PutPayload::from(data), opts)
            .await;
        self.record_s3_result(&result);
        match result {
            Ok(put) => Ok(BaseCreate::Landed(put.e_tag)),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Ok(BaseCreate::Refused),
            Err(e) => {
                warn!(name, error = %e, "base PUT ended without an answer: it may have landed");
                Ok(BaseCreate::Ambiguous)
            }
        }
    }

    /// DELETE-if the base at `name` is the version `etag` names (the PUT this attempt made): `true` removed or already gone, `false` another
    /// version stands and is left. An error is ambiguous: the caller reads the base back.
    pub async fn delete_base_if(
        &self,
        cd: &dyn crate::metastore::CondDelete,
        name: &str,
        guard: glidefs_kernels::promote_plan::Guard,
        etag: &str,
    ) -> Result<bool, ContentStoreError> {
        // Only the kernel's `IfEtag` guard is executable: an unguarded delete of "whatever is at the name" is refused (fail closed).
        if guard != glidefs_kernels::promote_plan::Guard::IfEtag {
            return Err(ContentStoreError::ObjectStore(
                object_store::Error::Generic {
                    store: "conditional delete",
                    source: "the plan named an unguarded delete".into(),
                },
            ));
        }
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        cd.delete_if_match(&ObjectPath::from(key), etag)
            .await
            .map_err(|e| {
                ContentStoreError::ObjectStore(object_store::Error::Generic {
                    store: "conditional delete",
                    source: e.into(),
                })
            })
    }

    // ==================================================================    }

    // Snapshot operations (versioned manifests)
    // =========================================================================

    /// Upload a versioned snapshot manifest to S3.
    #[instrument(skip(self, data), fields(name = %name, sequence, size = data.len()))]
    pub async fn put_snapshot(
        &self,
        name: &str,
        inc: u128,
        sequence: u64,
        data: Vec<u8>,
    ) -> Result<PutAcked, ContentStoreError> {
        self.check_circuit()?;
        let key = format!(
            "{}/{}",
            self.base_path,
            snapshot_s3_key(name, inc, sequence)
        );
        let path = ObjectPath::from(key);
        // Decode before the bytes move into the PUT; the manifest is a StoreObject only once the store acknowledges.
        // visible: bytes that do not decode are still the caller's to store (a snapshot is opaque here); `None` only means the ack carries no
        // parsed manifest, so the caller re-reads it from the store; a manifest publish refuses them (`Undecodable`).
        let decoded = VolumeManifest::deserialize(&data).ok();
        // `snapshot_put` decides every step: a create-only PUT (a published snapshot is never replaced), an identical object already there is
        // an idempotent retry, other bytes there are a conflict.
        let mut state = PutState::Start;
        let mut event = PutEvent::Begin;
        let mut acked_etag: Option<Option<String>> = None;
        let mut existing_etag: Option<String> = None;
        loop {
            let (next, action) = put_step(state, event);
            state = next;
            match action {
                PutAction::PutCreate => {
                    let result = self
                        .object_store
                        .put_opts(
                            &path,
                            PutPayload::from(data.clone()),
                            PutOptions::from(PutMode::Create),
                        )
                        .await;
                    match &result {
                        Err(object_store::Error::AlreadyExists { .. }) => {
                            self.record_s3_result(&Ok(()))
                        }
                        r => self.record_s3_result(r),
                    }
                    event = match result {
                        Ok(put) => {
                            acked_etag = Some(put.e_tag);
                            PutEvent::Wrote
                        }
                        Err(object_store::Error::AlreadyExists { .. }) => PutEvent::Exists,
                        Err(e) => return Err(e.into()),
                    };
                }
                #[cfg(feature = "mut_s2_snapshot_overwrites")]
                PutAction::PutOverwrite => {
                    let result = self
                        .object_store
                        .put(&path, PutPayload::from(data.clone()))
                        .await;
                    self.record_s3_result(&result);
                    acked_etag = Some(result?.e_tag);
                    event = PutEvent::Wrote;
                }
                PutAction::ReadExisting => {
                    let result = self.object_store.get(&path).await;
                    self.record_s3_result(&result);
                    event = match result {
                        Ok(response) => {
                            existing_etag = response.meta.e_tag.clone();
                            let bytes = response.bytes().await?;
                            PutEvent::Read {
                                same: bytes.as_ref() == data.as_slice(),
                            }
                        }
                        Err(object_store::Error::NotFound { .. }) => PutEvent::Gone,
                        Err(e) => return Err(e.into()),
                    };
                }
                PutAction::Ack => {
                    let etag = acked_etag.take().unwrap_or(existing_etag.take());
                    debug!(sequence, "snapshot manifest is published");
                    let manifest = decoded.map(|vm| StoreObject {
                        inner: Arc::new(vm),
                        version: etag.clone(),
                    });
                    return Ok(PutAcked { etag, manifest });
                }
                PutAction::Conflict => {
                    return Err(ContentStoreError::SnapshotConflict(format!(
                        "{name}@{sequence}"
                    )));
                }
                PutAction::Fail => {
                    return Err(ContentStoreError::ObjectStore(
                        object_store::Error::Generic {
                            store: "snapshot_put",
                            source: "unexpected event".into(),
                        },
                    ));
                }
            }
        }
    }

    /// GET a versioned snapshot manifest as the object the store returned, with its ETag. None if not found.
    pub async fn get_snapshot_object(
        &self,
        name: &str,
        inc: u128,
        sequence: u64,
    ) -> Result<Option<StoreObject<Arc<VolumeManifest>>>, ContentStoreError> {
        match self.get_snapshot_versioned(name, inc, sequence).await? {
            Some((data, version)) => {
                let vm = VolumeManifest::deserialize(&data)
                    .map_err(|e| ContentStoreError::Undecodable(e.to_string()))?;
                Ok(Some(StoreObject {
                    inner: Arc::new(vm),
                    version,
                }))
            }
            None => Ok(None),
        }
    }

    /// GET a volume or base manifest as the object the store returned, with its ETag. None if not found.
    pub async fn get_manifest_object(
        &self,
        name: &str,
    ) -> Result<Option<StoreObject<Arc<VolumeManifest>>>, ContentStoreError> {
        match self.get_manifest(name).await? {
            Some((data, version)) => {
                let vm = VolumeManifest::deserialize(&data)
                    .map_err(|e| ContentStoreError::Undecodable(e.to_string()))?;
                Ok(Some(StoreObject {
                    inner: Arc::new(vm),
                    version,
                }))
            }
            None => Ok(None),
        }
    }

    /// GET `key` (relative to the pool's base path) with `If-None-Match: etag` when `etag` is given: the store compares against its own ETag
    /// and answers 304 (no body) when it still holds that version. The revalidating read of `BaseCache` (DESIGN-v5.2 T5).
    pub async fn get_if_none_match(
        &self,
        key: &str,
        etag: Option<&str>,
    ) -> Result<Conditional, ContentStoreError> {
        self.check_circuit()?;
        let path = ObjectPath::from(format!("{}/{}", self.base_path, key));
        let opts = object_store::GetOptions {
            if_none_match: etag.map(str::to_owned),
            ..Default::default()
        };
        let result = self.object_store.get_opts(&path, opts).await;
        match result {
            Err(object_store::Error::NotModified { .. }) => {
                self.record_s3_result(&Ok::<(), object_store::Error>(()));
                Ok(Conditional::NotModified)
            }
            result => {
                self.record_s3_result(&result);
                match result {
                    Ok(response) => {
                        let etag = response.meta.e_tag.clone();
                        let bytes = response.bytes().await?;
                        Ok(Conditional::Body(bytes.to_vec(), etag))
                    }
                    Err(object_store::Error::NotFound { .. }) => Ok(Conditional::Absent),
                    Err(e) => Err(e.into()),
                }
            }
        }
    }

    async fn head_key(&self, key: String) -> Result<StoreHead, ContentStoreError> {
        self.check_circuit()?;
        let result = self.object_store.head(&ObjectPath::from(key)).await;
        self.record_s3_result(&result);
        match result {
            Ok(meta) => Ok(match meta.e_tag {
                Some(e) => StoreHead::Etag(e),
                None => StoreHead::NoEtag,
            }),
            Err(object_store::Error::NotFound { .. }) => Ok(StoreHead::Absent),
            Err(e) => Err(e.into()),
        }
    }

    /// HEAD a versioned snapshot manifest: the version the store holds now.
    pub async fn head_snapshot_etag(
        &self,
        name: &str,
        inc: u128,
        sequence: u64,
    ) -> Result<StoreHead, ContentStoreError> {
        self.head_key(format!(
            "{}/{}",
            self.base_path,
            snapshot_s3_key(name, inc, sequence)
        ))
        .await
    }

    /// Download a versioned snapshot manifest from S3. Returns None if not found.
    pub async fn get_snapshot(
        &self,
        name: &str,
        inc: u128,
        sequence: u64,
    ) -> Result<Option<Vec<u8>>, ContentStoreError> {
        Ok(self
            .get_snapshot_versioned(name, inc, sequence)
            .await?
            .map(|(bytes, _)| bytes))
    }

    /// Download a versioned snapshot manifest and its ETag. None if not found.
    pub async fn get_snapshot_versioned(
        &self,
        name: &str,
        inc: u128,
        sequence: u64,
    ) -> Result<Option<(Vec<u8>, Option<String>)>, ContentStoreError> {
        self.check_circuit()?;
        if !self.snapshot_visible(name, inc, sequence) {
            return Ok(None);
        }
        let key = format!(
            "{}/{}",
            self.base_path,
            snapshot_s3_key(name, inc, sequence)
        );
        let path = ObjectPath::from(key);
        let result = self.object_store.get(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(response) => {
                let etag = response.meta.e_tag.clone();
                let bytes = response.bytes().await?;
                Ok(Some((bytes.to_vec(), etag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The fork's recheck of its source after the child manifest is PUT: the source object's ETag now (`None`: not found). A HEAD.
    pub async fn head_fork_source(
        &self,
        source: ForkSource<'_>,
    ) -> Result<Option<Option<String>>, ContentStoreError> {
        self.check_circuit()?;
        if let ForkSource::Snapshot(name, inc, sequence) = source {
            if !self.snapshot_visible(name, inc, sequence) {
                return Ok(None);
            }
            // A snapshot deleted after the fork read it is tombed, not removed: its object is still there (`snapshot_tombed`).
            if self.snapshot_tombed(name, inc, sequence).await? {
                return Ok(None);
            }
        }
        let key = match source {
            ForkSource::Head(name) => {
                return match self.heads()?.read(name).await? {
                    Some(read) => Ok(Some(Some(read.etag))),
                    None => Ok(None),
                };
            }
            ForkSource::Manifest(name) => format!("{}/{}", self.base_path, manifest_s3_key(name)),
            ForkSource::Snapshot(name, inc, sequence) => format!(
                "{}/{}",
                self.base_path,
                snapshot_s3_key(name, inc, sequence)
            ),
        };
        let result = self.object_store.head(&ObjectPath::from(key)).await;
        self.record_s3_result(&result);
        match result {
            // A claim on a base name is no source (`get_manifest` answers "no base").
            Ok(meta) => match source {
                ForkSource::Manifest(name)
                    if super::base_trailer::is_claim_size(meta.size as usize) =>
                {
                    Ok(self.get_manifest(name).await?.map(|_| meta.e_tag))
                }
                _ => Ok(Some(meta.e_tag)),
            },
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// A GET of the source volume's head (`P/h/{h}/{vol}`): what a snapshot fork's recheck reads of the source's incarnation (`fork_source_read`).
    /// Fails the fork on a store error; a head that does not decode is the head's error, never read as absent.
    pub async fn read_source_head(&self, volume: &str) -> Result<SourceHead, ContentStoreError> {
        self.check_circuit()?;
        Ok(match self.heads()?.read(volume).await? {
            None => SourceHead::Absent,
            Some(read) => SourceHead::Present {
                inc: read.head().inc,
                purging: read.head().life == crate::head::HeadLife::Purging,
            },
        })
    }

    /// List snapshot sequence numbers for an export, sorted ascending.
    #[instrument(skip(self), fields(name = %name))]
    pub async fn list_snapshots(
        &self,
        name: &str,
        inc: u128,
    ) -> Result<Vec<u64>, ContentStoreError> {
        self.check_circuit()?;
        let prefix_str = format!("{}/{}", self.base_path, snapshot_prefix(name, inc));
        let prefix = ObjectPath::from(prefix_str);
        let mut sequences = Vec::new();
        let mut tombed = std::collections::BTreeSet::new();
        let mut stream = self.object_store.list(Some(&prefix));
        while let Some(result) = stream.next().await {
            let meta = match result {
                Ok(m) => m,
                Err(e) => {
                    self.record_s3_list_error(&e);
                    return Err(e.into());
                }
            };
            let Some(filename) = meta.location.filename() else {
                continue;
            };
            // The tombs are in the same listing as the snapshots (`s/{h}/{vol}/{inc}/{seq}.tomb`): a tombed snapshot is not listed.
            if let Some(seq) = filename
                .strip_suffix(".tomb")
                .and_then(|s| s.parse::<u64>().ok())
            {
                tombed.insert(seq);
            } else if let Ok(seq) = filename.parse::<u64>()
                && self.snapshot_visible(name, inc, seq)
            {
                sequences.push(seq);
            }
        }
        if let Some(cb) = &self.circuit_breaker {
            cb.record_success();
        }
        sequences.retain(|s| !tombed.contains(s));
        sequences.sort_unstable();
        Ok(sequences)
    }

    /// Record that `owner` cut `sequence` (idempotent). Written before the manifest, so a crash between the two
    /// leaves a marker the owner can list and drop, never a manifest nothing can attribute.
    #[instrument(skip(self), fields(name = %name, owner = %owner, sequence))]
    pub async fn put_snapshot_owner(
        &self,
        name: &str,
        inc: u128,
        owner: &str,
        sequence: u64,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!(
            "{}/{}",
            self.base_path,
            snapshot_owner_s3_key(name, inc, owner, sequence)
        );
        let result = self
            .object_store
            .put(&ObjectPath::from(key), PutPayload::default())
            .await;
        self.record_s3_result(&result);
        result?;
        Ok(())
    }

    /// Close an owner tag (idempotent): a cut under it that cut nothing is refused from now on.
    #[instrument(skip(self), fields(name = %name, owner = %owner))]
    pub async fn put_owner_closed(
        &self,
        name: &str,
        inc: u128,
        owner: &str,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!(
            "{}/{}",
            self.base_path,
            snapshot_owner_closed_s3_key(name, inc, owner)
        );
        let result = self
            .object_store
            .put(&ObjectPath::from(key), PutPayload::default())
            .await;
        self.record_s3_result(&result);
        result?;
        Ok(())
    }

    /// Whether `owner` is closed.
    #[instrument(skip(self), fields(name = %name, owner = %owner))]
    pub async fn owner_closed(
        &self,
        name: &str,
        inc: u128,
        owner: &str,
    ) -> Result<bool, ContentStoreError> {
        self.check_circuit()?;
        let key = format!(
            "{}/{}",
            self.base_path,
            snapshot_owner_closed_s3_key(name, inc, owner)
        );
        let result = self.object_store.head(&ObjectPath::from(key)).await;
        self.record_s3_result(&result);
        match result {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Remove the closed markers of an export that `glidefs_kernels::snapshot_owner::closed_marker_removable` says no cut can still meet
    /// (older than the request bound). Returns how many went.
    #[instrument(skip(self), fields(name = %name))]
    pub async fn gc_closed_owners(
        &self,
        name: &str,
        inc: u128,
        bound_secs: u64,
    ) -> Result<usize, ContentStoreError> {
        self.check_circuit()?;
        let prefix = ObjectPath::from(format!(
            "{}/{}",
            self.base_path,
            snapshot_owners_prefix(name, inc)
        ));
        let now = chrono::Utc::now();
        let mut due = Vec::new();
        let mut stream = self.object_store.list(Some(&prefix));
        while let Some(result) = stream.next().await {
            let meta = match result {
                Ok(m) => m,
                Err(e) => {
                    self.record_s3_list_error(&e);
                    return Err(e.into());
                }
            };
            if meta.location.filename() == Some("closed") {
                let age = u64::try_from((now - meta.last_modified).num_seconds()).unwrap_or(0);
                if glidefs_kernels::snapshot_owner::closed_marker_removable(age, bound_secs) {
                    due.push(meta.location);
                }
            }
        }
        let n = due.len();
        for marker in due {
            match self.object_store.delete(&marker).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(n)
    }

    /// The sequences `owner` has cut of an export, ascending: markers, whether or not the manifest was ever
    /// written (a cut that crashed after its marker is still listed, and deleting it is idempotent).
    #[instrument(skip(self), fields(name = %name, owner = %owner))]
    pub async fn list_snapshots_owned(
        &self,
        name: &str,
        inc: u128,
        owner: &str,
    ) -> Result<Vec<u64>, ContentStoreError> {
        self.check_circuit()?;
        // Every marker of the export; `glidefs_kernels::snapshot_owner::owned_sequences` picks the owner's.
        let prefix = ObjectPath::from(format!(
            "{}/{}",
            self.base_path,
            snapshot_owners_prefix(name, inc)
        ));
        let mut found: Vec<(String, u64)> = Vec::new();
        let mut stream = self.object_store.list(Some(&prefix));
        while let Some(result) = stream.next().await {
            let meta = match result {
                Ok(m) => m,
                Err(e) => {
                    self.record_s3_list_error(&e);
                    return Err(e.into());
                }
            };
            // `{owner}/{sequence:020}` under the export's prefix.
            if let Some(rel) = meta.location.prefix_match(&prefix) {
                let parts: Vec<_> = rel.collect();
                if let [marker_owner, filename] = parts.as_slice()
                    && let Ok(seq) = filename.as_ref().parse::<u64>()
                {
                    found.push((marker_owner.as_ref().to_string(), seq));
                }
            }
        }
        if let Some(cb) = &self.circuit_breaker {
            cb.record_success();
        }
        let markers: Vec<glidefs_kernels::snapshot_owner::Marker<'_>> = found
            .iter()
            .map(|(o, s)| glidefs_kernels::snapshot_owner::Marker {
                owner: o.as_bytes(),
                sequence: *s,
            })
            .collect();
        let mut sequences =
            glidefs_kernels::snapshot_owner::owned_sequences(&markers, owner.as_bytes());
        sequences.sort_unstable();
        Ok(sequences)
    }

    /// The tomb of one snapshot, `s/{h}/{vol}/{inc}/{seq}.tomb`, create-only (`cut_plan::Next::PutTomb`, snapshot delete): it says the snapshot is
    /// dead, so no list serves it and no fork reads it, and the collector (the only object deleter, D13) removes the object once it is persistent
    /// (`gc_pass`: object first, then the tomb). An existing tomb is success: the PUT is idempotent.
    pub async fn put_snapshot_tomb(
        &self,
        name: &str,
        inc: u128,
        sequence: u64,
    ) -> Result<(), ContentStoreError> {
        self.put_inc_tomb(name, inc, Some(sequence)).await
    }

    /// The snapshot's index entry `D/ix/{vol}/{inc}/{seq}` (`cut_plan::Next::PutIx`), written once the snapshot landed and its cut was rechecked.
    pub async fn put_snapshot_index(
        &self,
        db_path: &str,
        entry: &crate::block::registry::SnapshotEntry,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let path = crate::block::registry::snapshot_index_path(db_path, &entry.id).ok_or(
            ContentStoreError::PurgeIncomplete(
                "a snapshot index entry's id is not {volume}@{inc}@{sequence}",
            ),
        )?;
        let json =
            serde_json::to_vec(entry).map_err(|e| ContentStoreError::Undecodable(e.to_string()))?;
        put_json_guarded(self.object_store.as_ref(), &path, json).await
    }

    /// Whether the snapshot's tomb is in the store (a HEAD): a tombed snapshot is gone to every reader.
    pub async fn snapshot_tombed(
        &self,
        name: &str,
        inc: u128,
        sequence: u64,
    ) -> Result<bool, ContentStoreError> {
        self.check_circuit()?;
        let path = ObjectPath::from(format!(
            "{}/{}",
            self.base_path,
            snapshot_tomb_s3_key(name, inc, sequence)
        ));
        let result = self.object_store.head(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Delete every owner marker of one snapshot's sequence (idempotent). A snapshot delete's last step, after its tomb and its index entry: the
    /// snapshot object stays for the collector (`put_snapshot_tomb`), and a crash before this leaves a marker with no entry that a retry clears.
    #[instrument(skip(self), fields(name = %name, sequence))]
    pub async fn delete_snapshot(
        &self,
        name: &str,
        inc: u128,
        sequence: u64,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let prefix = ObjectPath::from(format!(
            "{}/{}",
            self.base_path,
            snapshot_owners_prefix(name, inc)
        ));
        // Every marker of the export as `{owner}/{sequence:020}`; `glidefs_kernels::snapshot_owner::markers_to_delete` picks the ones of this
        // sequence, whoever the owner (`mut_delete_keeps_markers`, `mut_delete_one_owner` turn its proof red).
        let mut found: Vec<(ObjectPath, String, u64)> = Vec::new();
        let mut stream = self.object_store.list(Some(&prefix));
        while let Some(result) = stream.next().await {
            let meta = match result {
                Ok(m) => m,
                Err(e) => {
                    self.record_s3_list_error(&e);
                    return Err(e.into());
                }
            };
            if let Some(rel) = meta.location.prefix_match(&prefix) {
                let parts: Vec<_> = rel.collect();
                if let [marker_owner, filename] = parts.as_slice()
                    && let Ok(seq) = filename.as_ref().parse::<u64>()
                {
                    let owner = marker_owner.as_ref().to_string();
                    found.push((meta.location.clone(), owner, seq));
                }
            }
        }
        let listed: Vec<glidefs_kernels::snapshot_owner::Marker<'_>> = found
            .iter()
            .map(|(_, o, s)| glidefs_kernels::snapshot_owner::Marker {
                owner: o.as_bytes(),
                sequence: *s,
            })
            .collect();
        let markers: Vec<ObjectPath> =
            glidefs_kernels::snapshot_owner::markers_to_delete(&listed, sequence)
                .into_iter()
                .map(|i| found[i].0.clone())
                .collect();
        for marker in markers {
            match self.object_store.delete(&marker).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// The incarnation tomb `s/{h}/{vol}/{inc}.purged`, create-only (`purge_plan::Next::PutIncTomb`): it says this incarnation's snapshots are
    /// dead, so no fork reads them and the collector (the only object deleter, D13) reclaims them. An existing tomb is success: the PUT is
    /// idempotent.
    #[instrument(skip(self), fields(name = %name))]
    pub async fn put_inc_tomb(
        &self,
        name: &str,
        inc: u128,
        snapshot: Option<u64>,
    ) -> Result<(), ContentStoreError> {
        use glidefs_kernels::key_grammar::{Fam, KeyArgs};
        self.check_circuit()?;
        // The one tomb writer: the incarnation's (`snapshot` None) or one snapshot's (`put_snapshot_tomb`).
        let key = match snapshot {
            None => super::pack_ref::rel_key(&KeyArgs {
                fam: Fam::IncTomb,
                h: super::pack_ref::vol_h(name),
                vol: name.as_bytes(),
                inc,
                tok: 0,
                seq: 0,
                cid: 0,
                x: b"",
            }),
            Some(sequence) => snapshot_tomb_s3_key(name, inc, sequence),
        };
        let path = ObjectPath::from(format!("{}/{}", self.base_path, key));
        let result = self
            .object_store
            .put_opts(
                &path,
                PutPayload::default(),
                PutOptions::from(PutMode::Create),
            )
            .await;
        self.record_s3_result(&result);
        match result {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            // An ambiguous failure is read back: the tomb is there or it is not.
            Err(e) => match self.object_store.head(&path).await {
                Ok(_) => Ok(()),
                Err(_) => Err(e.into()),
            },
        }
    }

    /// (The name is the sites ratchet's key for this fn: it deletes no snapshot, only the index entries and owner markers below.) LIST `prefix` and delete every object it returns, each through [`purge_gate`](glidefs_kernels::purge_gate::purge_gate) (the index entries
    /// `ix/{vol}/{inc}/` and the owner markers `so/{h}/{vol}/{inc}/` of one incarnation: never a snapshot object or a pack). Every listing and
    /// every failure folds into a `purge_tally`; only a clean pass is `Ok`, and a purge that left objects returns `PurgeIncomplete` for the
    /// retry to run again (`purge_plan`: `Obs::Err` restarts at admission).
    #[instrument(skip(self), fields(prefix = %prefix))]
    pub async fn delete_all_snapshots(
        &self,
        db: &str,
        prefix: &ObjectPath,
    ) -> Result<(), ContentStoreError> {
        use glidefs_kernels::purge_tally::{
            Item as PurgeItem, Verdict as PurgeVerdict, purge_verdict, tally_empty, tally_step,
        };
        self.check_circuit()?;
        let mut tally = tally_empty();
        let mut stream = self.object_store.list(Some(prefix));
        while let Some(entry) = stream.next().await {
            let item = match entry {
                Err(e) => {
                    tracing::warn!(error = %e, "failed to list during purge");
                    self.record_s3_list_error(&e);
                    PurgeItem::ListFailed
                }
                // The grammar's verdict on the key: an owner marker or an index entry of one incarnation, nothing else (`key_grammar::purge_allowed_inc`).
                // The typed target the delete takes is minted from the same verdict.
                Ok(meta) => match glidefs_kernels::purge_gate::purge_gate_in(
                    db,
                    &self.base_path,
                    meta.location.as_ref(),
                )
                .filter(|_| {
                    glidefs_kernels::key_grammar::purge_allowed_inc(
                        self.base_path.as_bytes(),
                        db.as_bytes(),
                        meta.location.as_ref().as_bytes(),
                    )
                }) {
                    None => {
                        tracing::error!(key = %meta.location, "purge refused a key");
                        PurgeItem::Refused
                    }
                    Some(target) => match self
                        .object_store
                        .delete(&ObjectPath::from(target.key()))
                        .await
                    {
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => PurgeItem::Gone,
                        Err(e) => {
                            tracing::warn!(key = %meta.location, error = %e, "failed to delete during purge");
                            PurgeItem::DeleteFailed
                        }
                    },
                },
            };
            tally = tally_step(tally, item);
        }
        match purge_verdict(tally) {
            PurgeVerdict::Done => Ok(()),
            PurgeVerdict::ListFailed => Err(ContentStoreError::PurgeIncomplete(
                "a listing under the incarnation failed",
            )),
            PurgeVerdict::DeleteFailed => Err(ContentStoreError::PurgeIncomplete(
                "a delete under the incarnation failed",
            )),
            PurgeVerdict::Refused => Err(ContentStoreError::PurgeIncomplete(
                "the purge gate refused a key under the incarnation",
            )),
        }
    }

    /// The owner markers of one incarnation: `so/{h}/{vol}/{inc}/` (`purge_plan::Next::DeleteSo`), for [`Self::delete_all_snapshots`].
    pub fn owner_markers_prefix(&self, name: &str, inc: u128) -> ObjectPath {
        ObjectPath::from(format!(
            "{}/{}",
            self.base_path,
            snapshot_owners_prefix(name, inc)
        ))
    }

    /// The snapshot index entries of one incarnation: `ix/{vol}/{inc}/` (`purge_plan::Next::DeleteIx`), for [`Self::delete_all_snapshots`].
    pub fn index_entries_prefix(&self, db: &str, name: &str, inc: u128) -> ObjectPath {
        super::registry::snapshot_index_prefix(db, name, inc)
    }

    /// Fetch a byte range from an S3 key.
    ///
    /// Core implementation for all range-read operations. Checks the circuit
    /// breaker, acquires a download semaphore permit, spawns the S3 call onto
    /// the tokio runtime (required for non-tokio executors like ublk), and
    /// records the result to the circuit breaker.
    async fn get_range_from_key(
        &self,
        key: &str,
        offset: u32,
        comp_length: u32,
    ) -> Result<bytes::Bytes, ContentStoreError> {
        self.check_circuit()?;
        let sem = self.download_semaphore.clone();
        let store = Arc::clone(&self.object_store);
        let path = ObjectPath::from(key.to_string());
        let start = u64::from(offset);
        let end = start + u64::from(comp_length);
        let s3_result = tokio::spawn(async move {
            let _permit = match &sem {
                Some(s) => Some(
                    s.acquire()
                        .await
                        .map_err(|_| object_store::Error::Generic {
                            store: "semaphore",
                            source: "download semaphore closed".into(),
                        })?,
                ),
                None => None,
            };
            store.get_range(&path, start..end).await
        })
        .await
        .map_err(|e| {
            ContentStoreError::ObjectStore(object_store::Error::Generic {
                store: "tokio-spawn",
                source: Box::new(e),
            })
        })?;
        self.record_s3_result(&s3_result);
        Ok(s3_result?)
    }

    /// Fetch the last `suffix_len` bytes from an S3 key.
    ///
    /// Used for reading footer-indexed pack data (GLPK v3). Same semaphore +
    /// circuit breaker pattern as `get_range_from_key`.
    async fn get_suffix_from_key(
        &self,
        key: &str,
        suffix_len: u64,
    ) -> Result<bytes::Bytes, ContentStoreError> {
        self.check_circuit()?;
        let sem = self.download_semaphore.clone();
        let store = Arc::clone(&self.object_store);
        let path = ObjectPath::from(key.to_string());
        let s3_result = tokio::spawn(async move {
            let _permit = match &sem {
                Some(s) => Some(
                    s.acquire()
                        .await
                        .map_err(|_| object_store::Error::Generic {
                            store: "semaphore",
                            source: "download semaphore closed".into(),
                        })?,
                ),
                None => None,
            };
            let opts = GetOptions {
                range: Some(GetRange::Suffix(suffix_len)),
                ..Default::default()
            };
            let response = store.get_opts(&path, opts).await?;
            response.bytes().await
        })
        .await
        .map_err(|e| {
            ContentStoreError::ObjectStore(object_store::Error::Generic {
                store: "tokio-spawn",
                source: Box::new(e),
            })
        })?;
        self.record_s3_result(&s3_result);
        Ok(s3_result?)
    }

    /// List all .pack files for a given chunk index.
    #[allow(dead_code)]
    pub async fn list_chunk_packs(&self, chunk_idx: u32) -> Result<Vec<String>, ContentStoreError> {
        self.check_circuit()?;
        let prefix_str = format!("{}/chunks/{:04}/", self.base_path, chunk_idx);
        let prefix = ObjectPath::from(prefix_str);
        let mut names = Vec::new();
        let mut stream = self.object_store.list(Some(&prefix));
        while let Some(result) = stream.next().await {
            let meta = match result {
                Ok(m) => m,
                Err(e) => {
                    self.record_s3_list_error(&e);
                    return Err(e.into());
                }
            };
            if let Some(filename) = meta.location.filename()
                && filename.ends_with(".pack")
            {
                names.push(filename.to_string());
            }
        }
        if let Some(cb) = &self.circuit_breaker {
            cb.record_success();
        }
        Ok(names)
    }

    /// Upload a base's boot SET — the bounded, precise boot working set (a device
    /// block list, [`serialize_block_list`](super::manifest::serialize_block_list)).
    /// Stored beside the base manifest as `bases/{name}.boot-set`. Consumed by the
    /// device-open precise warm for non-EROFS images (which cannot reorder).
    pub async fn put_boot_set(&self, name: &str, data: Vec<u8>) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/manifests/bases/{}.boot-set", self.base_path, name);
        let path = ObjectPath::from(key);
        let result = self.object_store.put(&path, PutPayload::from(data)).await;
        self.record_s3_result(&result);
        result?;
        debug!(name = %name, "uploaded boot set");
        Ok(())
    }

    /// Download a base's boot set. Returns `None` if absent (e.g. an EROFS base,
    /// which carries its hint as the manifest `prefetch_len` instead).
    pub async fn get_boot_set(&self, name: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/manifests/bases/{}.boot-set", self.base_path, name);
        let path = ObjectPath::from(key);
        let result = self.object_store.get(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(response) => Ok(Some(response.bytes().await?.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Upload a base's boot-set metadata sidecar (`bases/{name}.boot-set.meta`):
    /// the fingerprint + provenance that makes `glidefs profile` idempotent. A
    /// separate object from the (potentially large) block list, so the skip-check
    /// is a cheap small read. The commit marker — write it LAST.
    pub async fn put_boot_set_meta(
        &self,
        name: &str,
        data: Vec<u8>,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/manifests/bases/{}.boot-set.meta", self.base_path, name);
        let result = self
            .object_store
            .put(&ObjectPath::from(key), PutPayload::from(data))
            .await;
        self.record_s3_result(&result);
        result?;
        Ok(())
    }

    /// Download a base's boot-set metadata sidecar. `None` if never profiled.
    pub async fn get_boot_set_meta(
        &self,
        name: &str,
    ) -> Result<Option<Vec<u8>>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/manifests/bases/{}.boot-set.meta", self.base_path, name);
        let result = self.object_store.get(&ObjectPath::from(key)).await;
        self.record_s3_result(&result);
        match result {
            Ok(response) => Ok(Some(response.bytes().await?.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Upload a base's run spec (`bases/{name}.runspec`): the entrypoint argv/env/
    /// workdir/fs_type recorded at bless time so a later, decoupled `glidefs
    /// profile` can reconstruct the exact boot command without re-resolving the
    /// OCI image.
    pub async fn put_runspec(&self, name: &str, data: Vec<u8>) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/manifests/bases/{}.runspec", self.base_path, name);
        let result = self
            .object_store
            .put(&ObjectPath::from(key), PutPayload::from(data))
            .await;
        self.record_s3_result(&result);
        result?;
        Ok(())
    }

    /// Download a base's run spec. `None` if bless didn't record one.
    pub async fn get_runspec(&self, name: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/manifests/bases/{}.runspec", self.base_path, name);
        let result = self.object_store.get(&ObjectPath::from(key)).await;
        self.record_s3_result(&result);
        match result {
            Ok(response) => Ok(Some(response.bytes().await?.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// List all manifest names under `manifests/` (not just bases).
    ///
    /// Returns paths relative to `manifests/`, e.g. `"vm1"`, `"bases/ubuntu-22.04"`.
    /// Filters out the `.boot-set` sidecar (and legacy `.hot-set`).
    pub async fn list_all_manifests(&self) -> Result<Vec<String>, ContentStoreError> {
        self.check_circuit()?;
        let prefix_str = format!("{}/manifests/", self.base_path);
        let prefix = ObjectPath::from(prefix_str.clone());
        let mut names = Vec::new();
        let mut stream = self.object_store.list(Some(&prefix));
        while let Some(result) = stream.next().await {
            let meta = match result {
                Ok(m) => m,
                Err(e) => {
                    self.record_s3_list_error(&e);
                    return Err(e.into());
                }
            };
            let path_str = meta.location.to_string();
            // Extract path relative to manifests/
            if let Some(relative) = path_str.strip_prefix(&prefix_str) {
                if is_manifest_sidecar(relative) {
                    continue;
                }
                if !relative.is_empty() {
                    names.push(relative.to_string());
                }
            }
        }
        if let Some(cb) = &self.circuit_breaker {
            cb.record_success();
        }
        Ok(names)
    }

    /// Check if a chunk pack exists in S3 (HEAD request, no data transfer).
    ///
    /// Used by cross-export dedup: if a content-addressed pack already exists
    /// (uploaded by another export sharing the same prefix), skip the upload.
    #[instrument(skip(self), fields(chunk_idx, pack_id))]
    pub async fn head_chunk_pack(
        &self,
        chunk_idx: u32,
        pack: PackRef,
    ) -> Result<bool, ContentStoreError> {
        self.check_circuit()?;
        let key = pack.key(&self.base_path, chunk_idx);
        let path = ObjectPath::from(key);
        let result = self.object_store.head(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Upload a chunk pack to S3 (non-streaming; tests, benches and `test-utils` only).
    ///
    /// S3 key: `{base_path}/chunks/{chunk_idx:04}/{pack_id:016x}.pack`
    #[cfg(any(test, feature = "test-utils"))]
    #[instrument(skip(self, data), fields(chunk_idx, pack_id, size = data.len()))]
    pub async fn put_chunk_pack(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
        data: Vec<u8>,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let _permit = match &self.upload_semaphore {
            Some(sem) => Some(
                sem.acquire()
                    .await
                    .map_err(|_| ContentStoreError::SemaphoreClosed)?,
            ),
            None => None,
        };
        let key = format!(
            "{}/chunks/{:04}/{:016x}.pack",
            self.base_path, chunk_idx, pack_id
        );
        let path = ObjectPath::from(key);
        let payload = PutPayload::from(data);
        let result = self.object_store.put(&path, payload).await;
        self.record_s3_result(&result);
        result?;
        debug!("uploaded chunk pack");
        Ok(())
    }

    /// Multipart upload cutoff: packs smaller than this use a single PUT
    /// (1 S3 request) instead of multipart (3 requests). S3's minimum part
    /// size for multipart is 5 MB, so anything below that gains nothing
    /// from multipart and just wastes requests.
    const MULTIPART_CUTOFF: usize = 5 * 1024 * 1024;

    /// Upload a chunk pack to S3.
    ///
    /// Small packs (< 5 MB) use a single PUT with `PutMode::Create` for
    /// content-addressed dedup: if the pack already exists (same content →
    /// same pack_id → same S3 key), the PUT is skipped (returns Ok).
    ///
    /// Large packs use multipart upload for streaming.
    ///
    /// Returns the index entries for inserting into `PackIndexCache`.
    #[instrument(skip(self, blocks), fields(chunk_idx, pack_id, block_count = blocks.len()))]
    pub async fn stream_chunk_pack(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
        blocks: Vec<(super::block_map::Blake3Hash, u32, bytes::Bytes)>,
        chunk_size: u32,
        owner: &PublishOwner,
    ) -> Result<(super::pack::PackId, Vec<super::pack::PackIndexEntry>), ContentStoreError> {
        self.check_circuit()?;
        // A key a collector has claimed is retired: the pack goes under a fresh id (same bytes), and the caller names that id.
        let mut attempt = 0u32;
        loop {
            let id = fresh_pack_id(pack_id, attempt);
            let path = ObjectPath::from(format!(
                "{}/chunks/{:04}/{:016x}.pack",
                self.base_path, chunk_idx, id
            ));
            // The marker goes down BEFORE the first byte of the pack: from here until the manifest naming the pack is published, no
            // collector deletes it (`gc_liveness`). Whatever happens next, a failed upload removes it.
            let marker = self.put_marker(chunk_idx, id, owner).await?;
            // A collector that claimed the key before the marker was down may delete the pack and drop its claim between our upload and the
            // claims listing below; the listing then reads free. So after a free listing the pack is looked at once more
            // (`gc_liveness::head_verdict`): present, it is safe (a claim made after the listing lists our marker); gone, it is uploaded again.
            let mut absent = 0u32;
            let (entries, verdict) = loop {
                let entries = match self.upload_pack(&blocks, chunk_size, &path).await {
                    Ok(entries) => entries,
                    Err(e) => {
                        self.release_marker(marker).await;
                        return Err(e);
                    }
                };
                // The marker is down and the pack is stored: the claims on the key tell whether a collector may delete it
                // (`gc_liveness::upload_verdict`: a claim made after this listing lists our marker and leaves the pack).
                let claim = match self.claims_standing(chunk_idx, id).await {
                    Ok(c) => c,
                    Err(e) => {
                        self.release_marker(marker).await;
                        return Err(e);
                    }
                };
                let verdict = upload_verdict(claim, attempt, MAX_PACK_ID_ATTEMPTS);
                if verdict != UploadVerdict::Proceed {
                    break (entries, verdict);
                }
                let present = match self.pack_present(&path).await {
                    Ok(p) => p,
                    Err(e) => {
                        self.release_marker(marker).await;
                        return Err(e);
                    }
                };
                absent += u32::from(!present);
                match head_verdict(present, absent) {
                    HeadVerdict::Commit => break (entries, verdict),
                    HeadVerdict::Reupload => {
                        warn!(
                            chunk_idx,
                            pack_id = id,
                            absent,
                            "pack deleted between its upload and its claims listing: uploading again"
                        );
                    }
                    HeadVerdict::GiveUp => {
                        warn!(
                            chunk_idx,
                            pack_id = id,
                            absent,
                            "pack deleted after every upload: giving up"
                        );
                        self.release_marker(marker).await;
                        return Err(ContentStoreError::PackMissing {
                            chunk_idx,
                            pack_id: id,
                        });
                    }
                }
            };
            match verdict {
                UploadVerdict::Proceed => {
                    self.pending_markers.lock().push((marker, chunk_idx, id));
                    return Ok((id, entries));
                }
                UploadVerdict::FreshId => {
                    // The pack at the claimed key stays for the collector; our marker goes.
                    self.release_marker(marker).await;
                    attempt += 1;
                }
                UploadVerdict::GiveUp => {
                    self.release_marker(marker).await;
                    return Err(ContentStoreError::PackClaimed {
                        chunk_idx,
                        pack_id: id,
                    });
                }
            }
        }
    }

    /// Upload a pack named `name`: a `p/` ref goes to its slot key (`put_volume_pack`), a `chunks/` ref (a base image's pack) through the
    /// marker and claim protocol (`stream_chunk_pack`), which may name the pack under a fresh id if a collector had claimed the key. Returns
    /// the ref the pack is stored under.
    pub async fn put_pack(
        &self,
        name: PackRef,
        chunk_idx: u32,
        blocks: Vec<(super::block_map::Blake3Hash, u32, bytes::Bytes)>,
        chunk_size: u32,
        owner: &PublishOwner,
    ) -> Result<(PackRef, Vec<super::pack::PackIndexEntry>), ContentStoreError> {
        match name {
            PackRef::Vol { .. } => {
                Ok((name, self.put_volume_pack(name, &blocks, chunk_size).await?))
            }
            PackRef::Chunk(id) => {
                let (id, entries) = self
                    .stream_chunk_pack(chunk_idx, id, blocks, chunk_size, owner)
                    .await?;
                Ok((PackRef::Chunk(id), entries))
            }
        }
    }

    /// Upload a volume's pack at `p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}` (layout v5.1, s3): `name` is the ref `PackSlot::name` returned for these
    /// blocks. No marker and no claim: the slot rule keeps the key (a collector deletes it only when no root names it and it is not pending),
    /// and the key holds one byte string, so a create-only `AlreadyExists` is the same pack (`upload_pack` verifies it with a HEAD).
    ///
    /// Returns the index entries for `PackIndexCache`.
    #[instrument(skip(self, blocks), fields(%name, block_count = blocks.len()))]
    pub async fn put_volume_pack(
        &self,
        name: PackRef,
        blocks: &[(super::block_map::Blake3Hash, u32, bytes::Bytes)],
        chunk_size: u32,
    ) -> Result<Vec<super::pack::PackIndexEntry>, ContentStoreError> {
        self.check_circuit()?;
        if !matches!(name, PackRef::Vol { .. }) {
            return Err(ContentStoreError::ObjectStore(
                object_store::Error::Generic {
                    store: "pack-put",
                    source: format!("{name}: a volume pack is named by a p/ ref").into(),
                },
            ));
        }
        debug_assert_eq!(
            name.cid(),
            super::pack::content_pack_id(blocks),
            "the key's cid is the pack's content id"
        );
        let path = ObjectPath::from(name.key(&self.base_path, 0));
        self.upload_pack(blocks, chunk_size, &path).await
    }

    /// Whether the pack is stored: a HEAD. An answer that is not a 404 is an error, never "absent".
    async fn pack_present(&self, path: &ObjectPath) -> Result<bool, ContentStoreError> {
        let r = self.object_store.head(path).await;
        self.record_s3_result(&r);
        match r {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Upload the pack's bytes at `path`: one PUT (small, `PutMode::Create`: an existing identical pack is a dedup hit) or multipart.
    async fn upload_pack(
        &self,
        blocks: &[(super::block_map::Blake3Hash, u32, bytes::Bytes)],
        chunk_size: u32,
        path: &ObjectPath,
    ) -> Result<Vec<super::pack::PackIndexEntry>, ContentStoreError> {
        // Estimate pack size: header + compressed data + index + trailer.
        let data_bytes: usize = blocks.iter().map(|(_, _, c)| c.len()).sum();
        let estimated_size = super::pack::PACK_HEADER_SIZE
            + data_bytes
            + blocks.len() * super::pack::PACK_INDEX_ENTRY_SIZE
            + super::pack::TRAILER_SIZE;

        if estimated_size < Self::MULTIPART_CUTOFF {
            // Small pack: assemble in memory, single PUT with PutMode::Create.
            let owned_blocks: Vec<(super::block_map::Blake3Hash, u32, Vec<u8>)> = blocks
                .iter()
                .map(|(h, co, b)| (*h, *co, b.to_vec()))
                .collect();
            let (pack_bytes, entries) = super::pack::assemble_pack(owned_blocks, chunk_size)
                .map_err(|e| {
                    ContentStoreError::ObjectStore(object_store::Error::Generic {
                        store: "pack-assemble",
                        source: Box::new(e),
                    })
                })?;
            let size = pack_bytes.len() as u64;
            let payload = PutPayload::from(bytes::Bytes::from(pack_bytes));
            let opts = PutOptions::from(PutMode::Create);
            // A small pack is exactly one PUT request -> one global write permit.
            let _permit = match &self.upload_semaphore {
                Some(sem) => Some(
                    sem.acquire()
                        .await
                        .map_err(|_| ContentStoreError::SemaphoreClosed)?,
                ),
                None => None,
            };
            // `AlreadyExists` does not prove the pack is in the store: S3 answers a create-only PUT with 409 ConditionalRequestConflict when
            // another operation on the key (a collector's DELETE) overlaps it, and the client maps that to `AlreadyExists`. So it is verified
            // with a HEAD; `pack_put::after_exists` decides (stored only if present at the pack's size; absent: create again, bounded by
            // `attempts::Site::PackCreate`; anything else: an error, the pack is not reported stored).
            use glidefs_kernels::pack_put::{Probe, Verdict, after_exists};
            let mut failed = 0u32;
            loop {
                let result = self
                    .object_store
                    .put_opts(path, payload.clone(), opts.clone())
                    .await;
                match &result {
                    Ok(_) => {
                        self.record_s3_result(&result);
                        debug!("uploaded chunk pack (single PUT)");
                        break;
                    }
                    Err(object_store::Error::AlreadyExists { .. }) => {
                        failed += 1;
                        let head = self.object_store.head(path).await;
                        let probe = match &head {
                            Ok(meta) => Probe::Present {
                                size_matches: meta.size == size,
                            },
                            Err(object_store::Error::NotFound { .. }) => Probe::Absent,
                            Err(_) => Probe::Unknown,
                        };
                        self.record_s3_result(&head);
                        match after_exists(probe, failed) {
                            Verdict::Stored => {
                                debug!("chunk pack already exists at its size (dedup hit)");
                                break;
                            }
                            Verdict::Create => {
                                tracing::warn!(key = %path, failed, "a create-only pack PUT answered already-exists and the key is absent: created again");
                            }
                            Verdict::Fail => {
                                tracing::error!(key = %path, failed, ?probe, "a create-only pack PUT answered already-exists and the pack is not verified in the store: not stored");
                                return Err(ContentStoreError::ObjectStore(object_store::Error::Generic {
                                    store: "pack-put",
                                    source: format!("{path}: already-exists answered but the pack is not verified in the store ({probe:?}, try {failed})").into(),
                                }));
                            }
                        }
                    }
                    Err(_) => {
                        self.record_s3_result(&result);
                        result?;
                    }
                }
            }
            Ok(entries)
        } else {
            // Large pack: stream via multipart. Each part PUT takes one permit
            // from the shared upload semaphore (see BoundedMultipart), so total
            // in-flight PUTs across all packs/exports never exceeds the global
            // limit — the pack can't fan out into unbounded connections.
            use super::pack::{BoundedMultipart, stream_pack_to_writer};

            // The completion is create-only (`If-None-Match: *`, CT 2.6): it can never replace an object. A key that already holds one answers
            // `AlreadyExists` from `finish` (after the upload was aborted); `pack_put::after_exists` decides, as for the small pack's PUT: stored
            // only if present at the pack's size, absent: stream it again (bounded by `attempts::Site::PackCreate`), anything else: an error.
            use glidefs_kernels::pack_put::{Probe, Verdict, after_exists};
            let size = estimated_size as u64;
            let mut failed = 0u32;
            let entries = loop {
                let upload = self
                    .object_store
                    .put_multipart_opts(path, PutMultipartOptions::default())
                    .await;
                self.record_s3_result(&upload);
                let upload = upload?;

                let mut writer = BoundedMultipart::new(upload, self.upload_semaphore.clone());
                let entries =
                    match stream_pack_to_writer(blocks.to_vec(), chunk_size, &mut writer).await {
                        Ok(entries) => entries,
                        Err(e) => {
                            // The upload exists: abort it (awaited, so no part outlives this call) before the error leaves.
                            writer.abort().await;
                            return Err(ContentStoreError::ObjectStore(
                                object_store::Error::Generic {
                                    store: "pack-stream",
                                    source: Box::new(e),
                                },
                            ));
                        }
                    };

                let finish_result = writer.finish().await;
                match &finish_result {
                    Err(object_store::Error::AlreadyExists { .. }) => {
                        failed += 1;
                        let head = self.object_store.head(path).await;
                        let probe = match &head {
                            Ok(meta) => Probe::Present {
                                size_matches: meta.size == size,
                            },
                            Err(object_store::Error::NotFound { .. }) => Probe::Absent,
                            Err(_) => Probe::Unknown,
                        };
                        self.record_s3_result(&head);
                        match after_exists(probe, failed) {
                            Verdict::Stored => {
                                debug!(
                                    "chunk pack already exists at its size (dedup hit, multipart completion refused)"
                                );
                                break entries;
                            }
                            Verdict::Create => {
                                tracing::warn!(key = %path, failed, "a create-only multipart completion answered already-exists and the key is absent: streamed again");
                            }
                            Verdict::Fail => {
                                tracing::error!(key = %path, failed, ?probe, "a create-only multipart completion answered already-exists and the pack is not verified in the store: not stored");
                                return Err(ContentStoreError::ObjectStore(object_store::Error::Generic {
                                    store: "pack-put",
                                    source: format!("{path}: already-exists answered but the pack is not verified in the store ({probe:?}, try {failed})").into(),
                                }));
                            }
                        }
                    }
                    _ => {
                        self.record_s3_result(&finish_result);
                        finish_result?;
                        break entries;
                    }
                }
            };
            debug!("streamed chunk pack (multipart)");
            Ok(entries)
        }
    }

    /// Fetch a single compressed block from a chunk pack via S3 range request.
    ///
    /// S3 key: `{base_path}/chunks/{chunk_idx:04}/{pack_id:016x}.pack`
    #[instrument(skip(self), fields(chunk_idx, %pack, offset, comp_length))]
    pub async fn get_chunk_block(
        &self,
        chunk_idx: u32,
        pack: PackRef,
        offset: u32,
        comp_length: u32,
    ) -> Result<bytes::Bytes, ContentStoreError> {
        let key = pack.key(&self.base_path, chunk_idx);
        self.get_range_from_key(&key, offset, comp_length).await
    }

    /// Fetch the GLPK v3 pack index from S3 via adaptive suffix read.
    ///
    /// Uses a two-phase strategy to minimize bandwidth:
    /// 1. Small suffix read (16 KB) — covers typical packs (≤500 blocks).
    /// 2. If the pack has more blocks than the initial suffix can hold, a
    ///    precise second read fetches exactly the remaining index bytes.
    ///
    /// For the common case (≤500 blocks, ~14 KB index), this transfers ~16 KB
    /// instead of the previous fixed 896 KB — a ~56× reduction.
    ///
    /// S3 key: `{base_path}/chunks/{chunk_idx:04}/{pack_id:016x}.pack`
    #[instrument(skip(self), fields(chunk_idx, %pack))]
    pub async fn get_pack_index(
        &self,
        chunk_idx: u32,
        pack: PackRef,
    ) -> Result<Vec<super::pack::PackIndexEntry>, ContentStoreError> {
        use super::pack::{PACK_INDEX_ENTRY_SIZE, TRAILER_SIZE, parse_pack_index};

        let key = pack.key(&self.base_path, chunk_idx);

        // Phase 1: small suffix read sized for typical packs (≤500 blocks).
        // 500 × 28 + 8 = 14,008 bytes. Round up to 16 KB for alignment.
        const INITIAL_SUFFIX: u64 = 16 * 1024;

        let data = self.get_suffix_from_key(&key, INITIAL_SUFFIX).await?;

        match parse_pack_index(&data) {
            Ok(index) => return Ok(index.entries),
            Err(e) => {
                // Check if this is a "suffix too small" error (pack has more
                // blocks than our initial read covered). Any other parse error
                // is a real failure.
                let msg = e.to_string();
                if !msg.contains("suffix too small") {
                    return Err(ContentStoreError::ObjectStore(
                        object_store::Error::Generic {
                            store: "pack-index",
                            source: Box::new(e),
                        },
                    ));
                }
            }
        }

        // Phase 2: we know the trailer is in `data`, so extract block_count
        // from the last 8 bytes and do a precise suffix read.
        if data.len() < TRAILER_SIZE {
            return Err(ContentStoreError::ObjectStore(
                object_store::Error::Generic {
                    store: "pack-index",
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "suffix too small for trailer",
                    )),
                },
            ));
        }
        let trailer_start = data.len() - TRAILER_SIZE;
        let block_count = u64::from(u16::from_le_bytes([
            data[trailer_start],
            data[trailer_start + 1],
        ]));
        let precise_suffix = block_count * PACK_INDEX_ENTRY_SIZE as u64 + TRAILER_SIZE as u64;

        debug!(
            block_count,
            precise_suffix, "pack index exceeded initial suffix, fetching precise size"
        );

        let data = self.get_suffix_from_key(&key, precise_suffix).await?;

        let index = parse_pack_index(&data).map_err(|e| {
            ContentStoreError::ObjectStore(object_store::Error::Generic {
                store: "pack-index",
                source: Box::new(e),
            })
        })?;

        Ok(index.entries)
    }

    fn pack_prefix(&self, chunk_idx: u32, pack_id: super::pack::PackId) -> String {
        format!(
            "{}/chunks/{:04}/{:016x}.pack.",
            self.base_path, chunk_idx, pack_id
        )
    }

    /// A collector's claim on a pack key: `{pack}.pack.claim.{token}`, one key per collector token, so collectors never contend and no
    /// collector removes another's.
    fn claim_path(&self, chunk_idx: u32, pack_id: super::pack::PackId, token: u64) -> ObjectPath {
        ObjectPath::from(format!(
            "{}claim.{}",
            self.pack_prefix(chunk_idx, pack_id),
            token
        ))
    }

    /// Delete the marker of an upload that did not go on to a publish. A delete the store did not confirm leaves the marker owed
    /// (`object_owner::marker_fate`): it is kept in `stranded_markers`, logged at error level, and deleted again by the next publish
    /// ([`Self::retry_stranded_markers`]); it is never dropped quietly, because a marker stands between the collector and its pack for as long
    /// as the volume holds the token that wrote it (`gc_liveness::marker_reclaimable`).
    async fn release_marker(&self, marker: ObjectPath) {
        use glidefs_kernels::object_owner::{MarkerDelete, MarkerFate, marker_fate};
        let result = self.object_store.delete(&marker).await;
        self.record_s3_result(&result);
        let deleted = match result {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => MarkerDelete::Gone,
            Err(e) => {
                tracing::error!(marker = %marker, error = %e, "could not delete the marker of a failed upload; it pins its pack until a later publish deletes it");
                MarkerDelete::Failed
            }
        };
        if marker_fate(deleted) == MarkerFate::Owed {
            self.stranded_markers.lock().push(marker);
            OWED_MARKERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Delete again every marker an earlier failed delete left owed. Called by each publish; a marker the store still will not delete stays owed.
    async fn retry_stranded_markers(&self) {
        let owed = std::mem::take(&mut *self.stranded_markers.lock());
        // Each one is counted again by `release_marker` if the store still will not delete it.
        OWED_MARKERS.fetch_sub(owed.len() as u64, std::sync::atomic::Ordering::Relaxed);
        for marker in owed {
            self.release_marker(marker).await;
        }
    }

    /// Markers of failed uploads whose delete is still owed by THIS store (the process total is [`owed_markers`], `glidefs_owed_markers`).
    pub fn stranded_marker_count(&self) -> usize {
        self.stranded_markers.lock().len()
    }

    /// Put the pending-publish marker of an upload (idempotent: the same owner and pack give the same key).
    async fn put_marker(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
        owner: &PublishOwner,
    ) -> Result<ObjectPath, ContentStoreError> {
        let path = ObjectPath::from(format!(
            "{}{}.mk",
            self.pack_prefix(chunk_idx, pack_id),
            owner.token()
        ));
        let result = self
            .object_store
            .put(&path, PutPayload::from_static(b""))
            .await;
        self.record_s3_result(&result);
        if let Err(e) = result {
            // A PUT that errored may have landed (its response lost): the caller never learns the key, so nothing else would delete it, and a
            // marker stands between the collector and its pack for as long as the volume holds the token. Delete it here; a delete that fails
            // too is owed (`release_marker`: `stranded_markers`, `glidefs_owed_markers`).
            self.release_marker(path).await;
            return Err(e.into());
        }
        Ok(path)
    }

    /// The claims standing on the key (any collector's, crashed or not): `Claimed` if there is one.
    pub async fn claims_standing(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
    ) -> Result<Slot, ContentStoreError> {
        Ok(if self.list_claims(chunk_idx, pack_id).await?.is_empty() {
            Slot::Free
        } else {
            Slot::Claimed
        })
    }

    /// The claims on a pack key: `(key, collector token)`.
    pub async fn list_claims(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
    ) -> Result<Vec<(ObjectPath, u64)>, ContentStoreError> {
        let prefix = format!("{}claim.", self.pack_prefix(chunk_idx, pack_id));
        let dir = ObjectPath::from(format!("{}/chunks/{:04}", self.base_path, chunk_idx));
        let mut stream = self.object_store.list_with_offset(
            Some(&dir),
            &ObjectPath::from(
                self.pack_prefix(chunk_idx, pack_id)
                    .trim_end_matches('.')
                    .to_string(),
            ),
        );
        let mut out = Vec::new();
        while let Some(meta) = stream.next().await {
            let key = meta?.location;
            let name = key.to_string();
            match name.strip_prefix(&prefix) {
                Some(rest) => out.push((key.clone(), rest.parse().unwrap_or(0))),
                None if name.as_str() > prefix.as_str() => break,
                None => {}
            }
        }
        Ok(out)
    }

    /// The collector's own claim on the key. Always its own key, so it never loses to another collector. Create-if-absent ([`put_claim`]):
    /// a claim of another pass under the same token is refused ([`ContentStoreError::PackClaimStanding`]) and never touched.
    pub async fn claim_pack(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
        token: u64,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        self.settle_takebacks().await;
        let path = self.claim_path(chunk_idx, pack_id, token);
        let end = put_claim(
            &self.object_store,
            &path,
            token,
            if cfg!(feature = "mut_pack_claim_plain_put") {
                PutMode::Overwrite
            } else {
                PutMode::Create
            },
        )
        .await;
        match end {
            ClaimEnd::Held => {
                self.record_s3_result(&Ok(()));
                Ok(())
            }
            ClaimEnd::Standing => {
                self.record_s3_result(&Ok(()));
                Err(ContentStoreError::PackClaimStanding {
                    chunk_idx,
                    pack_id,
                    token,
                })
            }
            ClaimEnd::Failed(e) => {
                let failed: Result<(), object_store::Error> = Err(e);
                self.record_s3_result(&failed);
                // The collector treats an errored claim as no claim and never clears it: a landed one would retire the key for every writer.
                self.take_back(&path, "pack claim").await;
                failed.map_err(ContentStoreError::from)
            }
        }
    }

    /// A root a copy landed is taken back: a cut's snapshot or a live tag whose copy epoch could not be moved (`note_copy` failed), taken back
    /// before the head's flush lock is released, so no root the epoch never covered outlives the lock. A delete the store does not confirm leaves the key
    /// owed (counted in `take_backs_failed`, logged at error, retried by `settle_takebacks`); [`Self::snapshot_owed`] says whether it still is.
    pub async fn take_back_snapshot(&self, name: &str, inc: u128, sequence: u64) -> bool {
        let path = ObjectPath::from(format!(
            "{}/{}",
            self.base_path,
            snapshot_s3_key(name, inc, sequence)
        ));
        let owed = self
            .delete_or_owe(&path, "snapshot whose copy epoch could not be moved")
            .await;
        if owed {
            TAKE_BACKS_FAILED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        owed
    }

    /// [`Self::take_back_snapshot`] for a tag (`manifests/{tag}`): also a snapshot's tag whose source was deleted before the recheck.
    pub async fn take_back_tag(&self, tag: &str) -> bool {
        let path = ObjectPath::from(format!("{}/{}", self.base_path, manifest_s3_key(tag)));
        let owed = self
            .delete_or_owe(&path, "tag whose copy epoch could not be moved")
            .await;
        if owed {
            TAKE_BACKS_FAILED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        owed
    }

    /// Whether the snapshot's take-back delete is still owed after one more try: such a snapshot is not served (an owned-cut retry must not
    /// answer a cut the epoch never covered).
    pub async fn snapshot_owed(&self, name: &str, inc: u128, sequence: u64) -> bool {
        let path = ObjectPath::from(format!(
            "{}/{}",
            self.base_path,
            snapshot_s3_key(name, inc, sequence)
        ));
        if !self.owed_takebacks.lock().contains(&path) {
            return false;
        }
        self.settle_takebacks().await;
        self.owed_takebacks.lock().contains(&path)
    }

    /// Whether the snapshot may be listed, read for a fork or restored: not while a take-back of it is owed (`gc_hop::snapshot_visible`).
    /// Read-only and synchronous, so the listing and the fork's reads consult the same fence a cut's refusal sets.
    fn snapshot_visible(&self, name: &str, inc: u128, sequence: u64) -> bool {
        let path = ObjectPath::from(format!(
            "{}/{}",
            self.base_path,
            snapshot_s3_key(name, inc, sequence)
        ));
        let owed = self.owed_takebacks.lock().contains(&path);
        glidefs_kernels::gc_hop::snapshot_visible(owed)
    }

    /// This store is opened on a head, `existing` when the store already held its manifest: the process that held it may have died between
    /// landing a cut and moving the epoch, which a new head (no manifest, so no root of its own) cannot have done. The kernel decides.
    pub fn opened_on_head(&self, existing: bool) {
        if glidefs_kernels::gc_hop::unfenced_on_open(existing) {
            self.unfenced
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A cut landed its snapshot and its bump's result is `bump_ok`: a failed bump leaves a root the epoch never covered, whatever became of
    /// the take-back.
    pub fn note_cut_bump(&self, bump_ok: bool) {
        if glidefs_kernels::gc_hop::unfenced_after_cut(bump_ok) {
            self.unfenced
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Whether this head still owes the epoch a bump.
    pub fn is_unfenced(&self) -> bool {
        self.unfenced.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Before a manifest publish (the head may drop a pack): move the epoch if a landed root is not covered, and publish nothing if it cannot
    /// (`gc_hop::publish_fence`). The bump follows every root that owed it, so it covers them.
    pub(crate) async fn fence_before_publish(&self) -> Result<(), ContentStoreError> {
        use glidefs_kernels::gc_hop::{Fence, publish_fence};
        let owed = self.is_unfenced();
        match publish_fence(owed, None) {
            Fence::Publish => Ok(()),
            Fence::Refuse => Err(ContentStoreError::CopyUnfenced("refused".into())),
            Fence::BumpFirst => {
                let bumped = self.note_copy().await;
                match publish_fence(owed, Some(bumped.is_ok())) {
                    Fence::Publish => {
                        if bumped.is_ok() {
                            self.unfenced
                                .store(false, std::sync::atomic::Ordering::SeqCst);
                        }
                        Ok(())
                    }
                    _ => Err(ContentStoreError::CopyUnfenced(
                        bumped.err().map(|e| e.to_string()).unwrap_or_default(),
                    )),
                }
            }
        }
    }

    /// The pool's copy epoch (`{base}/copy.epoch`): 8 bytes, a fresh random nonzero value per copy, absent until the first copy.
    fn copy_epoch_path(&self) -> ObjectPath {
        ObjectPath::from(format!("{}/copy.epoch", self.base_path))
    }

    /// A cut (and a live tag: a copy of a head under its flush lock) moves the epoch once its root has landed, before the lock is released.
    /// A collector pass reads the epoch before it LISTs a root class and trusts its scan only if it is unchanged after the last read
    /// ([`glidefs_kernels::gc_hop::epoch_stable`], Theorem H): a snapshot that landed after the LIST is not read, and the head it copied may
    /// drop the pack before the collector reads that. A fork, a snapshot's tag and a promote do not write here: the collector's re-LIST of the
    /// manifests finds their roots (`gc_hop::relist_next`). Unconditional (last writer wins): any write moves it, and the value is fresh (axiom
    /// `E-fresh`, 2^-64 repeat). An error fails the copy; a PUT that errored but landed only moves the epoch once more.
    pub async fn note_copy(&self) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        // The epoch is a fence against the collector, written blind on purpose (no CAS): any write moves it, whichever copy lands last.
        let fence_token = glidefs_kernels::gc_hop::epoch_token(rand::random::<u64>());
        let result = self
            .object_store
            .put(
                &self.copy_epoch_path(),
                PutPayload::from(fence_token.to_le_bytes().to_vec()),
            )
            .await;
        self.record_s3_result(&result);
        result?;
        Ok(())
    }

    /// The copy epoch now: `0` when no copy has ever landed in the pool.
    pub async fn copy_epoch(&self) -> Result<u64, ContentStoreError> {
        self.check_circuit()?;
        let result = self.object_store.get(&self.copy_epoch_path()).await;
        self.record_s3_result(&result);
        match result {
            Ok(response) => {
                let bytes = response.bytes().await?;
                let raw: [u8; 8] = bytes.as_ref().try_into().map_err(|_| {
                    ContentStoreError::Undecodable(format!(
                        "copy.epoch is {} bytes, not 8",
                        bytes.len()
                    ))
                })?;
                Ok(u64::from_le_bytes(raw))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// The claim key of a pass, for tests that arrange a standing claim.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn claim_path_for_test(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
        token: u64,
    ) -> ObjectPath {
        self.claim_path(chunk_idx, pack_id, token)
    }

    /// Delete an object whose PUT errored and so may have landed (idempotent: 404 is done). A delete that fails too puts the key on the owed
    /// list (retried by `settle_takebacks`), counts it (`take_backs_failed`) and logs at error: the object is never forgotten. The decision
    /// is `object_owner::marker_fate` (owed iff the store did not confirm the delete), the one `release_marker` runs.
    async fn take_back(&self, path: &ObjectPath, what: &str) {
        if self.delete_or_owe(path, what).await {
            TAKE_BACKS_FAILED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Delete `path` (404 is done); on a failure the key goes on `owed_takebacks`. Returns whether it is owed.
    async fn delete_or_owe(&self, path: &ObjectPath, what: &str) -> bool {
        use glidefs_kernels::object_owner::{MarkerDelete, MarkerFate, marker_fate};
        let result = self.object_store.delete(path).await;
        self.record_s3_result(&result);
        let deleted = match result {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => MarkerDelete::Gone,
            Err(e) => {
                tracing::error!(key = %path, error = %e, "could not take back a {what} whose PUT errored; owed, retried on the next claim or publish");
                MarkerDelete::Failed
            }
        };
        let owed = marker_fate(deleted) == MarkerFate::Owed;
        if owed && !cfg!(feature = "mut_takeback_forgotten") {
            self.owed_takebacks.lock().push(path.clone());
        }
        owed
    }

    /// Retry every owed take-back (idempotent). A key still not gone stays owed (and logs at error again).
    pub async fn settle_takebacks(&self) {
        let owed = std::mem::take(&mut *self.owed_takebacks.lock());
        for path in owed {
            self.delete_or_owe(&path, "owed take-back").await;
        }
    }

    /// Keys still owed a take-back delete.
    pub fn owed_takebacks(&self) -> usize {
        self.owed_takebacks.lock().len()
    }

    /// Drop the collector's own claims (idempotent), in bulk: after its deletes, or on abandon. `keys` are packs this pass holds a claim on
    /// (`claim_pack` returned Ok for each: it created the key with the token as its body, or found it standing with that body). A claim key
    /// ends in the pass's token and tokens are unique per pass, so every key built here is this pass's own: `gc_liveness::claim_removable`
    /// (owner == who) is the rule, and no read of the body is needed to know the owner. Per-key outcomes: a key the store did not confirm gone
    /// is in `failed` (and its error is logged at error); the caller counts it and the claim stays for good (the next pass has a new token).
    pub async fn clear_own_claims(
        &self,
        keys: &[(u32, super::pack::PackId)],
        token: u64,
    ) -> BulkDelete {
        let paths: Vec<ObjectPath> = keys
            .iter()
            .map(|&(c, p)| self.claim_path(c, p, token))
            .collect();
        self.delete_bulk(keys, paths).await
    }

    /// Remove claims an EARLIER pass left, in bulk: `(chunk, pack, token)` of claims `gc_liveness::stale_claim_reapable` approved (the pack is
    /// gone and the claim's pass can no longer act). Idempotent (404 is done). A claim the store did not confirm gone is returned in `failed`
    /// (as its pack key) and logged at error by `delete_bulk`; it stays and the next pass judges it again.
    pub async fn clear_stale_claims(
        &self,
        claims: &[(u32, super::pack::PackId, u64)],
    ) -> BulkDelete {
        let keys: Vec<(u32, super::pack::PackId)> =
            claims.iter().map(|&(c, p, _)| (c, p)).collect();
        let paths: Vec<ObjectPath> = claims
            .iter()
            .map(|&(c, p, t)| self.claim_path(c, p, t))
            .collect();
        self.delete_bulk(&keys, paths).await
    }

    /// Delete the packs a pass decided `Delete`, in bulk (S3 `DeleteObjects`, at most 1000 keys per request). `batch_keys` picks exactly the
    /// `Delete` decisions: no pack decided `Release` is ever sent. A pack already gone is gone (404 is done). Per-key outcomes: `failed` holds
    /// every key the store did not confirm gone (logged at error); the pack stays and the next pass reclaims it.
    pub async fn delete_decided_packs(
        &self,
        decisions: &[(
            u32,
            super::pack::PackId,
            glidefs_kernels::gc_liveness::FinalAction,
        )],
    ) -> BulkDelete {
        let keys = glidefs_kernels::gc_liveness::batch_keys(decisions);
        if keys.is_empty() {
            return BulkDelete::default();
        }
        if let Err(e) = self.check_circuit() {
            return BulkDelete::not_sent(&keys, &e.to_string());
        }
        let paths: Vec<ObjectPath> = keys
            .iter()
            .map(|&(c, p)| ObjectPath::from(PackRef::Chunk(p).key(&self.base_path, c)))
            .collect();
        self.delete_bulk(&keys, paths).await
    }

    /// One bulk delete of `paths` (`keys[i]` names `paths[i]`). A path is gone when the store returned it or answered 404; every other path is
    /// failed, whatever the stream's errors say about which key they belong to (a whole-request failure carries no key).
    async fn delete_bulk(
        &self,
        keys: &[(u32, super::pack::PackId)],
        paths: Vec<ObjectPath>,
    ) -> BulkDelete {
        let (gone, errors) = self.delete_paths(&paths).await;
        let mut out = BulkDelete {
            errors,
            ..BulkDelete::default()
        };
        for (&key, path) in keys.iter().zip(&paths) {
            if gone.contains(path.as_ref()) {
                out.gone.push(key);
            } else {
                out.failed.push(key);
            }
        }
        if !out.failed.is_empty() {
            tracing::error!(failed = out.failed.len(), of = keys.len(), errors = ?out.errors, "a bulk delete left keys in the store");
        }
        out
    }

    /// The bulk request itself: the paths the store confirmed gone (returned, or 404) and the errors it answered with.
    async fn delete_paths(
        &self,
        paths: &[ObjectPath],
    ) -> (std::collections::HashSet<String>, Vec<String>) {
        let input = futures::stream::iter(paths.iter().map(|p| Ok(p.clone()))).boxed();
        let results: Vec<_> = self.object_store.delete_stream(input).collect().await;
        let mut gone = std::collections::HashSet::new();
        let mut errors = Vec::new();
        for r in results {
            self.record_s3_result(&r);
            match r {
                Ok(p) => {
                    gone.insert(p.to_string());
                }
                Err(object_store::Error::NotFound { path, .. }) => {
                    gone.insert(path);
                }
                Err(e) => errors.push(e.to_string()),
            }
        }
        (gone, errors)
    }

    /// The markers standing on a pack: `(key, owner token)`.
    pub async fn list_markers(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
    ) -> Result<Vec<(ObjectPath, String)>, ContentStoreError> {
        let prefix = self.pack_prefix(chunk_idx, pack_id);
        let dir = ObjectPath::from(format!("{}/chunks/{:04}", self.base_path, chunk_idx));
        // The directory listing is sorted: start just before this pack's keys and stop at the first key past them.
        let mut stream = self.object_store.list_with_offset(
            Some(&dir),
            &ObjectPath::from(prefix.trim_end_matches('.').to_string()),
        );
        let mut out = Vec::new();
        while let Some(meta) = stream.next().await {
            let key = meta?.location;
            let name = key.to_string();
            match name.strip_prefix(&prefix) {
                Some(rest) => {
                    if let Some(owner) = rest.strip_suffix(".mk") {
                        out.push((key.clone(), owner.to_string()));
                    }
                }
                None if name.as_str() > prefix.as_str() => break,
                None => {}
            }
        }
        Ok(out)
    }

    /// Delete the markers `markers_block` judged reclaimable (`gc_liveness::marker_reclaimable`), in one bulk request (idempotent: 404 is done).
    /// Returns the markers the store did not confirm gone (logged at error by the caller's count, `markers_undeleted`); each stays and is
    /// judged again by the next pass.
    pub async fn delete_reclaimable_markers(&self, markers: &[ObjectPath]) -> Vec<ObjectPath> {
        if markers.is_empty() {
            return Vec::new();
        }
        let (gone, errors) = self.delete_paths(markers).await;
        let failed: Vec<ObjectPath> = markers
            .iter()
            .filter(|m| !gone.contains(m.as_ref()))
            .cloned()
            .collect();
        if !failed.is_empty() {
            tracing::error!(
                failed = failed.len(),
                of = markers.len(),
                ?errors,
                "a dead marker was not confirmed deleted"
            );
        }
        failed
    }

    /// Take the markers of every upload so far, BEFORE the manifest that will name those packs is serialized.
    pub fn begin_publish(&self) -> PublishTicket {
        PublishTicket {
            keys: std::mem::take(&mut *self.pending_markers.lock()),
            home: Arc::clone(&self.pending_markers),
        }
    }

    /// A manifest is in the store: remove the markers of the packs it names (`named`: every `(chunk, pack)` of the manifest as it was
    /// serialized). A marker whose pack the manifest does not name (an upload that finished after the manifest was serialized, a
    /// compaction's pack) stays for the publish that does. A marker that cannot be removed now goes back for the next publish.
    pub async fn end_publish(&self, mut ticket: PublishTicket, named: &[(u32, PackRef)]) {
        self.settle_takebacks().await;
        self.retry_stranded_markers().await;
        if ticket.keys.is_empty() {
            return;
        }
        // Only a `chunks/` pack has a marker; a `p/` pack is kept by the slot rule, not by a marker (layout v5.1, s4).
        let named: std::collections::HashSet<(u32, u64)> = named
            .iter()
            .filter_map(|&(c, r)| matches!(r, PackRef::Chunk(_)).then_some((c, r.cid())))
            .collect();
        // `marker_release::should_delete`: only a marker whose pack the published manifest names is released by this publish.
        let (done, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut ticket.keys)
            .into_iter()
            .partition(|(_, c, p)| marker_release::should_delete(named.contains(&(*c, *p))));
        self.pending_markers.lock().extend(keep);
        // One bulk request (S3 multi-delete takes up to 1000 keys) for every marker this manifest releases.
        let keys = futures::stream::iter(done.iter().map(|(k, _, _)| Ok(k.clone()))).boxed();
        let results: Vec<_> = self.object_store.delete_stream(keys).collect().await;
        let deleted: std::collections::HashSet<ObjectPath> = results
            .iter()
            .filter_map(|r| r.as_ref().ok().cloned())
            .collect();
        for e in results.iter().filter_map(|r| r.as_ref().err()) {
            // Counted per marker: one that stays pins its pack while this volume lives; the next publish retries it, a crash forgets it.
            crate::failloud::record(crate::failloud::Leak::PendingMarker, &self.base_path, e);
        }
        // Whatever was not confirmed gone goes back for the next publish (a delete is idempotent): `marker_release::fate` retires a marker
        // only when it was named and the store confirmed the delete.
        for (key, c, p) in done {
            if marker_release::fate(true, deleted.contains(&key)) == marker_release::Fate::Kept {
                self.pending_markers.lock().push((key, c, p));
            }
        }
    }

    /// A bless scratch cache's end: delete its manifest and, as `gc_liveness::scratch_end_releases` decides for its holder kind, every marker
    /// this store still holds for it (pending after its last publish, or owed after a failed delete). The scratch never publishes again and
    /// its token is nobody's to supersede, so a marker left would block its pack for ever. Both steps always run; a failure of either is
    /// returned (a marker that would not delete stays held and is counted: `failloud::Leak::PendingMarker`).
    pub async fn end_scratch(&self, db: &str, device_name: &str) -> Result<(), ContentStoreError> {
        // The kernel decides from the holder kind first; the release then takes what the store holds under its own lock.
        let releases = glidefs_kernels::gc_liveness::scratch_end_releases(
            glidefs_kernels::gc_liveness::holder_of(device_name.as_bytes()),
        );
        // `delete_manifest` is fenced by `purge_gate`; the markers released are the ones this store put itself.
        let held = self.pending_markers.lock().len() + self.stranded_markers.lock().len();
        tracing::debug!(device_name, held, releases, "scratch end");
        let manifest = self.delete_manifest(db, device_name).await;
        // The claim goes BEFORE the markers: a base PUT that lands after the markers are gone (an abandoned one still in flight) must be refused,
        // and it is refused only once the claim it is `If-Match` on is deleted. A claim that cannot be dropped keeps the markers (fail closed, counted).
        let claims: Vec<(String, u64)> = std::mem::take(&mut *self.scratch_claims.lock());
        let mut claim_err = None;
        for (name, token) in claims {
            if let Err(e) = self.drop_base_claim(&name, token).await {
                crate::failloud::record(crate::failloud::Leak::PendingMarker, &name, &e);
                self.scratch_claims.lock().push((name, token));
                claim_err.get_or_insert(e);
            }
        }
        if let Some(e) = claim_err {
            return manifest.and(Err(e));
        }
        let markers = if releases {
            self.release_held_markers().await
        } else {
            Ok(())
        };
        manifest.and(markers)
    }

    /// Delete every marker this store holds (pending or owed). A delete the store did not confirm is the kernel's `marker_fate` (`Owed`): the
    /// marker stays held under its lock, is counted, and the error is returned.
    async fn release_held_markers(&self) -> Result<(), ContentStoreError> {
        use glidefs_kernels::object_owner::{MarkerDelete, MarkerFate, marker_fate};
        let pending = std::mem::take(&mut *self.pending_markers.lock());
        let owed = std::mem::take(&mut *self.stranded_markers.lock());
        OWED_MARKERS.fetch_sub(owed.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let mut first_err = None;
        let held = pending
            .into_iter()
            .map(|(k, c, p)| (k, Some((c, p))))
            .chain(owed.into_iter().map(|k| (k, None)));
        for (key, pending) in held {
            let (deleted, err) = match self.object_store.delete(&key).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => (MarkerDelete::Gone, None),
                Err(e) => (MarkerDelete::Failed, Some(e)),
            };
            if marker_fate(deleted) == MarkerFate::Owed {
                if let Some(e) = &err {
                    crate::failloud::record(
                        crate::failloud::Leak::PendingMarker,
                        &self.base_path,
                        e,
                    );
                }
                match pending {
                    Some((c, p)) => self.pending_markers.lock().push((key, c, p)),
                    None => {
                        self.stranded_markers.lock().push(key);
                        OWED_MARKERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                if let Some(e) = err {
                    first_err.get_or_insert(ContentStoreError::from(e));
                }
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Get a reference to the underlying object store.
    #[allow(dead_code)]
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> {
        &self.object_store
    }

    /// Get the base path.
    #[allow(dead_code)]
    pub fn base_path(&self) -> &str {
        &self.base_path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn test_store(base_path: &str) -> ContentStore {
        let object_store = Arc::new(InMemory::new());
        ContentStore::new_for_test(object_store, base_path)
    }

    /// An in-memory store that refuses every conditional PUT (a writer that is always raced) and/or every DELETE, counting both.
    #[derive(Debug)]
    struct Faulty {
        inner: InMemory,
        refuse_updates: bool,
        refuse_deletes: bool,
        updates: std::sync::atomic::AtomicU32,
    }

    impl std::fmt::Display for Faulty {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Faulty")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Faulty {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if self.refuse_updates && matches!(opts.mode, PutMode::Update(_)) {
                let n = self
                    .updates
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                assert!(n < 50, "the publish does not give up: {n} refused PUTs");
                return Err(object_store::Error::Precondition {
                    path: location.to_string(),
                    source: "raced".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &ObjectPath) -> object_store::Result<()> {
            if self.refuse_deletes {
                return Err(object_store::Error::Generic {
                    store: "Faulty",
                    source: "delete refused".into(),
                });
            }
            self.inner.delete(location).await
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    fn faulty(refuse_updates: bool, refuse_deletes: bool) -> Arc<Faulty> {
        Arc::new(Faulty {
            inner: InMemory::new(),
            refuse_updates,
            refuse_deletes,
            updates: Default::default(),
        })
    }

    /// `attempts::Site::ManifestRebase`: a publish whose conditional PUT is refused every time, against the writer's own token, rebases and
    /// is refused again; it gives up with `ManifestRaced` after exactly the bound's PUTs (red under `mut_attempts_off_by_one`: one more;
    /// `mut_attempts_unbounded`: never returns, the test times out the loop by its PUT count).
    #[tokio::test]
    async fn a_publish_that_is_always_raced_gives_up_after_its_bound() {
        use std::sync::atomic::Ordering;
        let store = faulty(true, false);
        let cs = ContentStore::new_for_test(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            "test/exports/p",
        );
        let mut held = VolumeManifest::new(1024 * 1024, 4096);
        held.generation = 4;
        held.lease_revision = 9;
        let token = glidefs_kernels::fence_kernel::compose_token(4, 9);
        // The store holds this writer's own earlier PUT (its response was lost): same token, other bytes.
        cs.seed_manifest("v", held.serialize().unwrap())
            .await
            .unwrap();
        let seen = ManifestSeen::read(true, cs.get_manifest("v").await.unwrap().unwrap().1);
        let mut newer = held.clone();
        newer.append_pack(0, PackRef::Chunk(0xAB), None);
        let err = cs
            .publish_manifest("v", newer.serialize().unwrap(), &seen, token)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ContentStoreError::ManifestRaced(_)),
            "{err:?}"
        );
        assert_eq!(
            store.updates.load(Ordering::SeqCst),
            glidefs_kernels::attempts::bound(Site::ManifestRebase),
            "PUTs before it gave up"
        );
        assert_eq!(
            store.updates.load(Ordering::SeqCst),
            3,
            "the bound the loop had as a literal"
        );
    }

    /// The metric's `cause` is the store's real refusal: a create-only 412 (re-wrapped by `object_store` as `AlreadyExists` over a `Precondition`) is
    /// 412 like an If-Match 412; only an `AlreadyExists` with no such source is the 409.
    #[test]
    fn a_refusal_is_classified_by_its_status() {
        use glidefs_kernels::manifest_publish::Refusal;
        let pre = || object_store::Error::Precondition {
            path: "m".into(),
            source: "412".into(),
        };
        let wrapped = |inner: object_store::Error| object_store::Error::AlreadyExists {
            path: "m".into(),
            source: Box::new(inner),
        };
        assert_eq!(refusal_of(&pre()), Refusal::KeyExisted);
        assert_eq!(
            refusal_of(&wrapped(pre())),
            Refusal::KeyExisted,
            "a create-only 412"
        );
        assert_eq!(
            refusal_of(&wrapped(object_store::Error::NotModified {
                path: "m".into(),
                source: "304".into()
            })),
            Refusal::KeyExisted
        );
        assert_eq!(
            refusal_of(&object_store::Error::AlreadyExists {
                path: "m".into(),
                source: "409".into()
            }),
            Refusal::CreateConflict
        );
    }

    /// `marker_release`: a publish deletes only the markers of packs its manifest names, and a marker whose delete the store did not confirm
    /// returns to the pending list (red under `mut_marker_released_unnamed` and `mut_marker_retired_unconfirmed`).
    #[tokio::test]
    async fn an_unnamed_marker_stays_and_an_unconfirmed_one_returns() {
        async fn pack(cs: &ContentStore, id: u64) {
            use crate::block::block_map::{blake3_128, lz4_compress};
            let data = vec![7u8; 128 * 1024];
            let blocks = vec![(
                blake3_128(&data),
                0u32,
                bytes::Bytes::from(lz4_compress(&data)),
            )];
            cs.stream_chunk_pack(0, id, blocks, 128 * 1024, &PublishOwner::new("v", 1, 1))
                .await
                .unwrap();
        }
        fn markers(store: &Faulty) -> usize {
            futures::executor::block_on(
                store
                    .inner
                    .list(None)
                    .filter(|m| {
                        futures::future::ready(
                            m.as_ref()
                                .is_ok_and(|m| m.location.as_ref().ends_with(".mk")),
                        )
                    })
                    .count(),
            )
        }
        // A healthy store: the named pack's marker goes, the other's stays pending and in the store.
        let store = faulty(false, false);
        let cs = ContentStore::new_for_test(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            "test/exports/p",
        );
        pack(&cs, 0xa1).await;
        pack(&cs, 0xa2).await;
        assert_eq!(markers(&store), 2);
        let ticket = cs.begin_publish();
        cs.end_publish(ticket, &[(0, PackRef::Chunk(0xa1))]).await;
        assert_eq!(
            markers(&store),
            1,
            "only the named pack's marker is deleted"
        );
        assert_eq!(
            cs.pending_markers.lock().len(),
            1,
            "the unnamed one is still pending"
        );
        assert_eq!(cs.pending_markers.lock()[0].2, 0xa2);
        // A store that refuses deletes: nothing is confirmed, so the named marker comes back too.
        let store = faulty(false, true);
        let cs = ContentStore::new_for_test(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            "test/exports/p",
        );
        pack(&cs, 0xb1).await;
        let ticket = cs.begin_publish();
        cs.end_publish(ticket, &[(0, PackRef::Chunk(0xb1))]).await;
        assert_eq!(markers(&store), 1, "the marker was not deleted");
        assert_eq!(
            cs.pending_markers.lock().len(),
            1,
            "an unconfirmed delete leaves the marker pending"
        );
    }

    /// A store whose multipart uploads are the ledger's: the `ListMultipartUploads` a pack's failure ends are judged by.
    #[derive(Debug)]
    struct LedgerStore {
        inner: InMemory,
        ledger: Arc<crate::block::pack::fake_multipart::Ledger>,
    }

    impl std::fmt::Display for LedgerStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "LedgerStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for LedgerStore {
        async fn put_opts(
            &self,
            l: &ObjectPath,
            p: PutPayload,
            o: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            _l: &ObjectPath,
            _o: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            Ok(self.ledger.create())
        }
        async fn get_opts(
            &self,
            l: &ObjectPath,
            o: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &ObjectPath) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(
            &self,
            p: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &ObjectPath, b: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(
            &self,
            a: &ObjectPath,
            b: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    /// A store whose create-only PUT of a `.pack` answers `AlreadyExists` without storing anything, `conflicts` times (S3's 409
    /// ConditionalRequestConflict against a racing DELETE, as the client maps it), counting the PUTs it saw.
    #[derive(Debug)]
    struct ConflictingCreate {
        inner: InMemory,
        conflicts: std::sync::atomic::AtomicU32,
        puts: std::sync::atomic::AtomicU32,
        head_fails: bool,
    }

    impl std::fmt::Display for ConflictingCreate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ConflictingCreate")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ConflictingCreate {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            use std::sync::atomic::Ordering::SeqCst;
            if location.as_ref().ends_with(".pack") && matches!(opts.mode, PutMode::Create) {
                self.puts.fetch_add(1, SeqCst);
                if self.conflicts.load(SeqCst) > 0 {
                    self.conflicts.fetch_sub(1, SeqCst);
                    return Err(object_store::Error::AlreadyExists {
                        path: location.to_string(),
                        source: "409 ConditionalRequestConflict".into(),
                    });
                }
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if self.head_fails && options.head {
                return Err(object_store::Error::Generic {
                    store: "ConflictingCreate",
                    source: "head refused".into(),
                });
            }
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &ObjectPath) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    fn one_small_block() -> Vec<(crate::block::block_map::Blake3Hash, u32, bytes::Bytes)> {
        let data = vec![7u8; 4096];
        vec![(
            crate::block::block_map::blake3_128(&data),
            0u32,
            bytes::Bytes::from(crate::block::block_map::lz4_compress(&data)),
        )]
    }

    /// `pack_put::after_exists` at `upload_pack`: a create-only PUT that answers `AlreadyExists` while the key is absent never reports the pack
    /// stored. One conflict then success lands the pack (created again); conflicts past `attempts::Site::PackCreate`'s bound, or a HEAD that
    /// fails, are errors with nothing in the store. Red under `mut_alreadyexists_is_present` and `mut_absent_after_conflict_is_ok`.
    #[tokio::test]
    async fn an_already_exists_pack_that_is_absent_is_not_reported_stored() {
        use std::sync::atomic::Ordering::SeqCst;
        let path = ObjectPath::from("db/chunks/0000/0000000000000001.pack");
        let blocks = one_small_block();
        let mk = |conflicts: u32, head_fails: bool| {
            Arc::new(ConflictingCreate {
                inner: InMemory::new(),
                conflicts: conflicts.into(),
                puts: 0.into(),
                head_fails,
            })
        };
        // Always conflicting: the key stays absent; the upload fails after exactly the bound's PUTs.
        let always = mk(u32::MAX, false);
        let cs = ContentStore::new_for_test(Arc::clone(&always) as Arc<dyn ObjectStore>, "db");
        let r = cs.upload_pack(&blocks, 4096, &path).await;
        assert!(r.is_err(), "an absent pack was reported stored");
        assert!(always.inner.head(&path).await.is_err(), "nothing landed");
        assert_eq!(
            always.puts.load(SeqCst),
            glidefs_kernels::attempts::bound(Site::PackCreate),
            "creates before it gave up"
        );
        // One conflict, then the create lands: success, and the pack is in the store.
        let once = mk(1, false);
        let cs = ContentStore::new_for_test(Arc::clone(&once) as Arc<dyn ObjectStore>, "db");
        cs.upload_pack(&blocks, 4096, &path).await.unwrap();
        assert!(once.inner.head(&path).await.is_ok(), "the pack landed");
        assert_eq!(once.puts.load(SeqCst), 2);
        // The HEAD cannot answer: no proof, an error.
        let blind = mk(u32::MAX, true);
        let cs = ContentStore::new_for_test(Arc::clone(&blind) as Arc<dyn ObjectStore>, "db");
        assert!(cs.upload_pack(&blocks, 4096, &path).await.is_err());
        assert_eq!(
            blind.puts.load(SeqCst),
            1,
            "an unverified conflict is not retried"
        );
        // A pack already there at its size is a dedup hit (a re-upload of the same bytes).
        let dup = mk(0, false);
        let cs = ContentStore::new_for_test(Arc::clone(&dup) as Arc<dyn ObjectStore>, "db");
        cs.upload_pack(&blocks, 4096, &path).await.unwrap();
        cs.upload_pack(&blocks, 4096, &path).await.unwrap();
        // ...and one of another size is a conflict, not a hit.
        dup.inner
            .put(&path, PutPayload::from(vec![1u8; 3]))
            .await
            .unwrap();
        assert!(
            cs.upload_pack(&blocks, 4096, &path).await.is_err(),
            "another object stands at the key"
        );
    }

    /// CT 2.6 on the pack path, against a fake S3 that enforces `If-None-Match` on the completion: a pack over the multipart cutoff is created
    /// with a create-only completion; the same pack again is a dedup hit (the refused upload aborted, the object untouched); another object at
    /// the key is an error and is not replaced. Red under `mut_multipart_unconditional` (the completion carries no header, so it overwrites).
    #[tokio::test]
    async fn the_multipart_completion_is_create_only_on_the_pack_path() {
        use crate::parse_object_store::slack_tests::fake_mp;
        let fake = Arc::new(fake_mp::Fake {
            enforces: true,
            exists: Default::default(),
            size: Default::default(),
            staged: Default::default(),
            asked: Default::default(),
        });
        let addr = fake_mp::serve(Arc::clone(&fake)).await;
        let cs = ContentStore::new_for_test(
            Arc::new(fake_mp::store(addr)) as Arc<dyn ObjectStore>,
            "db",
        );
        let blocks: Vec<(crate::block::block_map::Blake3Hash, u32, bytes::Bytes)> = (0..48u32)
            .map(|i| {
                let mut x = 0x9e37_79b9u32.wrapping_mul(i + 1);
                let data: Vec<u8> = (0..128 * 1024)
                    .map(|_| {
                        x ^= x << 13;
                        x ^= x >> 17;
                        x ^= x << 5;
                        x as u8
                    })
                    .collect();
                (
                    crate::block::block_map::blake3_128(&data),
                    i,
                    bytes::Bytes::from(data),
                )
            })
            .collect();
        let path = ObjectPath::from("db/chunks/0000/0000000000000001.pack");
        let completions = || {
            fake.asked
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, q, _)| m == "POST" && q.starts_with("uploadId"))
                .cloned()
                .collect::<Vec<(String, String, Option<String>)>>()
        };
        let aborts = || {
            fake.asked
                .lock()
                .unwrap()
                .iter()
                .filter(|(m, _, _)| m == "DELETE")
                .count()
        };

        cs.upload_pack(&blocks, 4096, &path).await.unwrap();
        let size = *fake.size.lock().unwrap();
        assert!(
            size > 5 * 1024 * 1024,
            "the pack landed as a multipart object: {size}"
        );
        assert_eq!(aborts(), 0, "a completed upload is not aborted");

        // The same pack again: the key holds it at its size, so the refusal is a dedup hit; the refused upload is aborted.
        cs.upload_pack(&blocks, 4096, &path).await.unwrap();
        assert_eq!(
            *fake.size.lock().unwrap(),
            size,
            "the object was not replaced"
        );
        assert_eq!(
            aborts(),
            1,
            "the refused upload was aborted (no orphaned parts)"
        );

        // Another object at the key: an error, and it stays.
        *fake.size.lock().unwrap() = 7;
        assert!(
            cs.upload_pack(&blocks, 4096, &path).await.is_err(),
            "another object stands at the key"
        );
        assert_eq!(
            *fake.size.lock().unwrap(),
            7,
            "the other object was not replaced"
        );
        assert_eq!(aborts(), 2, "the failed upload was aborted");

        let completions = completions();
        assert_eq!(completions.len(), 3);
        assert!(
            completions
                .iter()
                .all(|(_, _, inm)| inm.as_deref() == Some("*")),
            "every completion carried If-None-Match: *: {completions:?}"
        );
    }

    /// A pack over the multipart cutoff whose part or `complete` fails leaves no upload open: `ListMultipartUploads` is empty afterwards.
    #[tokio::test(start_paused = true)]
    async fn a_failed_large_pack_leaves_no_multipart_upload() {
        use crate::block::pack::fake_multipart::Ledger;
        use std::sync::atomic::Ordering::SeqCst;
        // 6 MiB of blocks no codec shrinks: over `MULTIPART_CUTOFF`, so `upload_pack` streams it.
        let blocks: Vec<(crate::block::block_map::Blake3Hash, u32, bytes::Bytes)> = (0..48u32)
            .map(|i| {
                let mut x = 0x9e37_79b9u32.wrapping_mul(i + 1);
                let data: Vec<u8> = (0..128 * 1024)
                    .map(|_| {
                        x ^= x << 13;
                        x ^= x >> 17;
                        x ^= x << 5;
                        x as u8
                    })
                    .collect();
                (
                    crate::block::block_map::blake3_128(&data),
                    i,
                    bytes::Bytes::from(data),
                )
            })
            .collect();
        let path = ObjectPath::from("db/chunks/0000/0000000000000001.pack");
        for (fail_part, fail_complete) in [(Some(0), false), (None, true), (None, false)] {
            let ledger = Arc::new(Ledger::default());
            *ledger.fail_part.lock() = fail_part;
            ledger.fail_complete.store(fail_complete, SeqCst);
            let store = ContentStore::new_for_test(
                Arc::new(LedgerStore {
                    inner: InMemory::new(),
                    ledger: Arc::clone(&ledger),
                }),
                "db",
            );
            let r = store.upload_pack(&blocks, 131072, &path).await;
            assert_eq!(
                r.is_err(),
                fail_part.is_some() || fail_complete,
                "part {fail_part:?}, complete failing {fail_complete}"
            );
            for _ in 0..200 {
                if ledger.open() == 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            assert_eq!(
                ledger.open(),
                0,
                "part {fail_part:?}, complete failing {fail_complete}: no multipart upload may stay open"
            );
        }
    }

    /// s3.3 through the production upload: a pack over the multipart cutoff and one under it land as the bytes `assemble_pack` makes of
    /// the same blocks, so a key's bytes do not depend on which path wrote it.
    #[tokio::test]
    async fn upload_pack_writes_the_assembled_bytes_on_both_paths() {
        let mk = |n: u32| -> Vec<(crate::block::block_map::Blake3Hash, u32, bytes::Bytes)> {
            (0..n)
                .map(|i| {
                    let mut x = 0x9e37_79b9u32.wrapping_mul(i + 1);
                    let data: Vec<u8> = (0..128 * 1024)
                        .map(|_| {
                            x ^= x << 13;
                            x ^= x >> 17;
                            x ^= x << 5;
                            x as u8
                        })
                        .collect();
                    (
                        crate::block::block_map::blake3_128(&data),
                        i,
                        bytes::Bytes::from(data),
                    )
                })
                .collect()
        };
        for (n, multipart) in [(3u32, false), (48, true)] {
            let blocks = mk(n);
            let estimated = crate::block::pack::PACK_HEADER_SIZE
                + blocks.iter().map(|b| b.2.len()).sum::<usize>();
            assert_eq!(
                estimated >= ContentStore::MULTIPART_CUTOFF,
                multipart,
                "{n} blocks pick the path the test names"
            );
            let owned = blocks
                .iter()
                .map(|(h, o, b)| (*h, *o, b.to_vec()))
                .collect();
            let (expected, expected_entries) =
                crate::block::pack::assemble_pack(owned, 131072).unwrap();
            let store = Arc::new(InMemory::new());
            let cs = ContentStore::new_for_test(Arc::clone(&store) as Arc<dyn ObjectStore>, "db");
            let path = ObjectPath::from("db/p/x");
            let entries = cs.upload_pack(&blocks, 131072, &path).await.unwrap();
            assert_eq!(entries, expected_entries);
            let got = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_slice(),
                "{n} blocks (multipart: {multipart})"
            );
        }
    }

    /// A purge deletes no pack and no snapshot object (D13: the collector is the only deleter): the keys `ContentStore` writes a pack
    /// under are the keys the gate refuses, and what a purge does delete (the owner markers `so/` of the incarnation) leaves the pack, the
    /// manifest and the snapshot object in the store. The inc tomb is written for the collector.
    #[tokio::test]
    async fn a_purge_leaves_every_pack_and_snapshot_in_the_store() {
        use futures::TryStreamExt;
        let object_store = Arc::new(InMemory::new());
        let store = ContentStore::new_for_test(
            Arc::clone(&object_store) as Arc<dyn ObjectStore>,
            "db/exports/vol",
        );
        store.put_chunk_pack(3, 0xab, vec![1, 2, 3]).await.unwrap();
        store.seed_manifest("vol", b"m".to_vec()).await.unwrap();
        store
            .put_snapshot("vol", 0x7e57u128, 7, b"s".to_vec())
            .await
            .unwrap();
        store
            .put_snapshot_owner("vol", 0x7e57u128, "cap-a", 7)
            .await
            .unwrap();
        let list = || async {
            object_store
                .list(None)
                .map_ok(|m| m.location.to_string())
                .try_collect::<Vec<String>>()
                .await
                .unwrap()
        };
        let keys = list().await;
        let packs: Vec<&String> = keys.iter().filter(|k| k.ends_with(".pack")).collect();
        assert_eq!(packs.len(), 1);
        assert!(
            glidefs_kernels::purge_gate::purge_gate("db", packs[0]).is_none(),
            "the gate must refuse a pack's key"
        );
        store.delete_manifest("db", "vol").await.unwrap();
        store
            .delete_all_snapshots("db", &store.owner_markers_prefix("vol", 0x7e57u128))
            .await
            .unwrap();
        store.put_inc_tomb("vol", 0x7e57u128, None).await.unwrap();
        let after = list().await;
        assert!(after.contains(packs[0]), "the pack is left");
        assert_eq!(
            store
                .get_snapshot("vol", 0x7e57u128, 7)
                .await
                .unwrap()
                .unwrap(),
            b"s",
            "the snapshot object is left"
        );
        assert!(
            store
                .list_snapshots_owned("vol", 0x7e57u128, "cap-a")
                .await
                .unwrap()
                .is_empty(),
            "the owner markers of the incarnation are gone"
        );
        assert!(
            after.len() > keys.len() - 2,
            "only the manifest and the owner marker went; the tomb arrived"
        );
    }

    /// Every deleter a purge reaches passes each key through `purge_gate` before the delete, and `purge_s3_state` reaches nothing else. A
    /// delete without its gate, a sixth step in `purge_s3_state` or a direct store call there turns this red.
    #[test]
    fn purge_gate_structure() {
        fn body<'a>(src: &'a str, head: &str) -> &'a str {
            let start = src.find(head).unwrap_or_else(|| panic!("no {head}"));
            let rest = &src[start..];
            &rest[..rest
                .find("\n    }\n")
                .unwrap_or_else(|| panic!("no end of {head}"))]
        }
        let router = include_str!("router.rs");
        let purge = body(router, "async fn purge_s3_state");
        for call in [
            ".put_inc_tomb(",
            ".delete_all_snapshots(",
            ".delete_own_image_entry(",
            ".delete_export_definition(",
        ] {
            assert!(purge.contains(call), "purge_s3_state must call {call}");
        }
        assert!(
            !purge.contains("object_store")
                && !purge.contains(".delete(")
                && !purge.contains("chunk"),
            "purge_s3_state reaches only the gated deleters"
        );
        let store = include_str!("content_store.rs");
        let deleters = [
            body(store, "pub async fn delete_all_snapshots("),
            body(router, "async fn delete_own_image_entry("),
            body(router, "async fn delete_export_definition("),
        ];
        for d in deleters {
            let deletes = d.matches(".delete(").count();
            let d = &d.replace("purge_gate::", "");
            let d = d.as_str();
            assert_eq!(
                d.matches("purge_gate").count(),
                deletes,
                "each delete has its gate: {d}"
            );
            assert!(
                d.find("purge_gate").unwrap() < d.find(".delete(").unwrap(),
                "the gate comes before the delete"
            );
            assert!(
                d.matches("target.key()").count() >= deletes,
                "a delete's path comes from the gate's target"
            );
            assert!(
                !d.contains("delete(&meta.location)"),
                "a delete takes the gate's target, not the listed location"
            );
        }
        // `PurgeTarget` has one mint.
        let gate = include_str!("../../../kernels/src/purge_gate.rs");
        assert_eq!(
            gate.matches("PurgeTarget {").count(),
            4,
            "the struct, its impl and the two mints: purge_gate and purge_gate_in"
        );
        assert!(
            !gate.contains("derive(")
                || !gate[gate.find("pub struct PurgeTarget").unwrap() - 40
                    ..gate.find("pub struct PurgeTarget").unwrap()]
                    .contains("derive")
        );
    }

    /// `snapshot_put` (theorem M): a published snapshot is never replaced. The same bytes again are an idempotent retry; other bytes are a
    /// conflict and the store keeps what it held (`mut_s2_snapshot_overwrites` replaces it).
    #[tokio::test]
    async fn a_published_snapshot_is_never_replaced() {
        let store = test_store("test-bucket");
        let first = store
            .put_snapshot("vol", 0x7e57u128, 7, b"first".to_vec())
            .await
            .unwrap();
        let again = store
            .put_snapshot("vol", 0x7e57u128, 7, b"first".to_vec())
            .await
            .unwrap();
        assert_eq!(
            first.etag, again.etag,
            "an identical retry is acknowledged with the stored object's etag"
        );
        let other = store
            .put_snapshot("vol", 0x7e57u128, 7, b"other".to_vec())
            .await;
        assert!(
            matches!(other, Err(ContentStoreError::SnapshotConflict(_))),
            "other bytes at a published key conflict: {:?}",
            other.as_ref().err()
        );
        assert_eq!(
            store
                .get_snapshot("vol", 0x7e57u128, 7)
                .await
                .unwrap()
                .unwrap(),
            b"first",
            "the published bytes are untouched"
        );
    }

    #[tokio::test]
    async fn test_put_get_manifest() {
        let store = test_store("test-bucket");
        let name = "vm-abc-123";
        let data = b"serialized manifest bytes".to_vec();

        store
            .seed_manifest(name, data.clone())
            .await
            .expect("put_manifest should succeed");

        let (got, _etag) = store
            .get_manifest(name)
            .await
            .expect("get_manifest should succeed")
            .expect("manifest should exist");

        assert_eq!(got, data);
    }

    #[tokio::test]
    async fn test_delete_manifest_idempotent() {
        // The purge gate admits `{db}/exports/{pool}/manifests/{name}`: the store's base is that shape in production.
        let store = test_store("test/exports/pool");
        let name = "vm-to-delete";
        let data = b"manifest data".to_vec();

        store
            .seed_manifest(name, data)
            .await
            .expect("put should succeed");

        // First delete succeeds
        store
            .delete_manifest("test", name)
            .await
            .expect("delete should succeed");

        // Manifest is gone
        assert!(store.get_manifest(name).await.unwrap().is_none());

        // Second delete is idempotent (NotFound is Ok)
        store
            .delete_manifest("test", name)
            .await
            .expect("delete of missing manifest should succeed");
    }

    #[tokio::test]
    async fn test_get_missing_manifest() {
        let store = test_store("test-bucket");

        let result = store
            .get_manifest("nonexistent-vm")
            .await
            .expect("get_manifest should not error for missing manifest");

        assert!(result.is_none(), "missing manifest should return Ok(None)");
    }

    #[tokio::test]
    async fn test_circuit_breaker_blocks_when_open() {
        use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, FailurePolicy};
        use std::time::Duration;

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cb = Arc::new(CircuitBreaker::new(CircuitBreakerConfig {
            failure_policy: FailurePolicy::Consecutive { threshold: 1 },
            reset_timeout: Duration::from_secs(300), // long timeout so CB stays open
            half_open_permits: 1,
        }));

        let store = ContentStore::new_for_test(object_store, "test-bucket")
            .with_circuit_breaker(Arc::clone(&cb));

        // Force the circuit breaker open by recording a failure
        cb.record_failure();

        // All operations should fail with CircuitOpen
        let err = store.get_manifest("test").await.unwrap_err();
        assert!(
            matches!(err, ContentStoreError::CircuitOpen),
            "get_manifest should fail: {err}"
        );

        let err = store.seed_manifest("test", vec![1]).await.unwrap_err();
        assert!(
            matches!(err, ContentStoreError::CircuitOpen),
            "put_manifest should fail: {err}"
        );

        let err = store
            .get_chunk_block(0, PackRef::Chunk(1234u64), 0, 10)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ContentStoreError::CircuitOpen),
            "get_chunk_block should fail: {err}"
        );
    }

    #[tokio::test]
    async fn test_circuit_breaker_records_success_on_ok() {
        use crate::circuit_breaker::{
            CircuitBreaker, CircuitBreakerConfig, CircuitState, FailurePolicy,
        };
        use std::time::Duration;

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cb = Arc::new(CircuitBreaker::new(CircuitBreakerConfig {
            failure_policy: FailurePolicy::Consecutive { threshold: 3 },
            reset_timeout: Duration::from_secs(1),
            half_open_permits: 1,
        }));

        let store = ContentStore::new_for_test(object_store, "test-bucket")
            .with_circuit_breaker(Arc::clone(&cb));

        // Successful operation should record success
        store.seed_manifest("test", vec![1, 2, 3]).await.unwrap();
        let _ = store.get_manifest("test").await.unwrap();

        // CB should still be closed
        assert!(matches!(cb.state(), CircuitState::Closed { .. }));
    }

    #[tokio::test]
    async fn test_circuit_breaker_not_found_counts_as_success() {
        use crate::circuit_breaker::{
            CircuitBreaker, CircuitBreakerConfig, CircuitState, FailurePolicy,
        };
        use std::time::Duration;

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cb = Arc::new(CircuitBreaker::new(CircuitBreakerConfig {
            failure_policy: FailurePolicy::Consecutive { threshold: 2 },
            reset_timeout: Duration::from_secs(1),
            half_open_permits: 1,
        }));

        let store = ContentStore::new_for_test(object_store, "test-bucket")
            .with_circuit_breaker(Arc::clone(&cb));

        // Getting a missing manifest returns Ok(None), not an error
        let result = store.get_manifest("nonexistent").await.unwrap();
        assert!(result.is_none());

        // CB should still be closed (NotFound is not a connectivity failure)
        assert!(matches!(cb.state(), CircuitState::Closed { .. }));
    }

    /// Round-trip through the production streaming upload path.
    ///
    /// `stream_chunk_pack` writes header + compressed blocks + footer index +
    /// trailer via `WriteMultipart`. This test verifies that `get_pack_index`
    /// can parse the footer and that `get_chunk_block` returns data that
    /// decompresses to the original block content.
    /// G-3: a fork commits only if its source is still found at the version it read (`copy_verdict::copy_verdict`); red under
    /// `mut_g3_no_recheck`.
    #[tokio::test]
    async fn test_g3_a_fork_commits_only_if_its_source_is_unchanged() {
        use glidefs_kernels::copy_verdict::{Verdict, Why};
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&store), "test/exports/p");
        let vm = VolumeManifest::new(1024 * 1024, 4096);
        cs.put_manifest("src", vm.serialize().unwrap(), None)
            .await
            .unwrap();
        cs.put_snapshot("src", 0x7e57u128, 1, vm.serialize().unwrap())
            .await
            .unwrap();
        for source in [
            ForkSource::Manifest("src"),
            ForkSource::Snapshot("src", 0x7e57u128, 1),
        ] {
            let read = match source {
                ForkSource::Manifest(n) => cs.get_manifest_object(n).await.unwrap().unwrap(),
                ForkSource::Snapshot(n, i, q) => {
                    cs.get_snapshot_object(n, i, q).await.unwrap().unwrap()
                }
                ForkSource::Head(_) => {
                    unreachable!("this loop forks objects; a head source is the head register's")
                }
            };
            let head = cs.head_fork_source(source).await.unwrap();
            assert_eq!(
                fork_source_verdict(read.version(), &head),
                Verdict::Commit,
                "{source:?} unchanged"
            );
        }
        // The manifest is rewritten after the fork read it: the version differs.
        let read = cs.get_manifest_object("src").await.unwrap().unwrap();
        let mut changed = VolumeManifest::new(1024 * 1024, 4096);
        changed.append_pack(0, PackRef::Chunk(0xAB), None);
        cs.put_manifest("src", changed.serialize().unwrap(), None)
            .await
            .unwrap();
        let head = cs
            .head_fork_source(ForkSource::Manifest("src"))
            .await
            .unwrap();
        assert_eq!(
            fork_source_verdict(read.version(), &head),
            Verdict::Refuse(Why::SourceChanged),
            "a rewritten source"
        );
        // The snapshot is deleted after the fork read it: not found.
        let read = cs
            .get_snapshot_object("src", 0x7e57u128, 1)
            .await
            .unwrap()
            .unwrap();
        store
            .delete(&ObjectPath::from(format!(
                "test/exports/p/{}",
                snapshot_s3_key("src", 0x7e57u128, 1)
            )))
            .await
            .unwrap();
        let head = cs
            .head_fork_source(ForkSource::Snapshot("src", 0x7e57u128, 1))
            .await
            .unwrap();
        assert_eq!(
            fork_source_verdict(read.version(), &head),
            Verdict::Refuse(Why::SourceGone),
            "a vanished source"
        );
    }

    #[tokio::test]
    async fn test_stream_chunk_pack_round_trip() {
        use crate::block::block_map::{blake3_128, lz4_compress, lz4_decompress};
        use crate::block::pack::PackIndexEntry;

        let store = test_store("test-bucket");
        let pack_id: u64 = 0x0123_4567_89AB_CDEF;
        let chunk_size: u32 = 128 * 1024;

        // Build 3 blocks with distinct data, out-of-order chunk offsets.
        let mut originals = Vec::new();
        let mut blocks = Vec::new();
        for (i, chunk_offset) in [5u32, 0, 3].into_iter().enumerate() {
            let data: Vec<u8> = (0..chunk_size as usize)
                .map(|j| ((i * 31 + j * 7) % 256) as u8)
                .collect();
            let hash = blake3_128(&data);
            let compressed = lz4_compress(&data);
            originals.push((chunk_offset, data));
            blocks.push((hash, chunk_offset, bytes::Bytes::from(compressed)));
        }

        // Upload via the streaming production path.
        let entries: Vec<PackIndexEntry> = store
            .stream_chunk_pack(
                0,
                pack_id,
                blocks,
                chunk_size,
                &PublishOwner::new("t", 0, 0),
            )
            .await
            .expect("stream_chunk_pack should succeed")
            .1;

        assert_eq!(entries.len(), 3);
        // Entries must be sorted by chunk_offset (stream_pack_to_writer sorts).
        assert!(
            entries
                .windows(2)
                .all(|w| w[0].chunk_offset < w[1].chunk_offset)
        );

        // Read back via suffix-based index parse (the S3 cold-read path).
        let index_entries = store
            .get_pack_index(0, PackRef::Chunk(pack_id))
            .await
            .unwrap();
        assert_eq!(index_entries.len(), 3);

        // Verify each block decompresses to original data.
        for entry in &index_entries {
            let compressed = store
                .get_chunk_block(0, PackRef::Chunk(pack_id), entry.offset, entry.comp_length)
                .await
                .unwrap();
            let decompressed =
                lz4_decompress(&compressed).expect("LZ4 decompression should succeed");
            let original = originals
                .iter()
                .find(|(co, _)| *co == entry.chunk_offset)
                .unwrap_or_else(|| panic!("no original for chunk_offset {}", entry.chunk_offset));
            assert_eq!(
                decompressed, original.1,
                "data mismatch at chunk_offset {}",
                entry.chunk_offset
            );
        }
    }

    #[tokio::test]
    async fn test_v4_chunk_pack_round_trip() {
        let store = test_store("test-bucket");
        let pack_id: u64 = 0xDEADBEEF_CAFEBABE;
        let data = b"fake pack data".to_vec();

        store
            .put_chunk_pack(3, pack_id, data.clone())
            .await
            .expect("put_chunk_pack should succeed");

        // Verify via range read
        let block = store
            .get_chunk_block(3, PackRef::Chunk(pack_id), 0, data.len() as u32)
            .await
            .expect("get_chunk_block should succeed");

        assert_eq!(&block[..], &data[..]);
    }

    #[tokio::test]
    async fn test_manifest_round_trip() {
        let store = test_store("test-bucket");
        let data = b"binary manifest data".to_vec();

        store
            .seed_manifest("test-vm", data.clone())
            .await
            .expect("put_manifest should succeed");

        let (got, _etag) = store
            .get_manifest("test-vm")
            .await
            .expect("get_manifest should succeed")
            .expect("manifest should exist");

        assert_eq!(got, data);
    }

    /// Regression: suffix read window must handle packs with >1024 blocks.
    ///
    /// With block_size < 128KB, a chunk can hold more than 1024 blocks.
    /// A drain of a full chunk creates a single pack with all those blocks.
    /// The suffix read in get_pack_index must be large enough to read the
    /// entire footer index, or the pack becomes unreadable after upload —
    /// data loss on cold restart.
    ///
    /// This test creates a pack with 2048 blocks (simulating 64KB block_size
    /// with 128 MiB chunk_size) and verifies the suffix read can parse it.
    #[tokio::test]
    async fn test_suffix_read_handles_large_pack() {
        use crate::block::block_map::{blake3_128, lz4_compress, lz4_decompress};

        let store = test_store("test-bucket");
        let pack_id: u64 = 0xDEAD_BEEF_0000_2048;
        let block_size: u32 = 64 * 1024; // 64KB blocks
        let block_count: u32 = 2048; // > old MAX_BLOCKS of 1024

        // Build 2048 blocks with distinct data
        let mut originals = Vec::new();
        let mut blocks = Vec::new();
        for chunk_offset in 0..block_count {
            let data: Vec<u8> = (0..block_size as usize)
                .map(|j| ((chunk_offset as usize * 31 + j * 7) % 256) as u8)
                .collect();
            let hash = blake3_128(&data);
            let compressed = lz4_compress(&data);
            originals.push((chunk_offset, data));
            blocks.push((hash, chunk_offset, bytes::Bytes::from(compressed)));
        }

        // Upload via streaming path
        let entries = store
            .stream_chunk_pack(
                0,
                pack_id,
                blocks,
                block_size,
                &PublishOwner::new("t", 0, 0),
            )
            .await
            .expect("stream_chunk_pack should succeed with 2048 blocks")
            .1;
        assert_eq!(entries.len(), block_count as usize);

        // Read back via suffix-based index parse — this was the bug:
        // old MAX_BLOCKS=1024 would fail with "suffix too small for index"
        let index_entries = store
            .get_pack_index(0, PackRef::Chunk(pack_id))
            .await
            .expect("get_pack_index should handle >1024-block packs");
        assert_eq!(index_entries.len(), block_count as usize);

        // Spot-check a few blocks decompress correctly
        for &check_offset in &[0, 1023, 1024, 2047] {
            let entry = index_entries
                .iter()
                .find(|e| e.chunk_offset == check_offset)
                .unwrap_or_else(|| panic!("no entry for chunk_offset {check_offset}"));
            let compressed = store
                .get_chunk_block(0, PackRef::Chunk(pack_id), entry.offset, entry.comp_length)
                .await
                .unwrap();
            let decompressed =
                lz4_decompress(&compressed).expect("LZ4 decompression should succeed");
            let original = &originals[check_offset as usize].1;
            assert_eq!(
                &decompressed, original,
                "data mismatch at chunk_offset {check_offset}"
            );
        }
    }

    // ---- manifest_publish: a manifest replaces only the version its writer read (theorem M) ----

    fn manifest_at(generation: u64, lease: u64) -> Vec<u8> {
        let mut vm = VolumeManifest::new(1 << 20, 4096);
        vm.generation = generation;
        vm.lease_revision = lease;
        vm.serialize().unwrap()
    }

    async fn stored(store: &ContentStore, name: &str) -> Vec<u8> {
        store.get_manifest(name).await.unwrap().unwrap().0
    }

    /// A writer that read nothing creates; it cannot replace what is there (`manifest_publish::publish_mode`, `mut_m1_today`).
    #[tokio::test]
    async fn a_first_put_never_replaces_an_object() {
        let store = test_store("db");
        let theirs = manifest_at(1, 0);
        store.seed_manifest("vol", theirs.clone()).await.unwrap();
        let err = store
            .publish_manifest("vol", manifest_at(2, 0), &ManifestSeen::Absent, 0)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ContentStoreError::PreconditionFailed(_)),
            "{err}"
        );
        assert_eq!(
            stored(&store, "vol").await,
            theirs,
            "the object nobody read is untouched"
        );
        // Where nothing is, the first put creates it and the writer then holds its version.
        let seen = store
            .publish_manifest("fresh", manifest_at(1, 0), &ManifestSeen::Absent, 0)
            .await
            .unwrap();
        assert!(matches!(seen, ManifestSeen::At(_)));
        store
            .publish_manifest("fresh", manifest_at(2, 0), &seen, 0)
            .await
            .unwrap();
    }

    /// An object the backend gave no ETag for is refused (`mut_m5_today`).
    #[tokio::test]
    async fn a_publish_over_an_object_with_no_etag_is_refused() {
        let store = test_store("db");
        let theirs = manifest_at(1, 0);
        store.seed_manifest("vol", theirs.clone()).await.unwrap();
        assert_eq!(ManifestSeen::read(true, None), ManifestSeen::Unversioned);
        let err = store
            .publish_manifest("vol", manifest_at(2, 0), &ManifestSeen::Unversioned, 0)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ContentStoreError::ManifestUnversioned(_)),
            "{err}"
        );
        assert_eq!(stored(&store, "vol").await, theirs);
    }

    /// A PUT that landed and whose response was lost is adopted by the retry, not a conflict (`mut_m2_today`).
    #[tokio::test]
    async fn a_lost_response_is_adopted_on_the_retry() {
        let store = test_store("db");
        let seen = store
            .publish_manifest("vol", manifest_at(1, 0), &ManifestSeen::Absent, 0)
            .await
            .unwrap();
        let next = manifest_at(2, 0);
        // The PUT lands; the writer never sees the response and still holds `seen`.
        store
            .publish_manifest("vol", next.clone(), &seen, 0)
            .await
            .unwrap();
        let adopted = store
            .publish_manifest("vol", next.clone(), &seen, 0)
            .await
            .expect("the retry adopts its own landed PUT");
        assert_eq!(
            adopted,
            store.head_manifest_seen("vol").await.unwrap(),
            "the writer now holds the store's version"
        );
        store
            .publish_manifest("vol", manifest_at(3, 0), &adopted, 0)
            .await
            .expect("and its next publish lands");
    }

    /// Another writer's version is a conflict, never adopted and never replaced (`mut_adopt_foreign`).
    #[tokio::test]
    async fn a_foreign_version_is_a_conflict_not_adopted() {
        let store = test_store("db/exports/pool");
        let seen = store
            .publish_manifest("vol", manifest_at(1, 0), &ManifestSeen::Absent, 0)
            .await
            .unwrap();
        let theirs = manifest_at(1, 7);
        store
            .publish_manifest("vol", theirs.clone(), &seen, 0)
            .await
            .unwrap();
        // Same token, other bytes: a conflict. A held token below theirs is fenced.
        let err = store
            .publish_manifest("vol", manifest_at(1, 8), &seen, 0)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ContentStoreError::PreconditionFailed(_)),
            "{err}"
        );
        let held = glidefs_kernels::fence_kernel::compose_token(1, 3);
        let err = store
            .publish_manifest("vol", manifest_at(1, 8), &seen, held)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                ContentStoreError::ManifestFenced {
                    generation: 1,
                    lease_revision: 7
                }
            ),
            "{err}"
        );
        assert_eq!(stored(&store, "vol").await, theirs);
        // A purged object is gone, not recreated.
        store.delete_manifest("db", "vol").await.unwrap();
        let err = store
            .publish_manifest("vol", manifest_at(1, 8), &seen, 0)
            .await
            .unwrap_err();
        assert!(matches!(err, ContentStoreError::ManifestGone(_)), "{err}");
        assert!(store.get_manifest("vol").await.unwrap().is_none());
    }

    /// An object store whose next write or delete errors AFTER it took effect (`effect_then_err`: the S3 503 whose PUT landed) or BEFORE
    /// (`err_before`: it did not). The error is a 503-shaped `Generic`, never a precondition refusal.
    #[derive(Debug)]
    struct EffectThenErr {
        inner: InMemory,
        effect_then_err: std::sync::atomic::AtomicU32,
        /// The next write lands and the client re-sends it after a 5xx: the answer is the re-send's (a create-only PUT is "already exists").
        landed_then_resent: std::sync::atomic::AtomicU32,
        err_before: std::sync::atomic::AtomicU32,
        /// Reads (`get_opts`, `head`) fail while set: the re-read after an ambiguous error cannot answer.
        reads_down: std::sync::atomic::AtomicBool,
        /// Deletes fail (nothing applied) while set: the take-back cannot remove the key.
        deletes_down: std::sync::atomic::AtomicBool,
    }

    impl EffectThenErr {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: InMemory::new(),
                effect_then_err: 0.into(),
                landed_then_resent: 0.into(),
                err_before: 0.into(),
                reads_down: false.into(),
                deletes_down: false.into(),
            })
        }
        fn take(counter: &std::sync::atomic::AtomicU32) -> bool {
            counter
                .fetch_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |n| n.checked_sub(1),
                )
                .is_ok()
        }
        fn s3_503() -> object_store::Error {
            object_store::Error::Generic {
                store: "EffectThenErr",
                source: "503 SlowDown".into(),
            }
        }
    }

    impl std::fmt::Display for EffectThenErr {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "EffectThenErr")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for EffectThenErr {
        async fn put_opts(
            &self,
            l: &ObjectPath,
            p: PutPayload,
            o: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if Self::take(&self.err_before) {
                return Err(Self::s3_503());
            }
            if Self::take(&self.landed_then_resent) {
                self.inner.put_opts(l, p.clone(), o.clone()).await?;
                return self.inner.put_opts(l, p, o).await;
            }
            let r = self.inner.put_opts(l, p, o).await;
            if r.is_ok() && Self::take(&self.effect_then_err) {
                return Err(Self::s3_503());
            }
            r
        }
        async fn put_multipart_opts(
            &self,
            l: &ObjectPath,
            o: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(
            &self,
            l: &ObjectPath,
            o: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if self.reads_down.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Self::s3_503());
            }
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &ObjectPath) -> object_store::Result<()> {
            if self.deletes_down.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Self::s3_503());
            }
            if Self::take(&self.err_before) {
                return Err(Self::s3_503());
            }
            let r = self.inner.delete(l).await;
            if r.is_ok() && Self::take(&self.effect_then_err) {
                return Err(Self::s3_503());
            }
            r
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    fn arm(n: &std::sync::atomic::AtomicU32) {
        n.store(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// A create-only manifest PUT that landed and answered 503 is the writer's: it holds the store's version and can publish on it
    /// (`manifest_publish::on_ambiguous`, red under `mut_ambiguous_not_landed`). Before the fix this returned the 503 and the object sat in the
    /// store with no holder: a GC root nothing owned.
    #[tokio::test]
    async fn a_create_only_put_that_landed_and_errored_is_owned() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        arm(&raw.effect_then_err);
        let ours = manifest_at(1, 0);
        let seen = store
            .publish_manifest("vol", ours.clone(), &ManifestSeen::Absent, 0)
            .await
            .expect("the landed PUT is adopted, not reported failed");
        assert_eq!(stored(&store, "vol").await, ours);
        assert_eq!(
            seen,
            store.head_manifest_seen("vol").await.unwrap(),
            "the writer holds the store's version"
        );
        store
            .publish_manifest("vol", manifest_at(2, 0), &seen, 0)
            .await
            .expect("and its next publish lands on it");
    }

    /// The same for an If-Match PUT (a flush, a seize): it landed, the 503 is the lost response.
    #[tokio::test]
    async fn a_conditional_put_that_landed_and_errored_is_owned() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        let seen = store
            .publish_manifest("vol", manifest_at(1, 0), &ManifestSeen::Absent, 0)
            .await
            .unwrap();
        arm(&raw.effect_then_err);
        let next = manifest_at(2, 0);
        let held = store
            .publish_manifest("vol", next.clone(), &seen, 0)
            .await
            .expect("the landed PUT is adopted");
        assert_eq!(stored(&store, "vol").await, next);
        assert_eq!(held, store.head_manifest_seen("vol").await.unwrap());
    }

    /// A 503 that did NOT take effect stays an error and nothing is adopted or written (the bytes decide, not the error).
    #[tokio::test]
    async fn a_put_that_errored_before_it_landed_stays_an_error() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        let theirs = manifest_at(1, 7);
        let seen = store
            .publish_manifest("vol", theirs.clone(), &ManifestSeen::Absent, 0)
            .await
            .unwrap();
        arm(&raw.err_before);
        let err = store
            .publish_manifest("vol", manifest_at(2, 0), &seen, 0)
            .await
            .unwrap_err();
        assert!(matches!(err, ContentStoreError::ObjectStore(_)), "{err}");
        assert_eq!(stored(&store, "vol").await, theirs);
        // Create-only: nothing there, the 503 left nothing there.
        arm(&raw.err_before);
        store
            .publish_manifest("fresh", manifest_at(1, 0), &ManifestSeen::Absent, 0)
            .await
            .unwrap_err();
        assert!(store.get_manifest("fresh").await.unwrap().is_none());
    }

    /// A 503 whose re-read cannot answer either is surfaced, never guessed landed.
    #[tokio::test]
    async fn an_unreadable_store_after_a_503_surfaces_the_error() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        arm(&raw.effect_then_err);
        raw.reads_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let err = store
            .publish_manifest("vol", manifest_at(1, 0), &ManifestSeen::Absent, 0)
            .await
            .unwrap_err();
        assert!(matches!(err, ContentStoreError::ObjectStore(_)), "{err}");
        // The PUT did land: the retry reads its own bytes as a conflict and adopts them.
        raw.reads_down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        store
            .publish_manifest("vol", manifest_at(1, 0), &ManifestSeen::Absent, 0)
            .await
            .expect("the retry adopts its own landed PUT");
    }

    /// A pending-publish marker whose PUT landed and answered 503 is taken back: the upload never learned the key, and a marker pins its pack for
    /// as long as the volume holds the token.
    #[tokio::test]
    async fn a_marker_put_that_landed_and_errored_is_taken_back() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        arm(&raw.effect_then_err);
        let owner = PublishOwner::new("vol", 1, 1);
        store
            .stream_chunk_pack(0, 0xabc, vec![], 4096, &owner)
            .await
            .err()
            .expect("503");
        assert!(
            store.list_markers(0, 0xabc).await.unwrap().is_empty(),
            "no marker outlives the failed upload"
        );
    }

    /// A collector's claim whose PUT landed and answered 503 is taken back: the collector treats it as no claim and never clears it, and a
    /// standing claim retires the key for every writer.
    #[tokio::test]
    async fn a_claim_put_that_landed_and_errored_is_taken_back() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        arm(&raw.effect_then_err);
        store.claim_pack(0, 0xabc, 7).await.unwrap_err();
        assert!(
            store.list_claims(0, 0xabc).await.unwrap().is_empty(),
            "no claim outlives the failed claim"
        );
        store
            .claim_pack(0, 0xabc, 7)
            .await
            .expect("the retry claims");
    }

    /// A claim that already stands under the collector's token is refused, never overwritten and never taken back: it is another pass's.
    /// (`mut_pack_claim_plain_put` overwrites it; `mut_claim_collision_taken_back` deletes it.)
    #[tokio::test]
    async fn a_pack_claim_that_already_stands_is_refused_and_left() {
        let store = test_store("db");
        let standing = store.claim_path(0, 0xabc, 7);
        store
            .object_store
            .put(&standing, PutPayload::from(vec![9u8]))
            .await
            .unwrap();
        let err = store.claim_pack(0, 0xabc, 7).await.unwrap_err();
        assert!(
            matches!(
                err,
                ContentStoreError::PackClaimStanding {
                    chunk_idx: 0,
                    pack_id: 0xabc,
                    token: 7
                }
            ),
            "{err:?}"
        );
        assert_eq!(
            store.owed_takebacks(),
            0,
            "nothing is owed: the claim is not ours to delete"
        );
        let body = store
            .object_store
            .get(&standing)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(body.as_ref(), &[9u8], "the standing claim is untouched");
        store
            .claim_pack(0, 0xabc, 8)
            .await
            .expect("another token claims the same key");
    }

    /// A claim PUT that landed, answered 503 and was re-sent by the client (so the answer is "already exists") is the pass's own claim: held,
    /// not refused, and it is cleared like any other (a refused one would stand for good: only its owner removes it). A body that cannot be
    /// read is refused and left. (`mut_claim_own_landed_refused` refuses it.)
    #[tokio::test]
    async fn a_claim_that_landed_under_a_retried_put_is_held() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        arm(&raw.landed_then_resent);
        store
            .claim_pack(0, 0xabc, 7)
            .await
            .expect("the claim landed: it is ours");
        assert_eq!(store.list_claims(0, 0xabc).await.unwrap().len(), 1);
        assert_eq!(store.owed_takebacks(), 0);
        assert!(
            store
                .clear_own_claims(&[(0, 0xabc)], 7)
                .await
                .failed
                .is_empty()
        );
        assert!(
            store.list_claims(0, 0xabc).await.unwrap().is_empty(),
            "and removable: it does not leak"
        );

        arm(&raw.landed_then_resent);
        raw.reads_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let err = store.claim_pack(0, 0xdef, 7).await.unwrap_err();
        assert!(
            matches!(err, ContentStoreError::PackClaimStanding { .. }),
            "an unreadable body is refused: {err:?}"
        );
        raw.reads_down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            store.list_claims(0, 0xdef).await.unwrap().len(),
            1,
            "and the claim is left alone"
        );
        assert_eq!(store.owed_takebacks(), 0);
    }

    /// A store opened on a head that has no manifest owes the epoch nothing (a new head has no root of its own); one opened on an existing head does
    /// (`gc_hop::unfenced_on_open`; red under `mut_hop_open_trusted` for the second).
    #[tokio::test]
    async fn a_head_opened_new_owes_no_bump_and_one_opened_existing_does() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        store.opened_on_head(false);
        assert!(!store.is_unfenced(), "a new head owes a bump");
        store.opened_on_head(true);
        assert!(
            store.is_unfenced(),
            "an existing head is trusted to have bumped"
        );
    }

    /// A take-back whose DELETE fails too is owed, counted, and removed by the next call that reaches the store (mutant-free: asserts the
    /// key stands while owed and is gone after the retry).
    #[tokio::test]
    async fn a_failed_take_back_is_owed_counted_and_removed_on_retry() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        let before = take_backs_failed();
        arm(&raw.effect_then_err);
        raw.deletes_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        store.claim_pack(0, 0xabc, 7).await.unwrap_err();
        assert!(
            take_backs_failed() > before,
            "the failed take-back is counted"
        );
        assert_eq!(store.owed_takebacks(), 1, "and the key is owed");
        assert_eq!(
            store.list_claims(0, 0xabc).await.unwrap().len(),
            1,
            "it stands while the store cannot delete"
        );
        raw.deletes_down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        store.settle_takebacks().await;
        assert_eq!(store.owed_takebacks(), 0);
        assert!(
            store.list_claims(0, 0xabc).await.unwrap().is_empty(),
            "the owed key is removed"
        );
        // The same through the next claim PUT, which settles first.
        arm(&raw.effect_then_err);
        raw.deletes_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        store.claim_pack(0, 0xdef, 7).await.unwrap_err();
        raw.deletes_down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        store.claim_pack(0, 0x123, 7).await.unwrap();
        assert!(store.list_claims(0, 0xdef).await.unwrap().is_empty());
        assert_eq!(store.owed_takebacks(), 0);
    }

    /// A snapshot manifest PUT that landed and answered 503 is reported failed (its cut's owner retry answers the same sequence), and the retry
    /// is the idempotent one: identical bytes are an Ack, never a conflict.
    #[tokio::test]
    async fn a_snapshot_put_that_landed_and_errored_is_an_idempotent_retry() {
        let raw = EffectThenErr::new();
        let store = ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db");
        arm(&raw.effect_then_err);
        store
            .put_snapshot("vol", 0x7e57u128, 7, b"cut".to_vec())
            .await
            .err()
            .expect("503");
        let acked = store
            .put_snapshot("vol", 0x7e57u128, 7, b"cut".to_vec())
            .await
            .expect("the retry of a landed cut acks");
        assert!(acked.etag.is_some());
    }

    /// A definition or index PUT that landed and answered 503: the retry replaces its own version (HEAD then If-Match) and a create-only retry
    /// is a PreconditionFailed the caller turns into the guarded save (`save_new_export`), never a lost definition.
    #[tokio::test]
    async fn a_json_put_that_landed_and_errored_is_retried_cleanly() {
        let raw = EffectThenErr::new();
        let path = ObjectPath::from("db/exports/vol/export.json");
        arm(&raw.effect_then_err);
        put_json_create(raw.as_ref(), &path, b"{}".to_vec())
            .await
            .unwrap_err();
        assert!(matches!(
            put_json_create(raw.as_ref(), &path, b"{}".to_vec()).await,
            Err(ContentStoreError::PreconditionFailed(_))
        ));
        arm(&raw.effect_then_err);
        put_json_guarded(raw.as_ref(), &path, b"{\"a\":1}".to_vec())
            .await
            .expect("a 5xx whose PUT landed is read back and adopted (`json_fate`)");
        arm(&raw.err_before);
        put_json_guarded(raw.as_ref(), &path, b"{\"a\":2}".to_vec())
            .await
            .unwrap_err();
        assert_eq!(
            &raw.get(&path).await.unwrap().bytes().await.unwrap()[..],
            b"{\"a\":1}",
            "a 5xx that did not land is an error and writes nothing"
        );
        put_json_guarded(raw.as_ref(), &path, b"{\"a\":2}".to_vec())
            .await
            .expect("the guarded retry replaces the version it reads");
    }

    /// A guarded PUT whose first attempt landed and whose client re-send answered `AlreadyExists` (create-only) or `Precondition` (If-Match) is
    /// the caller's own write, not a conflict (`manifest_publish::on_ambiguous`, red under `mut_ambiguous_not_landed`).
    #[tokio::test]
    async fn a_guarded_json_put_that_landed_and_was_resent_is_ok() {
        let raw = EffectThenErr::new();
        let path = ObjectPath::from("db/exports/vol/export.json");
        arm(&raw.landed_then_resent);
        put_json_guarded(raw.as_ref(), &path, b"{\"a\":1}".to_vec())
            .await
            .expect("create landed, re-send got AlreadyExists");
        arm(&raw.landed_then_resent);
        put_json_guarded(raw.as_ref(), &path, b"{\"a\":2}".to_vec())
            .await
            .expect("update landed, re-send got Precondition");
        assert_eq!(
            &raw.get(&path).await.unwrap().bytes().await.unwrap()[..],
            b"{\"a\":2}"
        );
    }

    /// A delete that took effect and answered 503 is done on the retry (404 is success), for every key a purge deletes.
    #[tokio::test]
    async fn a_delete_that_took_effect_and_errored_is_done_on_the_retry() {
        let raw = EffectThenErr::new();
        let store =
            ContentStore::new_for_test(Arc::clone(&raw) as Arc<dyn ObjectStore>, "db/exports/vol");
        store.seed_manifest("vol", manifest_at(1, 0)).await.unwrap();
        arm(&raw.effect_then_err);
        store.delete_manifest("db", "vol").await.unwrap_err();
        store
            .delete_manifest("db", "vol")
            .await
            .expect("already gone is done");
        store
            .put_snapshot("vol", 0x7e57u128, 7, b"s".to_vec())
            .await
            .unwrap();
        store
            .put_snapshot_owner("vol", 0x7e57u128, "own", 7)
            .await
            .unwrap();
        arm(&raw.effect_then_err);
        store
            .delete_snapshot("vol", 0x7e57u128, 7)
            .await
            .unwrap_err();
        store
            .delete_snapshot("vol", 0x7e57u128, 7)
            .await
            .expect("already gone is done");
        assert!(
            store
                .list_snapshots_owned("vol", 0x7e57u128, "own")
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// OCI-8 (`mut_oci8_today`), the path every CLI bless takes: a base is published into a free name, the same content under another fence stamp
    /// is already there, and other content under a taken name is a conflict that leaves the base as it was.
    #[tokio::test]
    async fn a_bless_publishes_a_base_without_replacing_another_writers() {
        use glidefs_kernels::promote_base::Promote;
        let store = test_store("db");
        let (first, other) = (
            manifest_at(1, 0),
            VolumeManifest::new(2 << 20, 4096).serialize().unwrap(),
        );
        assert_eq!(
            store
                .publish_base("bases/x", first.clone())
                .await
                .unwrap()
                .0,
            Promote::Publish
        );
        assert_eq!(
            store.publish_base("bases/x", other).await.unwrap().0,
            Promote::Conflict
        );
        assert_eq!(
            store.get_manifest("bases/x").await.unwrap().unwrap().0,
            first,
            "another writer's base was replaced"
        );
        assert_eq!(
            store
                .publish_base("bases/x", manifest_at(9, 3))
                .await
                .unwrap()
                .0,
            Promote::AlreadyThere
        );
    }

    /// A store whose PUT takes `delay` (tokio time: a paused clock advances through it) and then lands.
    #[derive(Debug)]
    struct SlowPut {
        inner: InMemory,
        delay: std::time::Duration,
    }

    impl std::fmt::Display for SlowPut {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SlowPut")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for SlowPut {
        async fn put_opts(
            &self,
            l: &ObjectPath,
            p: PutPayload,
            o: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            tokio::time::sleep(self.delay).await;
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &ObjectPath,
            o: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(
            &self,
            l: &ObjectPath,
            o: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &ObjectPath) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(
            &self,
            p: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &ObjectPath, b: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(
            &self,
            a: &ObjectPath,
            b: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    /// The review of #284 found the bless's TTL check sat before `publish_base`'s read of the existing base, so the read counted against the margin
    /// the collector waits (`REAP_MARGIN_MS`). The check is asked again immediately before the PUT: a scratch whose token is a TTL old at that moment
    /// publishes nothing and fails loudly (counted); a live one publishes. Red under `mut_bless_publish_ungated`.
    #[tokio::test]
    async fn a_bless_scratch_past_its_ttl_does_not_publish() {
        use crate::failloud::{Leak, count};
        use glidefs_kernels::promote_base::Promote;
        let ttl = glidefs_kernels::gc_liveness::SCRATCH_MARKER_TTL_MS;
        let now = crate::block::lease::now_ms();
        let store = test_store("db");
        let before = count(Leak::BlessExpired);
        let expired = ((now - ttl - 1) << 16) | 1;
        store.claim_base("bases/x", expired).await.unwrap();
        let r = store
            .publish_base_as("bases/x", manifest_at(1, 0), Some(expired))
            .await;
        assert!(
            matches!(r, Err(ContentStoreError::ScratchMayNotPublish(..))),
            "{r:?}"
        );
        assert!(
            store.get_manifest("bases/x").await.unwrap().is_none(),
            "an expired scratch wrote its base"
        );
        assert_eq!(
            count(Leak::BlessExpired),
            before + 1,
            "the refusal is counted"
        );
        // A live one, on a name of its own, publishes over its claim.
        let live = ((now - 60_000) << 16) | 2;
        store.claim_base("bases/y", live).await.unwrap();
        assert_eq!(
            store
                .publish_base_as("bases/y", manifest_at(1, 0), Some(live))
                .await
                .unwrap()
                .0,
            Promote::Publish
        );
    }

    /// A publish PUT that has not ended within [`SCRATCH_PUBLISH_BUDGET`] (half the margin) is abandoned and reported, loudly and counted: it may
    /// still land, so the bless is told to run again (a rerun finds the same content `AlreadyThere`). A PUT inside the budget publishes. Red under
    /// `mut_bless_publish_unbounded` (the publish waits as long as the store takes).
    #[tokio::test(start_paused = true)]
    async fn a_bless_scratch_publish_that_outlasts_its_budget_is_abandoned_loudly() {
        use crate::failloud::{Leak, count};
        use glidefs_kernels::promote_base::Promote;
        let token = (crate::block::lease::now_ms() << 16) | 1;
        let slow = ContentStore::new_for_test(
            Arc::new(SlowPut {
                inner: InMemory::new(),
                delay: SCRATCH_PUBLISH_BUDGET * 2,
            }),
            "db",
        );
        slow.claim_base("bases/x", token).await.unwrap();
        let before = count(Leak::BlessExpired);
        let r = slow
            .publish_base_as("bases/x", manifest_at(1, 0), Some(token))
            .await;
        assert!(
            matches!(r, Err(ContentStoreError::ScratchMayNotPublish(..))),
            "{r:?}"
        );
        assert_eq!(
            count(Leak::BlessExpired),
            before + 1,
            "the abandoned publish is counted"
        );
        let fast = ContentStore::new_for_test(
            Arc::new(SlowPut {
                inner: InMemory::new(),
                delay: SCRATCH_PUBLISH_BUDGET / 2,
            }),
            "db",
        );
        fast.claim_base("bases/x", token).await.unwrap();
        assert_eq!(
            fast.publish_base_as("bases/x", manifest_at(1, 0), Some(token))
                .await
                .unwrap()
                .0,
            Promote::Publish
        );
    }

    /// A store that deletes `armed` just before a PUT of it lands: the collector's reap (a DELETE) that falls between a PUT being sent and arriving.
    #[derive(Debug)]
    struct ReapOnPut {
        inner: InMemory,
        armed: parking_lot::Mutex<Option<ObjectPath>>,
    }

    impl std::fmt::Display for ReapOnPut {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ReapOnPut")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ReapOnPut {
        async fn put_opts(
            &self,
            l: &ObjectPath,
            p: PutPayload,
            o: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let reap = self.armed.lock().take_if(|a| a == l);
            if reap.is_some() {
                self.inner.delete(l).await?;
            }
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &ObjectPath,
            o: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(
            &self,
            l: &ObjectPath,
            o: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &ObjectPath) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(
            &self,
            p: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &ObjectPath, b: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(
            &self,
            a: &ObjectPath,
            b: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    /// The counterexample of the #304 model, closed: a bless's base PUT is sent while its claim stands and arrives after the collector reaped the
    /// claim (and, in the model, deleted the pack). The store refuses it (`If-Match` on the claim), so no base names the pack: the publish fails loudly
    /// (counted) and the name holds no base. Red under `mut_bless_put_plain` (the PUT is unconditional and lands).
    #[tokio::test]
    async fn a_base_put_that_lands_after_the_claim_was_reaped_is_refused() {
        use crate::failloud::{Leak, count};
        let token = (crate::block::lease::now_ms() << 16) | 1;
        let inner = Arc::new(ReapOnPut {
            inner: InMemory::new(),
            armed: parking_lot::Mutex::new(None),
        });
        let store = ContentStore::new_for_test(Arc::clone(&inner) as Arc<dyn ObjectStore>, "db");
        store.claim_base("bases/x", token).await.unwrap();
        *inner.armed.lock() = Some(ObjectPath::from("db/manifests/bases/x"));
        let before = count(Leak::BlessExpired);
        let r = store
            .publish_base_as("bases/x", manifest_at(1, 0), Some(token))
            .await;
        assert!(
            matches!(r, Err(ContentStoreError::ScratchMayNotPublish(..))),
            "{r:?}"
        );
        assert_eq!(
            count(Leak::BlessExpired),
            before + 1,
            "the refusal is counted"
        );
        assert!(
            store.get_manifest("bases/x").await.unwrap().is_none(),
            "a PUT that arrived after the reap left a base"
        );
        // The name is free again: a rerun (a fresh token) claims it and publishes.
        let rerun = token + 1;
        store.claim_base("bases/x", rerun).await.unwrap();
        assert_eq!(
            store
                .publish_base_as("bases/x", manifest_at(1, 0), Some(rerun))
                .await
                .unwrap()
                .0,
            glidefs_kernels::promote_base::Promote::Publish
        );
    }

    /// A scratch whose claim was reaped before it read the name writes nothing (`promote_base::Put::Refused`), and one whose claim another bless
    /// replaced is a conflict, never a replacement.
    #[tokio::test]
    async fn a_scratch_without_its_claim_publishes_nothing() {
        let store = test_store("db");
        let (a, b) = (
            (crate::block::lease::now_ms() << 16) | 1,
            (crate::block::lease::now_ms() << 16) | 2,
        );
        // No claim at all (reaped): refused.
        assert!(matches!(
            store
                .publish_base_as("bases/x", manifest_at(1, 0), Some(a))
                .await,
            Err(ContentStoreError::ScratchMayNotPublish(..))
        ));
        assert!(store.get_manifest("bases/x").await.unwrap().is_none());
        // Another bless holds the name: the second is refused its claim, and a publish over it is a conflict.
        store.claim_base("bases/x", a).await.unwrap();
        assert!(matches!(
            store.claim_base("bases/x", b).await,
            Err(ContentStoreError::BaseClaimed(_))
        ));
        assert_eq!(
            store
                .publish_base_as("bases/x", manifest_at(1, 0), Some(b))
                .await
                .unwrap()
                .0,
            glidefs_kernels::promote_base::Promote::Conflict
        );
        store.claim_base("bases/x", a).await.unwrap();
    }

    /// A claim is no base to any reader (`get_manifest`, `get_base_object`, the HEADs), a base needs no claim, and the bless's own end deletes its
    /// claim and only its own (`reap_verdict`): a base published over it stays.
    #[tokio::test]
    async fn a_claim_is_not_a_base_and_the_end_drops_only_its_own() {
        use glidefs_kernels::promote_base::Promote;
        let store = test_store("db");
        let (a, b) = (
            (crate::block::lease::now_ms() << 16) | 1,
            (crate::block::lease::now_ms() << 16) | 2,
        );
        store.claim_base("bases/x", a).await.unwrap();
        assert!(store.get_manifest("bases/x").await.unwrap().is_none());
        assert!(store.get_base_object("bases/x").await.unwrap().is_none());
        assert!(
            !store.head_manifest("bases/x").await.unwrap(),
            "a claimed name is no base"
        );
        assert!(
            store
                .head_fork_source(ForkSource::Manifest("bases/x"))
                .await
                .unwrap()
                .is_none()
        );
        // Another token's drop leaves it; its own deletes it.
        store.drop_base_claim("bases/x", b).await.unwrap();
        assert!(store.get_bless_slot("bases/x").await.unwrap().is_some());
        store.drop_base_claim("bases/x", a).await.unwrap();
        assert!(store.get_bless_slot("bases/x").await.unwrap().is_none());
        store.drop_base_claim("bases/x", a).await.unwrap();
        // A published base is never dropped, and a rerun over it takes no claim.
        store.claim_base("bases/y", a).await.unwrap();
        assert_eq!(
            store
                .publish_base_as("bases/y", manifest_at(1, 0), Some(a))
                .await
                .unwrap()
                .0,
            Promote::Publish
        );
        store.drop_base_claim("bases/y", a).await.unwrap();
        assert!(store.get_manifest("bases/y").await.unwrap().is_some());
        store.claim_base("bases/y", b).await.unwrap();
        assert_eq!(
            store
                .publish_base_as("bases/y", manifest_at(1, 0), Some(b))
                .await
                .unwrap()
                .0,
            Promote::AlreadyThere
        );
        assert!(store.head_manifest("bases/y").await.unwrap());
    }

    /// `end_scratch` drops the claim BEFORE it releases the markers: a PUT abandoned and still in flight would otherwise land over a claim whose
    /// packs the collector may now delete. A claim that cannot be dropped keeps the markers.
    #[tokio::test]
    async fn end_scratch_drops_the_claim_before_the_markers() {
        let store = test_store("db/exports/p");
        let token = (crate::block::lease::now_ms() << 16) | 1;
        store.claim_base("bases/x", token).await.unwrap();
        store.end_scratch("db", "bless-oci-x").await.unwrap();
        assert!(
            store.get_bless_slot("bases/x").await.unwrap().is_none(),
            "the claim outlived the scratch"
        );
        store.end_scratch("db", "bless-oci-x").await.unwrap();
        // A store whose conditional DELETE fails cannot drop it: the end fails, loudly, with the marker still held.
        struct Down;
        #[async_trait::async_trait]
        impl crate::metastore::CondDelete for Down {
            async fn delete_if_match(&self, _: &ObjectPath, _: &str) -> Result<bool, String> {
                Err("store down".into())
            }
        }
        let mut stuck = test_store("db/exports/p");
        stuck.cond_delete = Arc::new(Down);
        stuck.claim_base("bases/z", token).await.unwrap();
        stuck
            .pending_markers
            .lock()
            .push((ObjectPath::from("db/exports/p/chunks/0/m.mk"), 0, 1));
        assert!(stuck.end_scratch("db", "bless-oci-z").await.is_err());
        assert_eq!(
            stuck.pending_markers.lock().len(),
            1,
            "markers were released with the claim standing"
        );
        assert!(stuck.get_bless_slot("bases/z").await.unwrap().is_some());
    }

    /// The store's ETag moves when a base is blessed again, so a fork that copied a cached entry finds its source changed (`fork_source_verdict`).
    /// A promoted base carries its attempt's nonce: every decoder reads the manifest alone (`get_manifest` takes the trailer off), `get_base_object`
    /// names the nonce, the create-only PUT answers `Refused` for a second writer, and the delete-if removes only the version it names.
    #[tokio::test]
    async fn a_promoted_base_carries_its_attempts_nonce_and_is_deleted_only_at_its_version() {
        use crate::block::base_trailer::derived_nonce;
        use crate::metastore::CondDelete;
        use glidefs_kernels::promote_plan::Guard;
        struct Cd(Arc<dyn ObjectStore>);
        #[async_trait::async_trait]
        impl CondDelete for Cd {
            async fn delete_if_match(&self, key: &ObjectPath, etag: &str) -> Result<bool, String> {
                match self.0.head(key).await {
                    Err(object_store::Error::NotFound { .. }) => Ok(true),
                    Err(e) => Err(e.to_string()),
                    Ok(m) if m.e_tag.as_deref() == Some(etag) => self
                        .0
                        .delete(key)
                        .await
                        .map(|()| true)
                        .map_err(|e| e.to_string()),
                    Ok(_) => Ok(false),
                }
            }
        }
        let store = test_store("db");
        let cd = Cd(Arc::clone(&store.object_store));
        let src = || crate::block::base_trailer::Source {
            vol: "vol".to_string(),
            inc: 0x7e57,
            seq: 1,
        };
        let manifest = manifest_at(1, 0);
        let (mine, theirs) = (
            derived_nonce("p", "img", "a"),
            derived_nonce("p", "img", "b"),
        );
        let BaseCreate::Landed(Some(etag)) = store
            .create_base("bases/img", &manifest, &mine, &src())
            .await
            .unwrap()
        else {
            panic!("the PUT lands")
        };
        assert_eq!(
            store
                .create_base("bases/img", &manifest, &theirs, &src())
                .await
                .unwrap(),
            BaseCreate::Refused,
            "create-only"
        );
        assert_eq!(
            store.get_manifest("bases/img").await.unwrap().unwrap().0,
            manifest,
            "decoders see no trailer"
        );
        VolumeManifest::deserialize(&store.get_manifest("bases/img").await.unwrap().unwrap().0)
            .unwrap();
        let (raw, nonce, got) = store.get_base_object("bases/img").await.unwrap().unwrap();
        assert_eq!(
            (nonce, got.as_deref(), raw.len() > manifest.len()),
            (Some(mine), Some(etag.as_str()), true)
        );
        assert!(
            !store
                .delete_base_if(&cd, "bases/img", Guard::IfEtag, "\"not-the-version\"")
                .await
                .unwrap(),
            "another version: left"
        );
        assert!(store.head_manifest("bases/img").await.unwrap());
        assert!(
            store
                .delete_base_if(&cd, "bases/img", Guard::IfEtag, &etag)
                .await
                .unwrap(),
            "its own version: removed"
        );
        assert!(!store.head_manifest("bases/img").await.unwrap());
        assert!(
            store
                .delete_base_if(&cd, "bases/img", Guard::IfEtag, &etag)
                .await
                .unwrap(),
            "already gone: Ok"
        );
    }

    #[tokio::test]
    async fn a_reblessed_base_changes_its_etag() {
        let store = test_store("db");
        store
            .replace_manifest("bases/x", manifest_at(1, 0))
            .await
            .unwrap();
        let first = store.get_manifest_object("bases/x").await.unwrap().unwrap();
        let seen = |head: Option<Option<String>>| fork_source_verdict(first.version(), &head);
        assert_eq!(
            seen(
                store
                    .head_fork_source(ForkSource::Manifest("bases/x"))
                    .await
                    .unwrap()
            ),
            glidefs_kernels::copy_verdict::Verdict::Commit
        );
        store
            .replace_manifest("bases/x", manifest_at(2, 0))
            .await
            .unwrap();
        assert_eq!(
            seen(
                store
                    .head_fork_source(ForkSource::Manifest("bases/x"))
                    .await
                    .unwrap()
            ),
            glidefs_kernels::copy_verdict::Verdict::Refuse(
                glidefs_kernels::copy_verdict::Why::SourceChanged
            )
        );
    }

    /// A manifest the store cannot decode is never published (an empty marker set would release nothing and the bytes would be unreadable).
    #[tokio::test]
    async fn an_undecodable_manifest_is_refused_before_it_is_published() {
        let store = test_store("db/exports/vol");
        let r = store
            .replace_manifest_published("vol", b"not a manifest".to_vec())
            .await;
        assert!(
            matches!(r, Err(ContentStoreError::Undecodable(_))),
            "got {r:?}"
        );
        assert!(
            !store.head_manifest("vol").await.unwrap(),
            "nothing was written"
        );
    }

    /// A pending-publish marker that cannot be removed is counted and kept for the next publish, which removes it.
    #[tokio::test]
    async fn a_marker_that_cannot_be_removed_is_counted_and_retried() {
        use crate::block::block_map::{blake3_128, lz4_compress};
        use crate::failloud::{Leak, count, test_store::DeleteFailing};
        let fail = Arc::new(DeleteFailing::new(".mk"));
        let store =
            ContentStore::new_for_test(Arc::clone(&fail) as Arc<dyn ObjectStore>, "db/exports/vol");
        let data = vec![7u8; 4096];
        let blocks = vec![(
            blake3_128(&data),
            0u32,
            bytes::Bytes::from(lz4_compress(&data)),
        )];
        let (pack, _) = store
            .stream_chunk_pack(3, 0xab, blocks, 4096, &PublishOwner::new("t", 0, 0))
            .await
            .unwrap();
        let marker_count = || {
            futures::executor::block_on(async {
                use futures::TryStreamExt;
                let keys: Vec<_> = fail.inner.list(None).try_collect().await.unwrap();
                keys.iter()
                    .filter(|m| m.location.as_ref().ends_with(".mk"))
                    .count()
            })
        };
        assert_eq!(marker_count(), 1, "the upload left its marker");
        let before = count(Leak::PendingMarker);
        let ticket = store.begin_publish();
        store
            .end_publish(ticket, &[(3, PackRef::Chunk(pack))])
            .await;
        assert!(
            count(Leak::PendingMarker) > before,
            "a failed marker delete is counted"
        );
        assert_eq!(marker_count(), 1, "and the marker stays");
        fail.heal();
        let ticket = store.begin_publish();
        store
            .end_publish(ticket, &[(3, PackRef::Chunk(pack))])
            .await;
        assert_eq!(
            marker_count(),
            0,
            "the next publish naming the pack removes it"
        );
    }

    /// An object store that fails the next `fail_pack_puts` PUTs of a pack and the next `fail_mk_deletes` deletes of a marker.
    #[derive(Debug)]
    struct MarkerFaultStore {
        inner: InMemory,
        fail_pack_puts: std::sync::atomic::AtomicU32,
        fail_mk_deletes: std::sync::atomic::AtomicU32,
    }

    impl MarkerFaultStore {
        fn take(counter: &std::sync::atomic::AtomicU32) -> bool {
            use std::sync::atomic::Ordering::SeqCst;
            counter
                .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                .is_ok()
        }
    }

    impl std::fmt::Display for MarkerFaultStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "MarkerFaultStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for MarkerFaultStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().ends_with(".pack") && Self::take(&self.fail_pack_puts) {
                return Err(object_store::Error::Generic {
                    store: "MarkerFaultStore",
                    source: Box::new(std::io::Error::other("503 SlowDown")),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &ObjectPath) -> object_store::Result<()> {
            if location.as_ref().ends_with(".mk") && Self::take(&self.fail_mk_deletes) {
                return Err(object_store::Error::Generic {
                    store: "MarkerFaultStore",
                    source: Box::new(std::io::Error::other("500 InternalError")),
                });
            }
            self.inner.delete(location).await
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// A pack upload fails and so does the delete of its marker: the marker is owed (`object_owner::marker_fate`), counted and logged, and
    /// the next publish deletes it. `mut_marker_forgets_failed` (today's `let _ = delete(..)`) drops it, so the marker stands for as long as
    /// the volume holds its token and pins the pack (`gc_liveness::marker_reclaimable`).
    #[tokio::test]
    async fn a_marker_whose_delete_failed_is_deleted_by_the_next_publish() {
        use futures::TryStreamExt;
        let fault = Arc::new(MarkerFaultStore {
            inner: InMemory::new(),
            fail_pack_puts: 1.into(),
            fail_mk_deletes: 1.into(),
        });
        let store = ContentStore::new_for_test(
            Arc::clone(&fault) as Arc<dyn ObjectStore>,
            "db/exports/vol",
        );
        let chunk_size: u32 = 128 * 1024;
        let data = vec![7u8; chunk_size as usize];
        let blocks = vec![(
            crate::block::block_map::blake3_128(&data),
            0u32,
            bytes::Bytes::from(crate::block::block_map::lz4_compress(&data)),
        )];
        let markers = |fault: &Arc<MarkerFaultStore>| {
            let fault = Arc::clone(fault);
            async move {
                let all: Vec<_> = fault.inner.list(None).try_collect().await.unwrap();
                all.into_iter()
                    .filter(|m| m.location.as_ref().ends_with(".mk"))
                    .count()
            }
        };

        let failed = store
            .stream_chunk_pack(
                0,
                0xabc,
                blocks,
                chunk_size,
                &PublishOwner::new("vol", 1, 1),
            )
            .await;
        assert!(failed.is_err(), "the pack PUT was refused");
        assert_eq!(
            markers(&fault).await,
            1,
            "the marker's delete failed: it stands"
        );
        assert_eq!(
            store.stranded_marker_count(),
            1,
            "and it is owed, not forgotten"
        );
        assert_eq!(owed_markers(), 1, "and the process gauge shows it");

        // The next publish (any manifest PUT) deletes it.
        let ticket = store.begin_publish();
        store.end_publish(ticket, &[]).await;
        assert_eq!(
            markers(&fault).await,
            0,
            "the owed marker is gone after the next publish: nothing is left to pin the pack"
        );
        assert_eq!(store.stranded_marker_count(), 0);
        assert_eq!(owed_markers(), 0, "and the gauge drains with it");
    }

    /// An object store scripted for `put_json_guarded`: another writer's bytes land between the HEAD and the PUT (`racer`), or the PUT is
    /// refused with a given error and nothing is applied (`refuse`). Counts the body reads (`get`, not `head`).
    #[derive(Debug)]
    struct JsonFault {
        inner: InMemory,
        racer: std::sync::atomic::AtomicBool,
        refuse: std::sync::Mutex<Option<object_store::Error>>,
        body_reads: std::sync::atomic::AtomicU32,
    }
    impl JsonFault {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                racer: false.into(),
                refuse: std::sync::Mutex::new(None),
                body_reads: 0.into(),
            }
        }
    }
    impl std::fmt::Display for JsonFault {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "JsonFault")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for JsonFault {
        async fn put_opts(
            &self,
            l: &ObjectPath,
            p: PutPayload,
            o: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if let Some(e) = self.refuse.lock().unwrap().take() {
                return Err(e);
            }
            if self.racer.swap(false, std::sync::atomic::Ordering::SeqCst) {
                self.inner
                    .put(l, PutPayload::from_static(b"{\"theirs\":1}"))
                    .await?;
            }
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &ObjectPath,
            o: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(
            &self,
            l: &ObjectPath,
            o: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if !o.head {
                self.body_reads
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &ObjectPath) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// A store that runs a collector's delete the instant after a pack's PUT lands: the pack is deleted and the collector's claim (made before
    /// the writer's marker) dropped, so the writer's claims listing, which comes next, reads free.
    struct CollectorBetweenPutAndList {
        inner: InMemory,
        /// How many pack PUTs are followed by the collector's delete.
        deletes: std::sync::atomic::AtomicU32,
        /// The collector's claim, dropped with the first delete.
        claim: parking_lot::Mutex<Option<ObjectPath>>,
    }

    impl std::fmt::Display for CollectorBetweenPutAndList {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CollectorBetweenPutAndList")
        }
    }

    impl std::fmt::Debug for CollectorBetweenPutAndList {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CollectorBetweenPutAndList")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CollectorBetweenPutAndList {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let r = self.inner.put_opts(location, payload, opts).await;
            if r.is_ok()
                && location.as_ref().ends_with(".pack")
                && MarkerFaultStore::take(&self.deletes)
            {
                self.inner.delete(location).await?;
                let claim = self.claim.lock().take();
                if let Some(claim) = claim {
                    self.inner.delete(&claim).await?;
                }
            }
            r
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &ObjectPath) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// Another writer's bytes under a refusal stay a conflict, for create-only and If-Match, and are never replaced
    /// (`mut_json_foreign_refusal_done`; the reviewer's wrong implementation "any refusal is Ok" fails here).
    #[tokio::test]
    async fn a_foreign_write_after_a_refusal_is_a_conflict() {
        let raw = JsonFault::new();
        let path = ObjectPath::from("db/exports/vol/export.json");
        raw.racer.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = put_json_guarded(&raw, &path, b"{\"a\":1}".to_vec()).await;
        assert!(
            matches!(r, Err(ContentStoreError::PreconditionFailed(_))),
            "create-only: {r:?}"
        );
        raw.racer.store(true, std::sync::atomic::Ordering::SeqCst);
        let r = put_json_guarded(&raw, &path, b"{\"a\":2}".to_vec()).await;
        assert!(
            matches!(r, Err(ContentStoreError::PreconditionFailed(_))),
            "if-match: {r:?}"
        );
        assert_eq!(
            &raw.get(&path).await.unwrap().bytes().await.unwrap()[..],
            b"{\"theirs\":1}"
        );
    }

    /// A create-only PUT refused while the key reads absent lost to a concurrent DELETE (S3's 409): reported as that, nothing written, not
    /// re-created (`mut_json_deleted_is_conflict`).
    #[tokio::test]
    async fn a_create_refused_with_the_key_deleted_is_reported_deleted() {
        let raw = JsonFault::new();
        let path = ObjectPath::from("db/exports/vol/export.json");
        *raw.refuse.lock().unwrap() = Some(object_store::Error::AlreadyExists {
            path: path.to_string(),
            source: "409 ConditionalRequestConflict".into(),
        });
        let r = put_json_guarded(&raw, &path, b"{\"a\":1}".to_vec()).await;
        assert!(
            matches!(r, Err(ContentStoreError::DeletedDuringPut(_))),
            "{r:?}"
        );
        assert!(
            matches!(
                raw.get(&path).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "the deleted key is not re-created"
        );
    }

    /// A definite error (403) is returned as it is and the key is never read back (`mut_json_definite_rereads`).
    #[tokio::test]
    async fn a_definite_put_error_is_not_read_back() {
        let raw = JsonFault::new();
        let path = ObjectPath::from("db/exports/vol/export.json");
        *raw.refuse.lock().unwrap() = Some(object_store::Error::PermissionDenied {
            path: path.to_string(),
            source: "403 AccessDenied".into(),
        });
        let r = put_json_guarded(&raw, &path, b"{\"a\":1}".to_vec()).await;
        assert!(
            matches!(
                r,
                Err(ContentStoreError::ObjectStore(
                    object_store::Error::PermissionDenied { .. }
                ))
            ),
            "{r:?}"
        );
        assert_eq!(raw.body_reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    fn collector_store(deletes: u32) -> (Arc<CollectorBetweenPutAndList>, ContentStore) {
        let fault = Arc::new(CollectorBetweenPutAndList {
            inner: InMemory::new(),
            deletes: deletes.into(),
            claim: parking_lot::Mutex::new(None),
        });
        let store = ContentStore::new_for_test(
            Arc::clone(&fault) as Arc<dyn ObjectStore>,
            "db/exports/vol",
        );
        (fault, store)
    }

    fn one_chunk() -> (
        u32,
        Vec<(crate::block::block_map::Blake3Hash, u32, bytes::Bytes)>,
    ) {
        let chunk_size: u32 = 128 * 1024;
        let data = vec![9u8; chunk_size as usize];
        (
            chunk_size,
            vec![(
                crate::block::block_map::blake3_128(&data),
                0u32,
                bytes::Bytes::from(crate::block::block_map::lz4_compress(&data)),
            )],
        )
    }

    /// The exact schedule (gc_liveness `WUp`, a collector's delete and claim drop, `WCheck` free, `WHead`): the writer uploads, a collector that
    /// claimed the key before the writer's marker deletes the pack and drops its claim, then the writer lists the claims and finds none. The
    /// writer's HEAD (`head_verdict`) finds the pack gone and uploads it again: the pack the returned entries name is in the store. Red under
    /// `mut_skip_post_claim_head`: the writer returns entries naming a pack that is not there.
    #[tokio::test]
    async fn a_pack_deleted_between_its_upload_and_its_claims_listing_is_uploaded_again() {
        let (fault, store) = collector_store(1);
        let (chunk_size, blocks) = one_chunk();
        store.claim_pack(0, 0xabc, 7).await.unwrap();
        *fault.claim.lock() = Some(store.list_claims(0, 0xabc).await.unwrap().remove(0).0);
        let (id, entries) = store
            .stream_chunk_pack(
                0,
                0xabc,
                blocks,
                chunk_size,
                &PublishOwner::new("vol", 1, 1),
            )
            .await
            .unwrap();
        assert_eq!(id, 0xabc, "no claim stood at the listing: the content id");
        assert!(!entries.is_empty());
        assert!(
            fault
                .inner
                .head(&ObjectPath::from(format!(
                    "db/exports/vol/chunks/0000/{id:016x}.pack"
                )))
                .await
                .is_ok(),
            "the pack the entries name is stored"
        );
        assert_eq!(
            store.list_markers(0, id).await.unwrap().len(),
            1,
            "the writer's marker stands until its manifest is published"
        );
    }

    /// A collector that deletes the pack after every upload: the writer uploads `attempts::Site::PackReupload` times, then fails loud
    /// (`PackMissing`) and its marker is gone.
    #[tokio::test]
    async fn a_pack_deleted_after_every_upload_fails_loud_and_leaves_no_marker() {
        let (fault, store) = collector_store(u32::MAX);
        let (chunk_size, blocks) = one_chunk();
        let err = store
            .stream_chunk_pack(
                0,
                0xabc,
                blocks,
                chunk_size,
                &PublishOwner::new("vol", 1, 1),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                ContentStoreError::PackMissing {
                    chunk_idx: 0,
                    pack_id: 0xabc
                }
            ),
            "{err:?}"
        );
        assert!(
            store.list_markers(0, 0xabc).await.unwrap().is_empty(),
            "the marker is removed"
        );
        assert_eq!(
            u32::MAX - fault.deletes.load(std::sync::atomic::Ordering::SeqCst),
            glidefs_kernels::attempts::bound(glidefs_kernels::attempts::Site::PackReupload),
            "one upload per try"
        );
    }
}
