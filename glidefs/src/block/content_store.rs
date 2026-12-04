//! Content-addressed S3 storage for packs and manifests.
//!
//! Thin wrapper around `ObjectStore` providing typed PUT/GET for packs
//! (shared across exports) and manifests (per-export).

use crate::circuit_breaker::CircuitBreaker;
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, UpdateVersion};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Semaphore;
use tracing::{debug, instrument};

use super::volume_manifest::VolumeManifest;
use super::manifest::{manifest_s3_key, snapshot_owner_closed_s3_key, snapshot_owner_s3_key, snapshot_s3_key};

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

    #[error("purge refused to delete {0}: it is a pack's key")]
    PurgeRefused(String),

    #[error("object in the store does not decode: {0}")]
    Undecodable(String),

    /// A manifest publish the kernel refused: the object exists and the backend returned no ETag to name the version read
    /// (`manifest_publish::publish_mode`: `Refuse`). Nothing was written.
    #[error("manifest '{0}' exists and the store returned no ETag for it: refusing to replace a version that cannot be named")]
    ManifestUnversioned(String),

    /// The manifest was deleted (a purge) after this writer read it: nothing was written.
    #[error("manifest '{0}' no longer exists: not republishing a deleted volume")]
    ManifestGone(String),

    /// A strictly newer fence token owns the manifest (`manifest_publish::on_conflict`: `Fenced`).
    #[error("manifest fenced by generation {generation} lease {lease_revision}")]
    ManifestFenced { generation: u64, lease_revision: u64 },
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
        match (glidefs_kernels::manifest_publish::seen_of(exists, etag.is_some()), etag) {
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

/// An object the store returned from a GET, or acknowledged on a PUT, and nothing else: its field is private to this module and only
/// [`ContentStore::get_manifest_object`], [`ContentStore::get_snapshot_object`], [`ContentStore::put_snapshot`]'s [`PutAcked`] and
/// [`get_json_object`] build one. A fork reads its index entry and its manifest only as `StoreObject`s ([`fork_entry`], [`fork_manifest`]),
/// and the manifest cache holds only `StoreObject`s, so a fork on any node reads nothing a node holds alone (compile-fail:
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
}

impl<T> StoreObject<T> {
    pub fn get(&self) -> &T {
        &self.inner
    }
}

/// A manifest as the store holds it at an ETag: what the manifest caches keep, so a hit is served only while the store's object still has
/// that ETag (`manifest_publish::cache_verdict`). `etag` is `None` where the backend names no version: such an entry is never served.
#[derive(Clone, Debug)]
pub struct CachedManifest {
    pub etag: Option<String>,
    pub obj: StoreObject<Arc<VolumeManifest>>,
}

/// What a HEAD of a manifest object returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreHead {
    Absent,
    NoEtag,
    Etag(String),
}

impl StoreHead {
    /// Whether a manifest cached at `cached` is the object the store holds now (`manifest_publish::cache_verdict`).
    pub fn serves(&self, cached: Option<&str>) -> bool {
        use glidefs_kernels::manifest_publish::{CacheVerdict, Head, cache_verdict};
        let head = match self {
            Self::Absent => Head::Absent,
            Self::NoEtag => Head::NoEtag,
            Self::Etag(e) => Head::Etag(e.as_bytes()),
        };
        cache_verdict(cached.map(str::as_bytes), head) == CacheVerdict::Serve
    }
}

/// A snapshot manifest PUT the store acknowledged: its ETag and the manifest as the store now holds it.
pub struct PutAcked {
    pub etag: Option<String>,
    /// `None` only if the bytes just acknowledged do not decode (a manifest the store holds and a fork could not use).
    pub manifest: Option<CachedManifest>,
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
/// this one makes the PUT fail with [`ContentStoreError::PreconditionFailed`]; nothing it wrote is replaced unread.
pub async fn put_json_guarded(
    store: &dyn ObjectStore,
    path: &ObjectPath,
    json: Vec<u8>,
) -> Result<(), ContentStoreError> {
    use glidefs_kernels::manifest_publish::{Mode, publish_mode};
    let seen = match store.head(path).await {
        Ok(meta) => ManifestSeen::read(true, meta.e_tag),
        Err(object_store::Error::NotFound { .. }) => ManifestSeen::Absent,
        Err(e) => return Err(e.into()),
    };
    let opts = match publish_mode(seen.kind()) {
        Mode::Refuse => return Err(ContentStoreError::ManifestUnversioned(path.to_string())),
        Mode::CreateOnly => PutOptions::from(PutMode::Create),
        Mode::Conditional => PutOptions::from(PutMode::Update(UpdateVersion { e_tag: seen.etag().map(str::to_string), version: None })),
        Mode::Overwrite => PutOptions::default(),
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
            let v = serde_json::from_slice(&data).map_err(|e| ContentStoreError::Undecodable(e.to_string()))?;
            Ok(Some(StoreObject { inner: v }))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

impl From<object_store::Error> for ContentStoreError {
    fn from(e: object_store::Error) -> Self {
        match e {
            e @ (object_store::Error::Precondition { .. } | object_store::Error::AlreadyExists { .. }) => Self::PreconditionFailed(e),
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

pub struct ContentStore {
    object_store: Arc<dyn ObjectStore>,
    base_path: String,
    circuit_breaker: Option<Arc<CircuitBreaker>>,
    /// Global S3 upload concurrency limit shared across all exports (background flush).
    upload_semaphore: Option<Arc<Semaphore>>,
    /// Global S3 download concurrency limit shared across all exports (read path).
    download_semaphore: Option<Arc<Semaphore>>,
}

impl ContentStore {
    pub fn new(object_store: Arc<dyn ObjectStore>, base_path: &str) -> Self {
        Self {
            object_store,
            base_path: base_path.trim_end_matches('/').to_string(),
            circuit_breaker: None,
            upload_semaphore: None,
            download_semaphore: None,
        }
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
    /// the object is gone -> [`ContentStoreError::ManifestGone`]; any other version -> [`ContentStoreError::PreconditionFailed`], nothing
    /// replaced. `held_token` is the writer's composite fence token (0: unfenced). Returns what the writer now holds.
    #[instrument(skip(self, data, seen), fields(name = %name, size = data.len()))]
    pub async fn publish_manifest(
        &self,
        name: &str,
        data: Vec<u8>,
        seen: &ManifestSeen,
        held_token: u128,
    ) -> Result<ManifestSeen, ContentStoreError> {
        use glidefs_kernels::manifest_publish::{Mode, Resolution, on_conflict, publish_mode};
        self.check_circuit()?;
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
        let result = self.object_store.put_opts(&path, PutPayload::from(data.clone()), opts).await;
        self.record_s3_result(&result);
        match result {
            Ok(put) => {
                debug!("published manifest");
                Ok(ManifestSeen::read(true, put.e_tag))
            }
            Err(e @ (object_store::Error::Precondition { .. } | object_store::Error::AlreadyExists { .. })) => {
                let (store, store_etag, store_token) = match self.get_manifest(name).await? {
                    Some((bytes, etag)) => {
                        let token = VolumeManifest::deserialize(&bytes)
                            .map(|vm| glidefs_kernels::fence_kernel::compose_token(vm.generation, vm.lease_revision))
                            .unwrap_or(0);
                        (Some(bytes), etag, token)
                    }
                    None => (None, None, 0),
                };
                match on_conflict(store.as_deref(), &data, store_token, held_token) {
                    Resolution::Adopt => Ok(ManifestSeen::read(true, store_etag)),
                    Resolution::Gone => Err(ContentStoreError::ManifestGone(name.to_string())),
                    Resolution::Fenced => {
                        let vm = store.as_deref().and_then(|b| VolumeManifest::deserialize(b).ok());
                        Err(ContentStoreError::ManifestFenced {
                            generation: vm.as_ref().map_or(0, |v| v.generation),
                            lease_revision: vm.as_ref().map_or(0, |v| v.lease_revision),
                        })
                    }
                    Resolution::Conflict => Err(ContentStoreError::PreconditionFailed(e)),
                }
            }
            Err(e) => Err(e.into()),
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
    pub async fn replace_manifest(&self, name: &str, data: Vec<u8>) -> Result<ManifestSeen, ContentStoreError> {
        let seen = self.head_manifest_seen(name).await?;
        self.publish_manifest(name, data, &seen, 0).await
    }

    /// The test-only spelling of an arranged manifest PUT that older tests use: no ETag puts whatever the object is ([`Self::seed_manifest`]); an
    /// ETag replaces that version ([`Self::publish_manifest`]).
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn put_manifest(&self, name: &str, data: Vec<u8>, expected_etag: Option<&str>) -> Result<Option<String>, ContentStoreError> {
        match expected_etag {
            None => self.seed_manifest(name, data).await,
            Some(e) => Ok(self.publish_manifest(name, data, &ManifestSeen::At(e.to_string()), 0).await?.etag().map(str::to_string)),
        }
    }

    /// Put a manifest whatever the object is. Tests that arrange a store's contents only.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn seed_manifest(&self, name: &str, data: Vec<u8>) -> Result<Option<String>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let put = self.object_store.put_opts(&ObjectPath::from(key), PutPayload::from(data), PutOptions::default()).await?;
        Ok(put.e_tag)
    }

    /// Create a manifest only if none exists (`PutMode::Create`): [`ContentStoreError::PreconditionFailed`] when one does. A purge claims a volume
    /// that has no manifest this way, so an attach that created one first makes the claim fail.
    pub async fn put_manifest_if_absent(&self, name: &str, data: Vec<u8>) -> Result<Option<String>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let path = ObjectPath::from(key);
        let result = self.object_store.put_opts(&path, PutPayload::from(data), PutOptions::from(PutMode::Create)).await;
        self.record_s3_result(&result);
        Ok(result?.e_tag)
    }

    /// Delete a manifest from S3 (idempotent). `db` is the store's `db_path`: the key passes `glidefs_kernels::purge_gate::purge_gate` first, which
    /// refuses a pack's key (a purge deletes no pack).
    #[instrument(skip(self), fields(name = %name))]
    pub async fn delete_manifest(&self, db: &str, name: &str) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
        let target = glidefs_kernels::purge_gate::purge_gate(db, &key).ok_or(ContentStoreError::PurgeRefused(key))?;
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
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Download a manifest from S3. Returns `(data, etag)` or None if not found.
    #[allow(clippy::type_complexity)]
    #[instrument(skip(self), fields(name = %name))]
    pub async fn get_manifest(
        &self,
        name: &str,
    ) -> Result<Option<(Vec<u8>, Option<String>)>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, manifest_s3_key(name));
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

    // =========================================================================
    // Snapshot operations (versioned manifests)
    // =========================================================================

    /// Upload a versioned snapshot manifest to S3.
    #[instrument(skip(self, data), fields(name = %name, sequence, size = data.len()))]
    pub async fn put_snapshot(
        &self,
        name: &str,
        sequence: u64,
        data: Vec<u8>,
    ) -> Result<PutAcked, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, snapshot_s3_key(name, sequence));
        let path = ObjectPath::from(key);
        // Decode before the bytes move into the PUT; the manifest is a StoreObject only once the store acknowledges.
        let decoded = VolumeManifest::deserialize(&data).ok();
        let payload = PutPayload::from(data);
        let result = self.object_store.put(&path, payload).await;
        self.record_s3_result(&result);
        let put_result = result?;
        debug!(sequence, "uploaded snapshot manifest");
        let etag = put_result.e_tag;
        let manifest = decoded.map(|vm| CachedManifest { etag: etag.clone(), obj: StoreObject { inner: Arc::new(vm) } });
        Ok(PutAcked { etag, manifest })
    }

    /// GET a versioned snapshot manifest as the object the store returned, with its ETag. None if not found.
    pub async fn get_snapshot_object(
        &self,
        name: &str,
        sequence: u64,
    ) -> Result<Option<CachedManifest>, ContentStoreError> {
        match self.get_snapshot_versioned(name, sequence).await? {
            Some((data, etag)) => {
                let vm = VolumeManifest::deserialize(&data).map_err(|e| ContentStoreError::Undecodable(e.to_string()))?;
                Ok(Some(CachedManifest { etag, obj: StoreObject { inner: Arc::new(vm) } }))
            }
            None => Ok(None),
        }
    }

    /// GET a volume or base manifest as the object the store returned, with its ETag. None if not found.
    pub async fn get_manifest_object(&self, name: &str) -> Result<Option<CachedManifest>, ContentStoreError> {
        match self.get_manifest(name).await? {
            Some((data, etag)) => {
                let vm = VolumeManifest::deserialize(&data).map_err(|e| ContentStoreError::Undecodable(e.to_string()))?;
                Ok(Some(CachedManifest { etag, obj: StoreObject { inner: Arc::new(vm) } }))
            }
            None => Ok(None),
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

    /// HEAD a volume or base manifest: the version the store holds now.
    pub async fn head_manifest_etag(&self, name: &str) -> Result<StoreHead, ContentStoreError> {
        self.head_key(format!("{}/{}", self.base_path, manifest_s3_key(name))).await
    }

    /// HEAD a versioned snapshot manifest: the version the store holds now.
    pub async fn head_snapshot_etag(&self, name: &str, sequence: u64) -> Result<StoreHead, ContentStoreError> {
        self.head_key(format!("{}/{}", self.base_path, snapshot_s3_key(name, sequence))).await
    }

    /// Download a versioned snapshot manifest from S3. Returns None if not found.
    pub async fn get_snapshot(
        &self,
        name: &str,
        sequence: u64,
    ) -> Result<Option<Vec<u8>>, ContentStoreError> {
        Ok(self.get_snapshot_versioned(name, sequence).await?.map(|(bytes, _)| bytes))
    }

    /// Download a versioned snapshot manifest and its ETag (if the backend gives one). Returns None if not found.
    #[instrument(skip(self), fields(name = %name, sequence))]
    pub async fn get_snapshot_versioned(
        &self,
        name: &str,
        sequence: u64,
    ) -> Result<Option<(Vec<u8>, Option<String>)>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, snapshot_s3_key(name, sequence));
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

    /// List snapshot sequence numbers for an export, sorted ascending.
    #[instrument(skip(self), fields(name = %name))]
    pub async fn list_snapshots(&self, name: &str) -> Result<Vec<u64>, ContentStoreError> {
        self.check_circuit()?;
        let prefix_str = format!("{}/snapshots/{}/", self.base_path, name);
        let prefix = ObjectPath::from(prefix_str);
        let mut sequences = Vec::new();
        let mut stream = self.object_store.list(Some(&prefix));
        while let Some(result) = stream.next().await {
            let meta = match result {
                Ok(m) => m,
                Err(e) => {
                    self.record_s3_list_error(&e);
                    return Err(e.into());
                }
            };
            if let Some(filename) = meta.location.filename() && let Ok(seq) = filename.parse::<u64>() {
                sequences.push(seq);
            }
        }
        if let Some(cb) = &self.circuit_breaker {
            cb.record_success();
        }
        sequences.sort_unstable();
        Ok(sequences)
    }

    /// Record that `owner` cut `sequence` (idempotent). Written before the manifest, so a crash between the two
    /// leaves a marker the owner can list and drop, never a manifest nothing can attribute.
    #[instrument(skip(self), fields(name = %name, owner = %owner, sequence))]
    pub async fn put_snapshot_owner(
        &self,
        name: &str,
        owner: &str,
        sequence: u64,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, snapshot_owner_s3_key(name, owner, sequence));
        let result = self.object_store.put(&ObjectPath::from(key), PutPayload::default()).await;
        self.record_s3_result(&result);
        result?;
        Ok(())
    }

    /// Close an owner tag (idempotent): a cut under it that cut nothing is refused from now on.
    #[instrument(skip(self), fields(name = %name, owner = %owner))]
    pub async fn put_owner_closed(&self, name: &str, owner: &str) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, snapshot_owner_closed_s3_key(name, owner));
        let result = self.object_store.put(&ObjectPath::from(key), PutPayload::default()).await;
        self.record_s3_result(&result);
        result?;
        Ok(())
    }

    /// Whether `owner` is closed.
    #[instrument(skip(self), fields(name = %name, owner = %owner))]
    pub async fn owner_closed(&self, name: &str, owner: &str) -> Result<bool, ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, snapshot_owner_closed_s3_key(name, owner));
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
    pub async fn gc_closed_owners(&self, name: &str, bound_secs: u64) -> Result<usize, ContentStoreError> {
        self.check_circuit()?;
        let prefix = ObjectPath::from(format!("{}/snapshot-owners/{}/", self.base_path, name));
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
        owner: &str,
    ) -> Result<Vec<u64>, ContentStoreError> {
        self.check_circuit()?;
        // Every marker of the export; `glidefs_kernels::snapshot_owner::owned_sequences` picks the owner's.
        let prefix = ObjectPath::from(format!("{}/snapshot-owners/{}/", self.base_path, name));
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
            .map(|(o, s)| glidefs_kernels::snapshot_owner::Marker { owner: o.as_bytes(), sequence: *s })
            .collect();
        let mut sequences = glidefs_kernels::snapshot_owner::owned_sequences(&markers, owner.as_bytes());
        sequences.sort_unstable();
        Ok(sequences)
    }

    /// Every sequence the export has cut: each snapshot manifest and each owner marker (a cut that crashed before its manifest still took its
    /// sequence). A restarted or relocated export seeds its write counter above all of them (`glidefs_kernels::seq_counter::seeded_value`).
    pub async fn cut_sequences(&self, name: &str) -> Result<Vec<u64>, ContentStoreError> {
        let mut cuts = self.list_snapshots(name).await?;
        self.check_circuit()?;
        let prefix = ObjectPath::from(format!("{}/snapshot-owners/{}/", self.base_path, name));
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
                if let [_owner, filename] = parts.as_slice()
                    && let Ok(seq) = filename.as_ref().parse::<u64>()
                {
                    cuts.push(seq);
                }
            }
        }
        Ok(cuts)
    }

    /// Delete a versioned snapshot manifest from S3 (idempotent), then every owner marker of that sequence.
    /// Manifest first: a crash between the two leaves a marker with no manifest, which the owner still lists
    /// and a retry clears; the other order would leave a manifest nothing lists.
    #[instrument(skip(self), fields(name = %name, sequence))]
    pub async fn delete_snapshot(
        &self,
        name: &str,
        sequence: u64,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!("{}/{}", self.base_path, snapshot_s3_key(name, sequence));
        let path = ObjectPath::from(key);
        let result = self.object_store.delete(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e.into()),
        }
        let prefix = ObjectPath::from(format!("{}/snapshot-owners/{}/", self.base_path, name));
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
            .map(|(_, o, s)| glidefs_kernels::snapshot_owner::Marker { owner: o.as_bytes(), sequence: *s })
            .collect();
        let markers: Vec<ObjectPath> = glidefs_kernels::snapshot_owner::markers_to_delete(&listed, sequence)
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

    /// Delete all snapshot manifests for an export (idempotent, best-effort).
    ///
    /// Streams the S3 list directly into concurrent deletes (`buffer_unordered`)
    /// so listing and deletion overlap without materializing the full snapshot list.
    #[instrument(skip(self), fields(name = %name))]
    pub async fn delete_all_snapshots(&self, db: &str, name: &str) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let owners = ObjectPath::from(format!("{}/snapshot-owners/{}/", self.base_path, name));
        let mut owner_stream = self.object_store.list(Some(&owners));
        while let Some(Ok(meta)) = owner_stream.next().await {
            // Every object a listing returns passes the purge gate before it is deleted (`purge_gate`: a purge deletes no pack).
            let Some(target) = glidefs_kernels::purge_gate::purge_gate(db, meta.location.as_ref()) else {
                tracing::error!(key = %meta.location, "purge refused an owner marker that is a pack's key");
                continue;
            };
            let _ = self.object_store.delete(&ObjectPath::from(target.key())).await;
        }
        let prefix_str = format!("{}/snapshots/{}/", self.base_path, name);
        let prefix = ObjectPath::from(prefix_str);
        let store = Arc::clone(&self.object_store);
        let cb = self.circuit_breaker.clone();
        let db = db.to_string();

        self.object_store
            .list(Some(&prefix))
            .map(move |result| {
                let store = Arc::clone(&store);
                let cb = cb.clone();
                let db = db.clone();
                async move {
                    let meta = match result {
                        Ok(m) => m,
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to list snapshot during delete_all (continuing)");
                            return;
                        }
                    };
                    let seq_str = meta.location.filename().unwrap_or_default().to_string();
                    let Some(target) = glidefs_kernels::purge_gate::purge_gate(&db, meta.location.as_ref()) else {
                        tracing::error!(key = %meta.location, "purge refused a snapshot that is a pack's key");
                        return;
                    };
                    let result = store.delete(&ObjectPath::from(target.key())).await;
                    if let Some(cb) = &cb {
                        match &result {
                            Ok(_) => cb.record_success(),
                            Err(e) if is_connectivity_error(e) => cb.record_failure(),
                            Err(_) => cb.record_success(),
                        }
                    }
                    if let Err(e) = &result
                        && !matches!(e, object_store::Error::NotFound { .. })
                    {
                        tracing::warn!(
                            snapshot = %seq_str, error = %e,
                            "failed to delete snapshot during cleanup (continuing)"
                        );
                    }
                }
            })
            .buffer_unordered(16)
            .for_each(|()| async {})
            .await;

        Ok(())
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
    pub async fn list_chunk_packs(
        &self,
        chunk_idx: u32,
    ) -> Result<Vec<String>, ContentStoreError> {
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
            if let Some(filename) = meta.location.filename() && filename.ends_with(".pack") {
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
        let result = self.object_store.put(&ObjectPath::from(key), PutPayload::from(data)).await;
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
        let result = self.object_store.put(&ObjectPath::from(key), PutPayload::from(data)).await;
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
                if relative.ends_with(".hot-set")
                    || relative.ends_with(".boot-set")
                    || relative.ends_with(".boot-set.meta")
                    || relative.ends_with(".runspec")
                {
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
        pack_id: super::pack::PackId,
    ) -> Result<bool, ContentStoreError> {
        self.check_circuit()?;
        let key = format!(
            "{}/chunks/{:04}/{:016x}.pack",
            self.base_path, chunk_idx, pack_id
        );
        let path = ObjectPath::from(key);
        let result = self.object_store.head(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Upload a chunk pack to S3 (non-streaming, used by tests and GC).
    ///
    /// S3 key: `{base_path}/chunks/{chunk_idx:04}/{pack_id:016x}.pack`
    #[instrument(skip(self, data), fields(chunk_idx, pack_id, size = data.len()))]
    #[allow(dead_code)]
    pub async fn put_chunk_pack(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
        data: Vec<u8>,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let _permit = match &self.upload_semaphore {
            Some(sem) => Some(sem.acquire().await.map_err(|_| ContentStoreError::SemaphoreClosed)?),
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
    ) -> Result<Vec<super::pack::PackIndexEntry>, ContentStoreError> {
        self.check_circuit()?;
        let key = format!(
            "{}/chunks/{:04}/{:016x}.pack",
            self.base_path, chunk_idx, pack_id
        );
        let path = ObjectPath::from(key);

        // Estimate pack size: header + compressed data + index + trailer.
        let data_bytes: usize = blocks.iter().map(|(_, _, c)| c.len()).sum();
        let estimated_size = super::pack::PACK_HEADER_SIZE
            + data_bytes
            + blocks.len() * super::pack::PACK_INDEX_ENTRY_SIZE
            + super::pack::TRAILER_SIZE;

        if estimated_size < Self::MULTIPART_CUTOFF {
            // Small pack: assemble in memory, single PUT with PutMode::Create.
            let owned_blocks: Vec<(super::block_map::Blake3Hash, u32, Vec<u8>)> = blocks
                .into_iter()
                .map(|(h, co, b)| (h, co, b.to_vec()))
                .collect();
            let (pack_bytes, entries) =
                super::pack::assemble_pack(owned_blocks, chunk_size).map_err(|e| {
                    ContentStoreError::ObjectStore(object_store::Error::Generic {
                        store: "pack-assemble",
                        source: Box::new(e),
                    })
                })?;
            let payload = PutPayload::from(pack_bytes);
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
            let result = self.object_store.put_opts(&path, payload, opts).await;
            match &result {
                Ok(_) => {
                    self.record_s3_result(&result);
                    debug!("uploaded chunk pack (single PUT)");
                }
                Err(object_store::Error::AlreadyExists { .. }) => {
                    // Content-addressed dedup: identical pack already in S3.
                    debug!("chunk pack already exists (dedup hit)");
                    if let Some(cb) = &self.circuit_breaker {
                        cb.record_success();
                    }
                }
                Err(_) => {
                    self.record_s3_result(&result);
                    result?;
                }
            }
            Ok(entries)
        } else {
            // Large pack: stream via multipart. Each part PUT takes one permit
            // from the shared upload semaphore (see BoundedMultipart), so total
            // in-flight PUTs across all packs/exports never exceeds the global
            // limit — the pack can't fan out into unbounded connections.
            use super::pack::{BoundedMultipart, stream_pack_to_writer};

            let upload = self
                .object_store
                .put_multipart_opts(&path, PutMultipartOptions::default())
                .await;
            self.record_s3_result(&upload);
            let upload = upload?;

            let mut writer = BoundedMultipart::new(upload, self.upload_semaphore.clone());
            let entries = stream_pack_to_writer(blocks, chunk_size, &mut writer)
                .await
                .map_err(|e| {
                    ContentStoreError::ObjectStore(object_store::Error::Generic {
                        store: "pack-stream",
                        source: Box::new(e),
                    })
                })?;

            let finish_result = writer.finish().await;
            self.record_s3_result(&finish_result);
            finish_result?;
            debug!("streamed chunk pack (multipart)");
            Ok(entries)
        }
    }

    /// Fetch a single compressed block from a chunk pack via S3 range request.
    ///
    /// S3 key: `{base_path}/chunks/{chunk_idx:04}/{pack_id:016x}.pack`
    #[instrument(skip(self), fields(chunk_idx, pack_id, offset, comp_length))]
    pub async fn get_chunk_block(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
        offset: u32,
        comp_length: u32,
    ) -> Result<bytes::Bytes, ContentStoreError> {
        let key = format!(
            "{}/chunks/{:04}/{:016x}.pack",
            self.base_path, chunk_idx, pack_id
        );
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
    #[instrument(skip(self), fields(chunk_idx, pack_id))]
    pub async fn get_pack_index(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
    ) -> Result<Vec<super::pack::PackIndexEntry>, ContentStoreError> {
        use super::pack::{PACK_INDEX_ENTRY_SIZE, TRAILER_SIZE, parse_pack_index};

        let key = format!(
            "{}/chunks/{:04}/{:016x}.pack",
            self.base_path, chunk_idx, pack_id
        );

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
        let block_count =
            u64::from(u16::from_le_bytes([data[trailer_start], data[trailer_start + 1]]));
        let precise_suffix =
            block_count * PACK_INDEX_ENTRY_SIZE as u64 + TRAILER_SIZE as u64;

        debug!(
            block_count,
            precise_suffix,
            "pack index exceeded initial suffix, fetching precise size"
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

    /// Delete a chunk pack from S3 (idempotent).
    pub async fn delete_chunk_pack(
        &self,
        chunk_idx: u32,
        pack_id: super::pack::PackId,
    ) -> Result<(), ContentStoreError> {
        self.check_circuit()?;
        let key = format!(
            "{}/chunks/{:04}/{:016x}.pack",
            self.base_path, chunk_idx, pack_id
        );
        let path = ObjectPath::from(key);
        let result = self.object_store.delete(&path).await;
        self.record_s3_result(&result);
        match result {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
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
        ContentStore::new(object_store, base_path)
    }

    /// A purge deletes no pack (`glidefs_kernels::purge_gate::thm_the_keys_a_purge_deletes_are_not_packs`): the keys `ContentStore` writes a pack
    /// under are the keys the gate refuses, and purging a disk leaves its pool's packs in the store.
    #[tokio::test]
    async fn a_purge_leaves_every_pack_in_the_store() {
        use futures::TryStreamExt;
        let object_store = Arc::new(InMemory::new());
        let store = ContentStore::new(Arc::clone(&object_store) as Arc<dyn ObjectStore>, "db/exports/vol");
        store.put_chunk_pack(3, 0xab, vec![1, 2, 3]).await.unwrap();
        store.seed_manifest("vol", b"m".to_vec()).await.unwrap();
        store.put_snapshot("vol", 7, b"s".to_vec()).await.unwrap();
        store.put_snapshot_owner("vol", "cap-a", 7).await.unwrap();
        let keys: Vec<String> =
            object_store.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
        let packs: Vec<&String> = keys.iter().filter(|k| k.ends_with(".pack")).collect();
        assert_eq!(packs.len(), 1);
        assert!(glidefs_kernels::purge_gate::purge_gate("db", packs[0]).is_none(), "the gate must refuse a pack's key");
        store.delete_manifest("db", "vol").await.unwrap();
        store.delete_all_snapshots("db", "vol").await.unwrap();
        let after: Vec<String> =
            object_store.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
        assert_eq!(after, vec![packs[0].clone()], "only the pack is left");
    }

    /// Every deleter a purge reaches passes each key through `purge_gate` before the delete, and `purge_s3_state` reaches nothing else. A
    /// delete without its gate, a fifth step in `purge_s3_state` or a direct store call there turns this red.
    #[test]
    fn purge_gate_structure() {
        fn body<'a>(src: &'a str, head: &str) -> &'a str {
            let start = src.find(head).unwrap_or_else(|| panic!("no {head}"));
            let rest = &src[start..];
            &rest[..rest.find("\n    }\n").unwrap_or_else(|| panic!("no end of {head}"))]
        }
        let router = include_str!("router.rs");
        let purge = body(router, "async fn purge_s3_state");
        for call in [".delete_manifest(", ".delete_all_snapshots(", ".delete_snapshot_index_entries(", ".delete_export_definition("] {
            assert!(purge.contains(call), "purge_s3_state must call {call}");
        }
        assert!(!purge.contains("object_store") && !purge.contains(".delete(") && !purge.contains("chunk"), "purge_s3_state reaches only the gated deleters");
        let store = include_str!("content_store.rs");
        let deleters = [
            body(store, "pub async fn delete_manifest("),
            body(store, "pub async fn delete_all_snapshots("),
            body(router, "async fn delete_snapshot_index_entries("),
            body(router, "async fn delete_export_definition("),
        ];
        for d in deleters {
            let deletes = d.matches(".delete(").count();
            assert_eq!(d.matches("purge_gate(").count(), deletes, "each delete has its gate: {d}");
            assert!(d.find("purge_gate(").unwrap() < d.find(".delete(").unwrap(), "the gate comes before the delete");
            assert!(d.matches("target.key()").count() >= deletes, "a delete's path comes from the gate's target");
            assert!(!d.contains("delete(&meta.location)"), "a delete takes the gate's target, not the listed location");
        }
        // `PurgeTarget` has one mint.
        let gate = include_str!("../../../kernels/src/purge_gate.rs");
        assert_eq!(gate.matches("PurgeTarget {").count(), 3, "the struct, its impl and the one mint in purge_gate");
        assert!(!gate.contains("derive(") || !gate[gate.find("pub struct PurgeTarget").unwrap() - 40..gate.find("pub struct PurgeTarget").unwrap()].contains("derive"));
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
        let store = test_store("test-bucket");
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

        assert!(
            result.is_none(),
            "missing manifest should return Ok(None)"
        );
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

        let store = ContentStore::new(object_store, "test-bucket").with_circuit_breaker(Arc::clone(&cb));

        // Force the circuit breaker open by recording a failure
        cb.record_failure();

        // All operations should fail with CircuitOpen
        let err = store.get_manifest("test").await.unwrap_err();
        assert!(matches!(err, ContentStoreError::CircuitOpen), "get_manifest should fail: {err}");

        let err = store.seed_manifest("test", vec![1]).await.unwrap_err();
        assert!(matches!(err, ContentStoreError::CircuitOpen), "put_manifest should fail: {err}");

        let err = store.get_chunk_block(0, 1234u64, 0, 10).await.unwrap_err();
        assert!(matches!(err, ContentStoreError::CircuitOpen), "get_chunk_block should fail: {err}");
    }

    #[tokio::test]
    async fn test_circuit_breaker_records_success_on_ok() {
        use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState, FailurePolicy};
        use std::time::Duration;

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cb = Arc::new(CircuitBreaker::new(CircuitBreakerConfig {
            failure_policy: FailurePolicy::Consecutive { threshold: 3 },
            reset_timeout: Duration::from_secs(1),
            half_open_permits: 1,
        }));

        let store = ContentStore::new(object_store, "test-bucket").with_circuit_breaker(Arc::clone(&cb));

        // Successful operation should record success
        store.seed_manifest("test", vec![1, 2, 3]).await.unwrap();
        let _ = store.get_manifest("test").await.unwrap();

        // CB should still be closed
        assert!(matches!(cb.state(), CircuitState::Closed { .. }));
    }

    #[tokio::test]
    async fn test_circuit_breaker_not_found_counts_as_success() {
        use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState, FailurePolicy};
        use std::time::Duration;

        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cb = Arc::new(CircuitBreaker::new(CircuitBreakerConfig {
            failure_policy: FailurePolicy::Consecutive { threshold: 2 },
            reset_timeout: Duration::from_secs(1),
            half_open_permits: 1,
        }));

        let store = ContentStore::new(object_store, "test-bucket").with_circuit_breaker(Arc::clone(&cb));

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
    #[tokio::test]
    async fn test_stream_chunk_pack_round_trip() {
        use crate::block::block_map::{blake3_128, lz4_compress, lz4_decompress};
        use crate::block::pack::PackIndexEntry;

        let store = test_store("test-bucket");
        let pack_id: u64 =0x0123_4567_89AB_CDEF;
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
            .stream_chunk_pack(0, pack_id, blocks, chunk_size)
            .await
            .expect("stream_chunk_pack should succeed");

        assert_eq!(entries.len(), 3);
        // Entries must be sorted by chunk_offset (stream_pack_to_writer sorts).
        assert!(entries.windows(2).all(|w| w[0].chunk_offset < w[1].chunk_offset));

        // Read back via suffix-based index parse (the S3 cold-read path).
        let index_entries = store.get_pack_index(0, pack_id).await.unwrap();
        assert_eq!(index_entries.len(), 3);

        // Verify each block decompresses to original data.
        for entry in &index_entries {
            let compressed = store
                .get_chunk_block(0, pack_id, entry.offset, entry.comp_length)
                .await
                .unwrap();
            let decompressed = lz4_decompress(&compressed)
                .expect("LZ4 decompression should succeed");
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
        let pack_id: u64 =0xDEADBEEF_CAFEBABE;
        let data = b"fake pack data".to_vec();

        store
            .put_chunk_pack(3, pack_id, data.clone())
            .await
            .expect("put_chunk_pack should succeed");

        // Verify via range read
        let block = store
            .get_chunk_block(3, pack_id, 0, data.len() as u32)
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
            .stream_chunk_pack(0, pack_id, blocks, block_size)
            .await
            .expect("stream_chunk_pack should succeed with 2048 blocks");
        assert_eq!(entries.len(), block_count as usize);

        // Read back via suffix-based index parse — this was the bug:
        // old MAX_BLOCKS=1024 would fail with "suffix too small for index"
        let index_entries = store
            .get_pack_index(0, pack_id)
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
                .get_chunk_block(0, pack_id, entry.offset, entry.comp_length)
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
        let err = store.publish_manifest("vol", manifest_at(2, 0), &ManifestSeen::Absent, 0).await.unwrap_err();
        assert!(matches!(err, ContentStoreError::PreconditionFailed(_)), "{err}");
        assert_eq!(stored(&store, "vol").await, theirs, "the object nobody read is untouched");
        // Where nothing is, the first put creates it and the writer then holds its version.
        let seen = store.publish_manifest("fresh", manifest_at(1, 0), &ManifestSeen::Absent, 0).await.unwrap();
        assert!(matches!(seen, ManifestSeen::At(_)));
        store.publish_manifest("fresh", manifest_at(2, 0), &seen, 0).await.unwrap();
    }

    /// An object the backend gave no ETag for is refused (`mut_m5_today`).
    #[tokio::test]
    async fn a_publish_over_an_object_with_no_etag_is_refused() {
        let store = test_store("db");
        let theirs = manifest_at(1, 0);
        store.seed_manifest("vol", theirs.clone()).await.unwrap();
        assert_eq!(ManifestSeen::read(true, None), ManifestSeen::Unversioned);
        let err = store.publish_manifest("vol", manifest_at(2, 0), &ManifestSeen::Unversioned, 0).await.unwrap_err();
        assert!(matches!(err, ContentStoreError::ManifestUnversioned(_)), "{err}");
        assert_eq!(stored(&store, "vol").await, theirs);
    }

    /// A PUT that landed and whose response was lost is adopted by the retry, not a conflict (`mut_m2_today`).
    #[tokio::test]
    async fn a_lost_response_is_adopted_on_the_retry() {
        let store = test_store("db");
        let seen = store.publish_manifest("vol", manifest_at(1, 0), &ManifestSeen::Absent, 0).await.unwrap();
        let next = manifest_at(2, 0);
        // The PUT lands; the writer never sees the response and still holds `seen`.
        store.publish_manifest("vol", next.clone(), &seen, 0).await.unwrap();
        let adopted = store.publish_manifest("vol", next.clone(), &seen, 0).await.expect("the retry adopts its own landed PUT");
        assert_eq!(adopted, store.head_manifest_seen("vol").await.unwrap(), "the writer now holds the store's version");
        store.publish_manifest("vol", manifest_at(3, 0), &adopted, 0).await.expect("and its next publish lands");
    }

    /// Another writer's version is a conflict, never adopted and never replaced (`mut_adopt_foreign`).
    #[tokio::test]
    async fn a_foreign_version_is_a_conflict_not_adopted() {
        let store = test_store("db");
        let seen = store.publish_manifest("vol", manifest_at(1, 0), &ManifestSeen::Absent, 0).await.unwrap();
        let theirs = manifest_at(1, 7);
        store.publish_manifest("vol", theirs.clone(), &seen, 0).await.unwrap();
        // Same token, other bytes: a conflict. A held token below theirs is fenced.
        let err = store.publish_manifest("vol", manifest_at(1, 8), &seen, 0).await.unwrap_err();
        assert!(matches!(err, ContentStoreError::PreconditionFailed(_)), "{err}");
        let held = glidefs_kernels::fence_kernel::compose_token(1, 3);
        let err = store.publish_manifest("vol", manifest_at(1, 8), &seen, held).await.unwrap_err();
        assert!(matches!(err, ContentStoreError::ManifestFenced { generation: 1, lease_revision: 7 }), "{err}");
        assert_eq!(stored(&store, "vol").await, theirs);
        // A purged object is gone, not recreated.
        store.delete_manifest("db", "vol").await.unwrap();
        let err = store.publish_manifest("vol", manifest_at(1, 8), &seen, 0).await.unwrap_err();
        assert!(matches!(err, ContentStoreError::ManifestGone(_)), "{err}");
        assert!(store.get_manifest("vol").await.unwrap().is_none());
    }

    /// A cached manifest is served only at the store's ETag (`mut_cache_serves_unchecked`).
    #[test]
    fn a_cached_manifest_is_served_only_at_the_stores_etag() {
        assert!(StoreHead::Etag("e1".into()).serves(Some("e1")));
        assert!(!StoreHead::Etag("e2".into()).serves(Some("e1")), "a re-bless or a recreate changes the ETag");
        assert!(!StoreHead::Absent.serves(Some("e1")));
        assert!(!StoreHead::NoEtag.serves(Some("e1")));
        assert!(!StoreHead::Etag("e1".into()).serves(None));
    }

    /// The store's ETag moves when a base is blessed again, so a cached entry is not served stale.
    #[tokio::test]
    async fn a_reblessed_base_changes_its_etag() {
        let store = test_store("db");
        store.replace_manifest("bases/x", manifest_at(1, 0)).await.unwrap();
        let first = store.get_manifest_object("bases/x").await.unwrap().unwrap();
        assert!(store.head_manifest_etag("bases/x").await.unwrap().serves(first.etag.as_deref()));
        store.replace_manifest("bases/x", manifest_at(2, 0)).await.unwrap();
        assert!(!store.head_manifest_etag("bases/x").await.unwrap().serves(first.etag.as_deref()));
    }
}
