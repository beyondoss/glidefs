//! The per-node cache of base manifests and boot-sets, revalidated by the read that uses it (DESIGN-v5.2 T5).
//!
//! A base is immutable by name (T1.1), so its manifest and its `.boot-set` are the same bytes every fork. A fork reads each with
//! `If-None-Match: <cached ETag>`: the store compares against its own ETag and answers 304 (no body) while the object is the one cached, or 200
//! with the new body. There is no TTL and no invalidation: the cache never answers without the store being asked, and what to do with the answer
//! is `cache_kernel::serve`. Everything else (heads, snapshots, tags, claims) is uncached. Bounded by bytes, evicted S3-FIFO.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use glidefs_kernels::cache_kernel::{Act, Reply, serve};

use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;

use crate::block::content_store::{Conditional, ContentStore, ContentStoreError, StoreObject, get_conditional};
use crate::block::registry::ImageEntry;
use crate::block::volume_manifest::VolumeManifest;

/// Default bound of one node's cache (T5.4).
pub const DEFAULT_BASE_CACHE_BYTES: usize = 256 * 1024 * 1024;

type Entry<T> = (String, T);

/// A Base entry as the cache holds it: the entry (its inline manifest taken out) and the manifest decoded once.
#[derive(Debug)]
pub struct BaseImage {
    pub entry: ImageEntry,
    pub manifest: Arc<VolumeManifest>,
}

/// What an image-index read found: a Base (cached, revalidated) or an entry of another kind (a tag: never a create source, never cached).
pub enum Image {
    Base(StoreObject<Arc<BaseImage>>),
    Tag(ImageEntry),
}

/// Whether an entry's JSON is a Base's (it carries `base_manifest`): the cache's `base` flag, decided before the decode.
fn entry_is_base(bytes: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct Probe {
        base_manifest: Option<serde::de::IgnoredAny>,
    }
    serde_json::from_slice::<Probe>(bytes).is_ok_and(|p| p.base_manifest.is_some())
}

pub struct BaseCache {
    images: foyer::Cache<String, Entry<Arc<BaseImage>>>,
    boot_sets: foyer::Cache<String, Entry<Arc<Vec<u8>>>>,
    /// `glidefs_base_cache_hits_total{result="304"}`: a read answered NotModified and served from the cache.
    hits_304: AtomicU64,
    /// `glidefs_base_cache_hits_total{result="200"}`: a read that carried a body (a cold node, a changed object).
    hits_200: AtomicU64,
}

impl BaseCache {
    pub fn new(bytes: usize) -> Self {
        let images = foyer::Cache::builder(bytes / 2)
            .with_name("glidefs-base-images")
            .with_eviction_config(foyer::EvictionConfig::S3Fifo(foyer::S3FifoConfig::default()))
            .with_weighter(|k: &String, v: &Entry<Arc<BaseImage>>| k.len() + v.1.manifest.size_estimate())
            .build();
        let boot_sets = foyer::Cache::builder(bytes / 2)
            .with_name("glidefs-base-boot-sets")
            .with_eviction_config(foyer::EvictionConfig::S3Fifo(foyer::S3FifoConfig::default()))
            .with_weighter(|k: &String, v: &Entry<Arc<Vec<u8>>>| k.len() + v.1.len())
            .build();
        Self { images, boot_sets, hits_304: AtomicU64::new(0), hits_200: AtomicU64::new(0) }
    }

    /// Bytes held (`glidefs_base_cache_bytes`).
    pub fn usage(&self) -> usize {
        self.images.usage() + self.boot_sets.usage()
    }

    /// `(304, 200)` reads so far.
    pub fn hits(&self) -> (u64, u64) {
        (self.hits_304.load(Ordering::Relaxed), self.hits_200.load(Ordering::Relaxed))
    }

    /// The image-index entry `path` as the store holds it now: one GET, conditional on the cached ETag. A Base entry carries its manifest (T1.9), so
    /// this read is the whole of the base's manifest intake: a 304 serves the cached decode, a 200 replaces it. A tag's entry is never cached.
    pub async fn image(&self, store: &dyn ObjectStore, path: &ObjectPath) -> Result<Option<Image>, ContentStoreError> {
        let ck = path.to_string();
        let cached = self.images.get(&ck).map(|e| e.value().clone());
        let reply = get_conditional(store, path, cached.as_ref().map(|c| c.0.as_str())).await?;
        let (r, body) = match reply {
            Conditional::NotModified => (Reply::NotModified, None),
            Conditional::Absent => (Reply::Absent, None),
            Conditional::Body(bytes, etag) => (Reply::Body { base: entry_is_base(&bytes) }, Some((bytes, etag))),
        };
        match serve(cached.is_some(), r) {
            Act::Use => {
                self.hits_304.fetch_add(1, Ordering::Relaxed);
                let (etag, base) = cached.expect("serve: Use only with an entry");
                Ok(Some(Image::Base(StoreObject::new(base, Some(etag)))))
            }
            Act::Replace | Act::Evict => {
                let Some((bytes, etag)) = body else {
                    self.images.remove(&ck);
                    // A 304 against a GET that named no ETag is the store breaking the protocol: loud, never an absent base.
                    return match r {
                        Reply::NotModified => Err(ContentStoreError::Undecodable(format!("{ck}: 304 with no cached entry"))),
                        _ => Ok(None),
                    };
                };
                self.hits_200.fetch_add(1, Ordering::Relaxed);
                let mut entry: ImageEntry = serde_json::from_slice(&bytes).map_err(|e| ContentStoreError::Undecodable(format!("{ck}: {e}")))?;
                entry.check().map_err(|e| ContentStoreError::Undecodable(format!("{ck}: {e}")))?;
                let Some(manifest) = entry.base_manifest.take() else {
                    self.images.remove(&ck);
                    return Ok(Some(Image::Tag(entry)));
                };
                let vm = Arc::new(VolumeManifest::deserialize(&manifest).map_err(|e| ContentStoreError::Undecodable(format!("{ck}: {e}")))?);
                let base = Arc::new(BaseImage { entry, manifest: vm });
                match (serve(cached.is_some(), r), etag.as_ref()) {
                    (Act::Replace, Some(e)) => {
                        self.images.insert(ck, (e.clone(), Arc::clone(&base)));
                    }
                    _ => {
                        self.images.remove(&ck);
                    }
                }
                Ok(Some(Image::Base(StoreObject::new(base, etag))))
            }
        }
    }

    /// The boot-set of base `name`, as `manifest` reads the manifest. `None`: the base has none.
    pub async fn boot_set(&self, cs: &ContentStore, name: &str) -> Result<Option<Arc<Vec<u8>>>, ContentStoreError> {
        let key = format!("manifests/bases/{name}.boot-set");
        let ck = format!("{}/{key}", cs.base_path());
        let cached = self.boot_sets.get(&ck).map(|e| e.value().clone());
        let reply = cs.get_if_none_match(&key, cached.as_ref().map(|c| c.0.as_str())).await?;
        let (r, body) = match reply {
            Conditional::NotModified => (Reply::NotModified, None),
            Conditional::Absent => (Reply::Absent, None),
            Conditional::Body(bytes, etag) => (Reply::Body { base: true }, Some((bytes, etag))),
        };
        let act = serve(cached.is_some(), r);
        match act {
            Act::Use => {
                self.hits_304.fetch_add(1, Ordering::Relaxed);
                Ok(Some(cached.expect("serve: Use only with an entry").1))
            }
            Act::Replace | Act::Evict => {
                let Some((bytes, etag)) = body else {
                    self.boot_sets.remove(&ck);
                    return match r {
                        Reply::NotModified => Err(ContentStoreError::Undecodable(format!("{ck}: 304 with no cached entry"))),
                        _ => Ok(None),
                    };
                };
                self.hits_200.fetch_add(1, Ordering::Relaxed);
                let bytes = Arc::new(bytes);
                match (act, etag) {
                    (Act::Replace, Some(e)) => {
                        self.boot_sets.insert(ck, (e, Arc::clone(&bytes)));
                    }
                    _ => {
                        self.boot_sets.remove(&ck);
                    }
                }
                Ok(Some(bytes))
            }
        }
    }
}
