//! The per-node cache of base manifests and boot-sets, revalidated by the read that uses it (DESIGN-v5.2 T5).
//!
//! A base is immutable by name (T1.1), so its manifest and its `.boot-set` are the same bytes every fork. A fork reads each with
//! `If-None-Match: <cached ETag>`: the store compares against its own ETag and answers 304 (no body) while the object is the one cached, or 200
//! with the new body. There is no TTL and no invalidation: the cache never answers without the store being asked, and what to do with the answer
//! is `cache_kernel::serve`. Everything else (heads, snapshots, tags, claims) is uncached. Bounded by bytes, evicted S3-FIFO.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use glidefs_kernels::cache_kernel::{Act, Reply, serve};

use crate::block::base_trailer;
use crate::block::content_store::{Conditional, ContentStore, ContentStoreError, StoreObject};
use crate::block::manifest::manifest_s3_key;
use crate::block::volume_manifest::VolumeManifest;

/// Default bound of one node's cache (T5.4).
pub const DEFAULT_BASE_CACHE_BYTES: usize = 256 * 1024 * 1024;

type Entry<T> = (String, T);

pub struct BaseCache {
    manifests: foyer::Cache<String, Entry<Arc<VolumeManifest>>>,
    boot_sets: foyer::Cache<String, Entry<Arc<Vec<u8>>>>,
    /// `glidefs_base_cache_hits_total{result="304"}`: a read answered NotModified and served from the cache.
    hits_304: AtomicU64,
    /// `glidefs_base_cache_hits_total{result="200"}`: a read that carried a body (a cold node, a changed object).
    hits_200: AtomicU64,
}

impl BaseCache {
    pub fn new(bytes: usize) -> Self {
        let manifests = foyer::Cache::builder(bytes / 2)
            .with_name("glidefs-base-manifests")
            .with_eviction_config(foyer::EvictionConfig::S3Fifo(foyer::S3FifoConfig::default()))
            .with_weighter(|k: &String, v: &Entry<Arc<VolumeManifest>>| {
                k.len() + v.1.size_estimate()
            })
            .build();
        let boot_sets = foyer::Cache::builder(bytes / 2)
            .with_name("glidefs-base-boot-sets")
            .with_eviction_config(foyer::EvictionConfig::S3Fifo(foyer::S3FifoConfig::default()))
            .with_weighter(|k: &String, v: &Entry<Arc<Vec<u8>>>| k.len() + v.1.len())
            .build();
        Self {
            manifests,
            boot_sets,
            hits_304: AtomicU64::new(0),
            hits_200: AtomicU64::new(0),
        }
    }

    /// Bytes held (`glidefs_base_cache_bytes`).
    pub fn usage(&self) -> usize {
        self.manifests.usage() + self.boot_sets.usage()
    }

    /// `(304, 200)` reads so far.
    pub fn hits(&self) -> (u64, u64) {
        (
            self.hits_304.load(Ordering::Relaxed),
            self.hits_200.load(Ordering::Relaxed),
        )
    }

    /// The base manifest `name` (`bases/{n}`) of `cs`'s pool as the store holds it now: one GET, conditional on the cached ETag.
    pub async fn manifest(
        &self,
        cs: &ContentStore,
        name: &str,
    ) -> Result<Option<StoreObject<Arc<VolumeManifest>>>, ContentStoreError> {
        let key = manifest_s3_key(name);
        let ck = format!("{}/{key}", cs.base_path());
        let cached = self.manifests.get(&ck).map(|e| e.value().clone());
        let reply = cs
            .get_if_none_match(&key, cached.as_ref().map(|c| c.0.as_str()))
            .await?;
        let (r, body) = match reply {
            Conditional::NotModified => (Reply::NotModified, None),
            Conditional::Absent => (Reply::Absent, None),
            Conditional::Body(bytes, etag) => (Reply::Body { base: true }, Some((bytes, etag))),
        };
        match serve(cached.is_some(), r) {
            Act::Use => {
                self.hits_304.fetch_add(1, Ordering::Relaxed);
                let (etag, vm) = cached.expect("serve: Use only with an entry");
                Ok(Some(StoreObject::new(vm, Some(etag))))
            }
            Act::Replace | Act::Evict => {
                let Some((bytes, etag)) = body else {
                    self.manifests.remove(&ck);
                    // A 304 against a GET that named no ETag is the store breaking the protocol: loud, never an absent base.
                    return match r {
                        Reply::NotModified => Err(ContentStoreError::Undecodable(format!(
                            "{ck}: 304 with no cached entry"
                        ))),
                        _ => Ok(None),
                    };
                };
                self.hits_200.fetch_add(1, Ordering::Relaxed);
                let (manifest, _) = base_trailer::split(&bytes);
                let vm = Arc::new(
                    VolumeManifest::deserialize(manifest)
                        .map_err(|e| ContentStoreError::Undecodable(e.to_string()))?,
                );
                match (serve(cached.is_some(), r), etag.as_ref()) {
                    (Act::Replace, Some(e)) => {
                        self.manifests.insert(ck, (e.clone(), Arc::clone(&vm)));
                    }
                    _ => {
                        self.manifests.remove(&ck);
                    }
                }
                Ok(Some(StoreObject::new(vm, etag)))
            }
        }
    }

    /// The boot-set of base `name`, as `manifest` reads the manifest. `None`: the base has none.
    pub async fn boot_set(
        &self,
        cs: &ContentStore,
        name: &str,
    ) -> Result<Option<Arc<Vec<u8>>>, ContentStoreError> {
        let key = format!("manifests/bases/{name}.boot-set");
        let ck = format!("{}/{key}", cs.base_path());
        let cached = self.boot_sets.get(&ck).map(|e| e.value().clone());
        let reply = cs
            .get_if_none_match(&key, cached.as_ref().map(|c| c.0.as_str()))
            .await?;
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
                        Reply::NotModified => Err(ContentStoreError::Undecodable(format!(
                            "{ck}: 304 with no cached entry"
                        ))),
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
