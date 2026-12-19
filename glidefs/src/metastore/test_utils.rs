//! Test fixtures for the metastore (compiled for tests and `test-utils` only).

use std::sync::Arc;

use async_trait::async_trait;
use object_store::{Error, ObjectStore, path::Path};

use super::CondDelete;

/// Test-only conditional DELETE over any `ObjectStore`: HEAD, compare the ETag, DELETE. It is not atomic (a writer between the HEAD and the DELETE is
/// lost), which is why production never builds it: the server passes S3's `If-Match` DELETE.
#[cfg(any(test, feature = "test-utils"))]
pub struct StoreCondDelete(pub Arc<dyn ObjectStore>);

#[cfg(any(test, feature = "test-utils"))]
#[async_trait]
impl CondDelete for StoreCondDelete {
    async fn delete_if_match(&self, key: &Path, etag: &str) -> std::result::Result<bool, String> {
        match self.0.head(key).await {
            Err(Error::NotFound { .. }) => Ok(true),
            Err(e) => Err(e.to_string()),
            Ok(meta) if meta.e_tag.as_deref() == Some(etag) => match self.0.delete(key).await {
                Ok(()) | Err(Error::NotFound { .. }) => Ok(true),
                Err(e) => Err(e.to_string()),
            },
            Ok(_) => Ok(false),
        }
    }
}

/// `mut_image_entry_delete_unconditional`: origin/main's unconditional DELETE of an image entry (`self.object_store.delete(..)`, `NotFound` is done):
/// the version asked for is ignored.
#[cfg(feature = "mut_image_entry_delete_unconditional")]
pub struct UnconditionalDelete(pub Arc<dyn ObjectStore>);

#[cfg(feature = "mut_image_entry_delete_unconditional")]
#[async_trait]
impl CondDelete for UnconditionalDelete {
    async fn delete_if_match(&self, key: &Path, _etag: &str) -> std::result::Result<bool, String> {
        match self.0.delete(key).await {
            Ok(()) | Err(Error::NotFound { .. }) => Ok(true),
            Err(e) => Err(e.to_string()),
        }
    }
}

/// A DynamoDB-shaped in-memory [`MetaStore`](super::MetaStore): the item is `(ver, bytes)`, the etag is `ver`, and nothing touches an object store.
/// Tests that run the data path on it prove where heads land (`keys`).
#[derive(Default)]
pub struct MemMetaStore {
    items: parking_lot::Mutex<std::collections::BTreeMap<String, (u64, bytes::Bytes)>>,
    next: std::sync::atomic::AtomicU64,
    grants: std::sync::atomic::AtomicU64,
}

impl MemMetaStore {
    /// Every key stored, in order.
    pub fn keys(&self) -> Vec<String> {
        self.items.lock().keys().cloned().collect()
    }
    /// Calls to `before_grant` so far.
    pub fn grants_checked(&self) -> u64 {
        self.grants.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn ver(&self) -> u64 {
        self.next.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
    }
}

#[async_trait]
impl super::MetaStore for MemMetaStore {
    async fn create(&self, key: &str, value: bytes::Bytes) -> super::Result<super::Created> {
        let mut m = self.items.lock();
        if m.contains_key(key) {
            return Ok(super::Created::AlreadyExists);
        }
        let v = self.ver();
        m.insert(key.to_string(), (v, value));
        Ok(super::Created::Created(v.to_string()))
    }
    async fn put_if(&self, key: &str, etag: &str, value: bytes::Bytes) -> super::Result<super::Cas> {
        let mut m = self.items.lock();
        match m.get(key) {
            Some((v, _)) if v.to_string() == etag => {
                let n = self.ver();
                m.insert(key.to_string(), (n, value));
                Ok(super::Cas::Put(n.to_string()))
            }
            _ => Ok(super::Cas::Precondition),
        }
    }
    async fn delete_if(&self, key: &str, etag: &str) -> super::Result<bool> {
        let mut m = self.items.lock();
        match m.get(key) {
            None => Ok(true),
            Some((v, _)) if v.to_string() == etag => {
                m.remove(key);
                Ok(true)
            }
            Some(_) => Ok(false),
        }
    }
    async fn get(&self, key: &str) -> super::Result<Option<super::Versioned>> {
        Ok(self.items.lock().get(key).map(|(v, b)| super::Versioned { value: b.clone(), etag: v.to_string() }))
    }
    async fn list(&self, prefix: &str) -> super::Result<Vec<String>> {
        let under = format!("{prefix}/");
        Ok(self.items.lock().keys().filter(|k| prefix.is_empty() || k.starts_with(&under)).cloned().collect())
    }
    fn backend(&self) -> &'static str {
        "dynamodb"
    }
    fn max_value_bytes(&self) -> usize {
        400 * 1024
    }
    async fn before_grant(&self) -> super::Result<()> {
        self.grants.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}
