//! Test fixtures for `router.rs` (compiled for tests and `test-utils` only).

use std::sync::Arc;
use object_store::ObjectStore;

/// Test-only conditional DELETE over any `ObjectStore`: HEAD, compare the ETag, DELETE. It is not atomic (a writer between the HEAD and the DELETE is
/// lost), which is why production never builds it: the server passes S3's `If-Match` DELETE.
#[cfg(any(test, feature = "test-utils"))]
pub(super) struct StoreCondDelete(pub(super) Arc<dyn ObjectStore>);

#[cfg(any(test, feature = "test-utils"))]
#[async_trait::async_trait]
impl crate::metastore::CondDelete for StoreCondDelete {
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
