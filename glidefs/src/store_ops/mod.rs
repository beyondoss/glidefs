//! What each cloud's object store needs beyond `object_store`: a DELETE conditioned on a version, and a large upload that can never replace
//! an object. One type per provider ([`S3Delete`](crate::parse_object_store::S3Delete), [`azure::AzureOps`], [`gcs::GcsOps`]) behind [`StoreOps`].
//!
//! | | version label (`e_tag`) | conditional DELETE | create-only large upload |
//! |---|---|---|---|
//! | S3 | ETag | `If-Match` | `CompleteMultipartUpload` with `If-None-Match: *` |
//! | Azure | ETag | `If-Match` | `Put Block List` with `If-None-Match: *` |
//! | Google | generation | `ifGenerationMatch` | resumable upload opened with `ifGenerationMatch=0` |
//!
//! GlideFS treats the label as opaque: it hands back what a read, a write or a listing gave it. The provider's store therefore answers the same
//! kind of label from every call, listings included.
pub mod azure;
pub mod gcs;

use crate::metastore::{CondDelete, CreateOnlyMultipart};
use crate::parse_object_store::S3Delete;
use bytes::Bytes;
use object_store::{MultipartUpload, ObjectStore};
use object_store::path::Path;
use std::future::Future;
use std::time::Duration;

/// The provider's conditional operations.
#[derive(Clone, Debug)]
pub enum StoreOps {
    S3(S3Delete),
    Azure(azure::AzureOps),
    Gcs(gcs::GcsOps),
}

impl StoreOps {
    /// Delete `key` only if it is still at version `etag`: `Ok(true)` removed or already gone, `Ok(false)` replaced since, `Err` ambiguous.
    pub async fn delete_if_match(&self, key: &Path, etag: &str) -> Result<bool, String> {
        use glidefs_kernels::metastore_reply::{Call, Readback, Verdict, refused_delete, verdict};
        let removed = match self {
            Self::S3(s) => s.delete_if_match(key, etag).await?,
            Self::Azure(a) => retried_delete(|| a.delete_once(key, etag)).await?,
            Self::Gcs(g) => retried_delete(|| g.delete_once(key, etag)).await?,
        };
        if removed {
            return Ok(true);
        }
        // Refused: a newer version stands, or (Azure, SeaweedFS) no object does. The key says which; nothing more is deleted.
        let (readback, why) = match self.store().head(key).await {
            Ok(_) => (Readback::Present, String::new()),
            Err(object_store::Error::NotFound { .. }) => (Readback::Absent, String::new()),
            Err(e) => (Readback::Unreadable, e.to_string()),
        };
        match verdict(Call::DeleteIf, refused_delete(readback)) {
            Verdict::Applied => Ok(true),
            Verdict::Rejected => Ok(false),
            Verdict::Ambiguous | Verdict::DeletedConcurrently => Err(format!("the version was refused, and the key could not be read back: {why}")),
        }
    }

    fn store(&self) -> &dyn ObjectStore {
        match self {
            Self::S3(s) => s.store(),
            Self::Azure(a) => a.store(),
            Self::Gcs(g) => g.store(),
        }
    }

    /// Start a large upload of `key` whose completion can never replace an object.
    pub async fn begin_create_only(&self, key: &Path) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(match self {
            Self::S3(s) => Box::new(s.begin_create_only(key).await?),
            Self::Azure(a) => Box::new(a.begin_create_only(key)),
            Self::Gcs(g) => g.begin_create_only(key).await?,
        })
    }
}

#[async_trait::async_trait]
impl CondDelete for StoreOps {
    async fn delete_if_match(&self, key: &Path, label: &str) -> Result<bool, String> {
        StoreOps::delete_if_match(self, key, label).await
    }
}

#[async_trait::async_trait]
impl CreateOnlyMultipart for StoreOps {
    async fn complete_create_only(&self, key: &Path, body: Bytes) -> Result<bool, String> {
        let mut upload = match self.begin_create_only(key).await {
            Ok(u) => u,
            // Google may refuse at the start of the upload: the key holds an object.
            Err(object_store::Error::AlreadyExists { .. }) => return Ok(false),
            Err(e) => return Err(e.to_string()),
        };
        let outcome = match upload.put_part(object_store::PutPayload::from(body)).await {
            Ok(()) => upload.complete().await.map(|_| true),
            Err(e) => Err(e),
        };
        let outcome = match outcome {
            Ok(created) => return Ok(created),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(e.to_string()),
        };
        if let Err(e) = upload.abort().await {
            crate::failloud::record(crate::failloud::Leak::ProbeObject, key.as_ref(), &e.to_string());
        }
        outcome
    }
}

/// One conditional DELETE's answer: `Ok(Ok(done))` as [`StoreOps::delete_if_match`], `Ok(Err(status))` a status that is no answer, `Err` none.
pub(crate) type DeleteTry = Result<Result<bool, u16>, String>;

/// Send a conditional DELETE again, after a jittered doubling wait, while the store gives no answer (`attempts::Site::ConditionalDelete` tries at
/// most). Safe to repeat: a delete that applied then finds the key absent, or at a version it does not name.
pub(crate) async fn retried_delete<F, Fut>(mut once: F) -> Result<bool, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = DeleteTry>,
{
    use glidefs_kernels::attempts::{BACKOFF_START_MS, Next, Site, backoff_after, next_try, status_is_transient};
    let mut failed = 0u32;
    let mut wait = BACKOFF_START_MS;
    loop {
        let (transient, err) = match once().await {
            Ok(Ok(done)) => return Ok(done),
            Ok(Err(status)) => (status_is_transient(status), format!("conditional DELETE returned {status}")),
            Err(e) => (true, e),
        };
        failed += 1;
        if next_try(Site::ConditionalDelete, failed, transient) == Next::GiveUp {
            return Err(err);
        }
        let jitter = rand::random::<u64>() % (wait / 2 + 1);
        tokio::time::sleep(Duration::from_millis(wait - jitter)).await;
        wait = backoff_after(wait);
    }
}
