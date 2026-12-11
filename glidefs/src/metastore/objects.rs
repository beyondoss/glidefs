//! S3 Standard and S3 Express One Zone: `object_store` for the writes and reads, and the conditional DELETE `object_store` has no call for
//! (`parse_object_store::S3Delete`, `If-Match` on DELETE, the same signer). The two stores differ only in the endpoint and session
//! `parse_url_opts` builds from `aws_s3_express`; this code does not tell them apart.
//!
//! A key is the object `<base>/<key>`; its ETag is the object's. Which `object_store` error says "not applied" is the whole mapping:
//! `AlreadyExists` (412 on `If-None-Match`, or the 409 of a racing conditional write, C11), `Precondition` (412 on `If-Match`) and `NotFound`
//! are replies; anything else (a transport error, a timeout, a 5xx, a 503 SlowDown) is [`Failure::Ambiguous`], whatever `object_store`'s own
//! retries did before it (C10).
use super::{Cas, Created, Failure, MetaStore, Result, Versioned, ambiguous, check_value, parse_key, parse_prefix};
use crate::parse_object_store::{S3Delete, parse_url_opts, s3_conditional_delete};
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{Error, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use std::sync::Arc;
use std::time::Duration;

/// The conditional DELETE of an object store: `Ok(true)` removed, or already gone (404); `Ok(false)` the key holds another version (412),
/// left; `Err` ambiguous.
#[async_trait]
pub trait CondDelete: Send + Sync {
    async fn delete_if_match(&self, key: &Path, etag: &str) -> std::result::Result<bool, String>;
}

#[async_trait]
impl CondDelete for S3Delete {
    async fn delete_if_match(&self, key: &Path, etag: &str) -> std::result::Result<bool, String> {
        S3Delete::delete_if_match(self, key, etag).await
    }
}

pub struct ObjectMetaStore {
    store: Arc<dyn ObjectStore>,
    cd: Arc<dyn CondDelete>,
    base: Path,
}

impl ObjectMetaStore {
    pub fn new(store: Arc<dyn ObjectStore>, cd: Arc<dyn CondDelete>, base: Path) -> Self {
        Self { store, cd, base }
    }

    /// The production S3 store and conditional DELETE for `url` (`s3://bucket/prefix`; `aws_s3_express=true` in `options` for a directory
    /// bucket), through the builders every other GlideFS store goes through.
    pub fn s3(
        url: &url::Url,
        options: Vec<(String, String)>,
        connect_timeout: Option<Duration>,
        request_timeout: Option<Duration>,
    ) -> anyhow::Result<Self> {
        let (store, base) = parse_url_opts(url, options.clone(), connect_timeout, request_timeout)?;
        let cd = s3_conditional_delete(url, options, connect_timeout, request_timeout)?
            .ok_or_else(|| anyhow::anyhow!("the metadata store needs a conditional DELETE: {url} is not an S3 URL"))?;
        Ok(Self::new(Arc::from(store), Arc::new(cd), base))
    }

    fn path(&self, key: &str) -> Result<Path> {
        Ok(self.base.parts().chain(parse_key(key)?.parts()).collect())
    }
}

/// An `object_store` error as the reply it is, or the ambiguity it is not.
fn put_failure(op: &str, e: Error) -> Failure {
    ambiguous("object", op, e)
}

#[async_trait]
impl MetaStore for ObjectMetaStore {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        check_value(&value)?;
        let path = self.path(key)?;
        match self.store.put_opts(&path, PutPayload::from(value), PutOptions::from(PutMode::Create)).await {
            Ok(r) => r.e_tag.map(Created::Created).ok_or_else(|| ambiguous("object", "create", "applied, but the store returned no ETag")),
            Err(Error::AlreadyExists { .. }) => Ok(Created::AlreadyExists),
            Err(e) => Err(put_failure("create", e)),
        }
    }

    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        check_value(&value)?;
        let path = self.path(key)?;
        let mode = PutMode::Update(UpdateVersion { e_tag: Some(etag.to_string()), version: None });
        match self.store.put_opts(&path, PutPayload::from(value), PutOptions::from(mode)).await {
            Ok(r) => r.e_tag.map(Cas::Put).ok_or_else(|| ambiguous("object", "put_if", "applied, but the store returned no ETag")),
            // 412 stale, 404 absent (folded in by object_store), 409 a racing conditional write (C11): not applied
            Err(Error::Precondition { .. } | Error::NotFound { .. } | Error::AlreadyExists { .. }) => Ok(Cas::Precondition),
            Err(e) => Err(put_failure("put_if", e)),
        }
    }

    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        let path = self.path(key)?;
        self.cd.delete_if_match(&path, etag).await.map_err(|e| ambiguous("object", "delete_if", e))
    }

    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        let path = self.path(key)?;
        match self.store.get(&path).await {
            Ok(r) => {
                let etag = r.meta.e_tag.clone();
                let value = r.bytes().await.map_err(|e| ambiguous("object", "get", e))?;
                // A store that returns no ETag cannot name a version: the read is unusable, not absent.
                etag.map(|etag| Some(Versioned { value, etag })).ok_or_else(|| ambiguous("object", "get", "the store returned no ETag"))
            }
            Err(Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(ambiguous("object", "get", e)),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let under: Path = self.base.parts().chain(parse_prefix(prefix)?.parts()).collect();
        let mut stream = self.store.list(Some(&under));
        let mut keys = Vec::new();
        while let Some(m) = stream.next().await {
            let m = m.map_err(|e| ambiguous("object", "list", e))?;
            let Some(rel) = m.location.prefix_match(&self.base) else {
                return Err(ambiguous("object", "list", format!("{} is not under {}", m.location, self.base)));
            };
            keys.push(rel.map(|p| p.as_ref().to_string()).collect::<Vec<_>>().join("/"));
        }
        Ok(keys)
    }

    fn backend(&self) -> &'static str {
        "object"
    }
}

