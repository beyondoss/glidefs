//! S3 Standard: `object_store` for the writes and reads, and the conditional DELETE `object_store` has no call for
//! (`parse_object_store::S3Delete`, `If-Match` on DELETE, the same signer).
//!
//! A key is the object `<base>/<key>`; its ETag is the object's. Which `object_store` error says "not applied" is the whole mapping:
//! `AlreadyExists` (412 on `If-None-Match`, or a create-only 409: a delete won the race), `Precondition` (412 on `If-Match`) and `NotFound`
//! are replies; anything else (a transport error, a timeout, a 5xx, a 503 SlowDown) is [`Failure::Ambiguous`], whatever `object_store`'s own
//! retries did before it (C10).
use super::{
    Cas, Created, Failure, MetaStore, OBJECT_MAX_VALUE_BYTES, Result, Versioned, ambiguous,
    check_value, parse_key, parse_prefix,
};
use crate::parse_object_store::{
    S3Delete, SharedHttp, parse_url_opts_retry_on, s3_conditional_delete_on,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use glidefs_kernels::metastore_reply::{self, Answer, Call, Readback, Verdict};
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

/// The create-only multipart completion of an object store (clause C1-mp, DESIGN-v5.1 s3.4), which `object_store` has no call for: upload
/// `body` as a one-part multipart upload and complete it with `If-None-Match: *`. `Ok(true)` the object was created, `Ok(false)` the key
/// already holds an object (412) and the upload was aborted; `Err` ambiguous, or a refusal of the request itself (`returned 501` and the like).
#[async_trait]
pub trait CreateOnlyMultipart: Send + Sync {
    async fn complete_create_only(
        &self,
        key: &Path,
        body: Bytes,
    ) -> std::result::Result<bool, String>;
}

#[async_trait]
impl CreateOnlyMultipart for S3Delete {
    async fn complete_create_only(
        &self,
        key: &Path,
        body: Bytes,
    ) -> std::result::Result<bool, String> {
        S3Delete::complete_create_only(self, key, body).await
    }
}

/// The request bound of a head write (create, put-if, delete-if), seconds. A head write is one small object: past this it is ambiguous (the caller re-reads).
pub const HEAD_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// The request bound a head write runs under, whatever the configured bound is.
pub fn head_write_timeout(configured: Option<Duration>) -> Option<Duration> {
    if cfg!(feature = "mut_head_write_unbounded") {
        configured
    } else {
        Some(HEAD_WRITE_TIMEOUT)
    }
}

pub struct ObjectMetaStore {
    /// The head WRITES: one attempt, a 10 s request bound ([`HEAD_WRITE_TIMEOUT`]). A write that stalls past it is ambiguous, never retried here.
    store: Arc<dyn ObjectStore>,
    /// The head READS (get, head, list): the default retry policy. A read repeats safely; only a write must not.
    reader: Arc<dyn ObjectStore>,
    cd: Arc<dyn CondDelete>,
    base: Path,
}

impl ObjectMetaStore {
    pub fn new(store: Arc<dyn ObjectStore>, cd: Arc<dyn CondDelete>, base: Path) -> Self {
        Self {
            reader: Arc::clone(&store),
            store,
            cd,
            base,
        }
    }

    /// [`Self::new`] with a reader of its own (the production S3 store: writes are bounded and unretried, reads keep their retries).
    pub fn with_reader(mut self, reader: Arc<dyn ObjectStore>) -> Self {
        self.reader = reader;
        self
    }

    /// The production S3 store and conditional DELETE for `url` (`s3://bucket/prefix`), through the builders every other GlideFS store goes through.
    pub fn s3(
        url: &url::Url,
        options: Vec<(String, String)>,
        connect_timeout: Option<Duration>,
        request_timeout: Option<Duration>,
    ) -> anyhow::Result<Self> {
        // One attempt per call: object_store's own retry resends a conditional write after a 5xx, and a write that had landed then answers
        // 412 (or 409), which reads as "not applied". Mutation: the default policy.
        let retry = (!cfg!(feature = "mut_metastore_retries")).then(|| object_store::RetryConfig {
            max_retries: 0,
            ..Default::default()
        });
        // One HTTP client for the reads and writes and the conditional DELETE: one connection pool, one set of client options.
        let http = SharedHttp::default();
        let write_timeout = head_write_timeout(request_timeout);
        let (store, base) = parse_url_opts_retry_on(
            url,
            options.clone(),
            connect_timeout,
            write_timeout,
            retry,
            http.clone(),
        )?;
        // The reads keep the default retry policy and the configured request bound, on a client of their own (a client's timeouts are its own).
        let (reader, _) = parse_url_opts_retry_on(
            url,
            options.clone(),
            connect_timeout,
            request_timeout,
            None,
            SharedHttp::default(),
        )?;
        let cd = s3_conditional_delete_on(url, options, connect_timeout, write_timeout, http)?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "the metadata store needs a conditional DELETE: {url} is not an S3 URL"
                )
            })?;
        Ok(Self::new(Arc::from(store), Arc::new(cd), base).with_reader(Arc::from(reader)))
    }

    fn path(&self, key: &str) -> Result<Path> {
        Ok(self.base.parts().chain(parse_key(key)?.parts()).collect())
    }
}

/// What the store said, as `metastore_reply` reads it: a 412 or 409 is a refused condition, a 404 an absent key, everything else (a
/// transport error, a timeout, a 5xx, a 503 SlowDown) no answer.
fn answer_of<T>(r: &std::result::Result<T, Error>) -> Answer {
    match r {
        Ok(_) => Answer::Applied,
        Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => Answer::ConditionFailed,
        Err(Error::NotFound { .. }) => Answer::Absent,
        Err(_) => Answer::Other,
    }
}

/// A definite client error (403, 401): the call did not apply and no retry fixes it. [`Failure::Refused`], so the startup probe exits
/// instead of waiting for ever.
fn refused<T>(r: &std::result::Result<T, Error>) -> Result<()> {
    match r {
        Err(e @ (Error::PermissionDenied { .. } | Error::Unauthenticated { .. })) => {
            Err(Failure::Refused(e.to_string()))
        }
        _ => Ok(()),
    }
}

fn why<T>(r: &std::result::Result<T, Error>) -> String {
    r.as_ref().err().map_or_else(
        || "applied, but the store returned no ETag".into(),
        |e| e.to_string(),
    )
}

#[async_trait]
impl MetaStore for ObjectMetaStore {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        check_value(OBJECT_MAX_VALUE_BYTES, &value)?;
        let path = self.path(key)?;
        let r = self
            .store
            .put_opts(
                &path,
                PutPayload::from(value),
                PutOptions::from(PutMode::Create),
            )
            .await;
        refused(&r)?;
        let mut answer = answer_of(&r);
        // `object_store` reads a 412 and a 409 alike as AlreadyExists; the key says which, and the kernel reads it (`refused_create`):
        // present, it exists; absent, a delete won (S3's create-only 409); unreadable, no answer.
        if answer == Answer::ConditionFailed {
            let readback = match self.reader.head(&path).await {
                Ok(_) => Readback::Present,
                Err(Error::NotFound { .. }) => Readback::Absent,
                Err(_) => Readback::Unreadable,
            };
            answer = metastore_reply::refused_create(readback);
        }
        match metastore_reply::verdict(Call::Create, answer) {
            Verdict::Applied => r
                .ok()
                .and_then(|p| p.e_tag)
                .map(Created::Created)
                .ok_or_else(|| {
                    ambiguous(
                        "object",
                        "create",
                        "applied, but the store returned no ETag",
                    )
                }),
            Verdict::Rejected => Ok(Created::AlreadyExists),
            Verdict::DeletedConcurrently => Ok(Created::DeletedConcurrently),
            Verdict::Ambiguous => Err(ambiguous("object", "create", why(&r))),
        }
    }

    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        check_value(OBJECT_MAX_VALUE_BYTES, &value)?;
        let path = self.path(key)?;
        let mode = PutMode::Update(UpdateVersion {
            e_tag: Some(etag.to_string()),
            version: None,
        });
        let r = self
            .store
            .put_opts(&path, PutPayload::from(value), PutOptions::from(mode))
            .await;
        refused(&r)?;
        // A 409 (a racing conditional write) did not apply, but it is not a refusal of this version: no answer, so the caller reads back.
        let answer = if matches!(r, Err(Error::AlreadyExists { .. })) {
            Answer::Other
        } else {
            answer_of(&r)
        };
        match metastore_reply::verdict(Call::PutIf, answer) {
            Verdict::Applied => r.ok().and_then(|p| p.e_tag).map(Cas::Put).ok_or_else(|| {
                ambiguous(
                    "object",
                    "put_if",
                    "applied, but the store returned no ETag",
                )
            }),
            // 412 stale, 404 absent (folded in by object_store): not applied
            Verdict::Rejected => Ok(Cas::Precondition),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => {
                Err(ambiguous("object", "put_if", why(&r)))
            }
        }
    }

    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        let path = self.path(key)?;
        let r = self.cd.delete_if_match(&path, etag).await;
        if let Err(e) = &r
            && (e.contains("returned 401") || e.contains("returned 403"))
        {
            return Err(Failure::Refused(e.clone()));
        }
        let answer = match &r {
            Ok(true) => Answer::Applied,
            Ok(false) => Answer::ConditionFailed,
            Err(_) => Answer::Other,
        };
        match metastore_reply::verdict(Call::DeleteIf, answer) {
            Verdict::Applied => Ok(true),
            Verdict::Rejected => Ok(false),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => Err(ambiguous(
                "object",
                "delete_if",
                r.err().unwrap_or_default(),
            )),
        }
    }

    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        let path = self.path(key)?;
        let got = self.reader.get(&path).await;
        refused(&got)?;
        match got {
            Ok(r) => {
                let etag = r.meta.e_tag.clone();
                let value = r.bytes().await.map_err(|e| ambiguous("object", "get", e))?;
                // A store that returns no ETag cannot name a version: the read is unusable, not absent.
                etag.map(|etag| Some(Versioned { value, etag }))
                    .ok_or_else(|| ambiguous("object", "get", "the store returned no ETag"))
            }
            Err(Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(ambiguous("object", "get", e)),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let under: Path = self
            .base
            .parts()
            .chain(parse_prefix(prefix)?.parts())
            .collect();
        let mut stream = self.reader.list(Some(&under));
        let mut keys = Vec::new();
        while let Some(m) = stream.next().await {
            let m = m.map_err(|e| ambiguous("object", "list", e))?;
            let Some(rel) = m.location.prefix_match(&self.base) else {
                return Err(ambiguous(
                    "object",
                    "list",
                    format!("{} is not under {}", m.location, self.base),
                ));
            };
            keys.push(
                rel.map(|p| p.as_ref().to_string())
                    .collect::<Vec<_>>()
                    .join("/"),
            );
        }
        Ok(keys)
    }

    /// One LIST page for `h/` and one per pool of `exports/` (the pools are one delimiter LIST): an existence test, never a scan. At most
    /// 1 + ceil(pools / 1000) + pools requests, each stopped after its first key.
    async fn any_head(&self) -> Result<bool> {
        let any = |under: Path| async move {
            let mut s = self.reader.list(Some(&under));
            match s.next().await {
                None => Ok(false),
                Some(Ok(_)) => Ok(true),
                Some(Err(e)) => Err(ambiguous("object", "list", e)),
            }
        };
        let join = |parts: &[&str]| -> Path {
            self.base
                .parts()
                .chain(parts.iter().map(|p| object_store::path::PathPart::from(*p)))
                .collect()
        };
        if any(join(&["h"])).await? {
            return Ok(true);
        }
        let pools = self
            .reader
            .list_with_delimiter(Some(&join(&["exports"])))
            .await
            .map_err(|e| ambiguous("object", "list", e))?;
        for pool in pools.common_prefixes {
            let Some(name) = pool.filename() else {
                continue;
            };
            if any(join(&["exports", name, "h"])).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn backend(&self) -> &'static str {
        "object"
    }

    fn max_value_bytes(&self) -> usize {
        OBJECT_MAX_VALUE_BYTES
    }
}

#[cfg(test)]
mod cap_tests {
    use super::*;

    /// The object backend's value limit is the backend's own (DESIGN-v5.1 s2): a value over it is `Refused` before any request is made, one at it
    /// is stored. Red under `mut_metastore_cap_ignored` (no bound: the oversized value reaches the store).
    #[tokio::test]
    async fn a_value_over_the_backends_cap_is_refused_before_the_store_sees_it() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let ms = ObjectMetaStore::new(
            Arc::clone(&inner),
            Arc::new(crate::metastore::test_utils::StoreCondDelete(Arc::clone(
                &inner,
            ))),
            Path::from("base"),
        );
        assert_eq!(ms.max_value_bytes(), OBJECT_MAX_VALUE_BYTES);
        let over = Bytes::from(vec![7u8; OBJECT_MAX_VALUE_BYTES + 1]);
        assert!(
            matches!(
                ms.create("h/0000/over", over.clone()).await,
                Err(Failure::Refused(_))
            ),
            "an oversized create is refused"
        );
        assert!(
            ms.get("h/0000/over").await.unwrap().is_none(),
            "nothing was stored"
        );
        let at = Bytes::from(vec![7u8; OBJECT_MAX_VALUE_BYTES]);
        assert!(
            matches!(
                ms.create("h/0000/at", at).await.unwrap(),
                Created::Created(_)
            ),
            "a value at the cap is stored"
        );
        let v = ms.get("h/0000/at").await.unwrap().unwrap();
        assert!(
            matches!(
                ms.put_if("h/0000/at", &v.etag, over).await,
                Err(Failure::Refused(_))
            ),
            "an oversized conditional write is refused"
        );
    }
}

#[cfg(test)]
mod hygiene_tests {
    use super::*;

    /// A head write is bounded at 10 s whatever the configured request timeout is (`mut_head_write_unbounded` is red).
    #[test]
    fn a_head_write_is_bounded_at_ten_seconds() {
        assert_eq!(
            head_write_timeout(Some(Duration::from_secs(300))),
            Some(Duration::from_secs(10))
        );
        assert_eq!(head_write_timeout(None), Some(Duration::from_secs(10)));
    }
}
