//! The storage URL's own store (S3, Azure Blob or Google): `object_store` for the writes and reads, and the conditional DELETE it has no call for
//! (`store_ops::StoreOps`).
//!
//! A key is the object `<base>/<key>`; its ETag is the object's. Which `object_store` error says "not applied" is the whole mapping:
//! `AlreadyExists` (412 on `If-None-Match`, or a create-only 409: a delete won the race), `Precondition` (412 on `If-Match`) and `NotFound`
//! are replies; anything else (a transport error, a timeout, a 5xx, a 503 SlowDown) is [`Failure::Ambiguous`], whatever `object_store`'s own
//! retries did before it (C10). A 429 is the one answer after which a write is sent again here (`ObjectMetaStore::write`).
use super::{Cas, Created, Failure, MetaStore, OBJECT_MAX_VALUE_BYTES, Result, Versioned, ambiguous, check_value, head_write_timeout, parse_key, parse_prefix};
use crate::parse_object_store::open_store;
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use object_store::path::Path;
use glidefs_kernels::metastore_reply::{self, Answer, Call, Readback, Verdict};
use object_store::{Error, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use std::sync::Arc;
use std::time::Duration;

/// The conditional DELETE of an object store: `Ok(true)` removed, or already gone (404); `Ok(false)` the key holds another version (412),
/// left; `Err` ambiguous.
#[async_trait]
pub trait CondDelete: Send + Sync {
    async fn delete_if_match(&self, key: &Path, etag: &str) -> std::result::Result<bool, String>;
}

/// The create-only multipart completion of an object store (clause C1-mp, DESIGN-v5.1 s3.4), which `object_store` has no call for: upload
/// `body` as a one-part multipart upload and complete it with `If-None-Match: *`. `Ok(true)` the object was created, `Ok(false)` the key
/// already holds an object (412) and the upload was aborted; `Err` ambiguous, or a refusal of the request itself (`returned 501` and the like).
#[async_trait]
pub trait CreateOnlyMultipart: Send + Sync {
    async fn complete_create_only(&self, key: &Path, body: Bytes) -> std::result::Result<bool, String>;
}

fn bounded(reader: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(crate::block::bounded_store::BoundedStore::new(reader))
}

pub struct ObjectMetaStore {
    /// The head WRITES: one attempt, a 10 s request bound ([`HEAD_WRITE_TIMEOUT`](super::HEAD_WRITE_TIMEOUT)). A write that stalls past it is ambiguous, never retried here.
    store: Arc<dyn ObjectStore>,
    /// The head READS (get, head, list): the default retry policy, each waited for by the bytes it carries and sent again when it is not
    /// answered (`bounded_store`). A read repeats safely; only a write must not.
    reader: Arc<dyn ObjectStore>,
    cd: Arc<dyn CondDelete>,
    base: Path,
}

impl ObjectMetaStore {
    pub fn new(store: Arc<dyn ObjectStore>, cd: Arc<dyn CondDelete>, base: Path) -> Self {
        Self { reader: bounded(Arc::clone(&store)), store, cd, base }
    }

    /// [`Self::new`] with a reader of its own (the production S3 store: writes are bounded and unretried, reads keep their retries).
    pub fn with_reader(mut self, reader: Arc<dyn ObjectStore>) -> Self {
        self.reader = bounded(reader);
        self
    }

    /// The production store and conditional DELETE for `url`, on any provider `open_store` serves.
    pub fn open(
        url: &url::Url,
        options: Vec<(String, String)>,
        connect_timeout: Option<Duration>,
        request_timeout: Option<Duration>,
    ) -> anyhow::Result<Self> {
        // One attempt per call: object_store's own retry resends a conditional write after a 5xx, and a write that had landed then answers
        // 412 (or 409), which reads as "not applied". Mutation: the default policy.
        let retry = (!cfg!(feature = "mut_metastore_retries")).then(|| object_store::RetryConfig { max_retries: 0, ..Default::default() });
        // The writes and the conditional DELETE share one HTTP client: one connection pool, one set of client options.
        let writer = open_store(url, options.clone(), connect_timeout, head_write_timeout(request_timeout), retry)?;
        // The reads keep the default retry policy and the configured request bound, on a client of their own (a client's timeouts are its own).
        let reader = open_store(url, options, connect_timeout, request_timeout, None)?;
        let cd = writer.required_ops()?;
        Ok(Self::new(writer.store, cd, writer.path).with_reader(reader.store))
    }

    /// One conditional write (over the version `etag` names; `None`: only if the key is absent) and what its answer means. Only a 429 sends it again: Google limits how often one object may change, and a
    /// volume's head is one object. Every send and wait is inside the one bound a head write has.
    async fn write(&self, path: &Path, value: Bytes, etag: Option<&str>) -> (std::result::Result<object_store::PutResult, Error>, Answer) {
        use glidefs_kernels::attempts::{BACKOFF_START_MS, Next, Site, backoff_after, next_try};
        let mode = match etag {
            Some(e) => PutMode::Update(UpdateVersion { e_tag: Some(e.to_string()), version: None }),
            None => PutMode::Create,
        };
        let until = tokio::time::Instant::now() + super::HEAD_WRITE_TIMEOUT;
        let (mut failed, mut wait) = (0u32, BACKOFF_START_MS);
        let mut r = self.store.put_opts(path, PutPayload::from(value.clone()), PutOptions::from(mode.clone())).await;
        loop {
            // A repeat the store refuses on its If-None-Match or e_tag may have been refused by its own first landing (`after_throttle`).
            let answer = metastore_reply::after_throttle(failed > 0, answer_of(&r));
            if !throttled(&r) {
                return (r, answer);
            }
            failed += 1;
            let pause = Duration::from_millis(wait - rand::random::<u64>() % (wait / 2 + 1));
            if next_try(Site::HeadThrottled, failed, true) == Next::GiveUp || tokio::time::Instant::now() + pause >= until {
                return (r, answer);
            }
            tokio::time::sleep(pause).await;
            wait = backoff_after(wait);
            let again = self.store.put_opts(path, PutPayload::from(value.clone()), PutOptions::from(mode.clone()));
            r = match tokio::time::timeout_at(until, again).await {
                Ok(r) => r,
                Err(late) => return (Err(Error::Generic { store: "object", source: Box::new(late) }), Answer::Other),
            };
        }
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

/// Whether the store answered 429. `object_store` keeps the status only in the error's text.
fn throttled<T>(r: &std::result::Result<T, Error>) -> bool {
    matches!(r, Err(e @ Error::Generic { .. }) if e.to_string().contains("429 Too Many Requests"))
}

/// A definite client error (403, 401): the call did not apply and no retry fixes it. [`Failure::Refused`], so the startup probe exits
/// instead of waiting for ever.
fn refused<T>(r: &std::result::Result<T, Error>) -> Result<()> {
    match r {
        Err(e @ (Error::PermissionDenied { .. } | Error::Unauthenticated { .. })) => Err(Failure::Refused(e.to_string())),
        _ => Ok(()),
    }
}

fn why<T>(r: &std::result::Result<T, Error>) -> String {
    r.as_ref().err().map_or_else(|| "applied, but the store returned no ETag".into(), |e| e.to_string())
}

#[async_trait]
impl MetaStore for ObjectMetaStore {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        check_value(OBJECT_MAX_VALUE_BYTES, &value)?;
        let path = self.path(key)?;
        let (r, mut answer) = self.write(&path, value, None).await;
        refused(&r)?;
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
            Verdict::Applied => r.ok().and_then(|p| p.e_tag).map(Created::Created).ok_or_else(|| ambiguous("object", "create", "applied, but the store returned no ETag")),
            Verdict::Rejected => Ok(Created::AlreadyExists),
            Verdict::DeletedConcurrently => Ok(Created::DeletedConcurrently),
            Verdict::Ambiguous => Err(ambiguous("object", "create", why(&r))),
        }
    }

    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        check_value(OBJECT_MAX_VALUE_BYTES, &value)?;
        let path = self.path(key)?;
        let (r, answer) = self.write(&path, value, Some(etag)).await;
        refused(&r)?;
        // A 409 (a racing conditional write) did not apply, but it is not a refusal of this version: no answer, so the caller reads back.
        let answer = if matches!(r, Err(Error::AlreadyExists { .. })) { Answer::Other } else { answer };
        match metastore_reply::verdict(Call::PutIf, answer) {
            Verdict::Applied => r.ok().and_then(|p| p.e_tag).map(Cas::Put).ok_or_else(|| ambiguous("object", "put_if", "applied, but the store returned no ETag")),
            // 412 stale, 404 absent (folded in by object_store): not applied
            Verdict::Rejected => Ok(Cas::Precondition),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => Err(ambiguous("object", "put_if", why(&r))),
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
            Verdict::DeletedConcurrently | Verdict::Ambiguous => Err(ambiguous("object", "delete_if", r.err().unwrap_or_default())),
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
                etag.map(|etag| Some(Versioned { value, etag })).ok_or_else(|| ambiguous("object", "get", "the store returned no ETag"))
            }
            Err(Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(ambiguous("object", "get", e)),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let under: Path = self.base.parts().chain(parse_prefix(prefix)?.parts()).collect();
        let mut stream = self.reader.list(Some(&under));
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
        let join = |parts: &[&str]| -> Path { self.base.parts().chain(parts.iter().map(|p| object_store::path::PathPart::from(*p))).collect() };
        if any(join(&["h"])).await? {
            return Ok(true);
        }
        let pools = self.reader.list_with_delimiter(Some(&join(&["exports"]))).await.map_err(|e| ambiguous("object", "list", e))?;
        for pool in pools.common_prefixes {
            let Some(name) = pool.filename() else { continue };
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
        let ms = ObjectMetaStore::new(Arc::clone(&inner), Arc::new(crate::metastore::test_utils::StoreCondDelete(Arc::clone(&inner))), Path::from("base"));
        assert_eq!(ms.max_value_bytes(), OBJECT_MAX_VALUE_BYTES);
        let over = Bytes::from(vec![7u8; OBJECT_MAX_VALUE_BYTES + 1]);
        assert!(matches!(ms.create("h/0000/over", over.clone()).await, Err(Failure::Refused(_))), "an oversized create is refused");
        assert!(ms.get("h/0000/over").await.unwrap().is_none(), "nothing was stored");
        let at = Bytes::from(vec![7u8; OBJECT_MAX_VALUE_BYTES]);
        assert!(matches!(ms.create("h/0000/at", at).await.unwrap(), Created::Created(_)), "a value at the cap is stored");
        let v = ms.get("h/0000/at").await.unwrap().unwrap();
        assert!(matches!(ms.put_if("h/0000/at", &v.etag, over).await, Err(Failure::Refused(_))), "an oversized conditional write is refused");
    }
}

#[cfg(test)]
mod hygiene_tests {
    use super::*;

    /// A head write is bounded at 10 s whatever the configured request timeout is (`mut_head_write_unbounded` is red).
    #[test]
    fn a_head_write_is_bounded_at_ten_seconds() {
        assert_eq!(head_write_timeout(Some(Duration::from_secs(300))), Some(Duration::from_secs(10)));
        assert_eq!(head_write_timeout(None), Some(Duration::from_secs(10)));
    }
}
