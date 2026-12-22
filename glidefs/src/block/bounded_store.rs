//! Every request to the object store is waited for no longer than `glidefs_kernels::request_bound` says for the bytes it carries.
//!
//! An export's `flush_lock` is held across its uploads and an attach takes it, so one request whose reply is lost must not be waited for as
//! long as the store client's request timeout (300 s by default). [`BoundedStore`] wraps the daemon's data store (`ExportRouter::new`, so every
//! export's store shares what the link has shown) and the S3 head reads (`ObjectMetaStore`); head writes and DynamoDB requests have their own
//! 10 s client bound (`metastore::HEAD_WRITE_TIMEOUT`). The one-shot CLI commands (bless, push, gc) hold no attach up and have no next try to
//! wait longer on, so their data store is not wrapped.
//!
//! * A write (PUT, multipart create/part/complete/abort, DELETE, copy, a listing's next page) is tried once. Given up, it is an error its
//!   caller handles as it does any store error: the flush backs off and runs again under the same names, the next try waiting longer
//!   (the raised level). Nothing is sent again here: a conditional PUT that landed unanswered would read as refused.
//! * A read (GET, HEAD, a delimited listing) repeats safely, so it is sent again here, waiting longer each time, until [`CAP_SECS`] have
//!   been spent on it: one lost reply costs one bound, and a read never fails sooner than the longest request timeout.
//!
//! A GET's body is read inside the try (`GetResult` carries it whole), so a reply that stops half way is given up like one that never starts.

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use glidefs_kernels::request_bound::{self as rb, CAP_SECS, Slow};
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, Result, UploadPart,
};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;

/// Tries given up (`glidefs_store_requests_given_up_total`).
static GIVEN_UP: AtomicU64 = AtomicU64::new(0);

pub fn given_up() -> u64 {
    GIVEN_UP.load(Ordering::Relaxed)
}

/// What one store's link has last shown, shared by every request of the store.
#[derive(Debug, Default)]
struct Link(parking_lot::Mutex<Option<Slow>>);

impl Link {
    fn get(&self) -> Slow {
        self.0.lock().unwrap_or(rb::FAST)
    }

    /// One try of a request carrying `bytes`: `None` when it is given up (counted, logged, and the next try waits longer).
    async fn attempt<T>(&self, op: &'static str, at: &Path, bytes: u64, at_most: u64, fut: impl Future<Output = Result<T>>) -> Option<Result<T>> {
        let level = self.get().level;
        let secs = rb::bound_secs(bytes, level).min(at_most);
        let started = Instant::now();
        match tokio::time::timeout(Duration::from_secs(secs), fut).await {
            Ok(r) => {
                // An error reply is a reply: it says nothing about how long bytes take, so only a success is learned from.
                if r.is_ok() {
                    let mut link = self.0.lock();
                    *link = Some(rb::after_success(link.unwrap_or(rb::FAST), bytes, started.elapsed().as_secs()));
                }
                Some(r)
            }
            Err(_) => {
                let mut link = self.0.lock();
                *link = Some(rb::after_expiry(link.unwrap_or(rb::FAST), level, bytes));
                GIVEN_UP.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(op, key = %at, bytes, waited_secs = secs, "an object store request was not answered in its bound: given up");
                None
            }
        }
    }

    /// A request tried once.
    async fn once<T>(&self, op: &'static str, at: &Path, bytes: u64, fut: impl Future<Output = Result<T>>) -> Result<T> {
        self.attempt(op, at, bytes, CAP_SECS, fut).await.unwrap_or_else(|| Err(unanswered(op, at)))
    }
}

fn unanswered(op: &'static str, at: &Path) -> object_store::Error {
    object_store::Error::Generic { store: "request-bound", source: format!("{op} {at}: no answer within its bound").into() }
}

#[derive(Debug)]
pub struct BoundedStore {
    inner: Arc<dyn ObjectStore>,
    link: Arc<Link>,
}

impl BoundedStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self { inner, link: Arc::default() }
    }

    /// One try of a GET: the headers, then the body, each within the bound of what it carries. `None`: given up.
    async fn get_once(&self, location: &Path, options: GetOptions, left: u64) -> (Option<Result<GetResult>>, u64) {
        let started = Instant::now();
        let head = options.head;
        let reply = match self.link.attempt("get", location, 0, left, self.inner.get_opts(location, options)).await {
            Some(Ok(reply)) if !head => reply,
            other => return (other, started.elapsed().as_secs()),
        };
        let (meta, range, attributes) = (reply.meta.clone(), reply.range.clone(), reply.attributes.clone());
        let left = left.saturating_sub(started.elapsed().as_secs()).max(1);
        let body = self.link.attempt("get", location, range.end - range.start, left, reply.bytes()).await;
        let whole = body.map(|b| {
            b.map(|b: Bytes| GetResult {
                payload: GetResultPayload::Stream(futures::stream::once(std::future::ready(Ok(b))).boxed()),
                meta,
                range,
                attributes,
            })
        });
        (whole, started.elapsed().as_secs())
    }
}

impl std::fmt::Display for BoundedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

struct BoundedUpload {
    inner: Box<dyn MultipartUpload>,
    link: Arc<Link>,
    at: Path,
}

impl std::fmt::Debug for BoundedUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

#[async_trait]
impl MultipartUpload for BoundedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let bytes = data.content_length() as u64;
        let part = self.inner.put_part(data);
        let (link, at) = (Arc::clone(&self.link), self.at.clone());
        Box::pin(async move { link.once("put_part", &at, bytes, part).await })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.link.once("complete", &self.at, 0, self.inner.complete()).await
    }

    async fn abort(&mut self) -> Result<()> {
        self.link.once("abort", &self.at, 0, self.inner.abort()).await
    }
}

#[async_trait]
impl ObjectStore for BoundedStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let bytes = payload.content_length() as u64;
        self.link.once("put", location, bytes, self.inner.put_opts(location, payload, opts)).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        let inner = self.link.once("create_multipart", location, 0, self.inner.put_multipart_opts(location, opts)).await?;
        Ok(Box::new(BoundedUpload { inner, link: Arc::clone(&self.link), at: location.clone() }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let mut spent = 0u64;
        while spent < CAP_SECS {
            let (reply, took) = self.get_once(location, options.clone(), CAP_SECS - spent).await;
            if let Some(reply) = reply {
                return reply;
            }
            spent += took.max(1);
        }
        Err(unanswered("get", location))
    }

    async fn delete(&self, location: &Path) -> Result<()> {
        self.link.once("delete", location, 0, self.inner.delete(location)).await
    }

    fn delete_stream<'a>(&'a self, locations: BoxStream<'a, Result<Path>>) -> BoxStream<'a, Result<Path>> {
        bounded_pages(Arc::clone(&self.link), Path::default(), "delete", self.inner.delete_stream(locations))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        bounded_pages(Arc::clone(&self.link), prefix.cloned().unwrap_or_default(), "list", self.inner.list(prefix))
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, Result<ObjectMeta>> {
        bounded_pages(Arc::clone(&self.link), prefix.cloned().unwrap_or_default(), "list", self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let at = prefix.cloned().unwrap_or_default();
        let mut spent = 0u64;
        while spent < CAP_SECS {
            let started = Instant::now();
            if let Some(r) = self.link.attempt("list", &at, 0, CAP_SECS - spent, self.inner.list_with_delimiter(prefix)).await {
                return r;
            }
            spent += started.elapsed().as_secs().max(1);
        }
        Err(unanswered("list", &at))
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.link.once("copy", to, 0, self.inner.copy(from, to)).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.link.once("copy", to, 0, self.inner.copy_if_not_exists(from, to)).await
    }
}

/// A stream whose every next item is waited for as a request carrying nothing; one not answered ends it with that error.
fn bounded_pages<'a, T: Send + 'a>(link: Arc<Link>, at: Path, op: &'static str, pages: BoxStream<'a, Result<T>>) -> BoxStream<'a, Result<T>> {
    futures::stream::unfold(Some(pages), move |pages| {
        let (link, at) = (Arc::clone(&link), at.clone());
        async move {
            let mut pages = pages?;
            match link.attempt(op, &at, 0, CAP_SECS, async { pages.next().await.transpose() }).await {
                Some(r) => r.transpose().map(|item| (item, Some(pages))),
                None => Some((Err(unanswered(op, &at)), None)),
            }
        }
    })
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn takes(secs: u64) -> Result<()> {
        tokio::time::sleep(Duration::from_secs(secs)).await;
        Ok(())
    }

    /// A 5 MiB upload that needs 25 s raises the level until it is waited for; small requests answered at once between its tries leave the
    /// level where it is, so it lands, and keeps landing with no further try given up.
    #[tokio::test(start_paused = true)]
    async fn a_small_success_does_not_shorten_a_slow_upload() {
        let link = Link::default();
        let at = Path::from("p");
        let mut failed = 0;
        while link.once("put", &at, 5 << 20, takes(25)).await.is_err() {
            failed += 1;
            link.once("put", &at, 100, takes(0)).await.unwrap();
            assert!(failed < 4, "the upload never lands");
        }
        link.once("put", &at, 100, takes(0)).await.unwrap();
        link.once("put", &at, 5 << 20, takes(25)).await.expect("the level the upload needs is kept");
        // The same size answered fast says the link is fast again.
        link.once("put", &at, 5 << 20, takes(0)).await.unwrap();
        assert_eq!(link.get(), rb::FAST);
    }
}
