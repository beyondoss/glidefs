//! Every request to the object store is waited for no longer than `glidefs_kernels::request_bound` says for what the link carries meanwhile.
//!
//! An export's `flush_lock` is held across its uploads and an attach takes it, so one request whose reply is lost must not be waited for as
//! long as the store client's request timeout (300 s by default). [`BoundedStore`] wraps the daemon's data store (`ExportRouter::new`, so every
//! export's store shares what the link has shown) and the S3 head reads (`ObjectMetaStore`); head writes and DynamoDB requests have their own
//! 10 s client bound (`metastore::HEAD_WRITE_TIMEOUT`). The one-shot CLI commands (bless, push, gc) hold no attach up and have no next try to
//! wait longer on, so their data store is not wrapped.
//!
//! Requests in flight together share the link: 16 parts of 8 MiB on 37 Mbit/s are all answered after 29 s, none sooner. So [`Link`] keeps the load
//! (the bytes of every request in flight) and when a request last left, and a try is given up by those, never by its own bytes alone.
//!
//! * A write (PUT, multipart create/part/complete/abort, DELETE, copy, a listing's next page) is tried once. Given up, it is an error its
//!   caller handles as it does any store error: the flush backs off and runs again under the same names, the next try waiting longer
//!   (the raised level). Nothing is sent again here: a conditional PUT that landed unanswered would read as refused.
//! * A read (GET, HEAD, a delimited listing) repeats safely, so it is sent again here, waiting longer each time, until [`CAP_SECS`] have
//!   been spent on it: one lost reply costs one bound, and a read never fails sooner than the longest request timeout.
//!
//! A GET's body is read inside the try (`GetResult` carries it whole), so a reply that stops half way is given up like one that never starts.
//! A GET marked [`AsItArrives`] is the exception: its caller takes the body as it comes, each piece waited for as above, and one not answered
//! ends the stream with that error. Its caller asks again if it needs to (`read_window`).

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

/// One store's link, shared by every request of the store.
#[derive(Debug, Default)]
struct Link(parking_lot::Mutex<LinkState>);

#[derive(Debug, Default)]
struct LinkState {
    /// What the link has last shown (`None`: nothing yet).
    slow: Option<Slow>,
    /// The bytes of every request in flight.
    load: u64,
    /// When a request that carried bytes last left the link, answered or not.
    left_at: Option<Instant>,
}

/// Set on `GetOptions::extensions`: the body is wanted as it arrives, not whole.
#[derive(Clone, Copy, Debug)]
pub struct AsItArrives;

/// A request on the link: its bytes are part of the load until this is dropped, however the request ends.
struct OnLink {
    link: Arc<Link>,
    bytes: u64,
    since: Instant,
}

impl OnLink {
    /// `n` of its bytes are in.
    fn arrived(&mut self, n: u64) {
        let n = n.min(self.bytes);
        self.bytes -= n;
        let mut state = self.link.0.lock();
        state.load -= n;
        state.left_at = Some(Instant::now());
    }

    /// The load now, and the seconds since a request last left the link or this one was sent.
    fn look(&self) -> (u64, u64) {
        // Mutation `mut_request_bound_ignores_the_link`: a request is waited for as if it had the link to itself.
        if cfg!(feature = "mut_request_bound_ignores_the_link") {
            return (self.bytes, self.since.elapsed().as_secs());
        }
        let state = self.link.0.lock();
        let quiet_since = state.left_at.map_or(self.since, |at| at.max(self.since));
        (state.load, quiet_since.elapsed().as_secs())
    }
}

impl Drop for OnLink {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let mut state = self.link.0.lock();
            state.load -= self.bytes;
            state.left_at = Some(Instant::now());
        }
    }
}

impl Link {
    fn get(&self) -> Slow {
        self.0.lock().slow.unwrap_or(rb::FAST)
    }

    fn enter(self: &Arc<Self>, bytes: u64) -> OnLink {
        self.0.lock().load += bytes;
        OnLink { link: Arc::clone(self), bytes, since: Instant::now() }
    }

    /// One try of a request carrying `bytes`: `None` when it is given up (counted, logged, and the next try waits longer).
    async fn attempt<T>(self: &Arc<Self>, op: &'static str, at: &Path, bytes: u64, at_most: u64, fut: impl Future<Output = Result<T>>) -> Option<Result<T>> {
        let level = self.get().level;
        let on = self.enter(bytes);
        let mut fut = std::pin::pin!(fut);
        let (mut peak, mut elapsed) = (0, 0);
        loop {
            // The load changes as others come and go, so it is looked at each second.
            match tokio::time::timeout_at(on.since + Duration::from_secs(elapsed + 1), &mut fut).await {
                Ok(r) => {
                    // An error reply is a reply: it says nothing about how long bytes take, so only a success is learned from.
                    if r.is_ok() {
                        let mut state = self.0.lock();
                        state.slow = Some(rb::after_success(state.slow.unwrap_or(rb::FAST), bytes, on.since.elapsed().as_secs()));
                    }
                    return Some(r);
                }
                Err(_) => {
                    elapsed = on.since.elapsed().as_secs();
                    let (load, quiet) = on.look();
                    peak = load.max(peak);
                    if elapsed < at_most && !rb::given_up(elapsed, peak, quiet, load, level) {
                        continue;
                    }
                    let mut state = self.0.lock();
                    state.slow = Some(rb::after_expiry(state.slow.unwrap_or(rb::FAST), level, peak));
                    drop(state);
                    GIVEN_UP.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(op, key = %at, bytes, link_bytes = peak, waited_secs = elapsed, "an object store request was not answered in its bound: given up");
                    return None;
                }
            }
        }
    }

    /// A request tried once.
    async fn once<T>(self: &Arc<Self>, op: &'static str, at: &Path, bytes: u64, fut: impl Future<Output = Result<T>>) -> Result<T> {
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

    /// One try of a GET: the headers, then the body, each within its bound. `None`: given up.
    async fn get_once(&self, location: &Path, options: GetOptions, left: u64) -> (Option<Result<GetResult>>, u64) {
        let started = Instant::now();
        let (head, as_it_arrives) = (options.head, options.extensions.get::<AsItArrives>().is_some());
        let reply = match self.link.attempt("get", location, 0, left, self.inner.get_opts(location, options)).await {
            Some(Ok(reply)) if !head => reply,
            other => return (other, started.elapsed().as_secs()),
        };
        let (meta, range, attributes) = (reply.meta.clone(), reply.range.clone(), reply.attributes.clone());
        if as_it_arrives {
            let payload = GetResultPayload::Stream(self.pieces(location, range.end - range.start, reply.into_stream()));
            return (Some(Ok(GetResult { payload, meta, range, attributes })), started.elapsed().as_secs());
        }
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

    /// A body of `bytes`, passed on as it comes. What is still to come is part of the link's load.
    fn pieces(&self, location: &Path, bytes: u64, body: BoxStream<'static, Result<Bytes>>) -> BoxStream<'static, Result<Bytes>> {
        let mut on = self.link.enter(bytes);
        bounded_pages(Arc::clone(&self.link), location.clone(), "get", body)
            .inspect(move |piece| {
                if let Ok(piece) = piece {
                    on.arrived(piece.len() as u64);
                }
            })
            .boxed()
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
        let link = Arc::new(Link::default());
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

    /// A link that carries `rate` bytes a second in all, shared evenly by the transfers in flight.
    struct Pipe {
        rate: u64,
        active: AtomicU64,
    }

    impl Pipe {
        fn new(rate: u64) -> Self {
            Self { rate, active: AtomicU64::new(0) }
        }

        async fn carry(&self, bytes: u64) -> Result<()> {
            self.active.fetch_add(1, Ordering::Relaxed);
            let _gone = OnDrop(|| {
                self.active.fetch_sub(1, Ordering::Relaxed);
            });
            let mut left = bytes;
            while left > 0 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                left = left.saturating_sub(self.rate / 10 / self.active.load(Ordering::Relaxed));
            }
            Ok(())
        }
    }

    struct OnDrop<F: FnMut()>(F);
    impl<F: FnMut()> Drop for OnDrop<F> {
        fn drop(&mut self) {
            (self.0)();
        }
    }

    /// `n` parts sent at once; how many were given up.
    async fn parts_given_up(link: &Arc<Link>, pipe: &Pipe, n: usize) -> usize {
        let at = Path::from("p");
        let sent = (0..n).map(|_| link.once("put_part", &at, rb::PART_BYTES, pipe.carry(rb::PART_BYTES)));
        futures::future::join_all(sent).await.iter().filter(|r| r.is_err()).count()
    }

    /// 16 parts at once on a 37 Mbit/s uplink: each takes 29 s because the others do, and none is given up, on the first try and on every one after
    /// a smaller flush went through quickly.
    #[tokio::test(start_paused = true)]
    async fn parts_that_share_a_slow_link_are_all_waited_for() {
        let (link, pipe) = (Arc::new(Link::default()), Pipe::new(37_000_000 / 8));
        for _ in 0..3 {
            assert_eq!(parts_given_up(&link, &pipe, 6).await, 0);
            assert_eq!(parts_given_up(&link, &pipe, 16).await, 0);
        }
        assert_eq!(link.0.lock().load, 0, "a request that ended is no longer load");
    }

    /// A link at half the rate the bound assumes: the first 16 are given up, the next 16 are waited for, and a part that goes through alone in
    /// between does not take that wait back.
    #[tokio::test(start_paused = true)]
    async fn a_lone_part_does_not_shorten_the_wait_of_sixteen() {
        let (link, pipe) = (Arc::new(Link::default()), Pipe::new(rb::BYTES_PER_SEC / 2));
        assert_eq!(parts_given_up(&link, &pipe, 16).await, 16);
        assert_eq!(link.0.lock().load, 0, "a request that was given up is no longer load");
        link.once("put", &Path::from("p"), rb::PART_BYTES, pipe.carry(rb::PART_BYTES)).await.expect("a part alone fits its bound");
        assert_eq!(parts_given_up(&link, &pipe, 16).await, 0);
    }

    /// One reply of 16 is lost on a fast link: it is given up one part's bound after the others are done, inside the 30 s an attach's caller waits.
    #[tokio::test(start_paused = true)]
    async fn a_lost_reply_among_many_is_given_up_soon_after_the_others_are_done() {
        let (link, pipe) = (Arc::new(Link::default()), Pipe::new(128 << 20));
        let at = Path::from("p");
        let started = Instant::now();
        let lost = link.once("put_part", &at, rb::PART_BYTES, std::future::pending::<Result<()>>());
        let (lost, others) = tokio::join!(lost, parts_given_up(&link, &pipe, 15));
        assert!(lost.is_err());
        assert_eq!(others, 0);
        let waited = started.elapsed().as_secs();
        assert!((18..=21).contains(&waited), "waited {waited} s");
    }
}
