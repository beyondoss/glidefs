//! Google Cloud Storage. A version is the object's generation, a number Google never gives twice to one name, so the store GlideFS holds
//! ([`GcsStore`]) answers it as `e_tag` from every read, write and listing, and takes it back as the condition of a write or a DELETE.
//!
//! `object_store` lists without generations and has no conditional DELETE, and Google's S3-style multipart upload takes no precondition, so
//! listings, conditional DELETEs and large uploads go over the JSON API here, with the store's own credentials and HTTP client.
use super::DeleteTry;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_RANGE, LOCATION};
use object_store::client::{HttpClient, HttpRequest, HttpRequestBody};
use object_store::gcp::GoogleCloudStorage;
use object_store::path::Path;
use object_store::{
    Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result, UpdateVersion, UploadPart,
};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use url::Url;

/// The generation a version label conditions on (`metastore_reply::generation_condition`: never 0, Google's "only if absent").
fn generation(label: &str) -> String {
    glidefs_kernels::metastore_reply::generation_condition(label.parse().ok()).to_string()
}

fn gcs_err(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic { store: "GCS", source: e.into() }
}

fn exists(key: &Path) -> Error {
    Error::AlreadyExists { path: key.to_string(), source: "ifGenerationMatch=0: the object exists".into() }
}

#[derive(Clone, Debug)]
pub struct GcsOps {
    store: Arc<GoogleCloudStorage>,
    base: Url,
    bucket: String,
    http: HttpClient,
}

struct Answer {
    status: u16,
    headers: http::HeaderMap,
    body: Bytes,
}

#[derive(Deserialize)]
struct Object {
    name: String,
    size: String,
    updated: chrono::DateTime<chrono::Utc>,
    generation: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    #[serde(default)]
    items: Vec<Object>,
    #[serde(default)]
    prefixes: Vec<String>,
    next_page_token: Option<String>,
}

impl Object {
    fn meta(self) -> Result<ObjectMeta> {
        Ok(ObjectMeta {
            location: Path::parse(self.name)?,
            last_modified: self.updated,
            size: self.size.parse().map_err(gcs_err)?,
            e_tag: Some(self.generation.clone()),
            version: Some(self.generation),
        })
    }
}

impl GcsOps {
    pub fn new(store: Arc<GoogleCloudStorage>, base: Url, bucket: String, http: HttpClient) -> Self {
        Self { store, base, bucket, http }
    }

    pub(crate) fn store(&self) -> &GoogleCloudStorage {
        &self.store
    }

    /// `<base>/<prefix>/b/<bucket>/o[/<key>]`, the key one escaped segment.
    fn url(&self, prefix: &[&str], key: Option<&Path>) -> std::result::Result<Url, String> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|()| "the Google base URL takes no path".to_string())?
            .pop_if_empty()
            .extend(prefix)
            .extend(["b", &self.bucket, "o"])
            .extend(key.map(|k| k.as_ref()));
        Ok(url)
    }

    async fn send(&self, method: http::Method, url: &Url, headers: &[(http::HeaderName, String)], body: HttpRequestBody) -> std::result::Result<Answer, String> {
        let credential = self.store.credentials().get_credential().await.map_err(|e| e.to_string())?;
        let len = body.content_length();
        let mut req = HttpRequest::new(body);
        *req.method_mut() = method;
        *req.uri_mut() = url.as_str().parse().map_err(|e: http::uri::InvalidUri| e.to_string())?;
        let h = req.headers_mut();
        h.insert(CONTENT_LENGTH, http::HeaderValue::from(len));
        if !credential.bearer.is_empty() {
            h.insert(AUTHORIZATION, http::HeaderValue::from_str(&format!("Bearer {}", credential.bearer)).map_err(|e| e.to_string())?);
        }
        for (k, v) in headers {
            h.insert(k.clone(), http::HeaderValue::from_str(v).map_err(|e| e.to_string())?);
        }
        let (parts, body) = self.http.execute(req).await.map_err(|e| e.to_string())?.into_parts();
        let body = body.bytes().await.map_err(|e| e.to_string())?;
        Ok(Answer { status: parts.status.as_u16(), headers: parts.headers, body })
    }

    pub(super) async fn delete_once(&self, key: &Path, label: &str) -> DeleteTry {
        let mut url = self.url(&["storage", "v1"], Some(key))?;
        // Mutation: the version is not asked for, so the delete is unconditional.
        if !cfg!(feature = "mut_sweep_ignores_version") {
            url.query_pairs_mut().append_pair("ifGenerationMatch", &generation(label));
        }
        let a = self.send(http::Method::DELETE, &url, &[], Bytes::new().into()).await?;
        Ok(match a.status {
            200 | 204 => Ok(true),
            // A missing bucket is a 404 too, and is a fault: only the object's own absence is "gone".
            404 if !String::from_utf8_lossy(&a.body).contains("bucket does not exist") => Ok(true),
            412 => Ok(false),
            s => Err(s),
        })
    }

    /// Open a resumable upload that may only create `key`. Refused at once (`AlreadyExists`) when the object stands.
    pub(super) async fn begin_create_only(&self, key: &Path) -> Result<Box<dyn MultipartUpload>> {
        let mut url = self.url(&["upload", "storage", "v1"], None).map_err(gcs_err)?;
        url.query_pairs_mut().append_pair("uploadType", "resumable").append_pair("name", key.as_ref());
        if !cfg!(feature = "mut_multipart_unconditional") {
            url.query_pairs_mut().append_pair("ifGenerationMatch", "0");
        }
        let a = self.send(http::Method::POST, &url, &[], Bytes::new().into()).await.map_err(gcs_err)?;
        match a.status {
            200 | 201 => {}
            412 => return Err(exists(key)),
            s => return Err(gcs_err(format!("starting a resumable upload returned {s}"))),
        }
        let session = a.headers.get(LOCATION).and_then(|l| l.to_str().ok()).ok_or_else(|| gcs_err("a resumable upload answered no session"))?;
        Ok(Box::new(GcsUpload {
            ops: self.clone(),
            key: key.clone(),
            session: Url::parse(session).map_err(gcs_err)?,
            next: 0,
            sent: Arc::new(Mutex::new(Sent::default())),
            turn: Arc::new(tokio::sync::Notify::new()),
        }))
    }

    /// One listing page, read again (`attempts::Site::ConditionalDelete` tries) while the store does not answer: a read repeats safely.
    async fn page(&self, query: &[(&str, &str)]) -> Result<Page> {
        use glidefs_kernels::attempts::{BACKOFF_START_MS, Next, Site, backoff_after, next_try, status_is_transient};
        let mut url = self.url(&["storage", "v1"], None).map_err(gcs_err)?;
        url.query_pairs_mut().extend_pairs(query).append_pair("fields", "items(name,size,updated,generation),prefixes,nextPageToken");
        let (mut failed, mut wait) = (0u32, BACKOFF_START_MS);
        loop {
            let (transient, why) = match self.send(http::Method::GET, &url, &[], Bytes::new().into()).await {
                Ok(a) if a.status == 200 => return serde_json::from_slice(&a.body).map_err(gcs_err),
                Ok(a) => (status_is_transient(a.status), format!("listing returned {}", a.status)),
                Err(e) => (true, e),
            };
            failed += 1;
            if next_try(Site::ConditionalDelete, failed, transient) == Next::GiveUp {
                return Err(gcs_err(why));
            }
            tokio::time::sleep(Duration::from_millis(wait - rand::random::<u64>() % (wait / 2 + 1))).await;
            wait = backoff_after(wait);
        }
    }

    fn pages(&self, prefix: Option<&Path>, offset: Option<&Path>, delimiter: bool) -> BoxStream<'static, Result<Page>> {
        let mut query: Vec<(&'static str, String)> = Vec::new();
        // `a/b` lists `a/b/c`, never `a/bc`.
        if let Some(p) = prefix.filter(|p| !p.as_ref().is_empty()) {
            query.push(("prefix", format!("{p}/")));
        }
        if let Some(o) = offset {
            query.push(("startOffset", o.to_string()));
        }
        if delimiter {
            query.push(("delimiter", "/".into()));
        }
        let ops = self.clone();
        futures::stream::try_unfold(Some(None::<String>), move |at| {
            let (ops, query) = (ops.clone(), query.clone());
            async move {
                let Some(token) = at else { return Ok(None) };
                let mut q: Vec<(&str, &str)> = query.iter().map(|(k, v)| (*k, v.as_str())).collect();
                if let Some(t) = &token {
                    q.push(("pageToken", t));
                }
                let page = ops.page(&q).await?;
                let next = page.next_page_token.clone().map(Some);
                Ok(Some((page, next)))
            }
        })
        .boxed()
    }
}

/// How far a resumable upload got: parts go in order, each at the byte the last one ended.
#[derive(Debug, Default)]
struct Sent {
    parts: usize,
    bytes: u64,
    /// The last part when it is no whole number of units: `complete` sends it, so nothing before `complete` can make the object appear.
    tail: Option<PutPayload>,
    failed: bool,
}

/// A resumable upload. Its parts are handed over in any order and sent in theirs; only `complete` names the total size, and only then does the
/// object appear, if none stands (`AlreadyExists` otherwise).
#[derive(Debug)]
struct GcsUpload {
    ops: GcsOps,
    key: Path,
    session: Url,
    next: usize,
    sent: Arc<Mutex<Sent>>,
    turn: Arc<tokio::sync::Notify>,
}

/// Google takes a piece of an unfinished upload only in multiples of this.
const PART_UNIT: u64 = 256 * 1024;

/// Whether an unfinished upload holds exactly `end` bytes: a 308 whose `Range` ends there. Google may keep less than it was sent.
fn holds(a: &Answer, end: u64) -> Result<()> {
    let kept = a.headers.get(http::header::RANGE).and_then(|r| r.to_str().ok()).and_then(|r| r.rsplit_once('-')).and_then(|(_, n)| n.parse::<u64>().ok());
    if a.status == 308 && kept == Some(end - 1) { Ok(()) } else { Err(gcs_err(format!("an upload part returned {} holding {kept:?}, not {end} bytes", a.status))) }
}

#[async_trait::async_trait]
impl MultipartUpload for GcsUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.next;
        self.next += 1;
        let (ops, session, sent, turn) = (self.ops.clone(), self.session.clone(), Arc::clone(&self.sent), Arc::clone(&self.turn));
        Box::pin(async move {
            loop {
                let woken = turn.notified();
                tokio::pin!(woken);
                woken.as_mut().enable();
                let mut s = sent.lock().await;
                if s.failed {
                    return Err(gcs_err("an earlier part of this upload failed"));
                }
                if s.parts < part {
                    drop(s);
                    woken.await;
                    continue;
                }
                let len = data.content_length() as u64;
                // A send that is dropped or fails leaves the upload failed: no later part goes out after it.
                s.failed = true;
                let result = if s.tail.is_some() {
                    Err(gcs_err("a part follows one that is no multiple of 256 KiB"))
                } else if len == 0 || !len.is_multiple_of(PART_UNIT) {
                    s.tail = Some(data);
                    Ok(())
                } else {
                    let end = s.bytes + len;
                    let range = format!("bytes {}-{}/*", s.bytes, end - 1);
                    let r = ops.send(http::Method::PUT, &session, &[(CONTENT_RANGE, range)], data.into()).await;
                    r.map_err(gcs_err).and_then(|a| holds(&a, end)).map(|()| s.bytes = end)
                };
                s.parts += 1;
                s.failed = result.is_err();
                drop(s);
                turn.notify_waiters();
                return result;
            }
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let mut s = self.sent.lock().await;
        if s.failed || s.parts != self.next {
            return Err(gcs_err(format!("{} of {} parts landed", s.parts, self.next)));
        }
        let tail = s.tail.take().unwrap_or_default();
        let (from, total) = (s.bytes, s.bytes + tail.content_length() as u64);
        let range = if total == from { format!("bytes */{total}") } else { format!("bytes {from}-{}/{total}", total - 1) };
        let a = self.ops.send(http::Method::PUT, &self.session, &[(CONTENT_RANGE, range)], tail.into()).await.map_err(gcs_err)?;
        match a.status {
            200 | 201 => {
                #[derive(Deserialize)]
                struct Done {
                    generation: String,
                }
                let g = serde_json::from_slice::<Done>(&a.body).map_err(gcs_err)?.generation;
                Ok(PutResult { e_tag: Some(g.clone()), version: Some(g) })
            }
            412 => Err(exists(&self.key)),
            s => Err(gcs_err(format!("finishing a resumable upload returned {s}"))),
        }
    }

    /// Cancel the session (Google answers 499). One that is already gone is done.
    async fn abort(&mut self) -> Result<()> {
        match self.ops.send(http::Method::DELETE, &self.session, &[], Bytes::new().into()).await.map_err(gcs_err)?.status {
            200 | 204 | 404 | 410 | 412 | 499 => Ok(()),
            s => Err(gcs_err(format!("cancelling a resumable upload returned {s}"))),
        }
    }
}

/// The Google store every GlideFS reader and writer holds: `object_store`'s own, except that the version label is the generation everywhere and
/// large uploads are create-only.
#[derive(Debug)]
pub struct GcsStore {
    inner: Arc<GoogleCloudStorage>,
    ops: GcsOps,
}

impl GcsStore {
    pub fn new(inner: Arc<GoogleCloudStorage>, ops: GcsOps) -> Self {
        Self { inner, ops }
    }
}

impl std::fmt::Display for GcsStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for GcsStore {
    async fn put_opts(&self, l: &Path, p: PutPayload, mut o: PutOptions) -> Result<PutResult> {
        if let PutMode::Update(v) = &o.mode {
            // Never 0: `metastore_reply::generation_condition`.
            let held = glidefs_kernels::metastore_reply::generation_condition(v.e_tag.as_deref().and_then(|l| l.parse().ok()));
            o.mode = PutMode::Update(UpdateVersion { e_tag: None, version: Some(held.to_string()) });
        }
        let r = self.inner.put_opts(l, p, o).await?;
        Ok(PutResult { e_tag: r.version.clone(), version: r.version })
    }
    async fn put_multipart_opts(&self, l: &Path, _o: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.ops.begin_create_only(l).await
    }
    async fn get_opts(&self, l: &Path, mut o: GetOptions) -> Result<GetResult> {
        if o.if_match.is_some() {
            return Err(Error::NotSupported { source: "a read conditioned on a generation".into() });
        }
        // Google's reads take no "unless it is at this generation" here, so the version is asked for first: unchanged is the answer as of that HEAD.
        if let Some(label) = o.if_none_match.take() {
            let head = self.inner.head(l).await?;
            if head.version.as_deref() == Some(label.as_str()) {
                return Err(Error::NotModified { path: l.to_string(), source: "the object is at the generation named".into() });
            }
        }
        let mut r = self.inner.get_opts(l, o).await?;
        r.meta.e_tag = r.meta.version.clone();
        Ok(r)
    }
    async fn delete(&self, l: &Path) -> Result<()> {
        self.inner.delete(l).await
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.ops.pages(prefix, None, false).map_ok(|p| futures::stream::iter(p.items.into_iter().map(Object::meta))).try_flatten().boxed()
    }
    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, Result<ObjectMeta>> {
        // Google's offset includes the key named; `object_store`'s does not.
        let after = offset.clone();
        self.ops
            .pages(prefix, Some(offset), false)
            .map_ok(|p| futures::stream::iter(p.items.into_iter().map(Object::meta)))
            .try_flatten()
            .try_filter(move |m| std::future::ready(m.location > after))
            .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let mut out = ListResult { common_prefixes: Vec::new(), objects: Vec::new() };
        let mut pages = self.ops.pages(prefix, None, true);
        while let Some(page) = pages.try_next().await? {
            for p in page.prefixes {
                out.common_prefixes.push(Path::parse(p)?);
            }
            for o in page.items {
                out.objects.push(o.meta()?);
            }
        }
        Ok(out)
    }
    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}
