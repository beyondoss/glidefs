//! A journalled object store: the Rust analogue of the crash-replay harness's S3 stub journal (`tests/crash_replay/s3stub.py`).
//!
//! Every mutation that LANDS (a put that passed its precondition, a delete, a copy, a completed multipart upload) is appended, in the
//! order the store applied it, under one lock, so the order is exact. The crash state "after mutation k" is the state before the
//! recording began plus the first k records: what S3 holds when the process dies between its k-th and (k+1)-th mutation. A reply
//! lost on the wire is the same state (the mutation landed, the caller never heard): the retry runs on it.
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Clone, Debug)]
pub struct Rec {
    pub key: Path,
    /// `None`: the key was deleted.
    pub data: Option<Bytes>,
}

#[derive(Debug, Default)]
struct Log {
    recording: bool,
    base: Vec<(Path, Bytes)>,
    recs: Vec<Rec>,
}

#[derive(Debug)]
pub struct JournalStore {
    inner: Arc<InMemory>,
    log: Arc<Mutex<Log>>,
}

impl JournalStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()),
            log: Arc::new(Mutex::new(Log::default())),
        })
    }

    /// Start recording: the store as it is now is the base every crash state builds on.
    pub async fn begin(&self) {
        use futures::TryStreamExt;
        let mut log = self.log.lock().await;
        let metas: Vec<ObjectMeta> = self
            .inner
            .list(None)
            .try_collect()
            .await
            .expect("list base");
        let mut base = Vec::with_capacity(metas.len());
        for m in metas {
            let data = self
                .inner
                .get(&m.location)
                .await
                .expect("get base")
                .bytes()
                .await
                .expect("read base");
            base.push((m.location, data));
        }
        *log = Log {
            recording: true,
            base,
            recs: Vec::new(),
        };
    }

    /// How many mutations the recorded operation landed.
    pub async fn len(&self) -> usize {
        self.log.lock().await.recs.len()
    }

    /// The first `k` records of the operation, in order (for a failure message).
    pub async fn trail(&self) -> Vec<String> {
        let log = self.log.lock().await;
        log.recs
            .iter()
            .map(|r| format!("{} {}", if r.data.is_some() { "PUT" } else { "DEL" }, r.key))
            .collect()
    }

    /// The store a restarted node finds when the process died after the `k`-th mutation landed.
    pub async fn state_at(&self, k: usize) -> Arc<InMemory> {
        let log = self.log.lock().await;
        assert!(k <= log.recs.len());
        let s = Arc::new(InMemory::new());
        for (p, d) in &log.base {
            s.put(p, PutPayload::from(d.clone()))
                .await
                .expect("replay base");
        }
        for r in &log.recs[..k] {
            match &r.data {
                Some(d) => {
                    s.put(&r.key, PutPayload::from(d.clone()))
                        .await
                        .expect("replay put");
                }
                None => match s.delete(&r.key).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => panic!("replay delete {}: {e}", r.key),
                },
            }
        }
        s
    }

    async fn record(log: &mut Log, key: &Path, data: Option<Bytes>) {
        if log.recording {
            log.recs.push(Rec {
                key: key.clone(),
                data,
            });
        }
    }
}

impl std::fmt::Display for JournalStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JournalStore")
    }
}

struct JournalUpload {
    inner: Box<dyn MultipartUpload>,
    store: Arc<InMemory>,
    log: Arc<Mutex<Log>>,
    key: Path,
}

impl std::fmt::Debug for JournalUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JournalUpload({})", self.key)
    }
}

#[async_trait]
impl MultipartUpload for JournalUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let mut log = self.log.lock().await;
        let r = self.inner.complete().await?;
        let data = self.store.get(&self.key).await?.bytes().await?;
        JournalStore::record(&mut log, &self.key, Some(data)).await;
        Ok(r)
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for JournalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let mut log = self.log.lock().await;
        let data = Bytes::from(payload.clone());
        let r = self.inner.put_opts(location, payload, opts).await?;
        Self::record(&mut log, location, Some(data)).await;
        Ok(r)
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(JournalUpload {
            inner,
            store: Arc::clone(&self.inner),
            log: Arc::clone(&self.log),
            key: location.clone(),
        }))
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }
    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        let mut log = self.log.lock().await;
        let existed = self.inner.head(location).await.is_ok();
        self.inner.delete(location).await?;
        if existed {
            Self::record(&mut log, location, None).await;
        }
        Ok(())
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let mut log = self.log.lock().await;
        self.inner.copy(from, to).await?;
        let data = self.inner.get(to).await?.bytes().await?;
        Self::record(&mut log, to, Some(data)).await;
        Ok(())
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let mut log = self.log.lock().await;
        self.inner.copy_if_not_exists(from, to).await?;
        let data = self.inner.get(to).await?.bytes().await?;
        Self::record(&mut log, to, Some(data)).await;
        Ok(())
    }
}
