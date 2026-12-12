//! The live S3 backend, built by the production constructor (`ObjectMetaStore::s3`): nothing here is a test double. Only the `live_*`
//! tests (`-- --ignored`) use it.
use glidefs::metastore::objects::ObjectMetaStore;
use async_trait::async_trait;
use bytes::Bytes;
use glidefs::metastore::{Cas, Created, MetaStore, Result, Versioned};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

pub fn run_id() -> String {
    format!("run{:x}-{}", rand::random::<u32>(), std::process::id())
}

fn region() -> String {
    std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into())
}

/// The hard request budget of one live leg (about 1,000 nominal), the same cap as #237's: past it the leg PANICS, so no change to the suite
/// can quietly turn a low-volume leg into load (rule: never load S3). The production client makes one attempt per call (`max_retries` 0),
/// so a call is one request, except a create, which may read the key back after a refusal (counted as two).
pub const BUDGET: u64 = 1200;

#[derive(Default)]
pub struct Budget(AtomicU64);

impl Budget {
    pub fn spend(&self, n: u64) {
        let t = self.0.fetch_add(n, Relaxed) + n;
        assert!(t <= BUDGET, "a live leg is over its request budget of {BUDGET}: it is low-volume by rule");
    }
    pub fn used(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

/// The production store with every request spent from the leg's [`Budget`].
struct Counted {
    inner: Arc<dyn MetaStore>,
    budget: Arc<Budget>,
}

#[async_trait]
impl MetaStore for Counted {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        self.budget.spend(2);
        self.inner.create(key, value).await
    }
    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        self.budget.spend(1);
        self.inner.put_if(key, etag, value).await
    }
    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        self.budget.spend(1);
        self.inner.delete_if(key, etag).await
    }
    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        self.budget.spend(1);
        self.inner.get(key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.budget.spend(1);
        self.inner.list(prefix).await
    }
    fn backend(&self) -> &'static str {
        self.inner.backend()
    }
}

/// S3 Standard under `glidefs-store-contract/{run}/{ns}/`.
pub fn s3(bucket: &str, run: &str, ns: &str, budget: &Arc<Budget>) -> Arc<dyn MetaStore> {
    let url: url::Url = format!("s3://{bucket}/glidefs-store-contract/{run}/{ns}").parse().unwrap();
    let inner: Arc<dyn MetaStore> = Arc::new(ObjectMetaStore::s3(&url, vec![("aws_region".into(), region())], None, None).expect("the production store builder"));
    Arc::new(Counted { inner, budget: budget.clone() })
}

/// Remove every key of the run, and fail (panic) if any is left or any removal failed: a leak is a finding.
pub async fn clean_run(bucket: &str, run: &str) {
    // its own budget: a leg that died over its cap must still clean up (one request per key, bounded by what the leg wrote)
    let store = s3(bucket, run, "", &Arc::new(Budget::default()));
    let mut failed = Vec::new();
    for k in store.list("").await.unwrap_or_else(|e| panic!("cleanup of run {run}: list failed: {e}")) {
        match store.get(&k).await {
            Ok(Some(Versioned { etag, .. })) => {
                if let Err(e) = store.delete_if(&k, &etag).await {
                    failed.push(format!("{k}: {e}"));
                }
            }
            Ok(None) => {}
            Err(e) => failed.push(format!("{k}: {e}")),
        }
    }
    let left = store.list("").await.unwrap_or_else(|e| panic!("cleanup of run {run}: list failed: {e}"));
    assert!(failed.is_empty() && left.is_empty(), "cleanup of run {run} left {} keys; failures: {failed:?}", left.len());
}
