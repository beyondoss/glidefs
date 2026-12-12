//! The live S3 backend, built by the production constructor (`ObjectMetaStore::s3`): nothing here is a test double. Only the `live_*`
//! tests (`-- --ignored`) use it.
use glidefs::metastore::objects::ObjectMetaStore;
use glidefs::metastore::{MetaStore, Versioned};
use std::sync::Arc;

pub fn run_id() -> String {
    format!("run{:x}-{}", rand::random::<u32>(), std::process::id())
}

fn region() -> String {
    std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into())
}

/// S3 Standard under `glidefs-store-contract/{run}/{ns}/`.
pub fn s3(bucket: &str, run: &str, ns: &str) -> Arc<dyn MetaStore> {
    let url: url::Url = format!("s3://{bucket}/glidefs-store-contract/{run}/{ns}").parse().unwrap();
    Arc::new(ObjectMetaStore::s3(&url, vec![("aws_region".into(), region())], None, None).expect("the production store builder"))
}

/// Remove every key of the run, and fail (panic) if any is left or any removal failed: a leak is a finding.
pub async fn clean_run(bucket: &str, run: &str) {
    let store = s3(bucket, run, "");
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
