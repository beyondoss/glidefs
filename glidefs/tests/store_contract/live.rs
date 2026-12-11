//! The live backends, built by the production constructors (`ObjectMetaStore::s3`, `DynamoMetaStore::new`): nothing here is a test double.
//! Only the `live_*` tests (`-- --ignored`) use them.
use glidefs::metastore::dynamo::DynamoMetaStore;
use glidefs::metastore::objects::ObjectMetaStore;
use glidefs::metastore::{MetaStore, Versioned};
use std::sync::Arc;

/// S3 Standard, or an S3 Express directory bucket (`express`), under `glidefs-store-contract/{run}/{ns}/`.
pub fn s3(bucket: &str, express: bool, run: &str, ns: &str) -> Arc<dyn MetaStore> {
    let url: url::Url = format!("s3://{bucket}/glidefs-store-contract/{run}/{ns}").parse().unwrap();
    let opts = if express { vec![("aws_s3_express".to_string(), "true".to_string())] } else { vec![] };
    Arc::new(ObjectMetaStore::s3(&url, opts, None, None).expect("the production store builder"))
}

pub fn dynamo(table: &str) -> DynamoMetaStore {
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into());
    DynamoMetaStore::new(table, &region, "ns", None, vec![], None).expect("AWS credentials")
}

/// Remove every key a store holds (best effort for a test's own run; a failure is the test's to see).
pub async fn clean(store: &dyn MetaStore) {
    for k in store.list("").await.unwrap_or_default() {
        if let Ok(Some(Versioned { etag, .. })) = store.get(&k).await {
            let _ = store.delete_if(&k, &etag).await;
        }
    }
}
