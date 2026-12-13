//! The DynamoDB backend's request builders and page loop over `MemDdb` (the API's semantics in memory, shared with `tests/store_contract`). The
//! conformance suite and the pairing tests are in `tests/store_contract/ddb_tests.rs`; these two are the ones a registered mutant must turn red
//! (`scripts/gates/mutants.tsv` runs `glidefs --lib`).
#[path = "../../tests/store_contract/mem_ddb.rs"]
pub(crate) mod mem_ddb;

use super::dynamo::{DdbApi, DdbMetaStore};
use super::{Created, MetaStore};
use async_trait::async_trait;
use bytes::Bytes;
use mem_ddb::MemDdb;
use std::sync::Arc;

/// The S3 side of the sentinel: not reached by these tests.
struct NoS3;

#[async_trait]
impl MetaStore for NoS3 {
    async fn create(&self, _: &str, _: Bytes) -> super::Result<Created> {
        unreachable!("the S3 sentinel")
    }
    async fn put_if(&self, _: &str, _: &str, _: Bytes) -> super::Result<super::Cas> {
        unreachable!("the S3 sentinel")
    }
    async fn delete_if(&self, _: &str, _: &str) -> super::Result<bool> {
        unreachable!("the S3 sentinel")
    }
    async fn get(&self, _: &str) -> super::Result<Option<super::Versioned>> {
        unreachable!("the S3 sentinel")
    }
    async fn list(&self, _: &str) -> super::Result<Vec<String>> {
        unreachable!("the S3 sentinel")
    }
    fn backend(&self) -> &'static str {
        "none"
    }
    fn max_value_bytes(&self) -> usize {
        unreachable!("the S3 sentinel")
    }
}

fn store(api: Arc<MemDdb>) -> DdbMetaStore {
    DdbMetaStore::with_api(api, "t", "pool", Arc::new(NoS3))
}

/// Every read and scan the store sends is `ConsistentRead` (no eventually consistent read anywhere). Red under `mut_ddb_eventual_read`.
#[tokio::test]
async fn the_dynamodb_requests_are_consistent_reads() {
    let api = Arc::new(MemDdb::clean(2));
    let st = store(api.clone());
    let e = match st.create("h/a", Bytes::from_static(b"1")).await.unwrap() {
        Created::Created(e) => e,
        o => panic!("{o:?}"),
    };
    st.get("h/a").await.unwrap();
    st.put_if("h/a", &e, Bytes::from_static(b"2"))
        .await
        .unwrap();
    // the eventually consistent answer of the fake is the previous version: a consistent read must see the write
    assert_eq!(
        st.get("h/a").await.unwrap().unwrap().value,
        Bytes::from_static(b"2")
    );
    st.list("h").await.unwrap();
    for (t, b) in api.log.lock().unwrap().iter() {
        if t == "GetItem" || t == "Scan" {
            assert_eq!(
                b["ConsistentRead"], true,
                "{t} is not a consistent read: {b}"
            );
        }
    }
}

/// LIST is every page: more items than a page holds, found. Red under `mut_ddb_list_stops_at_first_page`.
#[tokio::test]
async fn a_dynamodb_list_follows_every_page() {
    let api = Arc::new(MemDdb::clean(3));
    let st = store(api);
    for i in 0..10 {
        st.create(&format!("h/v{i}"), Bytes::from_static(b"x"))
            .await
            .unwrap();
    }
    st.create("p/other", Bytes::from_static(b"x"))
        .await
        .unwrap();
    let mut got = st.list("h").await.unwrap();
    got.sort();
    assert_eq!(got, (0..10).map(|i| format!("h/v{i}")).collect::<Vec<_>>());
    assert_eq!(st.list("").await.unwrap().len(), 11);
    // whole-segment prefix: `h/v1` is not a prefix of `h/v10`
    assert!(st.list("h/v1").await.unwrap().is_empty());
}
