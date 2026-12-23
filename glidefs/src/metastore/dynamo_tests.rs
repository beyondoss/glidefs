//! The DynamoDB backend's request builders and page loop over `MemDdb` (the API's semantics in memory, shared with `tests/store_contract`). The
//! conformance suite and the pairing tests are in `tests/store_contract/ddb_tests.rs`; these two are the ones a registered mutant must turn red
//! (`scripts/gates/mutants.tsv` runs `glidefs --lib`).
#[path = "../../tests/store_contract/mem_ddb.rs"]
pub(crate) mod mem_ddb;

use super::dynamo::{DdbApi, DdbMetaStore, HttpApi, etag_of};
use super::{Created, Failure, MetaStore};
use async_trait::async_trait;
use bytes::Bytes;
use mem_ddb::MemDdb;
use std::sync::Arc;
use std::time::Duration;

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
    st.put_if("h/a", &e, Bytes::from_static(b"2")).await.unwrap();
    // the eventually consistent answer of the fake is the previous version: a consistent read must see the write
    assert_eq!(st.get("h/a").await.unwrap().unwrap().value, Bytes::from_static(b"2"));
    st.list("h").await.unwrap();
    for (t, b) in api.log.lock().unwrap().iter() {
        if t == "GetItem" || t == "Scan" {
            assert_eq!(b["ConsistentRead"], true, "{t} is not a consistent read: {b}");
        }
    }
}

/// LIST is every page: more items than a page holds, found. Red under `mut_ddb_list_stops_at_first_page`.
#[tokio::test]
async fn a_dynamodb_list_follows_every_page() {
    let api = Arc::new(MemDdb::clean(3));
    let st = store(api);
    for i in 0..10 {
        st.create(&format!("h/v{i}"), Bytes::from_static(b"x")).await.unwrap();
    }
    st.create("p/other", Bytes::from_static(b"x")).await.unwrap();
    let mut got = st.list("h").await.unwrap();
    got.sort();
    assert_eq!(got, (0..10).map(|i| format!("h/v{i}")).collect::<Vec<_>>());
    assert_eq!(st.list("").await.unwrap().len(), 11);
    // whole-segment prefix: `h/v1` is not a prefix of `h/v10`
    assert!(st.list("h/v1").await.unwrap().is_empty());
}

/// Every head request (the writes, the get, the scan) to an endpoint that takes it and never answers is `Ambiguous` at 10 s, under the
/// daemon's 300 s upload bound. Red under `mut_head_write_unbounded`.
#[tokio::test]
async fn an_unanswered_dynamodb_head_request_is_ambiguous_at_ten_seconds() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((c, _)) = listener.accept().await {
            held.push(c);
        }
    });
    let keys = [("aws_access_key_id", "k"), ("aws_secret_access_key", "s")].map(|(k, v)| (k.to_string(), v.to_string()));
    let api = HttpApi::new(keys.into(), Some("us-east-1".into()), None, Some(Duration::from_secs(300))).unwrap().at(url);
    let st = DdbMetaStore::with_api(Arc::new(api), "t", "pool", Arc::new(NoS3));
    let etag = etag_of(1, 1);
    let start = std::time::Instant::now();
    let calls = async {
        tokio::join!(
            st.create("h/a", Bytes::from_static(b"1")),
            st.put_if("h/a", &etag, Bytes::from_static(b"2")),
            st.delete_if("h/a", &etag),
            st.get("h/a"),
            st.list("h"),
        )
    };
    let (create, put_if, delete_if, get, list) = tokio::time::timeout(Duration::from_secs(20), calls).await.expect("a head request outlived its bound by 10 s");
    assert!(start.elapsed() >= Duration::from_secs(9), "the calls ended before the bound: {:?}", start.elapsed());
    assert!(matches!(create, Err(Failure::Ambiguous(_))), "create: {create:?}");
    assert!(matches!(put_if, Err(Failure::Ambiguous(_))), "put_if: {put_if:?}");
    assert!(matches!(delete_if, Err(Failure::Ambiguous(_))), "delete_if: {delete_if:?}");
    assert!(matches!(get, Err(Failure::Ambiguous(_))), "get: {get:?}");
    assert!(matches!(list, Err(Failure::Ambiguous(_))), "list: {list:?}");
}

/// `MemDdb` whose first DescribeTable never answers.
struct FirstDescribeHangs {
    db: MemDdb,
    asked: tokio::sync::Notify,
    hung: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl DdbApi for FirstDescribeHangs {
    async fn call(&self, target: &str, body: serde_json::Value) -> Result<(u16, serde_json::Value), String> {
        if target == "DescribeTable" && !self.hung.swap(true, std::sync::atomic::Ordering::Relaxed) {
            self.asked.notify_one();
            std::future::pending::<()>().await;
        }
        self.db.call(target, body).await
    }
}

/// A caller that hangs up while the table is being checked for its grant takes nothing with it: one already waiting for that check is granted, and
/// so is one that asks later. (The server drops the request of a closed connection where it stands; every attach, wake and drain of the node asks here.)
#[tokio::test]
async fn a_grant_dropped_in_its_check_leaves_the_next_ones_to_theirs() {
    let db = MemDdb::clean(4);
    // The table id of a store that has not been paired, so the check matches without the S3 sentinel.
    db.restore_same_name("00000000-0000-0000-0000-000000000000");
    let api = Arc::new(FirstDescribeHangs { db, asked: Default::default(), hung: Default::default() });
    let st = Arc::new(DdbMetaStore::with_api(api.clone(), "t", "pool", Arc::new(NoS3)));
    let grant = |st: &Arc<DdbMetaStore>| {
        let st = Arc::clone(st);
        tokio::spawn(async move { st.before_grant().await })
    };
    let first = grant(&st);
    api.asked.notified().await;
    let waiting = grant(&st);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "one check runs at a time");
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    for (what, g) in [("the grant that was waiting", waiting), ("a later grant", grant(&st))] {
        let Ok(answer) = tokio::time::timeout(Duration::from_secs(5), g).await else { panic!("{what} waits for a check nobody runs") };
        answer.unwrap().unwrap();
    }
}
