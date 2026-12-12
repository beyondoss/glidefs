//! The production DynamoDB `MetaStore` (`DdbMetaStore`) under the contract, over `MemDdb` (the API's semantics in memory, with seeded faults):
//! the conformance suite, the stale incarnation, the per-backend limit, the page loop, consistent reads, the pairing sentinel, the TableId grant
//! gate (CE-D1) and the table clauses. The live legs (`live_dynamodb_*` in `tests.rs`) run the same store on a real table.
use super::backend::{ContractStore, MetaBackend};
use super::fault_store::{FaultStore, Faults};
use super::mem_ddb::MemDdb;
use super::suite::{SuiteCfg, conformance, stale_incarnation_is_refused};
use bytes::Bytes;
use glidefs::metastore::dynamo::DdbMetaStore;
use glidefs::metastore::objects::ObjectMetaStore;
use glidefs::metastore::{Created, Failure, MetaStore};
use object_store::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

fn s3() -> Arc<dyn MetaStore> {
    let s = FaultStore::new(1, Faults::NONE, None);
    Arc::new(ObjectMetaStore::new(Arc::new(s.clone()), Arc::new(s), Path::from("p")))
}

fn store(api: Arc<MemDdb>) -> Arc<DdbMetaStore> {
    Arc::new(DdbMetaStore::with_api(api, "t", "pool", s3()))
}

fn contract(api: Arc<MemDdb>) -> Arc<dyn ContractStore> {
    Arc::new(MetaBackend(store(api)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_dynamodb_store_conforms_under_faults() {
    let cfg = SuiteCfg { histories: 120, metastore: true, ..SuiteCfg::CI };
    let apis = std::sync::Mutex::new(Vec::new());
    let sum = conformance(cfg, |seed| {
        let a = Arc::new(MemDdb::new(seed, 0.05, 0.05, 3));
        apis.lock().unwrap().push(a.clone());
        contract(a)
    })
    .await
    .unwrap_or_else(|v| panic!("DynamoDB broke the contract:\n{}", v.0));
    assert!(sum.ambiguous >= 20, "only {} ambiguous calls in {} histories", sum.ambiguous, sum.histories);
    assert!(apis.lock().unwrap().iter().map(|a| a.calls.load(Relaxed)).sum::<u64>() > 1000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_dynamodb_store_conforms_without_faults() {
    let cfg = SuiteCfg { histories: 60, seed: 5000, metastore: true, ..SuiteCfg::CI };
    let sum = conformance(cfg, |seed| contract(Arc::new(MemDdb::new(seed, 0.0, 0.0, 3)))).await.unwrap_or_else(|v| panic!("{}", v.0));
    assert_eq!(sum.ambiguous, 0);
}

/// D18, C15: a purge and re-create restarts `ver` at 1 under a new incarnation; the stale holder's `(ver, inc)` is refused. Red under
/// `mut_ddb_condition_drops_inc`.
#[tokio::test]
async fn a_stale_incarnation_is_refused() {
    let c = contract(Arc::new(MemDdb::clean(1)));
    stale_incarnation_is_refused(c.as_ref(), 100).await.unwrap();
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

/// LIST is every page: more items than a page hold, found; an error on a later page is no listing. Red under `mut_ddb_list_stops_at_first_page`.
#[tokio::test]
async fn a_dynamodb_list_follows_every_page() {
    let api = Arc::new(MemDdb::clean(3));
    let st = store(api.clone());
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

#[tokio::test]
async fn the_limit_is_the_items_and_a_value_over_it_is_refused() {
    let api = Arc::new(MemDdb::clean(4));
    let st = store(api);
    let max = st.max_value_bytes();
    assert!(max > glidefs::metastore::MAX_VALUE_BYTES && max < 400 * 1024);
    assert!(matches!(st.create("h/a", Bytes::from(vec![7u8; 400 * 1024])).await, Err(Failure::Refused(_))));
    assert!(st.create("h/b", Bytes::from(vec![7u8; max - 64])).await.is_ok());
}

#[tokio::test]
async fn the_pair_key_is_reserved_and_never_listed() {
    let api = Arc::new(MemDdb::clean(5));
    let st = store(api);
    assert!(matches!(st.create("__pair__", Bytes::from_static(b"x")).await, Err(Failure::Refused(_))));
    st.pair().await.unwrap();
    assert!(st.list("").await.unwrap().is_empty(), "the sentinel is not a key of the store");
}

// ---- pairing (CE-H, CE-I) and the grant gate (CE-D1) ----

#[tokio::test]
async fn a_paired_table_is_served_and_a_restored_one_is_not() {
    let api = Arc::new(MemDdb::clean(6));
    let st = store(api.clone());
    // no sentinel yet: unpaired (an explicit pairing is the first act)
    assert!(st.check_pair().await.is_err());
    st.pair().await.unwrap();
    st.pair().await.unwrap(); // idempotent
    st.check_pair().await.unwrap();
    // a restore is a new table with a new TableId (the items, and so the sentinel copy, come back)
    api.restore_same_name("22222222-2222-4222-8222-222222222222");
    let e = st.check_pair().await.unwrap_err();
    assert!(e.to_string().contains("not the one"), "{e}");
    // the operator's re-pair accepts the loss
    st.repair().await.unwrap();
    st.check_pair().await.unwrap();
}

#[tokio::test]
async fn an_s3_pool_sentinel_or_a_non_empty_head_store_refuses_the_first_pairing() {
    let api = Arc::new(MemDdb::clean(7));
    let st = store(api);
    st.create("h/a", Bytes::from_static(b"x")).await.unwrap();
    // heads exist: the first pairing is refused (CE-I) with a reason, so the check stays unpaired
    assert!(st.pair().await.unwrap_err().to_string().contains("first pairing refused"));
    assert!(st.check_pair().await.is_err());
}

/// CE-D1: a process that runs ACROSS a same-name restore refuses its next grant, at once and for ever (until re-paired).
#[tokio::test]
async fn a_grant_after_a_same_name_restore_is_refused() {
    let api = Arc::new(MemDdb::clean(8));
    let st = store(api.clone());
    st.pair().await.unwrap();
    st.before_grant().await.unwrap();
    api.restore_same_name("33333333-3333-4333-8333-333333333333");
    assert!(matches!(st.before_grant().await, Err(Failure::Refused(_))));
    assert!(matches!(st.before_grant().await, Err(Failure::Refused(_))), "the refusal latches");
    st.repair().await.unwrap();
    st.before_grant().await.unwrap();
}

/// A table that cannot be described is waited out (ambiguous), never a grant and never a latch.
#[tokio::test]
async fn a_grant_waits_for_a_table_that_cannot_be_described() {
    let api = Arc::new(MemDdb::clean(9));
    let st = store(api.clone());
    st.pair().await.unwrap();
    api.set_table(|_, _, _, _, f| *f = true);
    assert!(matches!(st.before_grant().await, Err(Failure::Ambiguous(_))));
    api.set_table(|_, _, _, _, f| *f = false);
    st.before_grant().await.unwrap();
}

/// Single flight: every grant asked while a validation runs waits for one that began after it was asked (one DescribeTable serves them).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_grants_share_validations() {
    let api = Arc::new(MemDdb::clean(10));
    let st = store(api.clone());
    st.pair().await.unwrap();
    let before = api.describes.load(Relaxed);
    let mut js = vec![];
    for _ in 0..64 {
        let s = st.clone();
        js.push(tokio::spawn(async move { s.before_grant().await }));
    }
    for j in js {
        j.await.unwrap().unwrap();
    }
    let used = api.describes.load(Relaxed) - before;
    assert!(used >= 1 && used < 64, "{used} DescribeTable calls for 64 grants");
}

// ---- the table clauses of the startup probe (K11) ----

#[tokio::test]
async fn the_table_clauses_are_probed() {
    let api = Arc::new(MemDdb::clean(11));
    let st = store(api.clone());
    st.check_table().await.unwrap();
    api.set_table(|_, _, _, ttl, _| *ttl = "ENABLED");
    assert!(st.check_table().await.unwrap_err().to_string().contains("TTL"));
    api.set_table(|_, _, p, ttl, _| {
        *ttl = "DISABLED";
        *p = false;
    });
    assert!(st.check_table().await.unwrap_err().to_string().contains("deletion protection"));
    api.set_table(|_, status, p, _, _| {
        *p = true;
        *status = "CREATING";
    });
    assert!(st.check_table().await.unwrap_err().to_string().contains("not ACTIVE"), "a table still being created is waited out, not refused");
}

/// The contract clauses of the startup probe pass on the production DynamoDB store.
#[tokio::test]
async fn the_startup_probe_passes() {
    let api = Arc::new(MemDdb::clean(12));
    let st = store(api);
    glidefs::metastore::probe::run_once(st.as_ref(), ".probe").await.unwrap();
}
