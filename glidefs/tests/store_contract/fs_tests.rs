//! The production Firestore `MetaStore` (`FsMetaStore`) under the contract, over `MemFs`: the conformance suite with and without faults, the stale
//! incarnation, the pairing and the table clauses. The live leg is `live_firestore_conforms`; the grant gate's tests are `firestore_tests.rs`'s.
use super::backend::{ContractStore, MetaBackend};
use super::fault_store::{FaultStore, Faults};
use super::mem_fs::MemFs;
use super::suite::{SuiteCfg, conformance, conformance_each, stale_incarnation_is_refused};
use bytes::Bytes;
use glidefs::metastore::firestore::{FsApi, FsMetaStore, HttpApi};
use glidefs::metastore::objects::ObjectMetaStore;
use glidefs::metastore::{Failure, MetaStore};
use object_store::path::Path;
use std::sync::Arc;
use std::time::Duration;

fn bucket() -> Arc<dyn MetaStore> {
    let s = FaultStore::new(1, Faults::NONE, None);
    Arc::new(ObjectMetaStore::new(Arc::new(s.clone()), Arc::new(s), Path::from("p")))
}

fn store(api: Arc<dyn FsApi>) -> Arc<FsMetaStore> {
    Arc::new(FsMetaStore::with_api(api, "p", "d", "pool", bucket()).unwrap())
}

fn contract(api: Arc<MemFs>) -> Arc<dyn ContractStore> {
    Arc::new(MetaBackend(store(api)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_firestore_store_conforms_under_faults() {
    let cfg = SuiteCfg { histories: 120, metastore: true, ..SuiteCfg::CI };
    let sum = conformance(cfg, |seed| contract(Arc::new(MemFs::new(seed, 0.05, 0.05)))).await.unwrap_or_else(|v| panic!("Firestore broke the contract:\n{}", v.0));
    assert!(sum.ambiguous >= 20, "only {} ambiguous calls in {} histories", sum.ambiguous, sum.histories);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_firestore_store_conforms_without_faults() {
    let cfg = SuiteCfg { histories: 60, seed: 5000, metastore: true, ..SuiteCfg::CI };
    let sum = conformance(cfg, |seed| contract(Arc::new(MemFs::clean(seed)))).await.unwrap_or_else(|v| panic!("{}", v.0));
    assert_eq!(sum.ambiguous, 0);
}

#[tokio::test]
async fn a_stale_incarnation_is_refused() {
    stale_incarnation_is_refused(contract(Arc::new(MemFs::clean(1))).as_ref(), 100).await.unwrap();
}

#[tokio::test]
async fn a_value_over_the_limit_is_refused_and_the_largest_fits() {
    let st = store(Arc::new(MemFs::clean(2)));
    let max = st.max_value_bytes();
    assert!(matches!(st.create("h/a", Bytes::from(vec![7u8; 400 * 1024])).await, Err(Failure::Refused(_))));
    st.create("h/b", Bytes::from(vec![7u8; max - 256])).await.unwrap();
}

#[tokio::test]
async fn a_paired_database_serves_and_another_under_its_name_does_not() {
    let api = Arc::new(MemFs::clean(3));
    let st = store(api.clone());
    assert!(st.check_pair().await.is_err());
    st.pair().await.unwrap();
    st.pair().await.unwrap(); // idempotent
    assert!(st.list("").await.unwrap().is_empty(), "the sentinel is not a key of the store");
    st.connect(Duration::from_millis(1), Duration::from_millis(1)).await.unwrap();
    glidefs::metastore::probe::startup(st.as_ref(), ".glidefs_probe", Duration::from_millis(1), Duration::from_millis(1)).await.unwrap();
    api.replace_same_name("22222222-2222-4222-8222-222222222222");
    assert!(st.check_pair().await.unwrap_err().to_string().contains("not the one"));
    st.repair().await.unwrap();
    st.before_grant().await.unwrap();
}

#[tokio::test]
async fn an_unprotected_or_expiring_database_is_refused() {
    let api = Arc::new(MemFs::clean(4));
    let st = store(api.clone());
    st.check_table().await.unwrap();
    api.st.lock().unwrap().protected = false;
    assert!(st.check_table().await.unwrap_err().to_string().contains("deletion protection"));
    {
        let mut s = api.st.lock().unwrap();
        (s.protected, s.ttl) = (true, true);
    }
    assert!(st.check_table().await.unwrap_err().to_string().contains("TTL"));
}

#[test]
fn a_name_that_is_no_collection_or_database_is_refused() {
    for (project, database, pool) in [("p", "d", "a/b"), ("p", "d", "__x__"), ("p", "d", ""), ("p", "a?b", "pool"), ("(default)", "d", "pool")] {
        assert!(FsMetaStore::with_api(Arc::new(MemFs::clean(1)), project, database, pool, bucket()).is_err(), "{project} {database} {pool}");
    }
    FsMetaStore::with_api(Arc::new(MemFs::clean(1)), "p", "(default)", "pool", bucket()).unwrap();
}

/// Remove every document of a live run's collection, its sentinel too.
async fn clean(api: &dyn FsApi, db: &str, pool: &str) -> Result<(), String> {
    loop {
        let (st, v) = api.call(&format!("{db}/documents/{pool}"), &[("pageSize", "300"), ("mask.fieldPaths", "w")], None).await?;
        if st != 200 {
            return Err(format!("{st} {v}"));
        }
        let Some(docs) = v["documents"].as_array() else { return Ok(()) };
        let writes: Vec<_> = docs.iter().map(|d| serde_json::json!({ "delete": d["name"] })).collect();
        let (st, v) = api.call(&format!("{db}/documents:commit"), &[], Some(serde_json::json!({ "writes": writes }))).await?;
        if st != 200 {
            return Err(format!("{st} {v}"));
        }
    }
}

/// The production store on a real database: `GLIDEFS_FIRESTORE_TEST=<project>/<database>`, the credentials of `GLIDEFS_STORE_TEST_OPTIONS`, a
/// collection of its own. The contract suite, the stale incarnation, the pairing, the startup probe and grants.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: Firestore (GLIDEFS_FIRESTORE_TEST)"]
async fn live_firestore_conforms() {
    let at = std::env::var("GLIDEFS_FIRESTORE_TEST").expect("GLIDEFS_FIRESTORE_TEST=<project>/<database>");
    let (project, database) = at.split_once('/').unwrap();
    let options: std::collections::BTreeMap<String, String> = serde_json::from_str(&std::env::var("GLIDEFS_STORE_TEST_OPTIONS").unwrap_or("{}".into())).unwrap();
    let api = Arc::new(HttpApi::new(options.into_iter().collect(), None, None).unwrap());
    let (db, pool) = (format!("projects/{project}/databases/{database}"), format!("contract-{}", super::live::run_id()));
    let st = Arc::new(FsMetaStore::with_api(api.clone(), project, database, &pool, bucket()).unwrap());
    let run = tokio::spawn({
        let (st, api, db, pool) = (st.clone(), api.clone(), db.clone(), pool.clone());
        async move {
            let cfg = SuiteCfg { histories: 20, metastore: true, ..SuiteCfg::CI };
            let sum = conformance_each(cfg, |_| Arc::new(MetaBackend(st.clone())), |_| clean(api.as_ref(), &db, &pool)).await.unwrap_or_else(|v| panic!("Firestore broke the contract:\n{}", v.0));
            eprintln!("Firestore: {sum:?}");
            assert!(sum.ambiguous * 5 <= sum.calls, "a run of mostly errors proves nothing: {sum:?}");
            sum.landed_at_least(&["put:create", "put:if-match", "delete-if"], 3).unwrap();
            stale_incarnation_is_refused(&MetaBackend(st.clone()), 1 << 41).await.unwrap();
            clean(api.as_ref(), &db, &pool).await.unwrap();
            st.create("h/big", Bytes::from(vec![7u8; st.max_value_bytes() - 512])).await.unwrap();
            clean(api.as_ref(), &db, &pool).await.unwrap();
            st.pair().await.unwrap();
            st.connect(Duration::from_secs(1), Duration::from_secs(1)).await.unwrap();
            glidefs::metastore::probe::startup(st.as_ref(), ".glidefs_probe", Duration::from_secs(1), Duration::from_secs(1)).await.unwrap();
            let t = std::time::Instant::now();
            for _ in 0..100 {
                st.before_grant().await.unwrap();
            }
            eprintln!("Firestore: 100 grant checks in {:?}", t.elapsed());
        }
    })
    .await;
    clean(api.as_ref(), &db, &pool).await.unwrap_or_else(|e| panic!("cleanup failed: {e}"));
    run.unwrap();
}
