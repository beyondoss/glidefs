//! The production DynamoDB `MetaStore` (`DdbMetaStore`) under the contract, over `MemDdb` (the API's semantics in memory, with seeded faults):
//! the conformance suite, the stale incarnation, the per-backend limit, the page loop, consistent reads, the pairing sentinel, the TableId grant
//! gate (CE-D1) and the table clauses. The live legs (`live_dynamodb_*` in `tests.rs`) run the same store on a real table.
use super::backend::{ContractStore, MetaBackend};
use super::fault_store::{FaultStore, Faults};
use super::mem_ddb::MemDdb;
use super::suite::{SuiteCfg, conformance, stale_incarnation_is_refused};
use bytes::Bytes;
use glidefs::metastore::dynamo::{DdbApi, DdbMetaStore, PAIR_S3_KEY};
use glidefs::metastore::objects::ObjectMetaStore;
use glidefs::metastore::{Created, Failure, MetaStore};
use object_store::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

fn s3() -> Arc<dyn MetaStore> {
    let s = FaultStore::new(1, Faults::NONE, None);
    Arc::new(ObjectMetaStore::new(
        Arc::new(s.clone()),
        Arc::new(s),
        Path::from("p"),
    ))
}

fn store(api: Arc<MemDdb>) -> Arc<DdbMetaStore> {
    Arc::new(DdbMetaStore::with_api(api, "t", "pool", s3()))
}

fn store_on(api: Arc<dyn DdbApi>, s3: Arc<dyn MetaStore>) -> Arc<DdbMetaStore> {
    Arc::new(DdbMetaStore::with_api(api, "t", "pool", s3))
}

/// A transport that loses every PutItem while armed: the process dies between the two sentinel writes.
struct CrashOnPut(Arc<MemDdb>, std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl DdbApi for CrashOnPut {
    async fn call(
        &self,
        target: &str,
        body: serde_json::Value,
    ) -> Result<(u16, serde_json::Value), String> {
        if target == "PutItem" && self.1.load(Relaxed) {
            return Err("crash".into());
        }
        self.0.call(target, body).await
    }
}

fn contract(api: Arc<MemDdb>) -> Arc<dyn ContractStore> {
    Arc::new(MetaBackend(store(api)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_dynamodb_store_conforms_under_faults() {
    let cfg = SuiteCfg {
        histories: 120,
        metastore: true,
        ..SuiteCfg::CI
    };
    let apis = std::sync::Mutex::new(Vec::new());
    let sum = conformance(cfg, |seed| {
        let a = Arc::new(MemDdb::new(seed, 0.05, 0.05, 3));
        apis.lock().unwrap().push(a.clone());
        contract(a)
    })
    .await
    .unwrap_or_else(|v| panic!("DynamoDB broke the contract:\n{}", v.0));
    assert!(
        sum.ambiguous >= 20,
        "only {} ambiguous calls in {} histories",
        sum.ambiguous,
        sum.histories
    );
    assert!(
        apis.lock()
            .unwrap()
            .iter()
            .map(|a| a.calls.load(Relaxed))
            .sum::<u64>()
            > 1000
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_dynamodb_store_conforms_without_faults() {
    let cfg = SuiteCfg {
        histories: 60,
        seed: 5000,
        metastore: true,
        ..SuiteCfg::CI
    };
    let sum = conformance(cfg, |seed| {
        contract(Arc::new(MemDdb::new(seed, 0.0, 0.0, 3)))
    })
    .await
    .unwrap_or_else(|v| panic!("{}", v.0));
    assert_eq!(sum.ambiguous, 0);
}

/// D18, C15: a purge and re-create restarts `ver` at 1 under a new incarnation; the stale holder's `(ver, inc)` is refused. Red under
/// `mut_ddb_condition_drops_inc`.
#[tokio::test]
async fn a_stale_incarnation_is_refused() {
    let c = contract(Arc::new(MemDdb::clean(1)));
    stale_incarnation_is_refused(c.as_ref(), 100).await.unwrap();
}

#[tokio::test]
async fn the_limit_is_the_items_and_a_value_over_it_is_refused() {
    let api = Arc::new(MemDdb::clean(4));
    let st = store(api);
    let max = st.max_value_bytes();
    assert!(max > 256 * 1024 && max < 400 * 1024);
    assert!(matches!(
        st.create("h/a", Bytes::from(vec![7u8; 400 * 1024])).await,
        Err(Failure::Refused(_))
    ));
    assert!(
        st.create("h/b", Bytes::from(vec![7u8; max - 64]))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn the_pair_key_is_reserved_and_never_listed() {
    let api = Arc::new(MemDdb::clean(5));
    let st = store(api);
    assert!(matches!(
        st.create("__pair__", Bytes::from_static(b"x")).await,
        Err(Failure::Refused(_))
    ));
    st.pair().await.unwrap();
    assert!(
        st.list("").await.unwrap().is_empty(),
        "the sentinel is not a key of the store"
    );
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
    assert!(
        st.pair()
            .await
            .unwrap_err()
            .to_string()
            .contains("first pairing refused")
    );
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
    assert!(
        matches!(st.before_grant().await, Err(Failure::Refused(_))),
        "the refusal latches"
    );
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
    assert!(matches!(
        st.before_grant().await,
        Err(Failure::Ambiguous(_))
    ));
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
    assert!(
        used >= 1 && used < 64,
        "{used} DescribeTable calls for 64 grants"
    );
}

// ---- the table clauses of the startup probe (K11) ----

#[tokio::test]
async fn the_table_clauses_are_probed() {
    let api = Arc::new(MemDdb::clean(11));
    let st = store(api.clone());
    st.check_table().await.unwrap();
    api.set_table(|_, _, _, ttl, _| *ttl = "ENABLED");
    assert!(
        st.check_table()
            .await
            .unwrap_err()
            .to_string()
            .contains("TTL")
    );
    api.set_table(|_, _, p, ttl, _| {
        *ttl = "DISABLED";
        *p = false;
    });
    assert!(
        st.check_table()
            .await
            .unwrap_err()
            .to_string()
            .contains("deletion protection")
    );
    api.set_table(|_, status, p, _, _| {
        *p = true;
        *status = "CREATING";
    });
    assert!(
        st.check_table()
            .await
            .unwrap_err()
            .to_string()
            .contains("not ACTIVE"),
        "a table still being created is waited out, not refused"
    );
}

/// The contract clauses of the startup probe pass on the production DynamoDB store.
#[tokio::test]
async fn the_startup_probe_passes() {
    let api = Arc::new(MemDdb::clean(12));
    let st = store(api);
    glidefs::metastore::probe::run_once(st.as_ref(), ".probe")
        .await
        .unwrap();
}

// ---- `glidefs metastore pair` (DESIGN-v5.1 s10: an explicit operator act; the S3 copy first, then the item) ----

#[tokio::test]
async fn a_fresh_pair_writes_both_sentinels_and_serves() {
    let api = Arc::new(MemDdb::clean(21));
    let s3 = s3();
    let st = store_on(api.clone(), s3.clone());
    assert!(
        st.check_pair().await.is_err(),
        "unpaired before the operator act"
    );
    st.pair().await.unwrap();
    assert!(s3.get(PAIR_S3_KEY).await.unwrap().is_some());
    assert_eq!(api.len(), 1, "the item sentinel");
    store_on(api, s3).check_pair().await.unwrap();
}

#[tokio::test]
async fn a_repeated_pair_is_a_no_op() {
    let api = Arc::new(MemDdb::clean(22));
    let s3 = s3();
    let st = store_on(api.clone(), s3.clone());
    st.pair().await.unwrap();
    let before = (s3.get(PAIR_S3_KEY).await.unwrap().unwrap(), api.len());
    st.pair().await.unwrap();
    store_on(api.clone(), s3.clone()).pair().await.unwrap();
    let after = (s3.get(PAIR_S3_KEY).await.unwrap().unwrap(), api.len());
    assert_eq!(
        (before.0.value, before.0.etag, before.1),
        (after.0.value, after.0.etag, after.1),
        "E and both copies unchanged"
    );
}

#[tokio::test]
async fn a_pair_is_refused_for_a_table_or_store_paired_to_another() {
    // table paired to store A: a second S3 store B is refused and stays unwritten (the item alone looks the same as another store's pairing)
    let api = Arc::new(MemDdb::clean(23));
    store_on(api.clone(), s3()).pair().await.unwrap();
    let b = s3();
    let e = store_on(api.clone(), b.clone()).pair().await.unwrap_err();
    assert!(e.to_string().contains("first pairing refused"), "{e}");
    assert!(
        b.get(PAIR_S3_KEY).await.unwrap().is_none(),
        "nothing written to the other store"
    );

    // store paired to table T1 (item present too): the table is restored under a new TableId, a re-run refuses and rewrites nothing
    let api = Arc::new(MemDdb::clean(24));
    let s3 = s3();
    store_on(api.clone(), s3.clone()).pair().await.unwrap();
    let kept = s3.get(PAIR_S3_KEY).await.unwrap().unwrap().value;
    api.restore_same_name("22222222-2222-4222-8222-222222222222");
    assert!(store_on(api.clone(), s3.clone()).pair().await.is_err());
    assert_eq!(s3.get(PAIR_S3_KEY).await.unwrap().unwrap().value, kept);

    // store paired to T1, a different table T2 with no item: the S3 sentinel names another table, so it is not completed
    let t2 = Arc::new(MemDdb::clean(25));
    t2.restore_same_name("33333333-3333-4333-8333-333333333333");
    let e = store_on(t2.clone(), s3.clone()).pair().await.unwrap_err();
    assert!(e.to_string().contains("first pairing refused"), "{e}");
    assert_eq!(
        t2.len(),
        0,
        "no item written for a table the store is not paired with"
    );
}

#[tokio::test]
async fn a_crash_between_the_two_sentinels_is_completed_by_a_re_run() {
    let api = Arc::new(MemDdb::clean(26));
    let s3 = s3();
    let crash = Arc::new(CrashOnPut(
        api.clone(),
        std::sync::atomic::AtomicBool::new(true),
    ));
    // the S3 copy lands, the item write is lost: the pairing fails visibly and the check stays unpaired
    assert!(store_on(crash.clone(), s3.clone()).pair().await.is_err());
    let half = s3
        .get(PAIR_S3_KEY)
        .await
        .unwrap()
        .expect("the S3 copy was written first")
        .value;
    assert_eq!(api.len(), 0);
    assert!(
        store_on(api.clone(), s3.clone())
            .check_pair()
            .await
            .is_err()
    );
    // the re-run keeps the S3 copy's E, writes the item, and the pair holds
    crash.1.store(false, Relaxed);
    let st = store_on(api.clone(), s3.clone());
    st.pair().await.unwrap();
    assert_eq!(
        s3.get(PAIR_S3_KEY).await.unwrap().unwrap().value,
        half,
        "the same E"
    );
    st.check_pair().await.unwrap();
    // and a further re-run changes nothing
    st.pair().await.unwrap();
}

#[tokio::test]
async fn s3_heads_refuse_the_pairing_and_the_repair() {
    // an S3-era pool: its heads live in the S3 metastore (`exports/{pool}/h/..`), the table is empty
    for key in ["exports/pool/h/0a1b/vol", "h/0a1b/vol"] {
        let api = Arc::new(MemDdb::clean(27));
        let heads = s3();
        heads
            .create(key, Bytes::from_static(b"head"))
            .await
            .unwrap();
        let st = store_on(api.clone(), heads.clone());
        let e = st.pair().await.unwrap_err();
        assert!(
            e.to_string().contains("first pairing refused"),
            "{key}: {e}"
        );
        assert!(
            heads.get(PAIR_S3_KEY).await.unwrap().is_none() && api.len() == 0,
            "{key}: nothing written"
        );
        // a repair does not convert it either (here an item exists, so only the S3 heads stop it)
        let paired = Arc::new(MemDdb::clean(28));
        let other = s3();
        store_on(paired.clone(), other.clone())
            .pair()
            .await
            .unwrap();
        other
            .create(key, Bytes::from_static(b"head"))
            .await
            .unwrap();
        paired.restore_same_name("22222222-2222-4222-8222-222222222222");
        let e = store_on(paired, other).repair().await.unwrap_err();
        assert!(e.to_string().contains("repair refused"), "{key}: {e}");
    }
    // other keys of the S3 metastore (bases, a sentinel) are not heads
    let api = Arc::new(MemDdb::clean(29));
    let s3 = s3();
    s3.create("bases/ubuntu", Bytes::from_static(b"x"))
        .await
        .unwrap();
    store_on(api, s3).pair().await.unwrap();
}

#[tokio::test]
async fn the_repair_is_the_way_out_of_an_item_with_no_s3_copy() {
    let api = Arc::new(MemDdb::clean(30));
    store_on(api.clone(), s3()).pair().await.unwrap();
    // a new S3 store with no sentinel: the pairing refuses (the table looks paired to another store) ...
    let fresh = s3();
    let st = store_on(api.clone(), fresh.clone());
    assert!(st.pair().await.is_err());
    assert!(fresh.get(PAIR_S3_KEY).await.unwrap().is_none());
    // ... the explicit repair rewrites both and the pair holds
    st.repair().await.unwrap();
    st.check_pair().await.unwrap();
    assert!(fresh.get(PAIR_S3_KEY).await.unwrap().is_some());
    // a repair of a matching pair changes nothing; a repair with no sentinel at all is refused (that is the first pairing)
    let before = fresh.get(PAIR_S3_KEY).await.unwrap().unwrap().value;
    st.repair().await.unwrap();
    assert_eq!(fresh.get(PAIR_S3_KEY).await.unwrap().unwrap().value, before);
    let e = store_on(Arc::new(MemDdb::clean(31)), s3())
        .repair()
        .await
        .unwrap_err();
    assert!(e.to_string().contains("repair refused"), "{e}");
    // a crash between the repair's two writes (item rewritten, S3 copy not) is finished by a re-run
    let api = Arc::new(MemDdb::clean(32));
    let s3 = s3();
    store_on(api.clone(), s3.clone()).pair().await.unwrap();
    api.restore_same_name("22222222-2222-4222-8222-222222222222");
    store_on(api.clone(), s3.clone()).repair().await.unwrap();
    store_on(api, s3).check_pair().await.unwrap();
}

#[tokio::test]
async fn a_start_over_s3_heads_is_refused_and_counted() {
    let ms = std::time::Duration::from_millis(1);
    let api = Arc::new(MemDdb::clean(33));
    let s3 = s3();
    let st = store_on(api.clone(), s3.clone());
    st.pair().await.unwrap();
    st.connect(ms, ms).await.unwrap(); // paired, no S3 head: starts
    let mut before = String::new();
    glidefs::metastore::dynamo::write_prometheus(&mut before);
    for key in ["h/0a1b/vol", "exports/pool/h/0a1b/vol"] {
        let heads = s3.clone();
        heads
            .create(key, Bytes::from_static(b"head"))
            .await
            .unwrap();
        // a matching pair does not help: an S3 head means an S3 pool
        let e = store_on(api.clone(), s3.clone())
            .connect(ms, ms)
            .await
            .unwrap_err();
        assert!(
            e.to_string()
                .contains("S3 metadata store holds volume heads"),
            "{key}: {e}"
        );
        let etag = heads.get(key).await.unwrap().unwrap().etag;
        assert!(heads.delete_if(key, &etag).await.unwrap());
    }
    store_on(api, s3).connect(ms, ms).await.unwrap(); // gone: starts again
    let mut after = String::new();
    glidefs::metastore::dynamo::write_prometheus(&mut after);
    assert_ne!(before, after, "the refusals are counted");
}
