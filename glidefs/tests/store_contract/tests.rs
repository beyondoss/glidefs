use super::checker::{Event, check};
use super::backend::{ContractStore, ObjectBackend};
use super::fault_store::{FaultStore, Faults, Mutant};
use super::spec::*;
use super::suite::{SuiteCfg, conformance, stale_incarnation_is_refused};
use object_store::ObjectStore;
use object_store::path::Path;
use std::sync::Arc;

fn backend(s: FaultStore) -> Arc<dyn ContractStore> {
    Arc::new(ObjectBackend { store: Arc::new(s.clone()), cd: Arc::new(s), base: Path::from("c") })
}

fn fresh(faults: Faults, mutant: Option<Mutant>) -> impl FnMut(u64) -> Arc<dyn ContractStore> {
    move |seed| backend(FaultStore::new(seed, faults, mutant))
}

/// (a) the in-memory store, with seeded 503s, delays, timeouts before and after the apply: every history is linearizable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_in_memory_store_conforms_under_faults() {
    let cfg = SuiteCfg { histories: 120, ..SuiteCfg::CI };
    let stores = std::sync::Mutex::new(Vec::new());
    let sum = conformance(cfg, |seed| {
        let s = FaultStore::new(seed, Faults::SOME, None);
        stores.lock().unwrap().push(s.clone());
        backend(s)
    })
    .await
    .unwrap_or_else(|v| panic!("the in-memory store broke the contract:\n{}", v.0));
    let n = |f: fn(&super::fault_store::Stats) -> &std::sync::atomic::AtomicU64| -> u64 {
        stores.lock().unwrap().iter().map(|s| f(s.stats()).load(std::sync::atomic::Ordering::Relaxed)).sum()
    };
    assert!(n(|s| &s.rejected_503) > 0 && n(|s| &s.timeout_before) > 0 && n(|s| &s.timeout_after) > 0, "a fault kind never fired");
    // the faults really fired, or the run proved nothing about them
    assert!(sum.ambiguous >= 20, "only {} ambiguous calls in {} histories", sum.ambiguous, sum.histories);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_in_memory_store_conforms_without_faults() {
    let cfg = SuiteCfg { histories: 60, seed: 5000, ..SuiteCfg::CI };
    let sum = conformance(cfg, fresh(Faults::NONE, None)).await.unwrap_or_else(|v| panic!("{}", v.0));
    assert_eq!(sum.ambiguous, 0, "a store with no faults answered ambiguously");
}

/// Each mutant store breaks one clause; the suite must go red on it. Its faults are on: a red that needs none would also be red
/// without them, and a green that hides under them must not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_mutant_store_makes_the_suite_red() {
    let mut green = vec![];
    for m in Mutant::ALL {
        // few keys: the racing mutants need two writers on one key
        let cfg = SuiteCfg { histories: 200, seed: 9000, nkeys: 3, ..SuiteCfg::CI };
        let red_suite = conformance(cfg, fresh(Faults::SOME, Some(m))).await.is_err();
        let red_scenario = stale_incarnation_is_refused(&*fresh(Faults::NONE, Some(m))(1), 1 << 40).await.is_err();
        if !red_suite && !red_scenario {
            green.push(m);
        }
    }
    assert!(green.is_empty(), "the suite stayed green on {green:?}");
}

#[tokio::test]
async fn a_stale_incarnation_cas_is_refused() {
    stale_incarnation_is_refused(&*fresh(Faults::NONE, None)(7), 1 << 40).await.unwrap();
    assert!(stale_incarnation_is_refused(&*fresh(Faults::NONE, Some(Mutant::EtagRestartsAfterDelete))(7), 1 << 40).await.is_err());
}

// ---- the checker on hand-written histories: what it must reject and what it must accept ----

fn ev(client: usize, call: u64, ret: u64, op: Op, outcome: Outcome) -> Event {
    Event { client, op, call, ret, outcome }
}
fn put(key: Key, val: Val, cond: Cond) -> Op {
    Op::Put { key, val, cond }
}
fn ok(etag: &str) -> Outcome {
    Outcome::Reply(Reply::PutOk { etag: etag.into() })
}
fn r(x: Reply) -> Outcome {
    Outcome::Reply(x)
}
const NO: SpecCfg = SpecCfg { lost_retry_rejects: false, conflict_409: false };

#[test]
fn a_lost_update_is_rejected() {
    // c0 and c1 both update at e1, one after the other: the second must be refused (C2, C3).
    let h = vec![
        ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1")),
        ev(0, 3, 4, put(0, 2, Cond::IfMatch("e1".into())), ok("e2")),
        ev(1, 5, 6, put(0, 3, Cond::IfMatch("e1".into())), ok("e3")),
    ];
    assert!(check(&h, NO).is_err());
    let h2 = vec![h[0].clone(), h[1].clone(), ev(1, 5, 6, put(0, 3, Cond::IfMatch("e1".into())), r(Reply::Precondition))];
    check(&h2, NO).unwrap();
}

#[test]
fn a_stale_read_is_rejected() {
    let h = vec![
        ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1")),
        ev(0, 3, 4, put(0, 2, Cond::Overwrite), ok("e2")),
        ev(1, 5, 6, Op::Get { key: 0 }, r(Reply::Got { val: 1, etag: "e1".into() })),
    ];
    assert!(check(&h, NO).is_err(), "a read after a completed overwrite saw the old version (C4)");
    // overlapping the overwrite, either side is fine
    let h = vec![h[0].clone(), ev(0, 3, 9, put(0, 2, Cond::Overwrite), ok("e2")), ev(1, 5, 6, Op::Get { key: 0 }, r(Reply::Got { val: 1, etag: "e1".into() }))];
    check(&h, NO).unwrap();
}

#[test]
fn a_list_that_misses_a_completed_put_is_rejected() {
    // the marker/claim handshake of gc_liveness: a PUT that returned is in every LIST called after
    let h = vec![ev(0, 1, 2, put(0, 1, Cond::Create), ok("e1")), ev(1, 3, 4, Op::List { group: None }, r(Reply::Listed(vec![])))];
    assert!(check(&h, NO).is_err());
    let h = vec![ev(0, 1, 9, put(0, 1, Cond::Create), ok("e1")), ev(1, 3, 4, Op::List { group: None }, r(Reply::Listed(vec![])))];
    check(&h, NO).unwrap();
}

#[test]
fn an_ambiguous_write_may_have_landed_or_not_and_the_store_must_then_say_so_consistently() {
    let lost = || ev(0, 1, 2, put(0, 1, Cond::Create), Outcome::Ambiguous);
    let none = ev(1, 10, 11, Op::Get { key: 0 }, r(Reply::NotFound));
    let some = ev(1, 10, 11, Op::Get { key: 0 }, r(Reply::Got { val: 1, etag: "e1".into() }));
    check(&[lost(), none.clone()], NO).unwrap(); // E-s3-lost: not applied
    check(&[lost(), some.clone()], NO).unwrap(); // E-s3-lost: applied, answer lost
    // but not both, in one order: it landed, then it did not
    assert!(check(&[lost(), some.clone(), ev(1, 12, 13, Op::Get { key: 0 }, r(Reply::NotFound))], NO).is_err());
    // the retry of a landed create answers AlreadyExists, and the bytes there are its own: on_conflict adopts them
    let retry = ev(0, 3, 4, put(0, 1, Cond::Create), r(Reply::AlreadyExists));
    check(&[lost(), retry.clone(), some.clone()], NO).unwrap();
    assert!(check(&[retry], NO).is_err(), "AlreadyExists on an empty store, with nothing ambiguous before it");
}

#[test]
fn a_retried_conditional_write_may_be_rejected_by_its_own_landing_only_behind_a_retrying_client() {
    let first = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let cas = ev(0, 3, 4, put(0, 2, Cond::IfMatch("e1".into())), r(Reply::Precondition));
    let get2 = ev(1, 5, 6, Op::Get { key: 0 }, r(Reply::Got { val: 2, etag: "e2".into() }));
    let bind = ev(2, 7, 8, put(0, 9, Cond::Overwrite), Outcome::Ambiguous); // gives the book no e2: use a Get that binds it
    let h = vec![first, cas, get2, bind];
    assert!(check(&h, NO).is_err(), "a rejection with a true condition and no retrying client");
    check(&h, SpecCfg { lost_retry_rejects: true, ..NO }).unwrap();
}

#[test]
fn a_list_out_of_order_is_c8b_and_an_acknowledged_write_that_vanishes_is_rejected() {
    let put1 = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let put2 = ev(0, 3, 4, put(1, 2, Cond::Overwrite), ok("e2"));
    let l = |k: Vec<Key>| ev(1, 5, 6, Op::List { group: None }, r(Reply::Listed(k)));
    check(&[put1.clone(), put2.clone(), l(vec![0, 1])], NO).unwrap();
    assert!(check(&[put1.clone(), put2.clone(), l(vec![1, 0])], NO).unwrap_err().0.contains("C8b"));
    // C11: acknowledged, then gone with no delete
    let get = ev(1, 5, 6, Op::Get { key: 0 }, r(Reply::NotFound));
    assert!(check(&[put1, get], NO).is_err());
}

#[test]
fn an_etag_that_names_two_versions_is_rejected() {
    let h = vec![ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e")), ev(0, 3, 4, put(0, 2, Cond::Overwrite), ok("e"))];
    assert!(check(&h, NO).unwrap_err().0.contains("C5"));
}

#[test]
fn conditional_delete_follows_c7() {
    let base = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let del = |etag: &str, b: bool, call| ev(0, call, call + 1, Op::DeleteIfMatch { key: 0, etag: etag.into() }, r(Reply::CondDeleted(b)));
    check(&[base.clone(), del("stale", false, 3), del("e1", true, 5), del("e1", true, 7)], NO).unwrap();
    assert!(check(&[base.clone(), del("stale", true, 3)], NO).is_err(), "deleted at a stale version");
    assert!(check(&[base.clone(), del("e1", false, 3)], NO).is_err(), "refused at the current version");
    let get = ev(1, 9, 10, Op::Get { key: 0 }, r(Reply::Got { val: 1, etag: "e1".into() }));
    assert!(check(&[base, del("e1", true, 3), get], NO).is_err(), "readable after its delete");
}

// ---- the spec against the kernels' axioms ----

/// The startup probe (`store_probe`, axiom E-s3-cond) is three calls whose allowed replies the spec fixes: the probe passes on exactly the replies the spec allows.
#[test]
fn the_startup_probe_reads_the_replies_the_spec_allows() {
    use glidefs_kernels::store_probe::{ProbeState, Reply as P, Step, probe_step};
    let mut book = EtagBook::default();
    book.bind(1, "e1").unwrap();
    let st = State::with_vals(&[(0, 1)]);
    let allowed = |op: &Op, rep: &Reply| !st.step(&book, NO, op, rep).is_empty();
    let create = put(0, 2, Cond::Create);
    let stale = put(0, 2, Cond::IfMatch("stale".into()));
    let cur = put(0, 2, Cond::IfMatch("e1".into()));
    // a create over an existing object is rejected, a stale update is rejected, a current update is applied: nothing else is allowed
    assert!(allowed(&create, &Reply::AlreadyExists) && !allowed(&create, &Reply::PutOk { etag: "x".into() }));
    assert!(allowed(&stale, &Reply::Precondition) && !allowed(&stale, &Reply::PutOk { etag: "x".into() }));
    assert!(allowed(&cur, &Reply::PutOk { etag: "x".into() }) && !allowed(&cur, &Reply::Precondition));
    let mut s = ProbeState::NeedCreate;
    let step = |s: &mut ProbeState, rep| match probe_step(*s, rep) {
        Step::Continue(n) => {
            *s = n;
            None
        }
        t => Some(t),
    };
    assert_eq!(step(&mut s, P::Rejected), None);
    assert_eq!(step(&mut s, P::Rejected), None);
    assert_eq!(step(&mut s, P::Accepted), Some(Step::Pass));
}

/// `manifest_publish::publish_mode` (E-s3-cond, M-1, M): create-only for an absent object, `If-Match` for a versioned one: under the
/// spec the first never replaces and the second replaces only the version read.
#[test]
fn the_publish_modes_replace_only_what_the_spec_lets_them() {
    use glidefs_kernels::manifest_publish::{Mode, Seen, publish_mode};
    let mut book = EtagBook::default();
    book.bind(1, "e1").unwrap();
    book.bind(2, "e2").unwrap();
    assert_eq!(publish_mode(Seen::Absent), Mode::CreateOnly);
    assert_eq!(publish_mode(Seen::Versioned), Mode::Conditional);
    // a writer that read the object absent: its create-only PUT lands iff the key is still absent
    let create = put(0, 9, Cond::Create);
    let present = State::with_vals(&[(0, 2)]);
    assert!(present.step(&book, NO, &create, &Reply::PutOk { etag: "e9".into() }).is_empty(), "a first put never replaces an object");
    // a writer that read version 1: its If-Match PUT lands iff the key still holds version 1
    let cas = put(0, 9, Cond::IfMatch("e1".into()));
    assert!(present.step(&book, NO, &cas, &Reply::PutOk { etag: "e9".into() }).is_empty(), "a versioned publish never replaces another version");
    assert_eq!(State::with_vals(&[(0, 1)]).step(&book, NO, &cas, &Reply::PutOk { etag: "e9".into() }).len(), 1);
    // E-s3-lost: the writer's PUT landed and the answer was lost; its retry is refused and the store holds its own bytes: adopted
    use glidefs_kernels::manifest_publish::{Resolution, on_conflict};
    assert_eq!(on_conflict(Some(b"mine"), b"mine", 5, 5), Resolution::Adopt);
}

// ---- real S3, and any other backend, through the same entry point ----

// ---- the live legs: one test per backend, each fails (never skips) when its resource is not named; `-- --ignored` ----

mod live_tests {
    use super::*;
    use crate::live;
    use futures::TryStreamExt;

    fn env(k: &str) -> String {
        std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: the live leg needs it"))
    }
    fn histories() -> usize {
        std::env::var("STORE_CONTRACT_HISTORIES").ok().and_then(|v| v.parse().ok()).unwrap_or(25)
    }
    /// object_store retries 5xx and 409 on a conditional write (C10 second half, C11).
    fn s3_cfg() -> SuiteCfg {
        SuiteCfg { histories: histories(), spec: SpecCfg { lost_retry_rejects: true, conflict_409: true }, ..SuiteCfg::CI }
    }
    async fn clean(store: &Arc<dyn ObjectStore>, base: &Path) {
        let keys: Vec<_> = store.list(Some(base)).try_collect().await.unwrap_or_default();
        for m in keys {
            let _ = store.delete(&m.location).await;
        }
    }

    /// S3 Standard (the default backend): `BEYOND_S3_TEST_BUCKET`, ambient credentials.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: S3 Standard (BEYOND_S3_TEST_BUCKET)"]
    async fn live_s3_standard_conforms() {
        let (store, cd, base) = live::s3(&env("BEYOND_S3_TEST_BUCKET"));
        let result = conformance(s3_cfg(), |seed| {
            Arc::new(ObjectBackend { store: store.clone(), cd: cd.clone(), base: base.child(format!("h{seed}")) })
        })
        .await;
        let inc = stale_incarnation_is_refused(&ObjectBackend { store: store.clone(), cd: cd.clone(), base: base.child("inc") }, 1 << 41).await;
        clean(&store, &base).await;
        eprintln!("S3 Standard: {:?}", result.as_ref().map_err(|v| &v.0));
        if let Ok(sum) = &result {
            assert!(sum.ambiguous * 5 <= sum.calls, "a run of mostly errors proves nothing: {sum:?}");
        }
        eprintln!("S3 Standard, stale incarnation: {inc:?}");
        inc.unwrap_or_else(|e| panic!("S3 Standard, stale incarnation: {e}"));
        result.unwrap_or_else(|v| panic!("S3 Standard broke the contract:\n{}", v.0));
    }

    /// DynamoDB on demand (`BEYOND_DDB_TEST_TABLE`, hash key `pk` S, range key `sk` S): ConsistentRead only, a unique version attribute for
    /// the ETag, a 400 KB item limit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: DynamoDB (BEYOND_DDB_TEST_TABLE)"]
    async fn live_dynamodb_conforms() {
        let table = env("BEYOND_DDB_TEST_TABLE");
        let run = format!("run{}", std::process::id());
        let ddb = Arc::new(live::Dynamo::new(&table).await);
        // not retrying: the adapter makes one attempt per call
        let cfg = SuiteCfg { histories: histories(), ..SuiteCfg::CI };
        let result = conformance(cfg, |seed| Arc::new(ddb.namespace(&format!("{run}/h{seed}")))).await;
        eprintln!("DynamoDB: {:?}", result.as_ref().map_err(|v| &v.0));
        let sum = result.unwrap_or_else(|v| panic!("DynamoDB broke the contract:\n{}", v.0));
        assert!(sum.ambiguous * 5 <= sum.calls, "a run of mostly errors proves nothing: {sum:?}");
        stale_incarnation_is_refused(&ddb.namespace(&format!("{run}/inc")), 1 << 41).await.unwrap_or_else(|e| panic!("DynamoDB, stale incarnation: {e}"));
        assert!(sum.calls > 0);
        // C13: an item over the 400 KB limit is refused visibly, never truncated
        assert!(ddb.namespace(&format!("{run}/big")).put_oversized().await.is_err(), "an item over 400 KB was accepted");
    }

    /// DESIGN D18: a version COUNTER guarded by an incarnation (`ver = :v AND inc = :i`): the same contract, and a stale incarnation is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: DynamoDB (BEYOND_DDB_TEST_TABLE)"]
    async fn live_dynamodb_counter_conforms() {
        let table = env("BEYOND_DDB_TEST_TABLE");
        let run = format!("ctr{}", std::process::id());
        let ddb = Arc::new(live::Dynamo::counter(&table).await);
        let cfg = SuiteCfg { histories: histories(), ..SuiteCfg::CI };
        let result = conformance(cfg, |seed| Arc::new(ddb.namespace(&format!("{run}/h{seed}")))).await;
        eprintln!("DynamoDB counter: {:?}", result.as_ref().map_err(|v| &v.0));
        result.unwrap_or_else(|v| panic!("DynamoDB (counter+inc) broke the contract:\n{}", v.0));
        stale_incarnation_is_refused(&ddb.namespace(&format!("{run}/inc")), 1 << 41).await.unwrap_or_else(|e| panic!("DynamoDB counter, stale incarnation: {e}"));
    }

    /// Does CompleteMultipartUpload with `If-None-Match: *` refuse an existing key on S3 Standard? (DESIGN D14: decides the large-pack rule.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "live: S3 Standard (BEYOND_S3_TEST_BUCKET)"]
    async fn live_s3_multipart_create_only() {
        let r = live::multipart_create_only(&env("BEYOND_S3_TEST_BUCKET")).await.unwrap();
        eprintln!("multipart create-only probe: {r:?}");
        assert!(r.control_on_absent_key == 200, "the control (an absent key) must complete: {r:?}");
        assert!(r.complete_over_existing == 412 && r.existing_intact, "FINDING: CompleteMultipartUpload with If-None-Match did not refuse an existing key: {r:?}");
    }
}
