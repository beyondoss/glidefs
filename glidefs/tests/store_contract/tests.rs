use super::checker::{Event, check};
use super::backend::{ContractStore, MetaBackend};
use super::fault_store::{FaultStore, Faults, Mutant};
use super::spec::*;
use super::suite::{SuiteCfg, conformance};
use glidefs::metastore::MetaStore;
use glidefs::metastore::objects::ObjectMetaStore;
use object_store::path::Path;
use std::sync::Arc;

/// The production S3 backend over the fault store: the same `ObjectMetaStore` that runs on S3 Standard.
fn meta(s: FaultStore) -> Arc<dyn MetaStore> {
    Arc::new(ObjectMetaStore::new(Arc::new(s.clone()), Arc::new(s), Path::from("c")))
}

fn backend(s: FaultStore) -> Arc<dyn ContractStore> {
    Arc::new(MetaBackend(meta(s)))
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
        if conformance(cfg, fresh(Faults::SOME, Some(m))).await.is_ok() {
            green.push(m);
        }
    }
    assert!(green.is_empty(), "the suite stayed green on {green:?}");
}

/// The value bound is the trait's, not a backend's: an oversized value is refused (never truncated, never ambiguous), and so is a key no
/// backend can hold.
#[tokio::test]
async fn an_oversized_value_and_an_invalid_key_are_refused_not_ambiguous() {
    use glidefs::metastore::{Failure, MAX_VALUE_BYTES};
    let m = meta(FaultStore::new(1, Faults::NONE, None));
    let big = bytes::Bytes::from(vec![7u8; MAX_VALUE_BYTES + 1]);
    assert!(matches!(m.create("k", big.clone()).await, Err(Failure::Refused(_))));
    assert!(matches!(m.put_if("k", "e", big).await, Err(Failure::Refused(_))));
    for bad in ["", "a//b", "a/../b", "/a"] {
        assert!(matches!(m.get(bad).await, Err(Failure::Refused(_))), "{bad:?}");
    }
    assert!(m.create("k", bytes::Bytes::from(vec![7u8; MAX_VALUE_BYTES])).await.is_ok(), "the bound itself is accepted");
}

/// D18: a CAS or delete at a stale incarnation is refused. The key is purged and re-created, so the new incarnation's first version has the
/// same counter as the old one's; only the incarnation tells them apart. Runs on every backend (the fault store here, S3 and DynamoDB live).
pub async fn a_stale_incarnation_is_refused(m: Arc<dyn MetaStore>) {
    use glidefs::metastore::{Cas, Created};
    let v = |s: &'static [u8]| bytes::Bytes::from_static(s);
    let Created::Created(old) = m.create("inc/k", v(b"one")).await.unwrap() else { panic!("create on an absent key") };
    assert!(m.delete_if("inc/k", &old).await.unwrap(), "the purge");
    let Created::Created(new) = m.create("inc/k", v(b"two")).await.unwrap() else { panic!("re-create after the purge") };
    assert_ne!(old, new, "an etag names one incarnation's version");
    assert_eq!(m.put_if("inc/k", &old, v(b"stale")).await.unwrap(), Cas::Precondition, "a stale incarnation's CAS");
    assert!(!m.delete_if("inc/k", &old).await.unwrap(), "a stale incarnation's delete is refused and leaves the key");
    assert_eq!(m.get("inc/k").await.unwrap().map(|g| (g.value, g.etag)), Some((v(b"two"), new.clone())));
    assert!(matches!(m.put_if("inc/k", &new, v(b"three")).await.unwrap(), Cas::Put(_)), "the current incarnation's CAS");
}

#[tokio::test]
async fn a_stale_incarnation_is_refused_by_the_production_backend() {
    a_stale_incarnation_is_refused(meta(FaultStore::new(2, Faults::NONE, None))).await;
}

/// The list is by whole segment and complete: `a/b` is under `a`, `ab` is not, and `""` is everything.
#[tokio::test]
async fn a_list_is_by_whole_segment_and_complete() {
    let m = meta(FaultStore::new(1, Faults::NONE, None));
    for k in ["a/b", "a/c/d", "ab", "z"] {
        m.create(k, bytes::Bytes::from_static(b"x")).await.unwrap();
    }
    let sorted = |mut v: Vec<String>| {
        v.sort();
        v
    };
    assert_eq!(sorted(m.list("a").await.unwrap()), ["a/b", "a/c/d"]);
    assert_eq!(sorted(m.list("").await.unwrap()), ["a/b", "a/c/d", "ab", "z"]);
    assert!(m.list("q").await.unwrap().is_empty());
}

// ---- the startup probe, on the production backend over the fault store ----

mod probe_tests {
    use super::*;
    use glidefs::metastore::probe::{Clause, ProbeError, refused, run_once, startup};
    use std::time::Duration;

    #[tokio::test]
    async fn the_probe_passes_a_store_that_keeps_the_contract_and_leaves_nothing() {
        let m = meta(FaultStore::new(3, Faults::NONE, None));
        run_once(m.as_ref(), "dir").await.unwrap_or_else(|e| panic!("{e}"));
        run_once(m.as_ref(), "dir").await.unwrap_or_else(|e| panic!("{e}"));
        assert!(m.list("").await.unwrap().is_empty(), "the probe left a key");
    }

    /// A store that does not answer is waited out, and the probe then passes: seeded 503s and timeouts before and after the apply.
    #[tokio::test]
    async fn the_probe_waits_out_a_store_that_does_not_answer() {
        let m = meta(FaultStore::new(11, Faults { p_503: 0.04, p_timeout_before: 0.03, p_timeout_after: 0.05, max_delay_us: 100 }, None));
        let q = Duration::from_millis(1);
        tokio::time::timeout(Duration::from_secs(60), startup(m.as_ref(), "dir", q, q)).await.expect("no hang").unwrap_or_else(|e| panic!("{e}"));
    }

    /// Each mutant that breaks a clause the probe checks on a quiet key is refused, naming that clause, counted.
    #[tokio::test]
    async fn the_probe_refuses_a_store_that_breaks_a_clause_and_counts_it() {
        let cases = [
            (Mutant::CreateOverwrites, Clause::CreateOnly),
            (Mutant::IfMatchIgnoresEtag, Clause::IfMatch),
            (Mutant::CondDeleteIgnoresEtag, Clause::ConditionalDelete),
            (Mutant::DeleteNotApplied, Clause::ConditionalDelete),
            (Mutant::ListStale, Clause::CompleteList),
            (Mutant::EtagCollides, Clause::StrongRead),
        ];
        for (mutant, clause) in cases {
            let m = meta(FaultStore::new(5, Faults::NONE, Some(mutant)));
            let before = refused(clause);
            let q = Duration::from_millis(1);
            let r = startup(m.as_ref(), "dir", q, q).await;
            let e = r.expect_err(&format!("{mutant:?} passed the probe"));
            assert!(
                matches!(e.downcast_ref::<ProbeError>(), Some(ProbeError::Refused { clause: c, .. }) if *c == clause),
                "{mutant:?}: {e}"
            );
            assert_eq!(refused(clause), before + 1, "{mutant:?}: the refusal is counted");
        }
    }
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
    let step = |s: &mut ProbeState, rep| match probe_step(*s, rep, false) {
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

    fn env(k: &str) -> String {
        std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: the live leg needs it"))
    }
    fn histories() -> usize {
        // Low volume by rule (user 12-11): never load against S3 or DynamoDB. 25 histories are 900 calls a backend; the cap is 50
        // (1,800), so no environment value turns the live leg into a load test.
        std::env::var("STORE_CONTRACT_HISTORIES").ok().and_then(|v| v.parse().ok()).unwrap_or(25).min(50)
    }
    fn run() -> String {
        format!("run{}", std::process::id())
    }
    /// object_store retries 5xx and 409 on a conditional write (C10 second half, C11).
    fn s3_cfg() -> SuiteCfg {
        SuiteCfg { histories: histories(), spec: SpecCfg { lost_retry_rejects: true, conflict_409: true }, ..SuiteCfg::CI }
    }

    /// S3 Standard (the default backend): `BEYOND_S3_TEST_BUCKET`, ambient credentials.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: S3 Standard (BEYOND_S3_TEST_BUCKET)"]
    async fn live_s3_standard_conforms() {
        let (bucket, run) = (env("BEYOND_S3_TEST_BUCKET"), run());
        let result = conformance(s3_cfg(), |seed| Arc::new(MetaBackend(live::s3(&bucket, &run, &format!("h{seed}"))))).await;
        let stale = std::panic::AssertUnwindSafe(super::a_stale_incarnation_is_refused(live::s3(&bucket, &run, "inc")));
        futures::FutureExt::catch_unwind(stale).await.expect("a stale incarnation's CAS was accepted on S3");
        live::clean(live::s3(&bucket, &run, "").as_ref()).await;
        eprintln!("S3 Standard: {:?}", result.as_ref().map_err(|v| &v.0));
        result.unwrap_or_else(|v| panic!("S3 Standard broke the contract:\n{}", v.0));
    }

    /// DynamoDB on demand (`BEYOND_DDB_TEST_TABLE`, hash key `pk` S, range key `sk` S): ConsistentRead only, a unique version attribute for
    /// the ETag. One attempt per call, so the spec needs no retry clauses.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: DynamoDB (BEYOND_DDB_TEST_TABLE)"]
    async fn live_dynamodb_conforms() {
        let ddb = live::dynamo(&env("BEYOND_DDB_TEST_TABLE"));
        let run = run();
        let cfg = SuiteCfg { histories: histories(), ..SuiteCfg::CI };
        let result = conformance(cfg, |seed| Arc::new(MetaBackend(Arc::new(ddb.namespaced(&format!("{run}/h{seed}")))))).await;
        eprintln!("DynamoDB: {:?}", result.as_ref().map_err(|v| &v.0));
        let sum = result.unwrap_or_else(|v| panic!("DynamoDB broke the contract:\n{}", v.0));
        assert!(sum.calls > 0);
        // D18: counters restart at 1 on a re-create, so only the incarnation tells the incarnations apart
        super::a_stale_incarnation_is_refused(Arc::new(ddb.namespaced(&format!("{run}/inc")))).await;
    }

    /// The startup probe, on each live backend named in the environment: it passes on all of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: the startup probe on every backend (BEYOND_S3_TEST_BUCKET, BEYOND_DDB_TEST_TABLE)"]
    async fn live_startup_probe_passes_on_every_backend() {
        let run = run();
        let ddb = live::dynamo(&env("BEYOND_DDB_TEST_TABLE")).namespaced(&format!("{run}/probe"));
        let stores: Vec<(&str, Arc<dyn MetaStore>)> = vec![
            ("S3 Standard", live::s3(&env("BEYOND_S3_TEST_BUCKET"), &run, "probe")),
            ("DynamoDB", Arc::new(ddb)),
        ];
        for (name, store) in stores {
            let r = glidefs::metastore::probe::run_once(store.as_ref(), "dir").await;
            eprintln!("probe {name}: {r:?}");
            live::clean(store.as_ref()).await;
            r.unwrap_or_else(|e| panic!("the probe refused {name}: {e}"));
        }
    }
}
