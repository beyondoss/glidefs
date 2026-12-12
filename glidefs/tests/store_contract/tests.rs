use super::checker::{Event, check};
use super::backend::{ContractStore, MetaBackend};
use super::fault_store::{FaultStore, Faults, Mutant};
use super::live;
use super::spec::*;
use super::suite::{SuiteCfg, conformance, stale_incarnation_is_refused};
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

    /// Nodes that start together probe one store: each uses its own keys and removes only them, so neither trips the other's list or delete
    /// checks, and a key some other run owns is left alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_probes_at_once_on_one_store_both_pass_and_touch_only_their_own_keys() {
        let m = meta(FaultStore::new(9, Faults { p_503: 0.0, p_timeout_before: 0.0, p_timeout_after: 0.0, max_delay_us: 300 }, None));
        let foreign = bytes::Bytes::from_static(b"another run's");
        let glidefs::metastore::Created::Created(_) = m.create("dir/other-run/probe", foreign).await.unwrap() else { panic!("create") };
        let probes = (0..8).map(|_| {
            let m = m.clone();
            tokio::spawn(async move { run_once(m.as_ref(), "dir").await })
        });
        for r in futures::future::join_all(probes).await {
            r.unwrap().unwrap_or_else(|e| panic!("a concurrent probe failed: {e}"));
        }
        assert_eq!(m.list("").await.unwrap(), vec!["dir/other-run/probe".to_string()], "a probe removed a key it did not create, or left its own");
    }

    /// A probe whose key already stands (a 64-bit id collision with another node's live probe) is refused at its create and leaves that key
    /// alone: it removes only what its own create wrote. The store plants the other node's key at the probe's key just before the create.
    #[tokio::test]
    async fn a_probe_never_removes_a_key_it_did_not_create() {
        struct Collides(Arc<dyn MetaStore>, std::sync::Mutex<Option<String>>);
        #[async_trait::async_trait]
        impl MetaStore for Collides {
            async fn create(&self, k: &str, v: bytes::Bytes) -> glidefs::metastore::Result<glidefs::metastore::Created> {
                *self.1.lock().unwrap() = Some(k.to_string());
                self.0.create(k, bytes::Bytes::from_static(b"theirs")).await?;
                self.0.create(k, v).await
            }
            async fn put_if(&self, k: &str, e: &str, v: bytes::Bytes) -> glidefs::metastore::Result<glidefs::metastore::Cas> {
                self.0.put_if(k, e, v).await
            }
            async fn delete_if(&self, k: &str, e: &str) -> glidefs::metastore::Result<bool> {
                self.0.delete_if(k, e).await
            }
            async fn get(&self, k: &str) -> glidefs::metastore::Result<Option<glidefs::metastore::Versioned>> {
                self.0.get(k).await
            }
            async fn list(&self, p: &str) -> glidefs::metastore::Result<Vec<String>> {
                self.0.list(p).await
            }
            fn backend(&self) -> &'static str {
                "collides"
            }
        }
        let m = meta(FaultStore::new(4, Faults::NONE, None));
        let c = Collides(m.clone(), Default::default());
        assert!(run_once(&c, "dir").await.is_err(), "a create answering exists must fail the probe");
        let key = c.1.lock().unwrap().clone().expect("the probe created");
        let g = m.get(&key).await.unwrap().expect("the other probe's key was removed");
        assert_eq!(g.value, bytes::Bytes::from_static(b"theirs"));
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

// ---- review round: the documented LIST, the HEAD-only ETag hole, 409, multipart ----

fn get_absent(c: usize, call: u64, ret: u64, key: Key) -> Event {
    ev(c, call, ret, Op::Get { key }, r(Reply::NotFound))
}

/// C8a is the documented guarantee, not a snapshot: each key of a LIST is read at an instant inside the call.
#[test]
fn a_list_is_not_an_atomic_snapshot_but_still_reflects_what_was_there_throughout() {
    let setup = [ev(0, 1, 2, put(1, 1, Cond::Overwrite), ok("e1"))];
    let list = |keys: Vec<Key>| ev(1, 10, 20, Op::List { group: None }, r(Reply::Listed(keys)));
    // k1 is deleted and k2 created during the LIST. The answer {1, 2} holds k1 as of before the delete and k2 as of after the create:
    // the two never existed together, and the documented guarantee allows it.
    let mid = vec![setup[0].clone(), ev(2, 12, 13, Op::Delete { key: 1 }, r(Reply::Deleted)), ev(3, 14, 15, put(2, 2, Cond::Overwrite), ok("e2"))];
    check(&[mid.clone(), vec![list(vec![1, 2])]].concat(), NO).unwrap();
    for ans in [vec![], vec![1], vec![2]] {
        check(&[mid.clone(), vec![list(ans)]].concat(), NO).unwrap();
    }
    // but a key present throughout is listed, and a key deleted before the LIST began is not
    assert!(check(&[setup.to_vec(), vec![list(vec![])]].concat(), NO).is_err(), "k1 stood throughout and was left out");
    let gone = [setup.to_vec(), vec![ev(2, 3, 4, Op::Delete { key: 1 }, r(Reply::Deleted)), list(vec![1])]].concat();
    assert!(check(&gone, NO).is_err(), "k1 was deleted before the LIST began and was listed");
}

/// Review finding 2: an ETag seen only by HEAD names one version for ever.
#[test]
fn an_etag_seen_only_by_head_cannot_name_a_later_incarnation() {
    let head_x = |call| ev(1, call, call + 1, Op::Head { key: 0 }, r(Reply::Head { etag: "X".into() }));
    let base = vec![
        ev(0, 1, 2, put(0, 1, Cond::Create), Outcome::Ambiguous),
        head_x(3),
        ev(0, 5, 6, Op::Delete { key: 0 }, r(Reply::Deleted)),
        ev(0, 7, 8, put(0, 2, Cond::Create), Outcome::Ambiguous),
    ];
    // r1 (C15): the stale incarnation's If-Match lands on the next one
    let mut r1 = base.clone();
    r1.extend([get_absent(1, 9, 10, 0), ev(2, 11, 12, put(0, 3, Cond::IfMatch("X".into())), ok("Y"))]);
    assert!(check(&r1, NO).is_err(), "a CAS at a deleted incarnation's ETag landed");
    // r2 (C5): X names version 1 and, on a second HEAD, version 2
    let mut r2 = base.clone();
    r2.push(head_x(9));
    assert!(check(&r2, NO).is_err(), "one ETag named two versions");
    // the same HEAD twice on one version is fine
    check(&[base[0].clone(), head_x(3), head_x(5)], NO).unwrap();
}

/// Review finding 1 (8101ebb): the second door. An ETag no answer has shown is `Maybe` the current one; when a CONDITION that holds at it is
/// accepted it names that version from then on, as a HEAD that shows it does.
#[test]
fn an_etag_a_condition_resolved_names_one_version_for_ever() {
    let create = |c, t, k: Key, v| ev(c, t, t + 1, put(k, v, Cond::Create), Outcome::Ambiguous);
    let cas = |c, t, k: Key, v| ev(c, t, t + 1, put(k, v, Cond::IfMatch("S".into())), ok(&format!("N{t}")));
    let del_if = |c, t, k: Key| ev(c, t, t + 1, Op::DeleteIfMatch { key: k, etag: "S".into() }, r(Reply::CondDeleted(true)));
    // (a) one ETag, the current ETag of two versions (C5)
    let a = [create(0, 1, 0, 1), create(0, 3, 1, 2), cas(0, 5, 0, 10), cas(0, 7, 1, 11)];
    assert!(check(&a, NO).is_err(), "S was the current ETag of two versions");
    // (b) a CAS at a deleted incarnation's ETag lands on the next incarnation (C15)
    let b = [create(0, 1, 0, 1), cas(0, 3, 0, 10), ev(0, 5, 6, Op::Delete { key: 0 }, r(Reply::Deleted)), create(0, 7, 0, 3), cas(0, 9, 0, 12)];
    assert!(check(&b, NO).is_err(), "a CAS at a deleted incarnation's ETag landed");
    // (c') the same through the conditional delete. Both creates are ambiguous but PROVEN landed (a later create answers AlreadyExists), and
    // neither ETag is ever shown, so only the binding made by the first `CondDeleted(true)` refuses the second. (With an acknowledged create the
    // history is refused by C7 alone and proves nothing of the binding.) The control, a LIST that still shows k1, is legal.
    let exists = |c, t, k: Key, v| ev(c, t, t + 1, put(k, v, Cond::Create), r(Reply::AlreadyExists));
    let c = [create(0, 1, 0, 1), create(1, 3, 1, 2), exists(1, 5, 1, 9), exists(0, 5, 0, 8), del_if(2, 7, 0), del_if(3, 9, 1), ev(3, 11, 12, Op::List { group: None }, r(Reply::Listed(vec![])))];
    assert!(check(&c, NO).is_err(), "S was the current ETag of two versions");
    let control = [&c[..5], &[ev(3, 11, 12, Op::List { group: None }, r(Reply::Listed(vec![1])))]].concat();
    check(&control, NO).unwrap();
    // the controls: ONE use of S is legal, and so is a second after the key it named is gone and S is not shown again
    check(&a[..3], NO).unwrap();
    let absent = [create(0, 1, 0, 1), create(0, 3, 1, 2), del_if(0, 5, 0), del_if(0, 7, 1)];
    check(&absent, NO).unwrap(); // k1's create may not have landed: deleting an absent key is `true`
}

/// Review finding 3: C14 lets S3 answer 409 to any conditional write, so a store that always does passes the checker. The per-kind count of
/// answered-yes writes is what a live leg adds, and it must fail such a store.
#[tokio::test]
async fn a_store_that_refuses_every_conditional_write_passes_the_checker_and_fails_the_landed_count() {
    struct Always409(Arc<dyn ContractStore>);
    #[async_trait::async_trait]
    impl ContractStore for Always409 {
        async fn call(&self, op: &Op) -> Outcome {
            match op {
                Op::Put { cond: Cond::Create | Cond::IfMatch(_), .. } => Outcome::Reply(Reply::AlreadyExists),
                _ => self.0.call(op).await,
            }
        }
    }
    let s3 = SpecCfg { lost_retry_rejects: true, conflict_409: true };
    let cfg = SuiteCfg { histories: 20, spec: s3, ..SuiteCfg::CI };
    let sum = conformance(cfg, |seed| Arc::new(Always409(backend(FaultStore::new(seed, Faults::NONE, None))))).await.expect("the checker accepts it (C14)");
    assert!(sum.landed_at_least(&["put:create", "put:if-match"], 3).is_err(), "{sum:?}");
    let honest = conformance(cfg, |seed| backend(FaultStore::new(seed, Faults::NONE, None))).await.unwrap();
    honest.landed_at_least(&["put:create", "put:if-match", "delete-if"], 3).unwrap();
}

#[test]
fn a_409_is_a_retryable_conflict_and_never_a_precondition() {
    let first = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let cas = |o| ev(1, 3, 4, put(0, 2, Cond::IfMatch("e1".into())), r(o));
    let s3 = SpecCfg { conflict_409: true, ..NO };
    check(&[first.clone(), cas(Reply::AlreadyExists)], s3).unwrap(); // object_store reads an exhausted 409 as AlreadyExists
    assert!(check(&[first.clone(), cas(Reply::AlreadyExists)], NO).is_err(), "only a backend that can 409 may refuse a true condition so");
    assert!(check(&[first, cas(Reply::Precondition)], s3).is_err(), "a 412 at the CURRENT version is not a conflict");
}

#[test]
fn a_multipart_create_only_is_a_create_only() {
    let first = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let mp = |o| ev(1, 3, 4, put(0, 2, Cond::CreateMultipart), o);
    check(&[first.clone(), mp(r(Reply::AlreadyExists))], NO).unwrap();
    assert!(check(&[first, mp(ok("e2"))], NO).is_err(), "a multipart create-only replaced an existing key");
}

// ---- the live legs: one test per backend, each fails (never skips) when its resource is not named; `-- --ignored` ----

mod live_tests {
    use super::*;
    use futures::FutureExt;
    use glidefs::metastore::{Cas, Created};

    fn env(k: &str) -> String {
        std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: the live leg needs it"))
    }
    /// The leg's history count: the env may only LOWER it. 20 histories are 720 calls; with a create's readback and the cleanup they stay
    /// under `live::BUDGET` requests, which the leg enforces (it panics past it).
    fn histories(max: usize) -> usize {
        std::env::var("STORE_CONTRACT_HISTORIES").ok().and_then(|v| v.parse().ok()).unwrap_or(max).min(max)
    }
    /// The production client makes ONE attempt per call (`max_retries` 0): an answer is never the rejection of its own landed retry
    /// (C10 second half does not arise); a 409 on a create is a concurrent delete, which the adapter reports as the spec's C11.
    fn s3_cfg() -> SuiteCfg {
        SuiteCfg { histories: histories(20), spec: SpecCfg { lost_retry_rejects: false, conflict_409: true }, ..SuiteCfg::CI }
    }
    /// Run `body`; then ALWAYS `cleanup`, whether `body` passed or panicked; then give `body`'s result back.
    async fn guarded<T>(body: impl std::future::Future<Output = T>, cleanup: impl std::future::Future<Output = ()>) -> T {
        let r = std::panic::AssertUnwindSafe(body).catch_unwind().await;
        cleanup.await;
        match r {
            Ok(v) => v,
            Err(p) => std::panic::resume_unwind(p),
        }
    }
    const KINDS: [&str; 5] = ["put:create", "put:if-match", "get", "delete-if", "list"];

    /// S3 Standard (the default backend): `BEYOND_S3_TEST_BUCKET`, credentials from the environment or the instance.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: S3 Standard (BEYOND_S3_TEST_BUCKET)"]
    async fn live_s3_standard_conforms() {
        let (bucket, run, budget) = (env("BEYOND_S3_TEST_BUCKET"), live::run_id(), Arc::new(live::Budget::default()));
        guarded(
            async {
                let sum = conformance(s3_cfg(), |seed| Arc::new(MetaBackend(live::s3(&bucket, &run, &format!("h{seed}"), &budget))))
                    .await
                    .unwrap_or_else(|v| panic!("S3 Standard broke the contract:\n{}", v.0));
                eprintln!("S3 Standard: {sum:?}; requests spent so far: {}", budget.used());
                assert!(sum.ambiguous * 5 <= sum.calls, "a run of mostly errors proves nothing: {sum:?}");
                sum.at_least(&KINDS, 3).unwrap_or_else(|e| panic!("{e}"));
                stale_incarnation_is_refused(&MetaBackend(live::s3(&bucket, &run, "inc", &budget)), 1 << 41).await.unwrap_or_else(|e| panic!("S3 Standard, stale incarnation: {e}"));
                // ABA, characterized (E-s3-etag-content): an S3 ETag names content, so a re-created key with IDENTICAL bytes has the old
                // ETag and a stale put_if lands. A layout therefore never writes the same bytes twice (its values carry an incarnation).
                let m = live::s3(&bucket, &run, "aba", &budget);
                let same = bytes::Bytes::from_static(b"same bytes");
                let Created::Created(e1) = m.create("k", same.clone()).await.unwrap() else { panic!("create") };
                assert!(m.delete_if("k", &e1).await.unwrap());
                let Created::Created(e2) = m.create("k", same.clone()).await.unwrap() else { panic!("re-create") };
                assert_eq!(e1, e2, "S3 gave identical bytes two ETags: the ABA note is stale");
                assert!(matches!(m.put_if("k", &e1, bytes::Bytes::from_static(b"other")).await.unwrap(), Cas::Put(_)), "a stale ETag with identical content lands on S3");
            },
            live::clean_run(&bucket, &run),
        )
        .await;
    }

    /// The startup probe on the live backend: it passes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: the startup probe (BEYOND_S3_TEST_BUCKET)"]
    async fn live_startup_probe_passes() {
        let (bucket, run, budget) = (env("BEYOND_S3_TEST_BUCKET"), live::run_id(), Arc::new(live::Budget::default()));
        guarded(
            async {
                let store = live::s3(&bucket, &run, "probe", &budget);
                let r = glidefs::metastore::probe::run_once(store.as_ref(), "dir").await;
                eprintln!("probe S3 Standard: {r:?}");
                r.unwrap_or_else(|e| panic!("the probe refused S3 Standard: {e}"));
            },
            live::clean_run(&bucket, &run),
        )
        .await;
    }
}
