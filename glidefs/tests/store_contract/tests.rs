use super::backend::{ContractStore, ObjectBackend};
use super::checker::{Event, check};
use super::live;
use super::spec::*;
use super::suite::{SuiteCfg, conformance, conformance_each, stale_incarnation_is_refused};
use crate::fault_store::{FaultStore, Faults, Mutant};
use object_store::ObjectStore;
use object_store::path::Path;
use std::sync::Arc;

fn backend(s: FaultStore) -> Arc<dyn ContractStore> {
    Arc::new(ObjectBackend {
        store: Arc::new(s.clone()),
        cd: Arc::new(s.clone()),
        mp: Some(Arc::new(s)),
        base: Path::from("c"),
    })
}

fn fresh(faults: Faults, mutant: Option<Mutant>) -> impl FnMut(u64) -> Arc<dyn ContractStore> {
    move |seed| backend(FaultStore::new(seed, faults, mutant))
}

/// (a) the in-memory store, with seeded 503s, delays, timeouts before and after the apply: every history is linearizable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_in_memory_store_conforms_under_faults() {
    let cfg = SuiteCfg {
        histories: 120,
        multipart: true,
        ..SuiteCfg::CI
    };
    let stores = std::sync::Mutex::new(Vec::new());
    let sum = conformance(cfg, |seed| {
        let s = FaultStore::new(seed, Faults::SOME, None);
        stores.lock().unwrap().push(s.clone());
        backend(s)
    })
    .await
    .unwrap_or_else(|v| panic!("the in-memory store broke the contract:\n{}", v.0));
    let n = |f: fn(&crate::fault_store::Stats) -> &std::sync::atomic::AtomicU64| -> u64 {
        stores
            .lock()
            .unwrap()
            .iter()
            .map(|s| f(s.stats()).load(std::sync::atomic::Ordering::Relaxed))
            .sum()
    };
    assert!(
        n(|s| &s.rejected_503) > 0 && n(|s| &s.timeout_before) > 0 && n(|s| &s.timeout_after) > 0,
        "a fault kind never fired"
    );
    // the faults really fired, or the run proved nothing about them
    assert!(
        sum.ambiguous >= 20,
        "only {} ambiguous calls in {} histories",
        sum.ambiguous,
        sum.histories
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_in_memory_store_conforms_without_faults() {
    let cfg = SuiteCfg {
        histories: 60,
        seed: 5000,
        multipart: true,
        ..SuiteCfg::CI
    };
    let sum = conformance(cfg, fresh(Faults::NONE, None))
        .await
        .unwrap_or_else(|v| panic!("{}", v.0));
    assert_eq!(
        sum.ambiguous, 0,
        "a store with no faults answered ambiguously"
    );
}

/// Each mutant store breaks one clause; the suite must go red on it. Its faults are on: a red that needs none would also be red
/// without them, and a green that hides under them must not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_mutant_store_makes_the_suite_red() {
    let mut green = vec![];
    for m in Mutant::ALL {
        // few keys: the racing mutants need two writers on one key
        let cfg = SuiteCfg {
            histories: 200,
            seed: 9000,
            nkeys: 3,
            multipart: true,
            ..SuiteCfg::CI
        };
        // red under the CI spec AND under the S3 spec (C14: a 409 on a create is admitted only behind a delete)
        let s3 = SuiteCfg {
            spec: SpecCfg {
                lost_retry_rejects: false,
                conflict_409: true,
            },
            ..cfg
        };
        let red_suite = conformance(cfg, fresh(Faults::SOME, Some(m)))
            .await
            .is_err()
            && conformance(s3, fresh(Faults::SOME, Some(m))).await.is_err();
        let red_scenario = stale_incarnation_is_refused(&*fresh(Faults::NONE, Some(m))(1), 1 << 40)
            .await
            .is_err();
        if !red_suite && !red_scenario {
            green.push(m);
        }
    }
    assert!(green.is_empty(), "the suite stayed green on {green:?}");
}

#[tokio::test]
async fn a_stale_incarnation_cas_is_refused() {
    stale_incarnation_is_refused(&*fresh(Faults::NONE, None)(7), 1 << 40)
        .await
        .unwrap();
    assert!(
        stale_incarnation_is_refused(
            &*fresh(Faults::NONE, Some(Mutant::EtagRestartsAfterDelete))(7),
            1 << 40
        )
        .await
        .is_err()
    );
}

// ---- the checker on hand-written histories: what it must reject and what it must accept ----

fn ev(client: usize, call: u64, ret: u64, op: Op, outcome: Outcome) -> Event {
    Event {
        client,
        op,
        call,
        ret,
        outcome,
    }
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
const NO: SpecCfg = SpecCfg {
    lost_retry_rejects: false,
    conflict_409: false,
};

#[test]
fn a_lost_update_is_rejected() {
    // c0 and c1 both update at e1, one after the other: the second must be refused (C2, C3).
    let h = vec![
        ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1")),
        ev(0, 3, 4, put(0, 2, Cond::IfMatch("e1".into())), ok("e2")),
        ev(1, 5, 6, put(0, 3, Cond::IfMatch("e1".into())), ok("e3")),
    ];
    assert!(check(&h, NO).is_err());
    let h2 = vec![
        h[0].clone(),
        h[1].clone(),
        ev(
            1,
            5,
            6,
            put(0, 3, Cond::IfMatch("e1".into())),
            r(Reply::Precondition),
        ),
    ];
    check(&h2, NO).unwrap();
}

#[test]
fn a_stale_read_is_rejected() {
    let h = vec![
        ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1")),
        ev(0, 3, 4, put(0, 2, Cond::Overwrite), ok("e2")),
        ev(
            1,
            5,
            6,
            Op::Get { key: 0 },
            r(Reply::Got {
                val: 1,
                etag: "e1".into(),
            }),
        ),
    ];
    assert!(
        check(&h, NO).is_err(),
        "a read after a completed overwrite saw the old version (C4)"
    );
    // overlapping the overwrite, either side is fine
    let h = vec![
        h[0].clone(),
        ev(0, 3, 9, put(0, 2, Cond::Overwrite), ok("e2")),
        ev(
            1,
            5,
            6,
            Op::Get { key: 0 },
            r(Reply::Got {
                val: 1,
                etag: "e1".into(),
            }),
        ),
    ];
    check(&h, NO).unwrap();
}

#[test]
fn a_list_that_misses_a_completed_put_is_rejected() {
    // the marker/claim handshake of gc_liveness: a PUT that returned is in every LIST called after
    let h = vec![
        ev(0, 1, 2, put(0, 1, Cond::Create), ok("e1")),
        ev(1, 3, 4, Op::List { group: None }, r(Reply::Listed(vec![]))),
    ];
    assert!(check(&h, NO).is_err());
    let h = vec![
        ev(0, 1, 9, put(0, 1, Cond::Create), ok("e1")),
        ev(1, 3, 4, Op::List { group: None }, r(Reply::Listed(vec![]))),
    ];
    check(&h, NO).unwrap();
}

#[test]
fn an_ambiguous_write_may_have_landed_or_not_and_the_store_must_then_say_so_consistently() {
    let lost = || ev(0, 1, 2, put(0, 1, Cond::Create), Outcome::Ambiguous);
    let none = ev(1, 10, 11, Op::Get { key: 0 }, r(Reply::NotFound));
    let some = ev(
        1,
        10,
        11,
        Op::Get { key: 0 },
        r(Reply::Got {
            val: 1,
            etag: "e1".into(),
        }),
    );
    check(&[lost(), none.clone()], NO).unwrap(); // E-s3-lost: not applied
    check(&[lost(), some.clone()], NO).unwrap(); // E-s3-lost: applied, answer lost
    // but not both, in one order: it landed, then it did not
    assert!(
        check(
            &[
                lost(),
                some.clone(),
                ev(1, 12, 13, Op::Get { key: 0 }, r(Reply::NotFound))
            ],
            NO
        )
        .is_err()
    );
    // the retry of a landed create answers AlreadyExists, and the bytes there are its own: on_conflict adopts them
    let retry = ev(0, 3, 4, put(0, 1, Cond::Create), r(Reply::AlreadyExists));
    check(&[lost(), retry.clone(), some.clone()], NO).unwrap();
    assert!(
        check(&[retry], NO).is_err(),
        "AlreadyExists on an empty store, with nothing ambiguous before it"
    );
}

#[test]
fn a_retried_conditional_write_may_be_rejected_by_its_own_landing_only_behind_a_retrying_client() {
    let first = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let cas = ev(
        0,
        3,
        4,
        put(0, 2, Cond::IfMatch("e1".into())),
        r(Reply::Precondition),
    );
    let get2 = ev(
        1,
        5,
        6,
        Op::Get { key: 0 },
        r(Reply::Got {
            val: 2,
            etag: "e2".into(),
        }),
    );
    let bind = ev(2, 7, 8, put(0, 9, Cond::Overwrite), Outcome::Ambiguous); // gives the book no e2: use a Get that binds it
    let h = vec![first, cas, get2, bind];
    assert!(
        check(&h, NO).is_err(),
        "a rejection with a true condition and no retrying client"
    );
    check(
        &h,
        SpecCfg {
            lost_retry_rejects: true,
            ..NO
        },
    )
    .unwrap();
}

#[test]
fn a_list_out_of_order_is_c8b_and_an_acknowledged_write_that_vanishes_is_rejected() {
    let put1 = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let put2 = ev(0, 3, 4, put(1, 2, Cond::Overwrite), ok("e2"));
    let l = |k: Vec<Key>| ev(1, 5, 6, Op::List { group: None }, r(Reply::Listed(k)));
    check(&[put1.clone(), put2.clone(), l(vec![0, 1])], NO).unwrap();
    assert!(
        check(&[put1.clone(), put2.clone(), l(vec![1, 0])], NO)
            .unwrap_err()
            .0
            .contains("C8b")
    );
    // C11: acknowledged, then gone with no delete
    let get = ev(1, 5, 6, Op::Get { key: 0 }, r(Reply::NotFound));
    assert!(check(&[put1, get], NO).is_err());
}

#[test]
fn an_etag_that_names_two_versions_is_rejected() {
    let h = vec![
        ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e")),
        ev(0, 3, 4, put(0, 2, Cond::Overwrite), ok("e")),
    ];
    assert!(check(&h, NO).unwrap_err().0.contains("C5"));
}

#[test]
fn conditional_delete_follows_c7() {
    let base = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let del = |etag: &str, b: bool, call| {
        ev(
            0,
            call,
            call + 1,
            Op::DeleteIfMatch {
                key: 0,
                etag: etag.into(),
            },
            r(Reply::CondDeleted(b)),
        )
    };
    check(
        &[
            base.clone(),
            del("stale", false, 3),
            del("e1", true, 5),
            del("e1", true, 7),
        ],
        NO,
    )
    .unwrap();
    assert!(
        check(&[base.clone(), del("stale", true, 3)], NO).is_err(),
        "deleted at a stale version"
    );
    assert!(
        check(&[base.clone(), del("e1", false, 3)], NO).is_err(),
        "refused at the current version"
    );
    let get = ev(
        1,
        9,
        10,
        Op::Get { key: 0 },
        r(Reply::Got {
            val: 1,
            etag: "e1".into(),
        }),
    );
    assert!(
        check(&[base, del("e1", true, 3), get], NO).is_err(),
        "readable after its delete"
    );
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
    assert!(
        allowed(&create, &Reply::AlreadyExists)
            && !allowed(&create, &Reply::PutOk { etag: "x".into() })
    );
    assert!(
        allowed(&stale, &Reply::Precondition)
            && !allowed(&stale, &Reply::PutOk { etag: "x".into() })
    );
    assert!(
        allowed(&cur, &Reply::PutOk { etag: "x".into() }) && !allowed(&cur, &Reply::Precondition)
    );
    let mut s = ProbeState::NeedCreate;
    let step = |s: &mut ProbeState, rep| match probe_step(*s, rep, false, false) {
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
    assert!(
        present
            .step(&book, NO, &create, &Reply::PutOk { etag: "e9".into() })
            .is_empty(),
        "a first put never replaces an object"
    );
    // a writer that read version 1: its If-Match PUT lands iff the key still holds version 1
    let cas = put(0, 9, Cond::IfMatch("e1".into()));
    assert!(
        present
            .step(&book, NO, &cas, &Reply::PutOk { etag: "e9".into() })
            .is_empty(),
        "a versioned publish never replaces another version"
    );
    assert_eq!(
        State::with_vals(&[(0, 1)])
            .step(&book, NO, &cas, &Reply::PutOk { etag: "e9".into() })
            .len(),
        1
    );
    // E-s3-lost: the writer's PUT landed and the answer was lost; its retry is refused and the store holds its own bytes: adopted
    use glidefs_kernels::manifest_publish::{Resolution, on_conflict};
    assert_eq!(on_conflict(Some(b"mine"), b"mine", 5, 5), Resolution::Adopt);
}

// ---- real S3, and any other backend, through the same entry point ----

// ---- review round: the documented LIST, the HEAD-only ETag hole, 409, multipart, the DynamoDB adapter ----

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
    let mid = vec![
        setup[0].clone(),
        ev(2, 12, 13, Op::Delete { key: 1 }, r(Reply::Deleted)),
        ev(3, 14, 15, put(2, 2, Cond::Overwrite), ok("e2")),
    ];
    check(&[mid.clone(), vec![list(vec![1, 2])]].concat(), NO).unwrap();
    for ans in [vec![], vec![1], vec![2]] {
        check(&[mid.clone(), vec![list(ans)]].concat(), NO).unwrap();
    }
    // but a key present throughout is listed, and a key deleted before the LIST began is not
    assert!(
        check(&[setup.to_vec(), vec![list(vec![])]].concat(), NO).is_err(),
        "k1 stood throughout and was left out"
    );
    let gone = [
        setup.to_vec(),
        vec![
            ev(2, 3, 4, Op::Delete { key: 1 }, r(Reply::Deleted)),
            list(vec![1]),
        ],
    ]
    .concat();
    assert!(
        check(&gone, NO).is_err(),
        "k1 was deleted before the LIST began and was listed"
    );
}

/// Review finding 2: an ETag seen only by HEAD names one version for ever.
#[test]
fn an_etag_seen_only_by_head_cannot_name_a_later_incarnation() {
    let head_x = |call| {
        ev(
            1,
            call,
            call + 1,
            Op::Head { key: 0 },
            r(Reply::Head { etag: "X".into() }),
        )
    };
    let base = vec![
        ev(0, 1, 2, put(0, 1, Cond::Create), Outcome::Ambiguous),
        head_x(3),
        ev(0, 5, 6, Op::Delete { key: 0 }, r(Reply::Deleted)),
        ev(0, 7, 8, put(0, 2, Cond::Create), Outcome::Ambiguous),
    ];
    // r1 (C15): the stale incarnation's If-Match lands on the next one
    let mut r1 = base.clone();
    r1.extend([
        get_absent(1, 9, 10, 0),
        ev(2, 11, 12, put(0, 3, Cond::IfMatch("X".into())), ok("Y")),
    ]);
    assert!(
        check(&r1, NO).is_err(),
        "a CAS at a deleted incarnation's ETag landed"
    );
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
    let cas = |c, t, k: Key, v| {
        ev(
            c,
            t,
            t + 1,
            put(k, v, Cond::IfMatch("S".into())),
            ok(&format!("N{t}")),
        )
    };
    let del_if = |c, t, k: Key| {
        ev(
            c,
            t,
            t + 1,
            Op::DeleteIfMatch {
                key: k,
                etag: "S".into(),
            },
            r(Reply::CondDeleted(true)),
        )
    };
    // (a) one ETag, the current ETag of two versions (C5)
    let a = [
        create(0, 1, 0, 1),
        create(0, 3, 1, 2),
        cas(0, 5, 0, 10),
        cas(0, 7, 1, 11),
    ];
    assert!(
        check(&a, NO).is_err(),
        "S was the current ETag of two versions"
    );
    // (b) a CAS at a deleted incarnation's ETag lands on the next incarnation (C15)
    let b = [
        create(0, 1, 0, 1),
        cas(0, 3, 0, 10),
        ev(0, 5, 6, Op::Delete { key: 0 }, r(Reply::Deleted)),
        create(0, 7, 0, 3),
        cas(0, 9, 0, 12),
    ];
    assert!(
        check(&b, NO).is_err(),
        "a CAS at a deleted incarnation's ETag landed"
    );
    // (c') the same through the conditional delete. Both creates are ambiguous but PROVEN landed (a later create answers AlreadyExists), and
    // neither ETag is ever shown, so only the binding made by the first `CondDeleted(true)` refuses the second. (With an acknowledged create the
    // history is refused by C7 alone and proves nothing of the binding.) The control, a LIST that still shows k1, is legal.
    let exists = |c, t, k: Key, v| {
        ev(
            c,
            t,
            t + 1,
            put(k, v, Cond::Create),
            r(Reply::AlreadyExists),
        )
    };
    let c = [
        create(0, 1, 0, 1),
        create(1, 3, 1, 2),
        exists(1, 5, 1, 9),
        exists(0, 5, 0, 8),
        del_if(2, 7, 0),
        del_if(3, 9, 1),
        ev(
            3,
            11,
            12,
            Op::List { group: None },
            r(Reply::Listed(vec![])),
        ),
    ];
    assert!(
        check(&c, NO).is_err(),
        "S was the current ETag of two versions"
    );
    let control = [
        &c[..5],
        &[ev(
            3,
            11,
            12,
            Op::List { group: None },
            r(Reply::Listed(vec![1])),
        )],
    ]
    .concat();
    check(&control, NO).unwrap();
    // the controls: ONE use of S is legal, and so is a second after the key it named is gone and S is not shown again
    check(&a[..3], NO).unwrap();
    let absent = [
        create(0, 1, 0, 1),
        create(0, 3, 1, 2),
        del_if(0, 5, 0),
        del_if(0, 7, 1),
    ];
    check(&absent, NO).unwrap(); // k1's create may not have landed: deleting an absent key is `true`
}

/// Review finding 3: C14 lets S3 answer 409 to any conditional write, so a store that always does passes the checker. The per-kind count of
/// answered-yes writes is what a live leg adds, and it must fail such a store.
#[tokio::test]
async fn a_store_that_refuses_every_conditional_write_passes_the_checker_and_fails_the_landed_count()
 {
    struct Always409(Arc<dyn ContractStore>);
    #[async_trait::async_trait]
    impl ContractStore for Always409 {
        async fn call(&self, op: &Op) -> Outcome {
            match op {
                Op::Put {
                    cond: Cond::IfMatch(_),
                    ..
                } => Outcome::Reply(Reply::AlreadyExists),
                _ => self.0.call(op).await,
            }
        }
    }
    let s3 = SpecCfg {
        lost_retry_rejects: true,
        conflict_409: true,
    };
    let cfg = SuiteCfg {
        histories: 20,
        multipart: true,
        spec: s3,
        ..SuiteCfg::CI
    };
    let sum = conformance(cfg, |seed| {
        Arc::new(Always409(backend(FaultStore::new(
            seed,
            Faults::NONE,
            None,
        ))))
    })
    .await
    .expect("the checker accepts it (C14)");
    assert!(
        sum.landed_at_least(&["put:if-match"], 3).is_err(),
        "{sum:?}"
    );
    // a store that 409s CREATES with no delete anywhere is not C14 (a create-only 409 needs a concurrent delete): the checker refuses it
    struct Spurious(Arc<dyn ContractStore>);
    #[async_trait::async_trait]
    impl ContractStore for Spurious {
        async fn call(&self, op: &Op) -> Outcome {
            match op {
                Op::Put {
                    key,
                    cond: Cond::Create,
                    ..
                } if key % 3 == 0 => Outcome::Reply(Reply::AlreadyExists),
                _ => self.0.call(op).await,
            }
        }
    }
    let nodel = SuiteCfg {
        histories: 20,
        ..cfg
    };
    assert!(
        conformance(nodel, |seed| Arc::new(Spurious(backend(FaultStore::new(
            seed,
            Faults::NONE,
            None
        )))))
        .await
        .is_err(),
        "a create 409 with no delete was admitted"
    );
    let honest = conformance(cfg, |seed| {
        backend(FaultStore::new(seed, Faults::NONE, None))
    })
    .await
    .unwrap();
    honest
        .landed_at_least(
            &[
                "put:overwrite",
                "put:create",
                "put:if-match",
                "delete-if",
                "put:create-mp",
            ],
            3,
        )
        .unwrap();
}

#[test]
fn a_409_is_a_retryable_conflict_and_never_a_precondition() {
    let first = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let cas = |o| ev(1, 3, 4, put(0, 2, Cond::IfMatch("e1".into())), r(o));
    let s3 = SpecCfg {
        conflict_409: true,
        ..NO
    };
    check(&[first.clone(), cas(Reply::AlreadyExists)], s3).unwrap(); // object_store reads an exhausted 409 as AlreadyExists
    assert!(
        check(&[first.clone(), cas(Reply::AlreadyExists)], NO).is_err(),
        "only a backend that can 409 may refuse a true condition so"
    );
    assert!(
        check(&[first, cas(Reply::Precondition)], s3).is_err(),
        "a 412 at the CURRENT version is not a conflict"
    );
}

/// Review M1: a create-only 409 means a concurrent DELETE won (S3 user guide), so the key may be absent only behind a delete of that key.
#[test]
fn a_create_409_is_admitted_only_behind_a_delete_of_the_key() {
    let s3 = SpecCfg {
        conflict_409: true,
        ..NO
    };
    let create = |o| ev(1, 5, 8, put(0, 2, Cond::Create), r(o));
    // no delete anywhere: the key is absent and the 409 has no cause
    assert!(check(&[create(Reply::AlreadyExists)], s3).is_err());
    // a delete of ANOTHER key does not explain it
    assert!(
        check(
            &[
                ev(0, 1, 2, Op::Delete { key: 1 }, r(Reply::NotFound)),
                create(Reply::AlreadyExists)
            ],
            s3
        )
        .is_err()
    );
    // a delete of the key, called before the create returned (it overlaps), does
    check(
        &[
            ev(0, 6, 9, Op::Delete { key: 0 }, r(Reply::NotFound)),
            create(Reply::AlreadyExists),
        ],
        s3,
    )
    .unwrap();
    // a delete called only after the create returned does not
    assert!(
        check(
            &[
                create(Reply::AlreadyExists),
                ev(0, 9, 10, Op::Delete { key: 0 }, r(Reply::NotFound))
            ],
            s3
        )
        .is_err()
    );
    // with the key present the 409 is just a refusal
    check(
        &[
            ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1")),
            create(Reply::AlreadyExists),
        ],
        s3,
    )
    .unwrap();
}

#[test]
fn a_multipart_create_only_is_a_create_only() {
    let first = ev(0, 1, 2, put(0, 1, Cond::Overwrite), ok("e1"));
    let mp = |o| ev(1, 3, 4, put(0, 2, Cond::CreateMultipart), o);
    check(&[first.clone(), mp(r(Reply::AlreadyExists))], NO).unwrap();
    assert!(
        check(&[first, mp(ok("e2"))], NO).is_err(),
        "a multipart create-only replaced an existing key"
    );
}

// ---- the live legs: one test per backend, each fails (never skips) when its resource is not named; `-- --ignored` ----

mod live_tests {
    use super::*;
    use futures::{FutureExt, TryStreamExt};

    fn env(k: &str) -> String {
        std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: the live leg needs it"))
    }
    /// The leg's history count: the env may only LOWER it. Each leg's `max` keeps it under `live::BUDGET` requests (S3 20, DynamoDB 25, DynamoDB
    /// scan 20: a Scan pages), whatever the environment says.
    fn histories(max: usize) -> usize {
        std::env::var("STORE_CONTRACT_HISTORIES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(max)
            .min(max)
    }
    /// Every put kind and the conditional delete must have been ANSWERED YES some times: a store that 409s or refuses every conditional
    /// write passes the checker (C14) and fails here.
    const LANDED: [&str; 4] = ["put:overwrite", "put:create", "put:if-match", "delete-if"];
    /// The live S3 client has `max_retries` 0, so no retry can reject a write's own landing (`lost_retry_rejects` off); a 409 is C14.
    fn s3_cfg() -> SuiteCfg {
        SuiteCfg {
            histories: histories(20),
            multipart: true,
            spec: SpecCfg {
                lost_retry_rejects: false,
                conflict_409: true,
            },
            ..SuiteCfg::CI
        }
    }
    /// Run `body`; then ALWAYS `cleanup`, whether `body` passed or panicked; then give `body`'s result back.
    async fn guarded<T>(
        body: impl std::future::Future<Output = T>,
        cleanup: impl std::future::Future<Output = ()>,
    ) -> T {
        let r = std::panic::AssertUnwindSafe(body).catch_unwind().await;
        cleanup.await;
        match r {
            Ok(v) => v,
            Err(p) => std::panic::resume_unwind(p),
        }
    }
    const KINDS: [&str; 9] = [
        "put:overwrite",
        "put:create",
        "put:if-match",
        "get",
        "range",
        "head",
        "delete",
        "delete-if",
        "list",
    ];

    /// S3 Standard (the default backend): `BEYOND_S3_TEST_BUCKET`, credentials from the environment or the instance.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: S3 Standard (BEYOND_S3_TEST_BUCKET)"]
    async fn live_s3_standard_conforms() {
        let bucket = env("BEYOND_S3_TEST_BUCKET");
        let run = live::run_id();
        let (store, cd, base) = live::s3(&bucket, &run);
        let budget = Arc::new(live::Budget::default());
        let mp = Arc::new(live::S3Mp::new(&bucket, budget.clone()));
        let (st, mp2) = (store.clone(), mp.clone());
        let cleanup_budget = budget.clone();
        guarded(
            async move {
                let sum = conformance(s3_cfg(), |seed| {
                    let inner = Arc::new(ObjectBackend { store: st.clone(), cd: cd.clone(), mp: Some(mp2.clone()), base: base.child(format!("h{seed}")) });
                    Arc::new(live::Counted { inner, budget: budget.clone() })
                })
                .await
                .unwrap_or_else(|v| panic!("S3 Standard broke the contract:\n{}", v.0));
                eprintln!("S3 Standard: {sum:?} (requests: {} of {})", budget.used(), live::BUDGET);
                assert!(sum.ambiguous * 5 <= sum.calls, "a run of mostly errors proves nothing: {sum:?}");
                sum.at_least(&[&KINDS[..], &["put:create-mp"]].concat(), 3).unwrap_or_else(|e| panic!("{e}"));
                sum.landed_at_least(&[&LANDED[..], &["put:create-mp"]].concat(), 3).unwrap_or_else(|e| panic!("{e}"));
                let inc = live::Counted { inner: Arc::new(ObjectBackend { store: st.clone(), cd: cd.clone(), mp: None, base: base.child("inc") }), budget: budget.clone() };
                stale_incarnation_is_refused(&inc, 1 << 41).await.unwrap_or_else(|e| panic!("S3 Standard, stale incarnation: {e}"));
            },
            async {
                let base = Path::from(format!("glidefs-store-contract/{run}"));
                // the cleanup is requests too: one LIST page per 1,000 keys, one DELETE each, all spent
                cleanup_budget.spend();
                let keys: Vec<_> = store.list(Some(&base)).try_collect().await.unwrap_or_else(|e| panic!("cleanup: LIST of glidefs-store-contract/{run} failed ({e}): its objects may remain"));
                let mut undeleted = 0;
                for m in keys {
                    cleanup_budget.spend();
                    if let Err(e) = store.delete(&m.location).await {
                        eprintln!("cleanup: could not delete {}: {e}", m.location);
                        undeleted += 1;
                    }
                }
                cleanup_budget.spend();
                let left: Vec<_> = store.list(Some(&base)).try_collect().await.unwrap_or_else(|e| panic!("cleanup: the final LIST failed ({e}): objects may remain"));
                assert!(left.is_empty() && undeleted == 0, "cleanup left {} objects ({undeleted} deletes failed) under glidefs-store-contract/{run}", left.len());
            },
        )
        .await;
    }

    /// The production DynamoDB store (`DdbMetaStore`) on the standing table `scripts/ddb-table/up.sh` makes (`BEYOND_DDB_TEST_TABLE`, hash key `pk`
    /// only): the contract suite, the stale incarnation, the item limit, then pairing, the table clauses and a grant. At most `live::BUDGET`
    /// requests (a panic past it); cleanup included. Never load.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: DynamoDB (BEYOND_DDB_TEST_TABLE)"]
    async fn live_dynamodb_conforms() {
        use glidefs::metastore::MetaStore;
        use glidefs::metastore::dynamo::{DdbApi, DdbMetaStore, HttpApi};
        let table = env("BEYOND_DDB_TEST_TABLE");
        let http: Arc<dyn DdbApi> = Arc::new(live::CountedApi {
            inner: HttpApi::new(vec![], None, None, None).unwrap(),
            budget: live::Budget::default().into(),
        });
        let counted = http.clone();
        let run = live::run_id();
        // the table is dedicated: one consistent Scan page must find it empty, or a LIST's cost would grow with what is left in it
        let (st, v) = http
            .call(
                "Scan",
                serde_json::json!({ "TableName": table, "Limit": 1, "ConsistentRead": true }),
            )
            .await
            .unwrap();
        assert!(
            st == 200 && v["Items"].as_array().is_some_and(|a| a.is_empty()),
            "table {table} is not empty or not readable: {st} {v}"
        );
        let s3: Arc<dyn MetaStore> = {
            let s = crate::fault_store::FaultStore::new(1, crate::fault_store::Faults::NONE, None);
            Arc::new(glidefs::metastore::objects::ObjectMetaStore::new(
                Arc::new(s.clone()),
                Arc::new(s),
                Path::from("p"),
            ))
        };
        let store = Arc::new(DdbMetaStore::with_api(http.clone(), &table, &run, s3));
        guarded(
            async {
                let cfg = SuiteCfg {
                    histories: histories(20),
                    metastore: true,
                    ..SuiteCfg::CI
                };
                // each history's items are removed as soon as it has run, so the table never holds more than one history's keys
                let sum = conformance_each(
                    cfg,
                    |_| Arc::new(crate::backend::MetaBackend(store.clone())),
                    |_| clean(&counted, &table, &run),
                )
                .await
                .unwrap_or_else(|v| panic!("DynamoDB broke the contract:\n{}", v.0));
                eprintln!("DynamoDB: {sum:?}");
                assert!(
                    sum.ambiguous * 5 <= sum.calls,
                    "a run of mostly errors proves nothing: {sum:?}"
                );
                let kinds = [
                    "put:create",
                    "put:if-match",
                    "get",
                    "head",
                    "delete-if",
                    "list",
                ];
                sum.at_least(&kinds, 3).unwrap_or_else(|e| panic!("{e}"));
                sum.landed_at_least(&["put:create", "put:if-match", "delete-if"], 3)
                    .unwrap_or_else(|e| panic!("{e}"));
                stale_incarnation_is_refused(&crate::backend::MetaBackend(store.clone()), 1 << 41)
                    .await
                    .unwrap_or_else(|e| panic!("DynamoDB, stale incarnation: {e}"));
                // C13: an item over the limit is refused visibly, never truncated
                assert!(matches!(
                    store
                        .create("big", bytes::Bytes::from(vec![1u8; 401 * 1024]))
                        .await,
                    Err(glidefs::metastore::Failure::Refused(_))
                ));
                // the table clauses, the pairing (both copies; the S3 copy is in memory here) and a grant, against the real table
                clean(&counted, &table, &run)
                    .await
                    .unwrap_or_else(|e| panic!("{e}")); // the first pairing needs an empty head store
                store.check_table().await.unwrap_or_else(|e| panic!("{e}"));
                store.pair().await.unwrap_or_else(|e| panic!("{e}"));
                store.before_grant().await.unwrap();
            },
            async {
                // the sentinel too: it is this run's
                clean(&counted, &table, &run)
                    .await
                    .unwrap_or_else(|e| panic!("cleanup of run {run} failed: {e}"));
            },
        )
        .await;
    }

    /// Delete every item of this run's pool (a consistent Scan to the end, then DeleteItem each). Errors are returned, not swallowed.
    async fn clean(
        api: &Arc<dyn glidefs::metastore::dynamo::DdbApi>,
        table: &str,
        run: &str,
    ) -> Result<(), String> {
        let mut start: Option<serde_json::Value> = None;
        loop {
            let mut req = serde_json::json!({ "TableName": table, "ConsistentRead": true, "ProjectionExpression": "pk", "FilterExpression": "begins_with(pk, :p)", "ExpressionAttributeValues": { ":p": { "S": format!("{run}/") } } });
            if let Some(k) = &start {
                req["ExclusiveStartKey"] = k.clone();
            }
            let (st, v) = api.call("Scan", req).await?;
            if st != 200 {
                return Err(format!("clean Scan {st} {v}"));
            }
            for it in v["Items"].as_array().into_iter().flatten() {
                let (st, v) = api
                    .call(
                        "DeleteItem",
                        serde_json::json!({ "TableName": table, "Key": { "pk": it["pk"] } }),
                    )
                    .await?;
                if st != 200 {
                    return Err(format!("clean DeleteItem {st} {v}"));
                }
            }
            match v.get("LastEvaluatedKey").filter(|k| k.is_object()) {
                Some(k) => start = Some(k.clone()),
                None => return Ok(()),
            }
        }
    }

    /// C1-mp on S3 Standard (DESIGN D14/D22): `CompleteMultipartUpload` with `If-None-Match: *` refuses an existing key and a key
    /// created between initiate and Complete, and completes on an absent key.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "live: S3 Standard (BEYOND_S3_TEST_BUCKET)"]
    async fn live_s3_multipart_create_only() {
        let r = live::multipart_create_only(&env("BEYOND_S3_TEST_BUCKET"), &live::run_id())
            .await
            .unwrap();
        eprintln!("multipart create-only probe: {r:?}");
        assert!(
            r.control_completes,
            "the control (an absent key) must complete: {r:?}"
        );
        assert!(
            r.complete_over_existing == 412 && r.race_refused && r.existing_intact,
            "FINDING: CompleteMultipartUpload with If-None-Match did not refuse: {r:?}"
        );
    }
}
