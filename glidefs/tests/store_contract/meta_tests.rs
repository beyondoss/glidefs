//! The production `MetaStore` under the contract: the conformance suite (the five MetaStore operations only), the startup probe and the
//! live S3 legs, all through `ObjectMetaStore`, the code that runs.
use super::backend::{ContractStore, MetaBackend};
use super::fault_store::{FaultStore, Faults, Mutant};
use super::spec::*;
use super::suite::{SuiteCfg, conformance, stale_incarnation_is_refused};
use glidefs::metastore::MetaStore;
use glidefs::metastore::objects::ObjectMetaStore;
use object_store::path::Path;
use std::sync::Arc;

/// The production S3 backend over the fault store: the same `ObjectMetaStore` that runs on S3 Standard.
fn meta(s: FaultStore) -> Arc<dyn MetaStore> {
    Arc::new(ObjectMetaStore::new(
        Arc::new(s.clone()),
        Arc::new(s),
        Path::from("c"),
    ))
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
    let cfg = SuiteCfg {
        histories: 120,
        metastore: true,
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
    let n = |f: fn(&super::fault_store::Stats) -> &std::sync::atomic::AtomicU64| -> u64 {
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
        metastore: true,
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
        // the object store's own calls (a ranged read, a multipart create, an overwrite) are not MetaStore operations; #237's suite covers them
        if matches!(
            m,
            Mutant::ListReversed
                | Mutant::RangeOffByOne
                | Mutant::MultipartIgnoresCondition
                | Mutant::MultipartCondAtInitiate
        ) {
            continue;
        }
        let cfg = SuiteCfg {
            histories: 200,
            seed: 9000,
            nkeys: 3,
            metastore: true,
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

/// The value bound is the trait's, not a backend's: an oversized value is refused (never truncated, never ambiguous), and so is a key no
/// backend can hold.
#[tokio::test]
async fn an_oversized_value_and_an_invalid_key_are_refused_not_ambiguous() {
    use glidefs::metastore::{Failure, OBJECT_MAX_VALUE_BYTES as MAX_VALUE_BYTES};
    let m = meta(FaultStore::new(1, Faults::NONE, None));
    let big = bytes::Bytes::from(vec![7u8; MAX_VALUE_BYTES + 1]);
    assert!(matches!(
        m.create("k", big.clone()).await,
        Err(Failure::Refused(_))
    ));
    assert!(matches!(
        m.put_if("k", "e", big).await,
        Err(Failure::Refused(_))
    ));
    for bad in ["", "a//b", "a/../b", "/a"] {
        assert!(
            matches!(m.get(bad).await, Err(Failure::Refused(_))),
            "{bad:?}"
        );
    }
    assert!(
        m.create("k", bytes::Bytes::from(vec![7u8; MAX_VALUE_BYTES]))
            .await
            .is_ok(),
        "the bound itself is accepted"
    );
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
    assert_eq!(
        sorted(m.list("").await.unwrap()),
        ["a/b", "a/c/d", "ab", "z"]
    );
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
        run_once(m.as_ref(), "dir")
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        run_once(m.as_ref(), "dir")
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(m.list("").await.unwrap().is_empty(), "the probe left a key");
    }

    /// Nodes that start together probe one store: each uses its own keys and removes only them, so neither trips the other's list or delete
    /// checks, and a key some other run owns is left alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_probes_at_once_on_one_store_both_pass_and_touch_only_their_own_keys() {
        let m = meta(FaultStore::new(
            9,
            Faults {
                p_503: 0.0,
                p_timeout_before: 0.0,
                p_timeout_after: 0.0,
                max_delay_us: 300,
            },
            None,
        ));
        let foreign = bytes::Bytes::from_static(b"another run's");
        let glidefs::metastore::Created::Created(_) =
            m.create("dir/other-run/probe", foreign).await.unwrap()
        else {
            panic!("create")
        };
        let probes = (0..8).map(|_| {
            let m = m.clone();
            tokio::spawn(async move { run_once(m.as_ref(), "dir").await })
        });
        for r in futures::future::join_all(probes).await {
            r.unwrap()
                .unwrap_or_else(|e| panic!("a concurrent probe failed: {e}"));
        }
        assert_eq!(
            m.list("").await.unwrap(),
            vec!["dir/other-run/probe".to_string()],
            "a probe removed a key it did not create, or left its own"
        );
    }

    /// A probe whose key already stands (a 64-bit id collision with another node's live probe) is refused at its create and leaves that key
    /// alone: it removes only what its own create wrote. The store plants the other node's key at the probe's key just before the create.
    #[tokio::test]
    async fn a_probe_never_removes_a_key_it_did_not_create() {
        struct Collides(Arc<dyn MetaStore>, std::sync::Mutex<Option<String>>);
        #[async_trait::async_trait]
        impl MetaStore for Collides {
            async fn create(
                &self,
                k: &str,
                v: bytes::Bytes,
            ) -> glidefs::metastore::Result<glidefs::metastore::Created> {
                *self.1.lock().unwrap() = Some(k.to_string());
                self.0
                    .create(k, bytes::Bytes::from_static(b"theirs"))
                    .await?;
                self.0.create(k, v).await
            }
            async fn put_if(
                &self,
                k: &str,
                e: &str,
                v: bytes::Bytes,
            ) -> glidefs::metastore::Result<glidefs::metastore::Cas> {
                self.0.put_if(k, e, v).await
            }
            async fn delete_if(&self, k: &str, e: &str) -> glidefs::metastore::Result<bool> {
                self.0.delete_if(k, e).await
            }
            async fn get(
                &self,
                k: &str,
            ) -> glidefs::metastore::Result<Option<glidefs::metastore::Versioned>> {
                self.0.get(k).await
            }
            async fn list(&self, p: &str) -> glidefs::metastore::Result<Vec<String>> {
                self.0.list(p).await
            }
            fn backend(&self) -> &'static str {
                "collides"
            }
            fn max_value_bytes(&self) -> usize {
                self.0.max_value_bytes()
            }
        }
        let m = meta(FaultStore::new(4, Faults::NONE, None));
        let c = Collides(m.clone(), Default::default());
        assert!(
            run_once(&c, "dir").await.is_err(),
            "a create answering exists must fail the probe"
        );
        let key = c.1.lock().unwrap().clone().expect("the probe created");
        let g = m
            .get(&key)
            .await
            .unwrap()
            .expect("the other probe's key was removed");
        assert_eq!(g.value, bytes::Bytes::from_static(b"theirs"));
    }

    /// A store that does not answer is waited out, and the probe then passes: seeded 503s and timeouts before and after the apply.
    #[tokio::test]
    async fn the_probe_waits_out_a_store_that_does_not_answer() {
        let m = meta(FaultStore::new(
            11,
            Faults {
                p_503: 0.04,
                p_timeout_before: 0.03,
                p_timeout_after: 0.05,
                max_delay_us: 100,
            },
            None,
        ));
        let q = Duration::from_millis(1);
        tokio::time::timeout(Duration::from_secs(60), startup(m.as_ref(), "dir", q, q))
            .await
            .expect("no hang")
            .unwrap_or_else(|e| panic!("{e}"));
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
            assert_eq!(
                refused(clause),
                before + 1,
                "{mutant:?}: the refusal is counted"
            );
        }
    }
}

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
        std::env::var("STORE_CONTRACT_HISTORIES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(max)
            .min(max)
    }
    /// The production client makes ONE attempt per call (`max_retries` 0): an answer is never the rejection of its own landed retry
    /// (C10 second half does not arise); a 409 on a create is a concurrent delete, which the adapter reports as the spec's C11.
    fn s3_cfg() -> SuiteCfg {
        SuiteCfg {
            histories: histories(20),
            metastore: true,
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
    const KINDS: [&str; 5] = ["put:create", "put:if-match", "get", "delete-if", "list"];

    /// S3 Standard (the default backend): `BEYOND_S3_TEST_BUCKET`, credentials from the environment or the instance.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: S3 Standard (BEYOND_S3_TEST_BUCKET)"]
    async fn live_s3_standard_conforms() {
        let (bucket, run, budget) = (
            env("BEYOND_S3_TEST_BUCKET"),
            live::run_id(),
            Arc::new(live::Budget::default()),
        );
        guarded(
            async {
                let sum = conformance(s3_cfg(), |seed| {
                    Arc::new(MetaBackend(live::s3(
                        &bucket,
                        &run,
                        &format!("h{seed}"),
                        &budget,
                    )))
                })
                .await
                .unwrap_or_else(|v| panic!("S3 Standard broke the contract:\n{}", v.0));
                eprintln!(
                    "S3 Standard: {sum:?}; requests spent so far: {}",
                    budget.used()
                );
                assert!(
                    sum.ambiguous * 5 <= sum.calls,
                    "a run of mostly errors proves nothing: {sum:?}"
                );
                sum.at_least(&KINDS, 3).unwrap_or_else(|e| panic!("{e}"));
                stale_incarnation_is_refused(
                    &MetaBackend(live::s3(&bucket, &run, "inc", &budget)),
                    1 << 41,
                )
                .await
                .unwrap_or_else(|e| panic!("S3 Standard, stale incarnation: {e}"));
                // ABA, characterized (E-s3-etag-content): an S3 ETag names content, so a re-created key with IDENTICAL bytes has the old
                // ETag and a stale put_if lands. A layout therefore never writes the same bytes twice (its values carry an incarnation).
                let m = live::s3(&bucket, &run, "aba", &budget);
                let same = bytes::Bytes::from_static(b"same bytes");
                let Created::Created(e1) = m.create("k", same.clone()).await.unwrap() else {
                    panic!("create")
                };
                assert!(m.delete_if("k", &e1).await.unwrap());
                let Created::Created(e2) = m.create("k", same.clone()).await.unwrap() else {
                    panic!("re-create")
                };
                assert_eq!(
                    e1, e2,
                    "S3 gave identical bytes two ETags: the ABA note is stale"
                );
                assert!(
                    matches!(
                        m.put_if("k", &e1, bytes::Bytes::from_static(b"other"))
                            .await
                            .unwrap(),
                        Cas::Put(_)
                    ),
                    "a stale ETag with identical content lands on S3"
                );
            },
            live::clean_run(&bucket, &run),
        )
        .await;
    }

    /// The startup probe on the live backend: it passes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "live: the startup probe (BEYOND_S3_TEST_BUCKET)"]
    async fn live_startup_probe_passes() {
        let (bucket, run, budget) = (
            env("BEYOND_S3_TEST_BUCKET"),
            live::run_id(),
            Arc::new(live::Budget::default()),
        );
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

/// The live S3 MetaStore: the production constructor, every request spent from #237's [`Budget`](super::live::Budget).
mod live {
    pub use super::super::live::{BUDGET, Budget, run_id};
    use async_trait::async_trait;
    use bytes::Bytes;
    use glidefs::metastore::objects::ObjectMetaStore;
    use glidefs::metastore::{Cas, Created, MetaStore, Result, Versioned};
    use std::sync::Arc;

    fn region() -> String {
        std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into())
    }

    /// The production store with every request spent from the leg's [`Budget`].
    struct Counted {
        inner: Arc<dyn MetaStore>,
        budget: Arc<Budget>,
    }

    #[async_trait]
    impl MetaStore for Counted {
        async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
            self.budget.spend();
            self.budget.spend();
            self.inner.create(key, value).await
        }
        async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
            self.budget.spend();
            self.inner.put_if(key, etag, value).await
        }
        async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
            self.budget.spend();
            self.inner.delete_if(key, etag).await
        }
        async fn get(&self, key: &str) -> Result<Option<Versioned>> {
            self.budget.spend();
            self.inner.get(key).await
        }
        async fn list(&self, prefix: &str) -> Result<Vec<String>> {
            self.budget.spend();
            self.inner.list(prefix).await
        }
        fn backend(&self) -> &'static str {
            self.inner.backend()
        }
        fn max_value_bytes(&self) -> usize {
            self.inner.max_value_bytes()
        }
    }

    /// S3 Standard under `glidefs-store-contract/{run}/{ns}/`.
    pub fn s3(bucket: &str, run: &str, ns: &str, budget: &Arc<Budget>) -> Arc<dyn MetaStore> {
        let url: url::Url = format!("s3://{bucket}/glidefs-store-contract/{run}/{ns}")
            .parse()
            .unwrap();
        let inner: Arc<dyn MetaStore> = Arc::new(
            ObjectMetaStore::s3(&url, vec![("aws_region".into(), region())], None, None)
                .expect("the production store builder"),
        );
        Arc::new(Counted {
            inner,
            budget: budget.clone(),
        })
    }

    /// Remove every key of the run, and fail (panic) if any is left or any removal failed: a leak is a finding.
    pub async fn clean_run(bucket: &str, run: &str) {
        // its own budget: a leg that died over its cap must still clean up (one request per key, bounded by what the leg wrote)
        let store = s3(bucket, run, "", &Arc::new(Budget::default()));
        let mut failed = Vec::new();
        for k in store
            .list("")
            .await
            .unwrap_or_else(|e| panic!("cleanup of run {run}: list failed: {e}"))
        {
            match store.get(&k).await {
                Ok(Some(Versioned { etag, .. })) => {
                    if let Err(e) = store.delete_if(&k, &etag).await {
                        failed.push(format!("{k}: {e}"));
                    }
                }
                Ok(None) => {}
                Err(e) => failed.push(format!("{k}: {e}")),
            }
        }
        let left = store
            .list("")
            .await
            .unwrap_or_else(|e| panic!("cleanup of run {run}: list failed: {e}"));
        assert!(
            failed.is_empty() && left.is_empty(),
            "cleanup of run {run} left {} keys; failures: {failed:?}",
            left.len()
        );
    }
}
