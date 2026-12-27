//! The startup probe: the contract's clauses, run against the configured backend before anything relies on it. A backend that breaks one is
//! refused: [`startup`] returns the error that stops the daemon, after counting it (`glidefs_metastore_probe_refused_total{clause}`) and
//! logging it. A backend that does not answer is waited out, as `storage_compatibility` waits out the object store: the failure is the
//! network's, not the store's.
//!
//! The probe is the five operations on one fresh key in a directory unique to the run under `dir`, each reply checked against what the contract allows:
//!
//! | step | clause |
//! |---|---|
//! | create; create again must be `AlreadyExists` | `create_only` (C1) |
//! | `put_if` at a stale etag must be `Precondition`; at the current etag `Put` (a new etag); at the replaced etag `Precondition`; on an absent key `Precondition` | `if_match` (C2, C3) |
//! | `get` after each write answers that write's value and etag | `strong_read` (C4, C5) |
//! | `delete_if` at a stale etag must be `false` and leave the key; at the current etag `true` and the key is then absent; again `true` (gone) | `conditional_delete` (C7) |
//! | `list(dir)` holds the key while it stands and not after the delete | `complete_list` (C8) |
//!
//! | [`RACES`] fresh keys, each raced by two `put_if` and one `delete_if` at the version it was created with: at most one is applied | `atomic` (C3) |
//!
//! The race is what refuses a store that checks the condition and then acts on it in two steps (Ceph RGW 20.2.6 passes every sequential step and
//! deleted a newer write in about one race in five). It can show that a store is not atomic, never prove that one is; that, and monotonic
//! reads across clients, are the conformance suite's (`tests/store_contract`), run against the production backends in CI and on AWS.
use super::{Cas, Created, Failure, MetaStore};
use bytes::Bytes;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clause {
    CreateOnly,
    IfMatch,
    ConditionalDelete,
    StrongRead,
    CompleteList,
    Atomic,
}

const CLAUSES: [(Clause, &str); 6] = [
    (Clause::CreateOnly, "create_only"),
    (Clause::IfMatch, "if_match"),
    (Clause::ConditionalDelete, "conditional_delete"),
    (Clause::StrongRead, "strong_read"),
    (Clause::CompleteList, "complete_list"),
    (Clause::Atomic, "atomic"),
];

static REFUSED: [AtomicU64; 6] = [const { AtomicU64::new(0) }; 6];

fn name(c: Clause) -> &'static str {
    CLAUSES.iter().find(|(k, _)| *k == c).map_or("?", |(_, n)| n)
}

/// How many times the probe refused a backend for breaking `clause`.
pub fn refused(clause: Clause) -> u64 {
    REFUSED[CLAUSES.iter().position(|(k, _)| *k == clause).unwrap_or(0)].load(Relaxed)
}

pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write;
    let _ = writeln!(out, "# HELP glidefs_metastore_probe_refused_total Startup probes that refused the metadata store, by the contract clause it broke");
    let _ = writeln!(out, "# TYPE glidefs_metastore_probe_refused_total counter");
    for (i, (_, n)) in CLAUSES.iter().enumerate() {
        let _ = writeln!(out, "glidefs_metastore_probe_refused_total{{clause=\"{n}\"}} {}", REFUSED[i].load(Relaxed));
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
    /// The backend answered, and the answer breaks the contract: no retry fixes it.
    #[error("the metadata store breaks the contract ({}): {detail}", name(*clause))]
    Refused { clause: Clause, detail: String },
    /// The backend did not answer usably (ambiguous): wait and retry.
    #[error("the metadata store did not answer: {0}")]
    Unreachable(String),
    /// The probe's own key or value was refused: a configuration, not a store, fault.
    #[error("the metadata store refused the probe: {0}")]
    Misconfigured(String),
}

impl From<Failure> for ProbeError {
    fn from(f: Failure) -> Self {
        match f {
            Failure::Ambiguous(w) => ProbeError::Unreachable(w),
            Failure::Refused(w) => ProbeError::Misconfigured(w),
        }
    }
}

/// `Ok` when `ok`, else the refusal of `clause` saying what the store answered.
fn expect(ok: bool, clause: Clause, step: &str, got: &dyn std::fmt::Debug) -> Result<(), ProbeError> {
    if ok { Ok(()) } else { Err(ProbeError::Refused { clause, detail: format!("{step}: answered {got:?}") }) }
}

const STALE: &str = "glidefs-probe-stale-etag";

/// The probe's checks on `key`, which must be absent, listing `dir` (the probe's own directory). `created` is set to the etag of this run's
/// own create once it landed (and moved to each etag this run's `put_if` wrote), so the caller removes only what this run wrote: a key that
/// already existed (a 64-bit id collision with another node's live probe) is never touched. On any error the key may be left standing.
async fn checks(store: &dyn MetaStore, dir: &str, key: &str, created: &mut Option<String>) -> Result<(), ProbeError> {
    let (v1, v2) = (Bytes::from_static(b"probe-1"), Bytes::from_static(b"probe-2"));
    let at = |g: &Option<super::Versioned>| g.as_ref().map(|v| (v.value.clone(), v.etag.clone()));

    // C1: a create on an absent key lands, a second is refused and changes nothing
    let r = store.create(key, v1.clone()).await?;
    if let Created::Created(e) = &r {
        *created = Some(e.clone());
    }
    let Created::Created(e1) = r else {
        // the probe's key is its own (unique per node and run), so nothing of ours removes it: wait and probe again
        if r == Created::DeletedConcurrently {
            return Err(ProbeError::Unreachable("create answered DeletedConcurrently".into()));
        }
        return expect(false, Clause::CreateOnly, "create on an absent key", &r);
    };
    let r = store.create(key, Bytes::from_static(b"probe-x")).await?;
    if r == Created::DeletedConcurrently {
        return Err(ProbeError::Unreachable("create answered DeletedConcurrently".into()));
    }
    expect(r == Created::AlreadyExists, Clause::CreateOnly, "create on a present key", &r)?;

    // C4, C5: the read answers the create, not the refused create
    let g = store.get(key).await?;
    expect(at(&g) == Some((v1.clone(), e1.clone())), Clause::StrongRead, "get after create", &g)?;

    // C8: the key is listed
    let l = store.list(dir).await?;
    expect(l.iter().any(|k| k == key), Clause::CompleteList, "list after create", &l)?;

    // C2: a stale etag and an absent key are refused and change nothing
    let r = store.put_if(key, STALE, Bytes::from_static(b"probe-x")).await?;
    expect(r == Cas::Precondition, Clause::IfMatch, "put_if at a stale etag", &r)?;
    // C2: the current etag lands, with a new etag (C5)
    let r = store.put_if(key, &e1, v2.clone()).await?;
    let Cas::Put(e2) = r else { return expect(false, Clause::IfMatch, "put_if at the current etag", &r) };
    *created = Some(e2.clone());
    expect(e2 != e1, Clause::StrongRead, "put_if returned the etag it replaced", &e2)?;
    // C3: the replaced etag no longer matches
    let r = store.put_if(key, &e1, Bytes::from_static(b"probe-x")).await?;
    expect(r == Cas::Precondition, Clause::IfMatch, "put_if at a replaced etag", &r)?;
    let g = store.get(key).await?;
    expect(at(&g) == Some((v2.clone(), e2.clone())), Clause::StrongRead, "get after put_if", &g)?;

    // C7: a delete at a stale or replaced etag is refused and leaves the key; at the current etag it lands; again it is gone
    for stale in [STALE, e1.as_str()] {
        let r = store.delete_if(key, stale).await?;
        expect(!r, Clause::ConditionalDelete, "delete_if at a stale etag", &r)?;
    }
    let g = store.get(key).await?;
    expect(at(&g) == Some((v2.clone(), e2.clone())), Clause::ConditionalDelete, "get after a refused delete_if", &g)?;
    let r = store.delete_if(key, &e2).await?;
    expect(r, Clause::ConditionalDelete, "delete_if at the current etag", &r)?;
    let r = store.delete_if(key, &e2).await?;
    expect(r, Clause::ConditionalDelete, "delete_if on an absent key", &r)?;

    // C4, C8, C2: gone from read, list and update
    let g = store.get(key).await?;
    expect(g.is_none(), Clause::ConditionalDelete, "get after delete_if", &g)?;
    let l = store.list(dir).await?;
    expect(!l.iter().any(|k| k == key), Clause::CompleteList, "list after delete_if", &l)?;
    let r = store.put_if(key, &e2, Bytes::from_static(b"probe-x")).await?;
    expect(r == Cas::Precondition, Clause::IfMatch, "put_if on an absent key", &r)?;
    Ok(())
}

/// How many keys the race step races, all at once: a store that loses one race in five gets past them about once in 1,200 starts.
pub const RACES: usize = 32;

/// One race on `key`, which must be absent: created, then two updates and a delete at once, each on condition of the created version. `Ok(None)`: at
/// most one was applied. `Ok(Some(answers))`: more were, so the store dropped a write it acknowledged. A contender that got no answer says nothing.
async fn race(store: &dyn MetaStore, key: &str) -> Result<Option<String>, ProbeError> {
    let created = match store.create(key, Bytes::from_static(b"race")).await? {
        Created::Created(e) => e,
        r => return Err(ProbeError::Unreachable(format!("the race's own key answered its create with {r:?}"))),
    };
    let (a, b, gone) = tokio::join!(
        store.put_if(key, &created, Bytes::from_static(b"race-a")),
        store.put_if(key, &created, Bytes::from_static(b"race-b")),
        store.delete_if(key, &created),
    );
    let applied = [matches!(a, Ok(Cas::Put(_))), matches!(b, Ok(Cas::Put(_))), matches!(gone, Ok(true))].iter().filter(|w| **w).count();
    // Remove what stands: only this run knows the key.
    match store.get(key).await {
        Ok(None) => {}
        Ok(Some(v)) => remove(store, key, &v.etag).await,
        Err(e) => crate::failloud::record(crate::failloud::Leak::ProbeObject, key, &e),
    }
    Ok((applied > 1).then(|| format!("two updates and a delete at one version answered {a:?}, {b:?} and {gone:?}")))
}

/// C3: the condition and the write are one step, or the store loses writes it acknowledged. The races still owed run at once; one whose own
/// key was not created or raced for want of an answer stays owed.
async fn races(store: &dyn MetaStore, dir: &str, owed: &mut usize) -> Result<(), ProbeError> {
    // Mutation: the race is not run, so a store that is atomic only on a quiet key passes.
    if cfg!(feature = "mut_probe_skips_races") {
        return Ok(());
    }
    let keys: Vec<String> = (0..*owed).map(|i| format!("{dir}/race-{i}")).collect();
    let answers = futures::future::join_all(keys.iter().map(|k| race(store, k))).await;
    // A race that was lost refuses the store, whatever the others answered.
    if let Some(detail) = answers.iter().find_map(|r| r.as_ref().ok().and_then(Clone::clone)) {
        return Err(ProbeError::Refused { clause: Clause::Atomic, detail });
    }
    *owed = answers.iter().filter(|r| r.is_err()).count();
    answers.into_iter().collect::<Result<Vec<_>, _>>().map(|_| ())
}

/// What a startup's probe has shown so far. An unanswered request costs only the step it was in: a store that throttles one request in ten
/// answers all of a probe's hundred or more about never, so a probe that started over each time would never end.
struct Progress {
    /// [`checks`] passed, on one key from its first step to its last.
    checked: bool,
    /// Races not yet run to an answer.
    races_owed: usize,
}

impl Progress {
    const NONE: Progress = Progress { checked: false, races_owed: RACES };
}

/// Remove the version `etag` names at `key`, counted (never swallowed) when that fails. Conditional on the etag this run's own create
/// returned, so it can only remove what this run wrote.
async fn remove(store: &dyn MetaStore, key: &str, etag: &str) {
    if let Err(e) = store.delete_if(key, etag).await {
        crate::failloud::record(crate::failloud::Leak::ProbeObject, key, &e);
    }
}

/// One attempt at what `done` still lacks: a fresh run directory `{dir}/{run}` unique to this node and this run (a random 64-bit id), [`checks`] on one key in it, and
/// removal of that key only, at the etag this run wrote (never a key that already stood). Two nodes probing one store at once never see each other's keys, so neither trips the other's list or delete
/// checks. A probe key a crashed run left stays (one small object under `dir`); no run deletes a key it did not create.
/// `answered` is set when the store answered any of it.
async fn attempt(store: &dyn MetaStore, dir: &str, done: &mut Progress, answered: &mut bool) -> Result<(), ProbeError> {
    // Mutation: every attempt starts over, so a store that throttles some requests is waited for without end.
    if cfg!(feature = "mut_probe_starts_over") {
        *done = Progress::NONE;
    }
    let run = format!("{dir}/{:016x}", rand::random::<u64>());
    if !done.checked {
        let key = format!("{run}/probe");
        let mut created = None;
        let outcome = checks(store, &run, &key, &mut created).await;
        *answered = created.is_some();
        // only what this run's create wrote (its latest etag): a refused create leaves `created` empty and the key alone
        if let Some(etag) = created {
            remove(store, &key, &etag).await;
        }
        outcome?;
        done.checked = true;
    }
    let owed = done.races_owed;
    let outcome = races(store, &run, &mut done.races_owed).await;
    *answered |= done.races_owed < owed;
    outcome
}

/// The whole probe, once: every request must be answered.
pub async fn run_once(store: &dyn MetaStore, dir: &str) -> Result<(), ProbeError> {
    attempt(store, dir, &mut { Progress::NONE }, &mut false).await
}

/// Refuse the backend, or wait for it: probe until it passes (`Ok`), breaks a clause or is misconfigured (`Err`, counted and logged), with
/// a wait of `initial` between attempts that doubles, up to `max`, only while it answers nothing. What an attempt showed stands for the next
/// ([`Progress`]).
pub async fn startup(store: &dyn MetaStore, dir: &str, initial: Duration, max: Duration) -> anyhow::Result<()> {
    let mut delay = initial;
    let mut done = Progress::NONE;
    loop {
        let mut answered = false;
        match attempt(store, dir, &mut done, &mut answered).await {
            Ok(()) => {
                tracing::info!(backend = store.backend(), "metadata store probe passed");
                return Ok(());
            }
            Err(ProbeError::Unreachable(e)) => {
                if answered {
                    delay = initial;
                }
                tracing::warn!(backend = store.backend(), error = %e, retry_in = ?delay, checked = done.checked, races_owed = done.races_owed, "metadata store left part of the startup probe unanswered; trying that part again");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(max);
            }
            Err(e) => {
                if let ProbeError::Refused { clause, .. } = &e {
                    REFUSED[CLAUSES.iter().position(|(k, _)| k == clause).unwrap_or(0)].fetch_add(1, Relaxed);
                }
                tracing::error!(backend = store.backend(), error = %e, "metadata store refused at startup (glidefs_metastore_probe_refused_total)");
                return Err(e.into());
            }
        }
    }
}

#[cfg(test)]
mod race_tests {
    use super::*;
    use crate::metastore::{MemMetaStore, Versioned};

    /// A store right on a quiet key whose DELETE checks the version and removes the key in two steps, as Ceph RGW's does.
    struct TwoStepDelete(MemMetaStore);

    #[async_trait::async_trait]
    impl MetaStore for TwoStepDelete {
        async fn create(&self, key: &str, value: Bytes) -> super::super::Result<Created> {
            self.0.create(key, value).await
        }
        async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> super::super::Result<Cas> {
            tokio::time::sleep(Duration::from_millis(1)).await;
            self.0.put_if(key, etag, value).await
        }
        async fn delete_if(&self, key: &str, etag: &str) -> super::super::Result<bool> {
            match self.0.get(key).await? {
                None => return Ok(true),
                Some(v) if v.etag != etag => return Ok(false),
                Some(_) => {}
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            match self.0.get(key).await? {
                None => Ok(true),
                Some(now) => self.0.delete_if(key, &now.etag).await,
            }
        }
        async fn get(&self, key: &str) -> super::super::Result<Option<Versioned>> {
            self.0.get(key).await
        }
        async fn list(&self, prefix: &str) -> super::super::Result<Vec<String>> {
            self.0.list(prefix).await
        }
        fn backend(&self) -> &'static str {
            "two-step"
        }
        fn max_value_bytes(&self) -> usize {
            self.0.max_value_bytes()
        }
    }

    /// Red under `mut_probe_skips_races`: the store answers every sequential step rightly and is let in.
    #[tokio::test]
    async fn a_store_whose_conditional_delete_is_two_steps_is_refused() {
        let store = TwoStepDelete(MemMetaStore::default());
        checks(&store, "seq", "seq/k", &mut None).await.expect("every sequential step is answered rightly");
        let r = run_once(&store, "dir").await;
        assert!(matches!(r, Err(ProbeError::Refused { clause: Clause::Atomic, .. })), "{r:?}");
    }

    /// An atomic store that leaves one request in ten unanswered (a 503), by a fixed sequence.
    struct Throttling(MemMetaStore, std::sync::Mutex<rand::rngs::StdRng>);

    impl Throttling {
        fn turn(&self) -> super::super::Result<()> {
            use rand::Rng;
            if self.1.lock().unwrap().gen_bool(0.1) { Err(Failure::Ambiguous("503 SlowDown".into())) } else { Ok(()) }
        }
    }

    #[async_trait::async_trait]
    impl MetaStore for Throttling {
        async fn create(&self, key: &str, value: Bytes) -> super::super::Result<Created> {
            self.turn()?;
            self.0.create(key, value).await
        }
        async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> super::super::Result<Cas> {
            self.turn()?;
            self.0.put_if(key, etag, value).await
        }
        async fn delete_if(&self, key: &str, etag: &str) -> super::super::Result<bool> {
            self.turn()?;
            self.0.delete_if(key, etag).await
        }
        async fn get(&self, key: &str) -> super::super::Result<Option<Versioned>> {
            self.turn()?;
            self.0.get(key).await
        }
        async fn list(&self, prefix: &str) -> super::super::Result<Vec<String>> {
            self.turn()?;
            self.0.list(prefix).await
        }
        fn backend(&self) -> &'static str {
            "throttling"
        }
        fn max_value_bytes(&self) -> usize {
            self.0.max_value_bytes()
        }
    }

    /// The crash-replay leg whose store answers one request in ten with a 503 waited past its minute for this. Red under
    /// `mut_probe_starts_over`.
    #[tokio::test(start_paused = true)]
    async fn a_store_that_throttles_one_request_in_ten_is_let_in_within_a_minute() {
        use rand::SeedableRng;
        for seed in 0..50 {
            let store = Throttling(MemMetaStore::default(), std::sync::Mutex::new(rand::rngs::StdRng::seed_from_u64(seed)));
            let up = startup(&store, "dir", Duration::from_secs(1), Duration::from_secs(30));
            tokio::time::timeout(Duration::from_secs(60), up).await.unwrap_or_else(|_| panic!("seed {seed}: still probing")).unwrap();
        }
    }

    /// What earlier attempts showed never lets in a store that loses a race.
    #[tokio::test]
    async fn a_store_that_loses_races_is_refused_after_its_checks_passed() {
        let store = TwoStepDelete(MemMetaStore::default());
        let r = attempt(&store, "dir", &mut Progress { checked: true, races_owed: RACES }, &mut false).await;
        assert!(matches!(r, Err(ProbeError::Refused { clause: Clause::Atomic, .. })), "{r:?}");
    }

    #[tokio::test]
    async fn an_atomic_store_passes_and_keeps_nothing_of_the_probe() {
        let store = MemMetaStore::default();
        run_once(&store, "dir").await.expect("an atomic store passes");
        assert_eq!(store.list("").await.unwrap(), Vec::<String>::new());
    }
}
