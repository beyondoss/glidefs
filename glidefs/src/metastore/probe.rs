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
//! One probe checks sequential behaviour on a quiet key: it cannot show atomicity under races or monotonic reads across clients; those are
//! the conformance suite's (`tests/store_contract`), run against the production backends in CI and on AWS.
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
}

const CLAUSES: [(Clause, &str); 5] = [
    (Clause::CreateOnly, "create_only"),
    (Clause::IfMatch, "if_match"),
    (Clause::ConditionalDelete, "conditional_delete"),
    (Clause::StrongRead, "strong_read"),
    (Clause::CompleteList, "complete_list"),
];

static REFUSED: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];

fn name(c: Clause) -> &'static str {
    CLAUSES
        .iter()
        .find(|(k, _)| *k == c)
        .map_or("?", |(_, n)| n)
}

/// How many times the probe refused a backend for breaking `clause`.
pub fn refused(clause: Clause) -> u64 {
    REFUSED[CLAUSES.iter().position(|(k, _)| *k == clause).unwrap_or(0)].load(Relaxed)
}

pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write;
    let _ = writeln!(
        out,
        "# HELP glidefs_metastore_probe_refused_total Startup probes that refused the metadata store, by the contract clause it broke"
    );
    let _ = writeln!(out, "# TYPE glidefs_metastore_probe_refused_total counter");
    for (i, (_, n)) in CLAUSES.iter().enumerate() {
        let _ = writeln!(
            out,
            "glidefs_metastore_probe_refused_total{{clause=\"{n}\"}} {}",
            REFUSED[i].load(Relaxed)
        );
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
fn expect(
    ok: bool,
    clause: Clause,
    step: &str,
    got: &dyn std::fmt::Debug,
) -> Result<(), ProbeError> {
    if ok {
        Ok(())
    } else {
        Err(ProbeError::Refused {
            clause,
            detail: format!("{step}: answered {got:?}"),
        })
    }
}

const STALE: &str = "glidefs-probe-stale-etag";

/// The probe's checks on `key`, which must be absent, listing `dir` (the probe's own directory). `created` is set to the etag of this run's
/// own create once it landed (and moved to each etag this run's `put_if` wrote), so the caller removes only what this run wrote: a key that
/// already existed (a 64-bit id collision with another node's live probe) is never touched. On any error the key may be left standing.
async fn checks(
    store: &dyn MetaStore,
    dir: &str,
    key: &str,
    created: &mut Option<String>,
) -> Result<(), ProbeError> {
    let (v1, v2) = (
        Bytes::from_static(b"probe-1"),
        Bytes::from_static(b"probe-2"),
    );
    let at = |g: &Option<super::Versioned>| g.as_ref().map(|v| (v.value.clone(), v.etag.clone()));

    // C1: a create on an absent key lands, a second is refused and changes nothing
    let r = store.create(key, v1.clone()).await?;
    if let Created::Created(e) = &r {
        *created = Some(e.clone());
    }
    let Created::Created(e1) = r else {
        // the probe's key is its own (unique per node and run), so nothing of ours removes it: wait and probe again
        if r == Created::DeletedConcurrently {
            return Err(ProbeError::Unreachable(
                "create answered DeletedConcurrently".into(),
            ));
        }
        return expect(false, Clause::CreateOnly, "create on an absent key", &r);
    };
    let r = store.create(key, Bytes::from_static(b"probe-x")).await?;
    if r == Created::DeletedConcurrently {
        return Err(ProbeError::Unreachable(
            "create answered DeletedConcurrently".into(),
        ));
    }
    expect(
        r == Created::AlreadyExists,
        Clause::CreateOnly,
        "create on a present key",
        &r,
    )?;

    // C4, C5: the read answers the create, not the refused create
    let g = store.get(key).await?;
    expect(
        at(&g) == Some((v1.clone(), e1.clone())),
        Clause::StrongRead,
        "get after create",
        &g,
    )?;

    // C8: the key is listed
    let l = store.list(dir).await?;
    expect(
        l.iter().any(|k| k == key),
        Clause::CompleteList,
        "list after create",
        &l,
    )?;

    // C2: a stale etag and an absent key are refused and change nothing
    let r = store
        .put_if(key, STALE, Bytes::from_static(b"probe-x"))
        .await?;
    expect(
        r == Cas::Precondition,
        Clause::IfMatch,
        "put_if at a stale etag",
        &r,
    )?;
    // C2: the current etag lands, with a new etag (C5)
    let r = store.put_if(key, &e1, v2.clone()).await?;
    let Cas::Put(e2) = r else {
        return expect(false, Clause::IfMatch, "put_if at the current etag", &r);
    };
    *created = Some(e2.clone());
    expect(
        e2 != e1,
        Clause::StrongRead,
        "put_if returned the etag it replaced",
        &e2,
    )?;
    // C3: the replaced etag no longer matches
    let r = store
        .put_if(key, &e1, Bytes::from_static(b"probe-x"))
        .await?;
    expect(
        r == Cas::Precondition,
        Clause::IfMatch,
        "put_if at a replaced etag",
        &r,
    )?;
    let g = store.get(key).await?;
    expect(
        at(&g) == Some((v2.clone(), e2.clone())),
        Clause::StrongRead,
        "get after put_if",
        &g,
    )?;

    // C7: a delete at a stale or replaced etag is refused and leaves the key; at the current etag it lands; again it is gone
    for stale in [STALE, e1.as_str()] {
        let r = store.delete_if(key, stale).await?;
        expect(
            !r,
            Clause::ConditionalDelete,
            "delete_if at a stale etag",
            &r,
        )?;
    }
    let g = store.get(key).await?;
    expect(
        at(&g) == Some((v2.clone(), e2.clone())),
        Clause::ConditionalDelete,
        "get after a refused delete_if",
        &g,
    )?;
    let r = store.delete_if(key, &e2).await?;
    expect(
        r,
        Clause::ConditionalDelete,
        "delete_if at the current etag",
        &r,
    )?;
    let r = store.delete_if(key, &e2).await?;
    expect(
        r,
        Clause::ConditionalDelete,
        "delete_if on an absent key",
        &r,
    )?;

    // C4, C8, C2: gone from read, list and update
    let g = store.get(key).await?;
    expect(
        g.is_none(),
        Clause::ConditionalDelete,
        "get after delete_if",
        &g,
    )?;
    let l = store.list(dir).await?;
    expect(
        !l.iter().any(|k| k == key),
        Clause::CompleteList,
        "list after delete_if",
        &l,
    )?;
    let r = store
        .put_if(key, &e2, Bytes::from_static(b"probe-x"))
        .await?;
    expect(
        r == Cas::Precondition,
        Clause::IfMatch,
        "put_if on an absent key",
        &r,
    )?;
    Ok(())
}

/// Remove the version `etag` names at `key`, counted (never swallowed) when that fails. Conditional on the etag this run's own create
/// returned, so it can only remove what this run wrote.
async fn remove(store: &dyn MetaStore, key: &str, etag: &str) {
    if let Err(e) = store.delete_if(key, etag).await {
        crate::failloud::record(crate::failloud::Leak::ProbeObject, key, &e);
    }
}

/// One probe: a fresh run directory `{dir}/{run}` unique to this node and this run (a random 64-bit id), [`checks`] on one key in it, and
/// removal of that key only, at the etag this run wrote (never a key that already stood). Two nodes probing one store at once never see each other's keys, so neither trips the other's list or delete
/// checks. A probe key a crashed run left stays (one small object under `dir`); no run deletes a key it did not create.
pub async fn run_once(store: &dyn MetaStore, dir: &str) -> Result<(), ProbeError> {
    let run = format!("{dir}/{:016x}", rand::random::<u64>());
    let key = format!("{run}/probe");
    let mut created = None;
    let outcome = checks(store, &run, &key, &mut created).await;
    // only what this run's create wrote (its latest etag): a refused create leaves `created` empty and the key alone
    if let Some(etag) = created {
        remove(store, &key, &etag).await;
    }
    outcome
}

/// Refuse the backend, or wait for it: probe until it passes (`Ok`), breaks a clause or is misconfigured (`Err`, counted and logged), with
/// backoff from `initial` doubling to `max` while it does not answer.
pub async fn startup(
    store: &dyn MetaStore,
    dir: &str,
    initial: Duration,
    max: Duration,
) -> anyhow::Result<()> {
    let mut delay = initial;
    loop {
        match run_once(store, dir).await {
            Ok(()) => {
                tracing::info!(backend = store.backend(), "metadata store probe passed");
                return Ok(());
            }
            Err(ProbeError::Unreachable(e)) => {
                tracing::warn!(backend = store.backend(), error = %e, retry_in = ?delay, "metadata store unreachable at startup; waiting for it");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(max);
            }
            Err(e) => {
                if let ProbeError::Refused { clause, .. } = &e {
                    REFUSED[CLAUSES.iter().position(|(k, _)| k == clause).unwrap_or(0)]
                        .fetch_add(1, Relaxed);
                }
                tracing::error!(backend = store.backend(), error = %e, "metadata store refused at startup (glidefs_metastore_probe_refused_total)");
                return Err(e.into());
            }
        }
    }
}
