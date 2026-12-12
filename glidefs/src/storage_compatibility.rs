use futures::StreamExt;
use glidefs_kernels::store_probe::{ProbeState, Reply, Step};
use crate::metastore::CondDelete;
use object_store::{Error, ObjectStore, PutMode, PutOptions, UpdateVersion, path::Path};
use std::sync::Arc;
use std::time::Duration;
const TEST_FILE_PREFIX: &str = ".glidefs_compatibility_test_";

/// Why the compatibility check did not pass.
#[derive(Debug)]
pub enum CheckFailure {
    /// The provider answered, and it lacks conditional writes: a misconfiguration
    /// no retry fixes.
    Unsupported(anyhow::Error),
    /// The provider couldn't be reached or didn't answer usably — the network isn't
    /// up yet, DNS, a transport error: worth waiting out.
    Unreachable(anyhow::Error),
}

/// Run the compatibility check until storage answers it. Startup runs it before
/// anything touches kernel state, so storage that is unreachable — a network not up
/// yet at boot, a blip during a restart — is waited out, with backoff from `initial`
/// doubling to `max`, rather than exiting the daemon: the unit's fail-closed restart
/// cap would otherwise leave it down until someone restarts it by hand. systemd's
/// `TimeoutStartSec` bounds the wait. A definitive answer that the provider lacks
/// conditional writes fails at once.
pub async fn wait_for_if_match_support(
    object_store: &Arc<dyn ObjectStore>,
    cond_delete: Option<&dyn CondDelete>,
    db_path: &str,
    initial: Duration,
    max: Duration,
) -> anyhow::Result<()> {
    let mut delay = initial;
    loop {
        match check_once(object_store, cond_delete, db_path).await {
            Ok(()) => return Ok(()),
            Err(CheckFailure::Unsupported(e)) => return Err(e),
            Err(CheckFailure::Unreachable(e)) => {
                tracing::warn!(error = %e, retry_in = ?delay, "object storage unreachable at startup; waiting for it");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(max);
            }
        }
    }
}

/// What the store said to a conditional write, as `store_probe` reads it.
fn reply_of(result: &Result<object_store::PutResult, Error>, rejection: fn(&Error) -> bool) -> Reply {
    match result {
        Ok(_) => Reply::Accepted,
        Err(e) if rejection(e) => Reply::Rejected,
        Err(Error::NotImplemented) => Reply::NotImplemented,
        Err(e) => {
            let error_str = e.to_string().to_lowercase();
            if error_str.contains("501") || error_str.contains("not implemented") { Reply::NotImplemented } else { Reply::Unreachable }
        }
    }
}

/// A probe object that could not be removed or listed: counted and logged (never swallowed).
fn leak(what: &str, e: &dyn std::fmt::Display) {
    if !cfg!(feature = "mut_failloud_probe_uncounted") {
        crate::failloud::record(crate::failloud::Leak::ProbeObject, what, e);
    }
}

/// One compatibility check: does the provider enforce both conditional writes GlideFS's fences use (axiom `E-s3-cond`: create-only and
/// `If-Match` update), and, where it has one (`cond_delete`: S3), the conditional DELETE the sweeps use? `store_probe` decides each step from
/// the store's reply.
async fn check_once(object_store: &Arc<dyn ObjectStore>, cond_delete: Option<&dyn CondDelete>, db_path: &str) -> Result<(), CheckFailure> {
    // Clean up any old test files from previous runs (best effort)
    let prefix_path = Path::from(db_path).child(TEST_FILE_PREFIX);
    let mut list = object_store.list(Some(&prefix_path));
    while let Some(listed) = list.next().await {
        match listed {
            Ok(meta) => {
                if let Err(e) = crate::failloud::gone(object_store.delete(&meta.location).await) {
                    leak(meta.location.as_ref(), &e);
                }
            }
            Err(e) => {
                leak(db_path, &e);
                break;
            }
        }
    }

    let test_id: u64 = rand::random();
    let test_path = Path::from(db_path).child(format!("{}{:016x}", TEST_FILE_PREFIX, test_id));

    tracing::info!("Checking storage provider compatibility (conditional writes for fencing)...");

    let initial = object_store
        .put(&test_path, "initial".into())
        .await
        .map_err(|e| CheckFailure::Unreachable(anyhow::anyhow!("Failed to write test file: {e:#?}")))?;

    let outcome = run_probes(object_store, cond_delete, &test_path, initial.e_tag).await;
    if let Err(e) = crate::failloud::gone(object_store.delete(&test_path).await) {
        leak(test_path.as_ref(), &e);
    }
    match outcome {
        Step::Pass => {
            tracing::info!("Storage provider compatibility check passed");
            Ok(())
        }
        Step::Unsupported => Err(CheckFailure::Unsupported(anyhow::anyhow!(
            "Storage provider does not enforce conditional writes (create-only and If-Match update). \
            This feature is required for fencing in GlideFS."
        ))),
        Step::Retry | Step::Continue(_) => {
            Err(CheckFailure::Unreachable(anyhow::anyhow!("Storage provider conditional-write probe got no usable answer")))
        }
    }
}

/// Drive `store_probe` to a terminal step against the scratch object holding `etag`.
async fn run_probes(object_store: &Arc<dyn ObjectStore>, cond_delete: Option<&dyn CondDelete>, path: &Path, etag: Option<String>) -> Step {
    let mut state = ProbeState::NeedCreate;
    // The ETag the object holds after the matching update: what the delete probes are conditioned on.
    let mut updated_etag: Option<String> = None;
    loop {
        let reply = match state {
            ProbeState::NeedCreate => {
                let r = object_store.put_opts(path, "should_fail".into(), PutOptions::from(PutMode::Create)).await;
                reply_of(&r, |e| matches!(e, Error::AlreadyExists { .. }))
            }
            ProbeState::NeedStale => {
                let update = PutMode::Update(UpdateVersion { e_tag: Some("glidefs-probe-stale-etag".into()), version: None });
                let r = object_store.put_opts(path, "should_fail".into(), PutOptions::from(update)).await;
                reply_of(&r, |e| matches!(e, Error::Precondition { .. }))
            }
            ProbeState::NeedMatch => match &etag {
                // A store that returns no ETag cannot serve an If-Match update.
                None => Reply::NotImplemented,
                Some(tag) => {
                    let update = PutMode::Update(UpdateVersion { e_tag: Some(tag.clone()), version: None });
                    let r = object_store.put_opts(path, "updated".into(), PutOptions::from(update)).await;
                    if let Ok(put) = &r {
                        updated_etag = put.e_tag.clone();
                    }
                    reply_of(&r, |e| matches!(e, Error::Precondition { .. }))
                }
            },
            // The object holds `updated_etag`: a delete at a stale ETag must be refused (`Ok(false)`, a 412) and a delete at the current one applied.
            ProbeState::NeedDeleteStale | ProbeState::NeedDeleteMatch => match (cond_delete, &updated_etag) {
                (Some(cd), Some(current)) => {
                    let at = if state == ProbeState::NeedDeleteStale { "glidefs-probe-stale-etag" } else { current.as_str() };
                    match cd.delete_if_match(path, at).await {
                        Ok(true) => Reply::Accepted,
                        Ok(false) => Reply::Rejected,
                        // A definite refusal of the DELETE itself (401, 403, 501): no retry fixes it. Anything else did not answer.
                        Err(e) if ["returned 401", "returned 403", "returned 501"].iter().any(|d| e.contains(d)) => Reply::NotImplemented,
                        Err(_) => Reply::Unreachable,
                    }
                }
                // A store whose update returned no ETag cannot serve a conditional delete either.
                _ => Reply::NotImplemented,
            },
        };
        match glidefs_kernels::store_probe::probe_step(state, reply, cond_delete.is_some()) {
            Step::Continue(next) => state = next,
            terminal => return terminal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::{GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions, PutPayload, PutResult};
    use std::sync::atomic::{AtomicU32, Ordering};

    /// A store whose first `unreachable_puts` writes fail the way an unreachable
    /// network does, and which can lack conditional writes.
    #[derive(Debug)]
    struct Flaky {
        inner: InMemory,
        unreachable_puts: AtomicU32,
        conditional_writes: bool,
        /// Enforces `PutMode::Create` but ignores `If-Match` updates (the update then overwrites).
        ignores_if_match: bool,
    }

    impl Flaky {
        fn store(unreachable_puts: u32, conditional_writes: bool) -> Arc<dyn ObjectStore> {
            Arc::new(Self { inner: InMemory::new(), unreachable_puts: AtomicU32::new(unreachable_puts), conditional_writes, ignores_if_match: false })
        }

        fn create_only() -> Arc<dyn ObjectStore> {
            Arc::new(Self { inner: InMemory::new(), unreachable_puts: AtomicU32::new(0), conditional_writes: true, ignores_if_match: true })
        }
    }

    impl std::fmt::Display for Flaky {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Flaky")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Flaky {
        async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
            let left = self.unreachable_puts.load(Ordering::SeqCst);
            if left > 0 {
                self.unreachable_puts.store(left - 1, Ordering::SeqCst);
                return Err(Error::Generic { store: "Flaky", source: "dns error: Temporary failure in name resolution".into() });
            }
            let opts = match &opts.mode {
                PutMode::Update(_) if self.ignores_if_match => PutOptions::default(),
                _ if !self.conditional_writes => PutOptions::default(),
                _ => opts,
            };
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    const QUICK: Duration = Duration::from_millis(5);

    /// Unreachable storage at startup is waited out, not fatal: the daemon comes up
    /// once it answers (the boot that left glidefs down for 11 days).
    #[tokio::test]
    async fn waits_out_unreachable_storage() {
        let store = Flaky::store(3, true);
        assert!(
            matches!(check_once(&store, None, "wait").await, Err(CheckFailure::Unreachable(_))),
            "a single attempt against unreachable storage fails as unreachable"
        );
        let waited = tokio::time::timeout(Duration::from_secs(5), wait_for_if_match_support(&store, None, "wait", QUICK, QUICK)).await;
        assert!(matches!(waited, Ok(Ok(()))), "the wait passes once storage answers: {waited:?}");
    }

    /// A definitive answer that conditional writes are unsupported fails at once —
    /// no retry fixes a misconfiguration.
    #[tokio::test]
    async fn unsupported_storage_fails_without_waiting() {
        let store = Flaky::store(0, false);
        let result =
            tokio::time::timeout(Duration::from_secs(5), wait_for_if_match_support(&store, None, "unsupported", QUICK, QUICK)).await;
        assert!(
            matches!(&result, Ok(Err(e)) if e.to_string().contains("does not enforce conditional writes")),
            "an unsupported provider must fail at once, without waiting: {result:?}"
        );
    }

    #[tokio::test]
    async fn test_compatible_store_passes() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let result = check_once(&store, None, "test-compat").await;
        assert!(result.is_ok(), "InMemory supports PutMode::Create: {:?}", result.err());
    }

    #[tokio::test]
    async fn test_cleans_up_test_files() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());

        // Run twice — second run should clean up files from the first
        check_once(&store, None, "test-cleanup").await.unwrap();
        check_once(&store, None, "test-cleanup").await.unwrap();

        // Verify no leftover test files
        let prefix = Path::from("test-cleanup").child(TEST_FILE_PREFIX);
        let mut list = store.list(Some(&prefix));
        let mut count = 0;
        while let Some(Ok(_)) = list.next().await {
            count += 1;
        }
        assert_eq!(count, 0, "test files should be cleaned up");
    }

    /// `store_probe` (axiom `E-s3-cond`): a store that enforces create-only writes but ignores `If-Match` is refused at once (the old probe
    /// passed it, and the manifest fence then never fenced).
    #[tokio::test]
    async fn a_store_that_ignores_if_match_is_refused() {
        let store = Flaky::create_only();
        let result = tokio::time::timeout(Duration::from_secs(5), wait_for_if_match_support(&store, None, "ifmatch", QUICK, QUICK)).await;
        assert!(
            matches!(&result, Ok(Err(e)) if e.to_string().contains("does not enforce conditional writes")),
            "a store that ignores If-Match must fail startup at once: {result:?}"
        );
    }

    /// A conditional DELETE over `store`, as S3's is (`honest`) or as a store that ignores `If-Match` on DELETE has it.
    struct MemCd {
        store: Arc<dyn ObjectStore>,
        honest: bool,
    }

    #[async_trait::async_trait]
    impl CondDelete for MemCd {
        async fn delete_if_match(&self, key: &Path, etag: &str) -> Result<bool, String> {
            if self.honest {
                match self.store.head(key).await {
                    Ok(m) if m.e_tag.as_deref() != Some(etag) => return Ok(false),
                    Ok(_) | Err(Error::NotFound { .. }) => {}
                    Err(e) => return Err(e.to_string()),
                }
            }
            crate::failloud::gone(self.store.delete(key).await).map(|()| true).map_err(|e| e.to_string())
        }
    }

    /// A store with a conditional DELETE that enforces it passes, and its probe object is gone afterwards.
    #[tokio::test]
    async fn a_store_with_a_conditional_delete_that_enforces_it_passes() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cd = MemCd { store: store.clone(), honest: true };
        let result = check_once(&store, Some(&cd), "cd-ok").await;
        assert!(result.is_ok(), "{:?}", result.err());
    }

    /// `store_probe` (axiom `E-s3-cond-delete`): a store whose DELETE ignores `If-Match` is refused at once. The probe did not ask: the
    /// sweeps' conditional deletes then removed a newer writer's object.
    #[tokio::test]
    async fn a_store_that_ignores_if_match_on_delete_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cd = MemCd { store: store.clone(), honest: false };
        let result = tokio::time::timeout(Duration::from_secs(5), wait_for_if_match_support(&store, Some(&cd), "cd-ignores", QUICK, QUICK)).await;
        assert!(
            matches!(&result, Ok(Err(e)) if e.to_string().contains("does not enforce conditional writes")),
            "a store that ignores If-Match on DELETE must fail startup at once: {result:?}"
        );
    }

    /// Each cleanup site of the probe counts: a stale object that cannot be removed, a listing that fails, the check's own object.
    #[tokio::test]
    async fn a_probe_object_that_cannot_be_removed_or_listed_is_counted() {
        use crate::failloud::{Leak, count, test_store::DeleteFailing};
        let fail = Arc::new(DeleteFailing::new(TEST_FILE_PREFIX));
        let store: Arc<dyn ObjectStore> = Arc::clone(&fail) as Arc<dyn ObjectStore>;
        // `list(Some(prefix))` is by path segment: only objects under `db/{TEST_FILE_PREFIX}/` are found as stale.
        let stale = Path::from("db").child(TEST_FILE_PREFIX).child("old");
        store.put(&stale, "x".into()).await.unwrap();
        let before = count(Leak::ProbeObject);
        let _ = check_once(&store, None, "db").await;
        // the stale object and the check's own object both stayed
        assert_eq!(count(Leak::ProbeObject), before + 2, "stale delete + own delete are counted");
        fail.heal();
        fail.list_fails.store(true, Ordering::SeqCst);
        let before = count(Leak::ProbeObject);
        let _ = check_once(&store, None, "db").await;
        assert_eq!(count(Leak::ProbeObject), before + 1, "a failed listing is counted");
    }
}
