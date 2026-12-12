use futures::StreamExt;
use glidefs_kernels::store_probe::{ProbeState, Reply, Scratch, Step, match_rejected, probe_step};
use object_store::{Error, ObjectStore, PutMode, PutOptions, UpdateVersion, path::Path};
use std::sync::Arc;
use std::time::Duration;
const TEST_FILE_PREFIX: &str = ".glidefs_compatibility_test_";
/// The body of the matching update: what a re-read of the scratch key must hold for the update to have landed.
const MATCH_BODY: &str = "updated";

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
    db_path: &str,
    initial: Duration,
    max: Duration,
) -> anyhow::Result<()> {
    let mut delay = initial;
    loop {
        match check_once(object_store, db_path).await {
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
/// `If-Match` update)? `store_probe` decides each step from the store's reply.
async fn check_once(object_store: &Arc<dyn ObjectStore>, db_path: &str) -> Result<(), CheckFailure> {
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

    let outcome = run_probes(object_store, &test_path, initial.e_tag).await;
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
async fn run_probes(object_store: &Arc<dyn ObjectStore>, path: &Path, etag: Option<String>) -> Step {
    let mut state = ProbeState::NeedCreate;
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
                    let r = object_store.put_opts(path, MATCH_BODY.into(), PutOptions::from(update)).await;
                    match reply_of(&r, |e| matches!(e, Error::Precondition { .. })) {
                        // The client re-sends after a 5xx: a first attempt that landed makes the re-send stale. The key decides.
                        Reply::Rejected => {
                            let scratch = match object_store.get(path).await {
                                Ok(got) => match got.bytes().await {
                                    Ok(b) if b.as_ref() == MATCH_BODY.as_bytes() => Scratch::Ours,
                                    Ok(_) => Scratch::Other,
                                    Err(_) => Scratch::Unread,
                                },
                                Err(_) => Scratch::Unread,
                            };
                            match_rejected(scratch)
                        }
                        other => other,
                    }
                }
            },
        };
        match probe_step(state, reply) {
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
        /// The matching update lands and the client's re-send after a 5xx meets its own write: the answer is `Precondition`.
        match_landed_then_resent: bool,
        /// Reads fail (the re-read after a rejection cannot answer).
        reads_down: bool,
    }

    impl Flaky {
        fn store(unreachable_puts: u32, conditional_writes: bool) -> Arc<dyn ObjectStore> {
            Arc::new(Self { inner: InMemory::new(), unreachable_puts: AtomicU32::new(unreachable_puts), conditional_writes, ignores_if_match: false, match_landed_then_resent: false, reads_down: false })
        }

        fn landed_then_resent(reads_down: bool) -> Arc<dyn ObjectStore> {
            Arc::new(Self {
                inner: InMemory::new(),
                unreachable_puts: AtomicU32::new(0),
                conditional_writes: true,
                ignores_if_match: false,
                match_landed_then_resent: true,
                reads_down,
            })
        }

        fn create_only() -> Arc<dyn ObjectStore> {
            Arc::new(Self { inner: InMemory::new(), unreachable_puts: AtomicU32::new(0), conditional_writes: true, ignores_if_match: true, match_landed_then_resent: false, reads_down: false })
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
            if self.match_landed_then_resent && matches!(&opts.mode, PutMode::Update(v) if v.e_tag.as_deref() != Some("glidefs-probe-stale-etag")) {
                self.inner.put_opts(location, payload.clone(), opts.clone()).await?;
                return self.inner.put_opts(location, payload, opts).await;
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
            if self.reads_down {
                return Err(Error::Generic { store: "Flaky", source: "503 SlowDown".into() });
            }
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
            matches!(check_once(&store, "wait").await, Err(CheckFailure::Unreachable(_))),
            "a single attempt against unreachable storage fails as unreachable"
        );
        let waited = tokio::time::timeout(Duration::from_secs(5), wait_for_if_match_support(&store, "wait", QUICK, QUICK)).await;
        assert!(matches!(waited, Ok(Ok(()))), "the wait passes once storage answers: {waited:?}");
    }

    /// A definitive answer that conditional writes are unsupported fails at once —
    /// no retry fixes a misconfiguration.
    #[tokio::test]
    async fn unsupported_storage_fails_without_waiting() {
        let store = Flaky::store(0, false);
        let result =
            tokio::time::timeout(Duration::from_secs(5), wait_for_if_match_support(&store, "unsupported", QUICK, QUICK)).await;
        assert!(
            matches!(&result, Ok(Err(e)) if e.to_string().contains("does not enforce conditional writes")),
            "an unsupported provider must fail at once, without waiting: {result:?}"
        );
    }

    #[tokio::test]
    async fn test_compatible_store_passes() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let result = check_once(&store, "test-compat").await;
        assert!(result.is_ok(), "InMemory supports PutMode::Create: {:?}", result.err());
    }

    #[tokio::test]
    async fn test_cleans_up_test_files() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());

        // Run twice — second run should clean up files from the first
        check_once(&store, "test-cleanup").await.unwrap();
        check_once(&store, "test-cleanup").await.unwrap();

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
        let result = tokio::time::timeout(Duration::from_secs(5), wait_for_if_match_support(&store, "ifmatch", QUICK, QUICK)).await;
        assert!(
            matches!(&result, Ok(Err(e)) if e.to_string().contains("does not enforce conditional writes")),
            "a store that ignores If-Match must fail startup at once: {result:?}"
        );
    }

    /// `store_probe::match_rejected`: the matching update landed, its response was a 5xx, and the client's re-send met its own write
    /// (`Precondition`). The store is fine: the probe passes (red under `mut_probe_landed_match_rejected`). Before the fix this was
    /// "does not enforce conditional writes" and the daemon refused to start.
    #[tokio::test]
    async fn a_matching_update_that_landed_and_was_resent_passes() {
        let store = Flaky::landed_then_resent(false);
        check_once(&store, "landed").await.expect("the store applied the update once");
    }

    /// A rejection whose re-read fails gives no verdict: unreachable (retried), never "unsupported".
    #[tokio::test]
    async fn a_rejected_update_whose_key_cannot_be_read_is_retried() {
        let store = Flaky::landed_then_resent(true);
        // the initial write's read-free path still works; the cleanup list is unaffected
        assert!(matches!(check_once(&store, "unread").await, Err(CheckFailure::Unreachable(_))));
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
        let _ = check_once(&store, "db").await;
        // the stale object and the check's own object both stayed
        assert_eq!(count(Leak::ProbeObject), before + 2, "stale delete + own delete are counted");
        fail.heal();
        fail.list_fails.store(true, Ordering::SeqCst);
        let before = count(Leak::ProbeObject);
        let _ = check_once(&store, "db").await;
        assert_eq!(count(Leak::ProbeObject), before + 1, "a failed listing is counted");
    }
}
