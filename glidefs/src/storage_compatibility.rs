use crate::metastore::{CondDelete, CreateOnlyMultipart};
use futures::StreamExt;
use glidefs_kernels::attempts::Next;
use glidefs_kernels::store_probe::{ProbeState, Reply, Scratch, Step, reread_verdict};
use object_store::{Error, ObjectStore, PutMode, PutOptions, UpdateVersion, path::Path};
use std::sync::Arc;
use std::time::Duration;
const TEST_FILE_PREFIX: &str = ".glidefs_compatibility_test_";
/// The scratch key's bytes before any probe write, after a create-only or stale write took effect, and after the matching update did.
const INITIAL: &str = "initial";
const SHOULD_FAIL: &str = "should_fail";
const MATCH_BODY: &str = "updated";

/// Why the compatibility check did not pass.
#[derive(Debug)]
pub enum CheckFailure {
    /// The provider answered, and it lacks conditional writes: a misconfiguration
    /// no retry fixes.
    Unsupported(anyhow::Error),
    /// The provider answered, and the probe cannot check it (its scratch key is unreadable for good): no retry fixes it, and it is not
    /// known to lack conditional writes.
    Unverifiable(anyhow::Error),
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
    multipart: Option<&dyn CreateOnlyMultipart>,
    db_path: &str,
    initial: Duration,
    max: Duration,
) -> anyhow::Result<()> {
    let mut delay = initial;
    loop {
        match check_once(object_store, cond_delete, multipart, db_path).await {
            Ok(()) => return Ok(()),
            Err(CheckFailure::Unsupported(e) | CheckFailure::Unverifiable(e)) => return Err(e),
            Err(CheckFailure::Unreachable(e)) => {
                tracing::warn!(error = %e, retry_in = ?delay, "object storage unreachable at startup; waiting for it");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(max);
            }
        }
    }
}

/// What the store said to a conditional write, as `store_probe` reads it.
fn reply_of(
    result: &Result<object_store::PutResult, Error>,
    rejection: fn(&Error) -> bool,
) -> Reply {
    match result {
        Ok(_) => Reply::Accepted,
        Err(e) if rejection(e) => Reply::Rejected,
        Err(Error::NotImplemented) => Reply::NotImplemented,
        Err(e) => {
            let error_str = e.to_string().to_lowercase();
            if error_str.contains("501") || error_str.contains("not implemented") {
                Reply::NotImplemented
            } else {
                Reply::Unreachable
            }
        }
    }
}

/// A request the store refused outright (401, 403, 501): no retry fixes it. Anything else did not answer.
fn refusal_of(e: &str) -> Reply {
    if ["returned 401", "returned 403", "returned 501"]
        .iter()
        .any(|d| e.contains(d))
    {
        Reply::NotImplemented
    } else {
        Reply::Unreachable
    }
}

/// A probe object that could not be removed or listed: counted and logged (never swallowed).
fn leak(what: &str, e: &dyn std::fmt::Display) {
    if !cfg!(feature = "mut_failloud_probe_uncounted") {
        crate::failloud::record(crate::failloud::Leak::ProbeObject, what, e);
    }
}

/// One compatibility check: does the provider enforce both conditional writes GlideFS's fences use (axiom `E-s3-cond`: create-only and
/// `If-Match` update), and, where it has them (`cond_delete`, `multipart`: S3), the conditional DELETE the sweeps use and the create-only
/// multipart completion the packs use (clause C1-mp)? `store_probe` decides each step from the store's reply.
async fn check_once(
    object_store: &Arc<dyn ObjectStore>,
    cond_delete: Option<&dyn CondDelete>,
    multipart: Option<&dyn CreateOnlyMultipart>,
    db_path: &str,
) -> Result<(), CheckFailure> {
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
        .put(&test_path, INITIAL.into())
        .await
        .map_err(|e| {
            CheckFailure::Unreachable(anyhow::anyhow!("Failed to write test file: {e:#?}"))
        })?;

    let mp_path = multipart_path(&test_path);
    let (outcome, at, cause) = run_probes(
        object_store,
        cond_delete,
        multipart,
        &test_path,
        &mp_path,
        initial.e_tag,
    )
    .await;
    // the multipart probe's object exists only for a store with multipart packs
    for path in std::iter::once(&test_path).chain(multipart.is_some().then_some(&mp_path)) {
        if let Err(e) = crate::failloud::gone(object_store.delete(path).await) {
            leak(path.as_ref(), &e);
        }
    }
    match outcome {
        Step::Pass => {
            tracing::info!("Storage provider compatibility check passed");
            Ok(())
        }
        Step::Unsupported => Err(CheckFailure::Unsupported(anyhow::anyhow!(
            "Storage provider does not enforce conditional writes (create-only and If-Match update, DELETE If-Match, multipart completion \
            If-None-Match: refused at {}). This feature is required for fencing in GlideFS.",
            clause_of(at)
        ))),
        Step::Unverifiable => Err(CheckFailure::Unverifiable(anyhow::anyhow!(
            "Storage provider conditional-write probe cannot read back its scratch key after a rejected write, so it cannot tell a store that \
            enforces conditional writes from one that applies them and answers 412: {}",
            cause.unwrap_or_default()
        ))),
        Step::Retry | Step::Continue(_) => Err(CheckFailure::Unreachable(anyhow::anyhow!(
            "Storage provider conditional-write probe got no usable answer"
        ))),
    }
}

/// The multipart probes' scratch object, beside the update probes' (they hold different objects: a delete removes the one, a completion
/// creates the other).
fn multipart_path(test_path: &Path) -> Path {
    Path::from(format!("{test_path}.mp"))
}

/// The contract clause a probe step checks (DESIGN-v5.1 s0), for the refusal's message.
fn clause_of(state: ProbeState) -> &'static str {
    match state {
        ProbeState::NeedCreate => "C1 create-only PUT",
        ProbeState::NeedStale | ProbeState::NeedMatch => "C2 conditional replace",
        ProbeState::NeedDeleteStale | ProbeState::NeedDeleteMatch => "C3 conditional delete",
        ProbeState::NeedMpCreate | ProbeState::NeedMpDuplicate => {
            "C1-mp create-only multipart completion"
        }
    }
}

/// The probe object a create-only multipart completion writes.
const MULTIPART_PROBE_BODY: &[u8] = b"glidefs-probe-multipart";

/// Drive `store_probe` to a terminal step against the scratch object holding `etag` (`mp_path` for the multipart probes), the state it ended
/// in, and the cause of an `Unverifiable` step. Every rejected write on the scratch key is checked against the key (`read_scratch`, then
/// `store_probe::after_rejection`): a store that applied a write and answered 412 is not believed.
async fn run_probes(
    object_store: &Arc<dyn ObjectStore>,
    cond_delete: Option<&dyn CondDelete>,
    multipart: Option<&dyn CreateOnlyMultipart>,
    path: &Path,
    mp_path: &Path,
    etag: Option<String>,
) -> (Step, ProbeState, Option<String>) {
    let mut state = ProbeState::NeedCreate;
    let mut cause = None;
    // The ETag the object holds after the matching update: what the delete probes are conditioned on.
    let mut updated_etag: Option<String> = None;
    loop {
        let reply = match state {
            ProbeState::NeedCreate => {
                let r = object_store
                    .put_opts(path, SHOULD_FAIL.into(), PutOptions::from(PutMode::Create))
                    .await;
                reply_of(&r, |e| matches!(e, Error::AlreadyExists { .. }))
            }
            ProbeState::NeedStale => {
                let update = PutMode::Update(UpdateVersion {
                    e_tag: Some("glidefs-probe-stale-etag".into()),
                    version: None,
                });
                let r = object_store
                    .put_opts(path, SHOULD_FAIL.into(), PutOptions::from(update))
                    .await;
                reply_of(&r, |e| matches!(e, Error::Precondition { .. }))
            }
            ProbeState::NeedMatch => match &etag {
                // A store that returns no ETag cannot serve an If-Match update.
                None => Reply::NotImplemented,
                Some(tag) => {
                    let update = PutMode::Update(UpdateVersion {
                        e_tag: Some(tag.clone()),
                        version: None,
                    });
                    let r = object_store
                        .put_opts(path, MATCH_BODY.into(), PutOptions::from(update))
                        .await;
                    if let Ok(put) = &r {
                        updated_etag = put.e_tag.clone();
                    }
                    reply_of(&r, |e| matches!(e, Error::Precondition { .. }))
                }
            },
            // The object holds `updated_etag`: a delete at a stale ETag must be refused (`Ok(false)`, a 412) and a delete at the current one applied.
            ProbeState::NeedDeleteStale | ProbeState::NeedDeleteMatch => {
                match (cond_delete, &updated_etag) {
                    (Some(cd), Some(current)) => {
                        let at = if state == ProbeState::NeedDeleteStale {
                            "glidefs-probe-stale-etag"
                        } else {
                            current.as_str()
                        };
                        match cd.delete_if_match(path, at).await {
                            Ok(true) => Reply::Accepted,
                            Ok(false) => Reply::Rejected,
                            Err(e) => refusal_of(&e),
                        }
                    }
                    // A store whose update returned no ETag cannot serve a conditional delete either.
                    _ => Reply::NotImplemented,
                }
            }
            // C1-mp: a completion with `If-None-Match: *` over an absent key creates the object, and a second over it is refused.
            ProbeState::NeedMpCreate | ProbeState::NeedMpDuplicate => match multipart {
                Some(mp) => match mp
                    .complete_create_only(mp_path, bytes::Bytes::from_static(MULTIPART_PROBE_BODY))
                    .await
                {
                    Ok(true) => Reply::Accepted,
                    Ok(false) => Reply::Rejected,
                    Err(e) => refusal_of(&e),
                },
                None => Reply::NotImplemented,
            },
        };
        // The client re-sends after a 5xx: a first attempt that landed makes the re-send refused. The key decides (for the writes on the scratch key).
        let reply = if reply == Reply::Rejected && glidefs_kernels::store_probe::reads_back(state) {
            let (scratch, why) = read_scratch(object_store, path).await;
            if scratch == Scratch::Unreadable {
                cause = why;
            }
            glidefs_kernels::store_probe::after_rejection(state, scratch)
        } else {
            reply
        };
        match glidefs_kernels::store_probe::probe_step(
            state,
            reply,
            cond_delete.is_some(),
            multipart.is_some(),
        ) {
            Step::Continue(next) => state = next,
            terminal => return (terminal, state, cause),
        }
    }
}

/// Read the scratch key back. A key that is not there (another node's cleanup removed it) or a definite refusal (403) is answered at once;
/// any other failure is read again at most `store_probe::reread_verdict` times, then reported unreadable with the last error.
async fn read_scratch(
    object_store: &Arc<dyn ObjectStore>,
    path: &Path,
) -> (Scratch, Option<String>) {
    let mut failed = 0u32;
    loop {
        let err = match object_store.get(path).await {
            Ok(got) => match got.bytes().await {
                Ok(b) => {
                    let kind = match b.as_ref() {
                        x if x == INITIAL.as_bytes() => Scratch::Initial,
                        x if x == SHOULD_FAIL.as_bytes() => Scratch::ShouldFail,
                        x if x == MATCH_BODY.as_bytes() => Scratch::Updated,
                        _ => Scratch::Foreign,
                    };
                    return (kind, None);
                }
                Err(e) => e,
            },
            Err(e) => e,
        };
        if matches!(err, Error::NotFound { .. }) {
            return (Scratch::Gone, None);
        }
        if definite_refusal(&err) {
            return (Scratch::Unreadable, Some(format!("{err:#?}")));
        }
        failed += 1;
        match reread_verdict(failed) {
            Next::Again => {
                tracing::warn!(error = %err, failed, "probe scratch key read failed; reading again")
            }
            Next::GiveUp => return (Scratch::Unreadable, Some(format!("{err:#?}"))),
        }
    }
}

/// An error no retry cures: the store answered and refused (403, an authentication or request error).
fn definite_refusal(e: &Error) -> bool {
    match e {
        Error::PermissionDenied { .. }
        | Error::Unauthenticated { .. }
        | Error::NotSupported { .. }
        | Error::NotImplemented
        | Error::InvalidPath { .. }
        | Error::UnknownConfigurationKey { .. } => true,
        e => {
            let s = e.to_string().to_lowercase();
            s.contains("403") || s.contains("accessdenied") || s.contains("access denied")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions,
        PutPayload, PutResult,
    };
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
        /// Reads fail (the re-read after a rejection cannot answer): `Some(true)` with a 403, `Some(false)` with a 503.
        reads_fail: Option<bool>,
        /// A conditional write is applied and answered with the refusal anyway (a broken store: the 412 is a lie).
        applies_and_refuses: bool,
        /// The matching update is refused and not applied.
        refuses_match: bool,
    }

    impl Flaky {
        fn store(unreachable_puts: u32, conditional_writes: bool) -> Arc<dyn ObjectStore> {
            Arc::new(Self {
                inner: InMemory::new(),
                unreachable_puts: AtomicU32::new(unreachable_puts),
                conditional_writes,
                ignores_if_match: false,
                match_landed_then_resent: false,
                reads_fail: None,
                applies_and_refuses: false,
                refuses_match: false,
            })
        }

        fn custom(f: impl FnOnce(&mut Flaky)) -> Arc<dyn ObjectStore> {
            let mut s = Self {
                inner: InMemory::new(),
                unreachable_puts: AtomicU32::new(0),
                conditional_writes: true,
                ignores_if_match: false,
                match_landed_then_resent: false,
                reads_fail: None,
                applies_and_refuses: false,
                refuses_match: false,
            };
            f(&mut s);
            Arc::new(s)
        }

        fn create_only() -> Arc<dyn ObjectStore> {
            Arc::new(Self {
                inner: InMemory::new(),
                unreachable_puts: AtomicU32::new(0),
                conditional_writes: true,
                ignores_if_match: true,
                match_landed_then_resent: false,
                reads_fail: None,
                applies_and_refuses: false,
                refuses_match: false,
            })
        }
    }

    impl std::fmt::Display for Flaky {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Flaky")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Flaky {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            let left = self.unreachable_puts.load(Ordering::SeqCst);
            if left > 0 {
                self.unreachable_puts.store(left - 1, Ordering::SeqCst);
                return Err(Error::Generic {
                    store: "Flaky",
                    source: "dns error: Temporary failure in name resolution".into(),
                });
            }
            let opts = match &opts.mode {
                PutMode::Update(_) if self.ignores_if_match => PutOptions::default(),
                _ if !self.conditional_writes => PutOptions::default(),
                _ => opts,
            };
            let is_match = matches!(&opts.mode, PutMode::Update(v) if v.e_tag.as_deref() != Some("glidefs-probe-stale-etag"));
            if self.refuses_match && is_match {
                return Err(Error::Precondition {
                    path: location.to_string(),
                    source: "412".into(),
                });
            }
            if self.applies_and_refuses && !matches!(opts.mode, PutMode::Overwrite) {
                let refusal = match &opts.mode {
                    PutMode::Create => Error::AlreadyExists {
                        path: location.to_string(),
                        source: "412".into(),
                    },
                    _ => Error::Precondition {
                        path: location.to_string(),
                        source: "412".into(),
                    },
                };
                self.inner
                    .put_opts(location, payload, PutOptions::default())
                    .await?;
                return Err(refusal);
            }
            if self.match_landed_then_resent
                && matches!(&opts.mode, PutMode::Update(v) if v.e_tag.as_deref() != Some("glidefs-probe-stale-etag"))
            {
                self.inner
                    .put_opts(location, payload.clone(), opts.clone())
                    .await?;
                return self.inner.put_opts(location, payload, opts).await;
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            match self.reads_fail {
                Some(true) => {
                    return Err(Error::PermissionDenied {
                        path: location.to_string(),
                        source: "403 AccessDenied".into(),
                    });
                }
                Some(false) => {
                    return Err(Error::Generic {
                        store: "Flaky",
                        source: "503 SlowDown".into(),
                    });
                }
                None => {}
            }
            self.inner.get_opts(location, options).await
        }
        async fn delete(&self, location: &Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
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
            matches!(
                check_once(&store, None, None, "wait").await,
                Err(CheckFailure::Unreachable(_))
            ),
            "a single attempt against unreachable storage fails as unreachable"
        );
        let waited = tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_if_match_support(&store, None, None, "wait", QUICK, QUICK),
        )
        .await;
        assert!(
            matches!(waited, Ok(Ok(()))),
            "the wait passes once storage answers: {waited:?}"
        );
    }

    /// A definitive answer that conditional writes are unsupported fails at once —
    /// no retry fixes a misconfiguration.
    #[tokio::test]
    async fn unsupported_storage_fails_without_waiting() {
        let store = Flaky::store(0, false);
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_if_match_support(&store, None, None, "unsupported", QUICK, QUICK),
        )
        .await;
        assert!(
            matches!(&result, Ok(Err(e)) if e.to_string().contains("does not enforce conditional writes")),
            "an unsupported provider must fail at once, without waiting: {result:?}"
        );
    }

    #[tokio::test]
    async fn test_compatible_store_passes() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let result = check_once(&store, None, None, "test-compat").await;
        assert!(
            result.is_ok(),
            "InMemory supports PutMode::Create: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn test_cleans_up_test_files() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());

        // Run twice — second run should clean up files from the first
        check_once(&store, None, None, "test-cleanup")
            .await
            .unwrap();
        check_once(&store, None, None, "test-cleanup")
            .await
            .unwrap();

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
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_if_match_support(&store, None, None, "ifmatch", QUICK, QUICK),
        )
        .await;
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
            crate::failloud::gone(self.store.delete(key).await)
                .map(|()| true)
                .map_err(|e| e.to_string())
        }
    }

    /// A store with a conditional DELETE that enforces it passes, and its probe object is gone afterwards.
    #[tokio::test]
    async fn a_store_with_a_conditional_delete_that_enforces_it_passes() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cd = MemCd {
            store: store.clone(),
            honest: true,
        };
        let result = check_once(&store, Some(&cd), None, "cd-ok").await;
        assert!(result.is_ok(), "{:?}", result.err());
    }

    /// `store_probe` (axiom `E-s3-cond-delete`): a store whose DELETE ignores `If-Match` is refused at once. The probe did not ask: the
    /// sweeps' conditional deletes then removed a newer writer's object.
    #[tokio::test]
    async fn a_store_that_ignores_if_match_on_delete_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cd = MemCd {
            store: store.clone(),
            honest: false,
        };
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_if_match_support(&store, Some(&cd), None, "cd-ignores", QUICK, QUICK),
        )
        .await;
        assert!(
            matches!(&result, Ok(Err(e)) if e.to_string().contains("does not enforce conditional writes")),
            "a store that ignores If-Match on DELETE must fail startup at once: {result:?}"
        );
    }

    /// A create-only multipart completion over `store`, as S3's is (`honest`), as a store that takes `If-None-Match` and ignores it has it
    /// (`ignores`: the completion overwrites), or as one that does not implement it (`not_implemented`).
    struct MemMp {
        store: Arc<dyn ObjectStore>,
        mode: MpMode,
    }

    #[derive(Clone, Copy)]
    enum MpMode {
        Honest,
        Ignores,
        NotImplemented,
    }

    #[async_trait::async_trait]
    impl CreateOnlyMultipart for MemMp {
        async fn complete_create_only(
            &self,
            key: &Path,
            body: bytes::Bytes,
        ) -> Result<bool, String> {
            let mode = match self.mode {
                MpMode::Honest => PutMode::Create,
                MpMode::Ignores => PutMode::Overwrite,
                MpMode::NotImplemented => return Err("CompleteMultipartUpload returned 501".into()),
            };
            match self
                .store
                .put_opts(key, body.into(), PutOptions::from(mode))
                .await
            {
                Ok(_) => Ok(true),
                Err(Error::AlreadyExists { .. }) => Ok(false),
                Err(e) => Err(e.to_string()),
            }
        }
    }

    async fn probe_multipart(
        mode: MpMode,
        db: &str,
    ) -> (Result<(), CheckFailure>, Arc<dyn ObjectStore>) {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cd = MemCd {
            store: store.clone(),
            honest: true,
        };
        let mp = MemMp {
            store: store.clone(),
            mode,
        };
        (check_once(&store, Some(&cd), Some(&mp), db).await, store)
    }

    /// Clause C1-mp: a store whose multipart completion is create-only passes, and neither probe object is left.
    #[tokio::test]
    async fn a_store_whose_multipart_completion_is_create_only_passes() {
        let (result, store) = probe_multipart(MpMode::Honest, "mp-ok").await;
        assert!(result.is_ok(), "{:?}", result.err());
        let left: Vec<_> = store.list(Some(&Path::from("mp-ok"))).collect().await;
        assert!(left.is_empty(), "the probe objects are removed: {left:?}");
    }

    /// Clause C1-mp (`store_probe`): a store whose multipart completion takes `If-None-Match` and ignores it is refused at once, naming the
    /// clause. Red under `mut_probe_skips_c1mp` and `mut_probe_c1mp_duplicate_unprobed`: the probe then passes it and the flush would complete
    /// unconditionally.
    #[tokio::test]
    async fn a_store_whose_multipart_completion_ignores_if_none_match_is_refused() {
        let (result, store) = probe_multipart(MpMode::Ignores, "mp-ignores").await;
        assert!(
            matches!(&result, Err(CheckFailure::Unsupported(e)) if e.to_string().contains("refused at C1-mp")),
            "a completion that ignores If-None-Match must fail startup, naming C1-mp: {result:?}"
        );
        let left: Vec<_> = store.list(Some(&Path::from("mp-ignores"))).collect().await;
        assert!(
            left.is_empty(),
            "a refused probe still removes its objects: {left:?}"
        );
    }

    /// Clause C1-mp: a store that refuses the completion request outright (501) is refused, not waited out.
    #[tokio::test]
    async fn a_store_that_does_not_implement_the_multipart_condition_is_refused() {
        let (result, _) = probe_multipart(MpMode::NotImplemented, "mp-501").await;
        assert!(
            matches!(&result, Err(CheckFailure::Unsupported(e)) if e.to_string().contains("refused at C1-mp")),
            "{result:?}"
        );
    }

    /// An S3 store (a conditional DELETE and a multipart completion) is refused for the clause it breaks, whichever of the three breaks first:
    /// the clause the message names is the one the probe reached.
    #[tokio::test]
    async fn the_refusal_names_the_clause_it_reached() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cd = MemCd {
            store: store.clone(),
            honest: false,
        };
        let mp = MemMp {
            store: store.clone(),
            mode: MpMode::Honest,
        };
        let result = check_once(&store, Some(&cd), Some(&mp), "named").await;
        assert!(
            matches!(&result, Err(CheckFailure::Unsupported(e)) if e.to_string().contains("refused at C3")),
            "{result:?}"
        );
    }

    async fn probed(
        store: &Arc<dyn ObjectStore>,
        db: &str,
    ) -> Result<Result<(), CheckFailure>, tokio::time::error::Elapsed> {
        tokio::time::timeout(Duration::from_secs(5), check_once(store, None, None, db)).await
    }

    /// `store_probe::after_rejection`: the matching update landed, its response was a 5xx, and the client's re-send met its own write
    /// (`Precondition`). The store is fine: the probe passes (red under `mut_probe_landed_match_rejected`). Before the fix this was
    /// "does not enforce conditional writes" and the daemon refused to start.
    #[tokio::test]
    async fn a_matching_update_that_landed_and_was_resent_passes() {
        let store = Flaky::custom(|f| f.match_landed_then_resent = true);
        check_once(&store, None, None, "landed")
            .await
            .expect("the store applied the update once");
    }

    /// A store that applies every conditional write and answers 412 is not enforcing them: unsupported at the create step (red under
    /// `mut_probe_applied_write_rejected`).
    #[tokio::test]
    async fn a_store_that_applies_every_write_and_answers_412_is_unsupported() {
        let store = Flaky::custom(|f| f.applies_and_refuses = true);
        assert!(matches!(
            probed(&store, "lies").await,
            Ok(Err(CheckFailure::Unsupported(_)))
        ));
    }

    /// A store that refuses the matching update and leaves the key unchanged is unsupported (red under `mut_probe_foreign_match_accepted`).
    #[tokio::test]
    async fn a_refused_matching_update_over_other_bytes_is_unsupported() {
        let store = Flaky::custom(|f| f.refuses_match = true);
        assert!(matches!(
            probed(&store, "refuses").await,
            Ok(Err(CheckFailure::Unsupported(_)))
        ));
    }

    /// A 403 on the scratch re-read ends the probe at once with the read's cause, not a wait (red under `mut_probe_unreadable_retries`).
    #[tokio::test]
    async fn a_403_on_the_scratch_reread_fails_at_once() {
        let store = Flaky::custom(|f| f.reads_fail = Some(true));
        let waited = tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_if_match_support(&store, None, None, "denied", QUICK, QUICK),
        )
        .await;
        assert!(
            matches!(&waited, Ok(Err(e)) if e.to_string().contains("AccessDenied")),
            "{waited:?}"
        );
    }

    /// A scratch key whose read keeps failing is read `Site::ProbeReread` times, then refused with the error (red under
    /// `mut_probe_reread_unbounded`).
    #[tokio::test]
    async fn a_scratch_key_that_keeps_failing_is_refused_after_its_bound() {
        let store = Flaky::custom(|f| f.reads_fail = Some(false));
        let r = probed(&store, "flaky-read").await;
        assert!(
            matches!(&r, Ok(Err(CheckFailure::Unverifiable(e))) if e.to_string().contains("503")),
            "{r:?}"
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
        let _ = check_once(&store, None, None, "db").await;
        // the stale object and the check's own object both stayed
        assert_eq!(
            count(Leak::ProbeObject),
            before + 2,
            "stale delete + own delete are counted"
        );
        fail.heal();
        fail.list_fails.store(true, Ordering::SeqCst);
        let before = count(Leak::ProbeObject);
        let _ = check_once(&store, None, None, "db").await;
        assert_eq!(
            count(Leak::ProbeObject),
            before + 1,
            "a failed listing is counted"
        );
    }
}
