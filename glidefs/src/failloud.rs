//! Fail loud: an effect whose failure leaves something behind is either returned to the caller or counted here and logged.
//!
//! Two outcomes are legal for an operation: it happened, or it failed visibly and was cleaned up. A cleanup that itself fails is the
//! third, illegal one when it is swallowed: the operation looks clean and an object, marker or manifest is stranded. Every such site
//! calls [`record`], which counts the leak by [`Leak`] and logs the error, and `/metrics` exports the counts as
//! `glidefs_failloud_total{kind}` (alert: `deploy/prometheus/glidefs-failloud.rules.yml`).
//!
//! [`settle`] is the decision for "an operation, then its cleanup": the cleanup's failure fails an operation that succeeded
//! (the caller retries; every operation here is idempotent) and never replaces the error of one that already failed.

use std::fmt::Display;
use std::sync::atomic::{AtomicU64, Ordering};

/// Handoff control socket listeners that exited with an error (`glidefs_handoff_ctl_socket_failures_total`): no handoff can be requested of this
/// daemon while it is down, so an operator sees the count, not only a log line.
pub static HANDOFF_CTL_FAILURES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// What a failed effect left behind. One counter each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leak {
    /// `manifests/bless-*-{name}`: a live GC root pinning the packs a bless uploaded.
    ScratchManifest,
    /// A pending-publish marker (`*.mk`) of a manifest publish: pins its pack while the holder lives.
    PendingMarker,
    /// An OCI blob or layer marker (`pending/`, `layer-pending/`): pins its blob or layer.
    OciMarker,
    /// A base's `.runspec` / `.boot-set.meta` sidecar did not land.
    Sidecar,
    /// A disk-cache index read failed and was served as a miss.
    PackIndexCache,
    /// A probe object of the storage compatibility check was not removed.
    ProbeObject,
    /// A sandbox host mount (`HostMount`) could not be detached on drop: the mount stays until an operator unmounts it.
    HostMount,
    /// A volume head commit that did not land while the head stood unmoved (a store outage): the commit is refused visibly and the flush retries.
    HeadCommitLost,
    /// A bless ran past `SCRATCH_MARKER_TTL_MS` and was refused its publish: the packs it uploaded are unreferenced until the collector takes them.
    BlessExpired,
}

const KINDS: [(Leak, &str); 9] = [
    (Leak::ScratchManifest, "scratch_manifest"),
    (Leak::PendingMarker, "pending_marker"),
    (Leak::OciMarker, "oci_marker"),
    (Leak::Sidecar, "sidecar"),
    (Leak::PackIndexCache, "pack_index_cache"),
    (Leak::ProbeObject, "probe_object"),
    (Leak::HostMount, "host_mount"),
    (Leak::HeadCommitLost, "head_commit_lost"),
    (Leak::BlessExpired, "bless_expired"),
];

static COUNTS: [AtomicU64; KINDS.len()] = [const { AtomicU64::new(0) }; KINDS.len()];

#[cfg(test)]
thread_local! {
    /// Tests read their own thread's counts: a parallel test that leaks the same kind cannot move them (`#[tokio::test]` runs on one thread).
    static LOCAL: [std::cell::Cell<u64>; KINDS.len()] = const { [const { std::cell::Cell::new(0) }; KINDS.len()] };
}

fn slot(kind: Leak) -> usize {
    KINDS
        .iter()
        .position(|(k, _)| *k == kind)
        .expect("every Leak is in KINDS")
}

/// Count a failed effect and log it, with what it left (`what`: a name or key).
pub fn record(kind: Leak, what: &str, err: &dyn Display) {
    COUNTS[slot(kind)].fetch_add(1, Ordering::Relaxed);
    #[cfg(test)]
    LOCAL.with(|l| l[slot(kind)].set(l[slot(kind)].get() + 1));
    let suppressed = if kind == Leak::PackIndexCache {
        // A failing disk fails every read: the first failure is logged, then one line per interval with the count (the counter carries the rate).
        match throttle(
            now_ms(),
            &NEXT_READ_LOG_MS,
            &READ_LOG_SUPPRESSED,
            READ_LOG_INTERVAL_MS,
        ) {
            Some(n) => n,
            None => return,
        }
    } else {
        0
    };
    tracing::warn!(kind = KINDS[slot(kind)].1, what, error = %err, suppressed, "an effect failed and left something behind (glidefs_failloud_total)");
}

const READ_LOG_INTERVAL_MS: u64 = 10_000;
static NEXT_READ_LOG_MS: AtomicU64 = AtomicU64::new(0);
static READ_LOG_SUPPRESSED: AtomicU64 = AtomicU64::new(0);

fn now_ms() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    // Offset by one interval so the first call is already past the initial `next` of 0: the first failure always logs.
    START
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_millis() as u64
        + READ_LOG_INTERVAL_MS
}

/// `Some(suppressed)` when a line may be logged now (and the next is `interval` away), `None` when this one is folded into the count.
fn throttle(now: u64, next: &AtomicU64, suppressed: &AtomicU64, interval: u64) -> Option<u64> {
    let due = next.load(Ordering::Relaxed);
    if now >= due
        && next
            .compare_exchange(due, now + interval, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        return Some(suppressed.swap(0, Ordering::Relaxed));
    }
    suppressed.fetch_add(1, Ordering::Relaxed);
    None
}

/// How many effects of this kind failed since the process started.
pub fn count(kind: Leak) -> u64 {
    #[cfg(test)]
    return LOCAL.with(|l| l[slot(kind)].get());
    #[cfg(not(test))]
    COUNTS[slot(kind)].load(Ordering::Relaxed)
}

/// A cache read's reply as the caller sees it: an error is a miss, counted (`Leak::PackIndexCache`) and logged with what was read.
pub fn cache_read<T, E: Display>(
    reply: Result<Option<T>, E>,
    what: &dyn Fn() -> String,
) -> Option<T> {
    match reply {
        Ok(v) => v,
        Err(e) => {
            if !cfg!(feature = "mut_failloud_cache_read_uncounted") {
                record(Leak::PackIndexCache, &what(), &e);
            }
            None
        }
    }
}

/// An operation's outcome, then its cleanup's: the operation's error stands; a cleanup that failed after a success fails the operation.
pub fn settle<T, E: Display>(
    outcome: Result<T, E>,
    cleanup: Result<(), E>,
    kind: Leak,
    what: &str,
) -> Result<T, E> {
    if let Err(e) = &cleanup {
        record(kind, what, e);
    }
    if cfg!(feature = "mut_failloud_cleanup_swallowed") {
        // Today: a failed cleanup is logged and the operation still reports success.
        return outcome;
    }
    match (outcome, cleanup) {
        (Ok(v), Ok(())) => Ok(v),
        (Ok(_), Err(e)) => Err(e),
        (Err(e), _) => Err(e),
    }
}

/// A delete's reply: an object already gone is fine (idempotent). The delete itself stays at the caller.
pub fn gone(reply: object_store::Result<()>) -> object_store::Result<()> {
    match reply {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e),
    }
}

/// The Prometheus text for every counter.
pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write;
    let _ = writeln!(
        out,
        "# HELP glidefs_failloud_total Effects that failed and left something behind (a marker, a manifest, a sidecar), by kind"
    );
    let _ = writeln!(out, "# TYPE glidefs_failloud_total counter");
    for (kind, name) in KINDS {
        let _ = writeln!(
            out,
            "glidefs_failloud_total{{kind=\"{name}\"}} {}",
            count(kind)
        );
    }
}

/// A store whose deletes of keys containing `needle` fail while armed: the fault every cleanup site is tested against.
#[cfg(test)]
pub(crate) mod test_store {
    use object_store::path::Path;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Debug)]
    pub struct DeleteFailing {
        pub inner: object_store::memory::InMemory,
        pub needle: &'static str,
        pub armed: AtomicBool,
        /// While set, every listing yields an error.
        pub list_fails: AtomicBool,
    }

    impl DeleteFailing {
        pub fn new(needle: &'static str) -> Self {
            Self {
                inner: object_store::memory::InMemory::new(),
                needle,
                armed: AtomicBool::new(true),
                list_fails: AtomicBool::new(false),
            }
        }
        pub fn heal(&self) {
            self.armed.store(false, Ordering::SeqCst);
        }
    }

    impl std::fmt::Display for DeleteFailing {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "DeleteFailing({})", self.needle)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for DeleteFailing {
        async fn put_opts(
            &self,
            l: &Path,
            p: PutPayload,
            o: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &Path,
            o: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &Path, o: GetOptions) -> object_store::Result<GetResult> {
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &Path) -> object_store::Result<()> {
            if self.armed.load(Ordering::SeqCst) && l.as_ref().contains(self.needle) {
                return Err(object_store::Error::Generic {
                    store: "DeleteFailing",
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        "simulated delete failure",
                    )),
                });
            }
            self.inner.delete(l).await
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            if self.list_fails.load(Ordering::SeqCst) {
                use futures::StreamExt;
                let e = object_store::Error::Generic {
                    store: "DeleteFailing",
                    source: Box::new(std::io::Error::other("simulated list failure")),
                };
                return futures::stream::iter([Err(e)]).boxed();
            }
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cleanup_failure_fails_a_success_and_never_replaces_an_error() {
        let before = count(Leak::ScratchManifest);
        let ok: Result<u8, String> = settle(Ok(1), Ok(()), Leak::ScratchManifest, "t");
        assert_eq!(ok, Ok(1));
        assert_eq!(count(Leak::ScratchManifest), before);
        let r: Result<u8, String> =
            settle(Ok(1), Err("cleanup".into()), Leak::ScratchManifest, "t");
        assert_eq!(
            r,
            Err("cleanup".to_string()),
            "a leaked root behind a success is a failure"
        );
        let r: Result<u8, String> = settle(
            Err("op".into()),
            Err("cleanup".into()),
            Leak::ScratchManifest,
            "t",
        );
        assert_eq!(r, Err("op".to_string()), "the operation's own error stands");
        assert_eq!(
            count(Leak::ScratchManifest),
            before + 2,
            "both leaks are counted"
        );
    }

    #[test]
    fn a_failing_disk_logs_the_first_failure_then_one_line_per_interval() {
        let (next, folded) = (AtomicU64::new(0), AtomicU64::new(0));
        assert_eq!(
            throttle(100, &next, &folded, 1000),
            Some(0),
            "the first failure is logged"
        );
        assert_eq!(throttle(200, &next, &folded, 1000), None);
        assert_eq!(throttle(900, &next, &folded, 1000), None);
        assert_eq!(
            throttle(1100, &next, &folded, 1000),
            Some(2),
            "one line per interval, with the count it folded"
        );
        assert_eq!(throttle(1200, &next, &folded, 1000), None);
    }

    #[test]
    fn a_cache_read_error_is_a_counted_miss() {
        let before = count(Leak::PackIndexCache);
        assert_eq!(
            cache_read::<u8, String>(Ok(Some(1)), &|| "p".into()),
            Some(1)
        );
        assert_eq!(cache_read::<u8, String>(Ok(None), &|| "p".into()), None);
        assert_eq!(
            count(Leak::PackIndexCache),
            before,
            "a hit and a miss are not leaks"
        );
        assert_eq!(
            cache_read::<u8, String>(Err("disk".into()), &|| "p".into()),
            None
        );
        assert_eq!(
            count(Leak::PackIndexCache),
            before + 1,
            "an error is served as a miss and counted"
        );
    }
}
