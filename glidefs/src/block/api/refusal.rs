//! Which HTTP answer an error gets. One function over the typed error, used by every route, so one condition is answered one way.
//!
//! The matches are exhaustive: a new variant of `RouterError`, `CacheError` or `ContentStoreError` does not compile until it is given an answer
//! here. A route that answers a variant differently on purpose says so in its own arm, before it calls [`refusal`].

use super::{BoxBody, MANIFEST_MISSING_PREFIX, SOURCE_NOT_FOUND_PREFIX, SUPERSEDED_PREFIX};
use super::{cache_lost_response, device_error_response, error_response, retry_later_response, stale_record_response, stale_record_text};
use crate::block::content_store::ContentStoreError;
use crate::block::router::RouterError;
use crate::block::write_cache::CacheError;
use glidefs_kernels::manifest_publish::{Failure, says_superseded};
use hyper::{Response, StatusCode};

enum Answer {
    /// The volume has a newer owner, or (`gone`) was purged: nothing this writer holds can ever be published.
    Superseded { gone: bool, why: String },
    With(StatusCode, String),
    RetryLater(String),
}

use Answer::{RetryLater, Superseded, With};

fn failed(e: &dyn std::fmt::Display) -> Answer {
    With(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

fn conflict(message: String) -> Answer {
    With(StatusCode::CONFLICT, message)
}

/// The answer for `e`, an error of a request on the volume `name`.
pub(super) fn refusal(name: &str, e: RouterError) -> Response<BoxBody> {
    let signal = match &e {
        RouterError::StaleFlush => Some("x-glidefs-flush-stale"),
        RouterError::BirthFenced => Some("x-glidefs-birth-fenced"),
        RouterError::RetireRaced => Some("x-glidefs-retire-raced"),
        _ => None,
    };
    if let Some(header) = signal {
        let mut response = error_response(StatusCode::CONFLICT, &e.to_string());
        response.headers_mut().insert(header, hyper::header::HeaderValue::from_static("1"));
        return response;
    }
    match e {
        RouterError::Cache(CacheError::CacheLost { attach_id, since_version, holder, inc }) => return cache_lost_response(&e, attach_id, since_version, holder, inc),
        RouterError::StaleRecord { now: Some((inc, holder)), .. } => return stale_record_response(name, inc, holder),
        RouterError::DeviceCapacity { .. } => return device_error_response(name, &e),
        _ => {}
    }
    match answer(name, &e) {
        Superseded { why, .. } => error_response(
            StatusCode::CONFLICT,
            &format!("{SUPERSEDED_PREFIX} volume '{name}' is owned by a newer fence token or was purged ({why})"),
        ),
        With(status, message) => error_response(status, &message),
        RetryLater(message) => retry_later_response(&message),
    }
}

fn answer(name: &str, e: &RouterError) -> Answer {
    use RouterError as R;
    match e {
        R::Cache(c) => cache_answer(e, c),
        R::ContentStore(c) => store_answer(e, c),
        // The cut a fork takes of its live source: what the cut says is about the source, never about the volume the request names.
        R::ForkCut { of, cause } => match (&**cause, answer(of, cause)) {
            (_, Superseded { gone: true, .. }) => With(StatusCode::NOT_FOUND, format!("{SOURCE_NOT_FOUND_PREFIX} {of}")),
            (R::ExportNotFound(_), _) | (_, Superseded { gone: false, .. }) => {
                conflict(format!("fork_source_not_held: fork source '{of}' is no longer held by this node ({cause})"))
            }
            (_, other) => other,
        },
        R::ExportNotFound(n) => With(StatusCode::NOT_FOUND, format!("Export '{n}' not found")),
        R::SnapshotNotFound(..) => With(StatusCode::NOT_FOUND, e.to_string()),
        // A snapshot and a base never change, so a source refused after it was read is a source that is gone.
        R::ForkSourceChanged { source_name, .. } => With(StatusCode::NOT_FOUND, format!("{SOURCE_NOT_FOUND_PREFIX} {source_name}: {e}")),
        R::SourceNotFound(s) => With(StatusCode::NOT_FOUND, format!("{SOURCE_NOT_FOUND_PREFIX} {s}")),
        R::ManifestMissing(_) => With(StatusCode::NOT_FOUND, format!("{MANIFEST_MISSING_PREFIX} {e}")),
        R::InvalidExportName(n) => With(StatusCode::BAD_REQUEST, format!("Invalid export name '{n}'")),
        R::BaseNotByImage(_) | R::InvalidFromRef(_) => With(StatusCode::BAD_REQUEST, e.to_string()),
        R::StaleRecord { .. } => conflict(stale_record_text(name)),
        R::ExpectMismatch(_) => conflict(format!("expect_mismatch: the head of '{name}' is not what the purge expected")),
        R::StaleFlush | R::BirthFenced | R::RetireRaced | R::NameExists(_) | R::HeadAbsent(_) | R::NodeOwes { .. } | R::RestoreInPlace(_) | R::StillAttached(_) | R::MarkMoved(_) | R::BaseConflict(_) | R::BaseHeld(_) | R::Fenced { .. }
        | R::CannotShrink { .. } => {
            conflict(e.to_string())
        }
        R::SourceNotHeld(_) => conflict(format!("fork_source_not_held: {e}")),
        R::LineageLost { .. } => With(StatusCode::GONE, format!("lineage_lost: {e}")),
        R::PurgeRunning(_) => With(StatusCode::GONE, format!("lineage_lost: a purge of '{name}' is running")),
        R::RetryLater(_) | R::CreateNotWritten(_) => RetryLater(e.to_string()),
        R::PromoteGaveUp(_) => RetryLater(e.to_string()),
        R::SourceNotLive(_) | R::HolderUnreadable { .. } | R::Withheld(_) => With(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
        // `refusal` answers it from the error itself (507 `ublk_capacity`).
        R::DeviceCapacity { .. } => With(StatusCode::INSUFFICIENT_STORAGE, format!("ublk_capacity: {e}")),
        // May pass: the request repeated can succeed. `Resizing` and `Detaching` are read by their text (instd `is_teardown_in_progress`); a
        // `PUT` answers `Resizing` 503 in its own arm. A `Superseded` resident export is closed and opened again by the next `PUT`.
        R::Resizing(_) | R::Detaching(_) | R::Superseded(_) | R::DrainIncomplete { .. }
        // Failures, not refusals.
        | R::Io(_) | R::ObjectStore(_) | R::Json(_) | R::Manifest(_) | R::ForkRollbackFailed { .. } | R::ShutdownIncomplete { .. }
        | R::OciPull(_) | R::Profile(_) | R::ExportLimitReached { .. } | R::ExportExists(_) | R::PoolRecordMissing(_) => failed(e),
    }
}

fn cache_answer(e: &RouterError, c: &CacheError) -> Answer {
    use CacheError as C;
    match c {
        // A writer latched with no newer owner seen refuses with the same variant: that may pass (a re-attach judges it).
        C::Fenced { newer_owner, .. } if says_superseded(Failure::Fenced, *newer_owner) => Superseded { gone: false, why: c.to_string() },
        C::ContentStore(s) => store_answer(c, s),
        C::HeadMoved | C::AttachWaits => RetryLater(c.to_string()),
        // The head was written under the cut: nothing is acknowledged, and the request repeated cuts again.
        C::CutRefused { .. } => RetryLater(format!("retry_later: {c}")),
        C::OwnerClosed(_) => conflict(c.to_string()),
        // A damaged local file does not check again: the message names the way out.
        C::LocalDamaged { .. } => conflict(c.to_string()),
        // `refusal` answers it with the mark and version a rollback names.
        C::CacheLost { .. } => conflict(e.to_string()),
        C::Fenced { .. } | C::Io(_) | C::NotReady | C::HandoffInProgress | C::ShuttingDown | C::OwnedCutExpired | C::CutNotCommitted
        | C::CutTombOwed { .. } | C::CutPlanProtocol | C::InvalidMetadata | C::OffsetOutOfBounds(..)
        | C::HashMismatch { .. } | C::DecompressFailed(_) | C::UnsupportedBlockSize(..) | C::FlushSkippedBlocks { .. }
        | C::FlushStranded { .. } | C::FlushBlocked | C::FlushStuck | C::MaterializationOrder | C::BlockEvicted | C::WalUnreadable { .. }
        | C::RotationBoundaryLost(_) | C::StaleCacheState { .. } | C::NoHead | C::NoPackSlot | C::SlotLost { .. } | C::SlotLostUnreadable(_)
        | C::VolumeManifest(_) | C::Locked(_) => failed(e),
    }
}

/// `outer` is the error as the route held it: its text is the answer's.
fn store_answer(outer: &dyn std::fmt::Display, s: &ContentStoreError) -> Answer {
    use ContentStoreError as S;
    match s {
        // Every producer compared tokens and found a newer one.
        S::ManifestFenced { .. } if says_superseded(Failure::Fenced, true) => Superseded { gone: false, why: outer.to_string() },
        S::ManifestGone(_) if says_superseded(Failure::Gone, false) => Superseded { gone: true, why: outer.to_string() },
        // The head names a manifest that is gone: nothing can serve this volume again.
        S::HeadLineageLost => With(StatusCode::GONE, format!("lineage_lost: {outer}")),
        // A name no sidecar may be written for stays one.
        S::BaseNameRefused(_) => With(StatusCode::BAD_REQUEST, outer.to_string()),
        S::OwnedCutExpired => With(StatusCode::REQUEST_TIMEOUT, outer.to_string()),
        // `DeletedDuringPut` is one small object's concurrent delete, which proves nothing about the volume: the next request reads the head.
        S::ManifestFenced { .. } | S::ManifestGone(_) | S::DeletedDuringPut(_) | S::ObjectStore(_) | S::PreconditionFailed(_) | S::CircuitOpen
        | S::SemaphoreClosed | S::PurgeRefused(..) | S::Undecodable(_) | S::ManifestUnversioned(_) | S::ScratchMayNotPublish(..)
        | S::BaseClaimed(_) | S::ManifestRaced(_) | S::PackClaimed { .. } | S::PackMissing { .. } | S::PackClaimStanding { .. }
        | S::SnapshotConflict(_) | S::PurgeIncomplete(_) | S::HeadStore(_) | S::HeadRefused(_) | S::PackIndexRefused { .. } => failed(outer),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fenced(newer_owner: bool) -> RouterError {
        RouterError::Cache(CacheError::Fenced { held: 5, held_lease: 0, superseded_by: 0, superseded_by_lease: 0, newer_owner })
    }

    /// `superseded` makes instd release the volume and drop what it has not published, so only a proven newer owner or a purge is told it.
    #[test]
    fn a_latched_writer_with_no_newer_token_is_never_answered_superseded() {
        assert_eq!(refusal("vol", fenced(false)).status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(refusal("vol", fenced(true)).status(), StatusCode::CONFLICT);
        let gone = RouterError::ContentStore(ContentStoreError::ManifestGone("head".into()));
        assert_eq!(refusal("vol", gone).status(), StatusCode::CONFLICT);
        let one_object = RouterError::ContentStore(ContentStoreError::DeletedDuringPut("index".into()));
        assert_eq!(refusal("vol", one_object).status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    /// A create that wrote no head is retried by instd (503 with `Retry-After`); a 4xx would end it for good.
    #[test]
    fn a_create_that_wrote_no_head_is_a_passing_failure() {
        let resp = refusal("vol", RouterError::CreateNotWritten("vol".into()));
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(resp.headers().contains_key("Retry-After"));
    }

    /// No retry finds a deleted snapshot again: the caller is told so, as the retry would be.
    #[test]
    fn a_fork_whose_source_went_away_is_told_the_source_is_gone() {
        let e = RouterError::ForkSourceChanged { name: "child".into(), source_name: "src".into() };
        assert_eq!(refusal("child", e).status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn a_forks_cut_is_answered_about_its_source() {
        let cut = |cause| RouterError::ForkCut { of: "src".into(), cause: Box::new(cause) };
        let moved = cut(RouterError::Cache(CacheError::CutRefused { sequence: 3 }));
        assert_eq!(refusal("child", moved).status(), StatusCode::SERVICE_UNAVAILABLE);
        let owed = cut(RouterError::Cache(CacheError::CutTombOwed { sequence: 3 }));
        assert_eq!(refusal("child", owed).status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(refusal("child", cut(fenced(true))).status(), StatusCode::CONFLICT);
        assert_eq!(refusal("child", cut(RouterError::ExportNotFound("src".into()))).status(), StatusCode::CONFLICT);
    }
}
