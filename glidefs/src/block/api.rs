#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation
)]
//! HTTP API for dynamic export management.
//!
//! Provides REST endpoints for creating, draining, promoting, and removing exports.
//! Used by orchestrators for microVM scale-to-zero and live migration.

use crate::block::metrics::prometheus_header;
use crate::block::registry::FromRef;
use crate::block::router::{ExportInfo, ExportRouter, PendingLive, RouterError, UnsavedAttempt};
use crate::block::write_cache::CacheError;
use crate::config::{ExportConfig, ExportKind};
use crate::task;
use bytes::Bytes;
use glidefs_kernels::attach_kernel;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// Stable body prefix of the 409 a drain answers when a newer fence token owns
/// the volume. Callers match this prefix, never the free-form remainder.
pub const SUPERSEDED_PREFIX: &str = "superseded:";

/// Stable body prefix of the 404 `PUT /api/exports/{name}` answers when the manifest or the source it needs is not in the store:
/// `source_not_found:` (the `from` ref names nothing) or `manifest_missing:` (the index lists the volume but its manifest is gone).
/// A client that must tell "there is no such volume" from any other failure reads the status and this prefix, never the remainder.
pub const SOURCE_NOT_FOUND_PREFIX: &str = "source_not_found:";
pub const MANIFEST_MISSING_PREFIX: &str = "manifest_missing:";
use url::form_urlencoded;

/// Request to create, fork, re-attach, or resize a volume
/// (`PUT /api/exports/{name}`). Name comes from the URL path, not the body.
///
/// Fully logical: callers never supply an `s3_prefix` or `manifest_name`. To
/// fork, set `from` to a logical ref (`"image:<name>"`, `"volume:<name>"`,
/// `"snapshot:<id>"`); GlideFS resolves it to a pool + manifest internally and
/// places the new volume in the source's pool for CoW pack sharing.
#[derive(Debug, Deserialize)]
pub struct CreateVolumeRequest {
    pub size_gb: f64,
    /// Logical source to fork from. Omit (or `null`) for a fresh blank volume.
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub readonly: bool,
    #[serde(default)]
    pub block_size: Option<usize>,
    /// Blocks per S3 pack (default: inherit from global config). 0 = manual mode.
    #[serde(default)]
    pub flush_threshold: Option<usize>,
    /// Flush mode: "auto" (default) or "manual" (drain-only).
    #[serde(default)]
    pub flush_mode: Option<String>,
    /// Block device transport: "nbd" (default) or "ublk" (Linux 6.0+).
    #[serde(default)]
    pub transport: Option<String>,
    /// Cooldown compaction window in flush cycles (0/unset = disabled). Defers
    /// dead-ratio compaction of a chunk until it has been idle this many cycles;
    /// cuts S3 PUT write-amp on overwrite-heavy DB volumes. Typical value: 8.
    #[serde(default)]
    pub compaction_cooldown: Option<u64>,
    /// Single-attach fencing token (the orchestrator's monotonic per-instance
    /// placement generation). When `> 0`, the attach is admitted only if this
    /// generation is `>=` the volume's stored generation; a strictly-newer
    /// generation fences an older holder out (see [`crate::block::fence`]).
    /// Omitted / `0` on both halves is Grant only against an unfenced volume.
    #[serde(default)]
    pub generation: Option<u64>,
    /// Single-attach fencing token, low half: the node-lease claim revision.
    /// Orders same-`node_id` incarnations (a node-death re-fork does NOT advance
    /// the orchestrator [`Self::generation`], so this is what fences it). The
    /// fence compares the composite `(generation, lease_revision)`. Omitted /
    /// `0` on both halves is Grant only against an unfenced volume. A caller
    /// sending only a `lease_revision` participates. (See [`crate::block::fence`].)
    #[serde(default)]
    pub lease_revision: Option<u64>,
    /// The export's kind, recorded in its definition ([`ExportConfig::kind`]): `"data_volume"` for a data volume. Omit for none.
    #[serde(default)]
    pub kind: Option<ExportKind>,
    /// ublk queues for this export's device ([`ExportConfig::ublk_queues`]). Taken at the device's creation: a PUT that finds the
    /// device attached keeps its queues. A re-attach records the request's, so the stored count follows the caller's. Omit for the server's default.
    #[serde(default)]
    pub ublk_queues: Option<u16>,
}

/// What a `PUT /api/exports/{name}` is for (`?intent=`, T4.12): a create may make the volume (or adopt the head its own earlier attempt made);
/// an attach never does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Intent {
    Create,
    Attach,
}

/// Optional request body for POST /api/exports/{name}/snapshot.
#[derive(Debug, Deserialize)]
pub struct SnapshotRequest {
    /// If set, also publish the manifest under this tag name.
    #[serde(default)]
    pub tag: Option<String>,
    /// Owner tag of the cut: stored with the sequence, listed by `GET .../snapshot-owners/{owner}`, and the cut is
    /// idempotent per owner (a retry answers the same sequence).
    #[serde(default)]
    pub owner: Option<String>,
}

/// Request body for POST /api/exports/{name}/tag.
#[derive(Debug, Deserialize)]
pub struct TagRequest {
    /// Tag name to publish the manifest under.
    pub tag: String,
}

/// Response for export info.
#[derive(Debug, Serialize, Deserialize)]
pub struct ExportInfoResponse {
    pub name: String,
    pub size_bytes: u64,
    pub readonly: bool,
    pub transport: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
    /// The pool holding the volume's head, packs and manifests: half of the caller's record (T4.12). From the head the export holds.
    pub pool: String,
    /// The incarnation of the volume's head, 32 lowercase hex digits (T4.13): the other half of the caller's record.
    pub inc: String,
    /// What the definition records the export to be (`"data_volume"`); absent when it records none.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub kind: Option<ExportKind>,
    /// Unflushed bytes waiting to be synced to S3.
    pub dirty_bytes: u64,
    /// Bytes actually stored: non-zero blocks x block_size. Exact or omitted
    /// (a count that cannot be computed withholds the figure); never partial.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,
    /// Filesystem used bytes from ext4 superblock (None if not ext4 or read failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fs_used_bytes: Option<u64>,
    /// Current single-attach fencing generation (high half) owning this export
    /// (0 / omitted = un-fenced on this half). Lets a caller confirm which
    /// generation won the attach.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    /// Current single-attach fencing lease revision (low half) owning this
    /// export (0 / omitted = un-fenced on this half). Lets a caller confirm
    /// which same-node incarnation won the attach.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_revision: Option<u64>,
}

/// A snapshot's size, from its own manifest.
#[derive(Debug, Serialize)]
pub struct SnapshotInfoResponse {
    pub name: String,
    pub sequence: u64,
    /// Non-zero blocks x block size: exact or omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,
}

impl From<ExportInfo> for ExportInfoResponse {
    fn from(e: ExportInfo) -> Self {
        ExportInfoResponse {
            name: e.name,
            size_bytes: e.size,
            readonly: e.readonly,
            transport: e.transport,
            device: e.device.map(|p| p.to_string_lossy().into_owned()),
            pool: e.pool,
            inc: inc_hex(e.inc),
            kind: e.kind,
            dirty_bytes: e.dirty_bytes,
            stored_bytes: e.stored_bytes,
            fs_used_bytes: e.fs_used_bytes,
            generation: (e.generation > 0).then_some(e.generation),
            lease_revision: (e.lease_revision > 0).then_some(e.lease_revision),
        }
    }
}

/// Response for list exports.
#[derive(Debug, Serialize, Deserialize)]
pub struct ListExportsResponse {
    pub exports: Vec<ExportInfoResponse>,
}

/// Request to bless an OCI image (POST /api/bless/{s3_prefix}/{name}).
#[derive(Debug, Deserialize)]
pub struct BlessRequest {
    pub oci_image: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    /// Use plain HTTP instead of HTTPS for the registry connection.
    #[serde(default)]
    pub insecure: bool,
}

/// Request to promote an export snapshot to a base manifest
/// (POST /api/exports/{name}/promote-base).
#[derive(Debug, Deserialize)]
pub struct PromoteBaseRequest {
    /// Name to publish under `bases/` (the namespace blessed bases live in).
    pub base_name: String,
    /// Snapshot sequence to promote (must already exist — snapshot first).
    pub sequence: u64,
    /// A stable id of this promote: a caller that retries after a crash passes the same one and finds its own half-finished base. Absent: the
    /// attempt is anonymous, and a crash leaves a base only an operator removes.
    #[serde(default)]
    pub request_id: Option<String>,
}

/// Request to profile a base's boot set (POST /api/profile/{s3_prefix}/{name}).
#[derive(Debug, Deserialize)]
pub struct ProfileRequest {
    /// Entrypoint override, run via `/bin/sh -c`. Falls back to the base's
    /// recorded runspec; an error if neither is present.
    #[serde(default)]
    pub cmd: Option<String>,
    /// Extra absolute in-image paths faulted under the tracer before the
    /// entrypoint (unioned with the runspec's static seed).
    #[serde(default)]
    pub seed_paths: Vec<String>,
    #[serde(default)]
    pub fs_type: Option<String>,
    #[serde(default = "default_profile_runs")]
    pub runs: u32,
    #[serde(default = "default_profile_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub untrusted: bool,
    #[serde(default = "default_profile_max_blocks")]
    pub max_blocks: usize,
}

fn default_profile_runs() -> u32 {
    1
}
fn default_profile_timeout_secs() -> u64 {
    30
}
fn default_profile_max_blocks() -> usize {
    200_000
}

/// Generic API response.
#[derive(Debug, Serialize)]
pub struct ApiResponse {
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ApiResponse {
    fn success(message: impl Into<String>) -> Self {
        Self {
            success: true,
            message: Some(message.into()),
            error: None,
        }
    }

    fn error(error: impl Into<String>) -> Self {
        Self {
            success: false,
            message: None,
            error: Some(error.into()),
        }
    }
}

type BoxBody = http_body_util::Full<Bytes>;

fn json_response<T: Serialize>(status: StatusCode, body: &T) -> Response<BoxBody> {
    let json = serde_json::to_string(body).unwrap_or_else(|_| "{}".to_string());
    Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(json)))
        .unwrap()
}

fn empty_response(status: StatusCode) -> Response<BoxBody> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::new()))
        .unwrap()
}

/// The response for an export whose device could not be registered: 507 `ublk_capacity` when the
/// ublk server is full (the caller should place the export elsewhere), 500 for any other failure.
#[cfg(target_os = "linux")]
fn device_error_response(name: &str, e: &RouterError) -> Response<BoxBody> {
    match e {
        RouterError::DeviceCapacity { .. } => error_response(
            StatusCode::INSUFFICIENT_STORAGE,
            &format!("ublk_capacity: {e}"),
        ),
        _ => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("device registration failed for '{name}': {e}"),
        ),
    }
}

/// The fence token a purge or a promote carries: `?generation=` and `?lease_revision=` (each absent or unparsable is 0, the lowest token, which
/// only an unfenced volume admits).
fn request_token<B>(req: &Request<B>) -> (u64, u64) {
    let mut token = (0u64, 0u64);
    if let Some(q) = req.uri().query() {
        for (k, v) in form_urlencoded::parse(q.as_bytes()) {
            match k.as_ref() {
                "generation" => token.0 = v.parse().unwrap_or(0),
                "lease_revision" => token.1 = v.parse().unwrap_or(0),
                _ => {}
            }
        }
    }
    token
}

fn error_response(status: StatusCode, message: &str) -> Response<BoxBody> {
    json_response(status, &ApiResponse::error(message))
}

/// The 32 lowercase hex digits an `inc` travels as (T4.13): fixed width, no bigint needed by a Go or JS client.
pub fn inc_hex(inc: u128) -> String {
    format!("{inc:032x}")
}

/// An `inc` as [`inc_hex`] writes it; any other width or digit set is `None`.
fn parse_inc(s: &str) -> Option<u128> {
    (s.len() == 32
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then(|| u128::from_str_radix(s, 16).ok())
    .flatten()
}

/// The caller's record and intent, from the query string of every name-addressed route (T4.12): `?intent=&pool=&inc=`.
#[derive(Default)]
struct RecordQuery {
    intent: Option<String>,
    pool: Option<String>,
    inc: Option<String>,
    expect_ver: Option<String>,
    expect_inc: Option<String>,
    holder: Option<String>,
    class: Option<String>,
}

fn record_query(uri: &hyper::Uri) -> RecordQuery {
    let mut q = RecordQuery::default();
    if let Some(query) = uri.query() {
        for (k, v) in form_urlencoded::parse(query.as_bytes()) {
            match k.as_ref() {
                "intent" => q.intent = Some(v.into_owned()),
                "pool" => q.pool = Some(v.into_owned()),
                "inc" => q.inc = Some(v.into_owned()),
                "expect_ver" => q.expect_ver = Some(v.into_owned()),
                "expect_inc" => q.expect_inc = Some(v.into_owned()),
                "holder" => q.holder = Some(v.into_owned()),
                "class" => q.class = Some(v.into_owned()),
                _ => {}
            }
        }
    }
    q
}

/// A pool is a path under the db: non-empty, no empty or dot segment, no backslash.
fn valid_pool(pool: &str) -> bool {
    !pool.is_empty()
        && pool.len() <= 512
        && !pool.contains('\\')
        && pool
            .split('/')
            .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

impl RecordQuery {
    /// `pool` as the request gave it: absent is `missing_pool`, malformed is `invalid_pool` (never guessed).
    fn pool(&self) -> Result<String, Response<BoxBody>> {
        match &self.pool {
            None => Err(error_response(
                StatusCode::BAD_REQUEST,
                "missing_pool: every name-addressed call carries the pool of the volume's record",
            )),
            Some(p) if !valid_pool(p) => Err(error_response(
                StatusCode::BAD_REQUEST,
                "invalid_pool: not a pool name",
            )),
            Some(p) => Ok(p.clone()),
        }
    }

    /// `inc` as the request gave it: absent is `missing_inc`, not 32 lowercase hex digits is `invalid_inc`.
    fn inc(&self) -> Result<u128, Response<BoxBody>> {
        match &self.inc {
            None => Err(error_response(
                StatusCode::BAD_REQUEST,
                "missing_inc: every name-addressed call carries the incarnation of the volume's record",
            )),
            Some(i) => parse_inc(i).ok_or_else(|| {
                error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_inc: an incarnation is 32 lowercase hex digits",
                )
            }),
        }
    }

    /// Who the PUT is (`?holder=<node_id>:<incarnation>&class=`, T4.14 r17): both required on every PUT.
    fn holder(&self) -> Result<crate::head::Holder, Response<BoxBody>> {
        use crate::head::HeadClass;
        let h = self.holder.as_deref().ok_or_else(|| error_response(StatusCode::BAD_REQUEST, "missing_holder: a PUT names its node and incarnation (holder=<node_id>:<incarnation>)"))?;
        let (node, inc) = h
            .split_once(':')
            .and_then(|(n, i)| Some((n.parse::<u64>().ok()?, i.parse::<u64>().ok()?)))
            .ok_or_else(|| {
                error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_holder: holder is <node_id>:<incarnation>, both decimal u64",
                )
            })?;
        let class = match self.class.as_deref() {
            None => {
                return Err(error_response(
                    StatusCode::BAD_REQUEST,
                    "missing_class: a PUT names the class of the volume",
                ));
            }
            Some("instance") => HeadClass::Instance,
            Some("data_volume") => HeadClass::DataVolume,
            Some("node_scoped") => HeadClass::NodeScoped,
            Some(_) => {
                return Err(error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_class: class is instance, data_volume or node_scoped",
                ));
            }
        };
        Ok(crate::head::Holder::new(node, inc, class))
    }

    /// The full record, pool first.
    fn record(&self) -> Result<(String, u128), Response<BoxBody>> {
        let pool = self.pool()?;
        Ok((pool, self.inc()?))
    }
}

/// The answer for a record the router refused (`ExportRouter::admit_record`).
fn record_error(name: &str, e: RouterError) -> Response<BoxBody> {
    match e {
        RouterError::StaleRecord(_) => error_response(
            StatusCode::CONFLICT,
            &format!(
                "stale_record: the record of '{name}' is not its current incarnation; re-read it"
            ),
        ),
        RouterError::ExpectMismatch(_) => error_response(
            StatusCode::CONFLICT,
            &format!("expect_mismatch: the head of '{name}' is not what the purge expected"),
        ),
        RouterError::PurgeRunning(_) => error_response(
            StatusCode::GONE,
            &format!("lineage_lost: a purge of '{name}' is running"),
        ),
        RouterError::ExportNotFound(_) => {
            error_response(StatusCode::NOT_FOUND, &format!("Export '{name}' not found"))
        }
        RouterError::InvalidExportName(_) => error_response(
            StatusCode::BAD_REQUEST,
            &format!("Invalid export name '{name}'"),
        ),
        e => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// Check if an export name is valid: 1-128 chars, alphanumeric/hyphen/underscore/dot,
/// starting with an alphanumeric character.
/// Proxy to the local handoff control socket. Used by the HTTP API
/// `POST /admin/handoff` endpoint to forward orchestrator-driven
/// handoff requests (Ansible, box-manager, etc.) through the same
/// pipeline the `glidefs handoff` CLI uses.
pub(crate) async fn trigger_handoff_via_ctl(
    socket_path: &std::path::Path,
    dry_run: bool,
) -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::UnixStream::connect(socket_path)
        .await
        .map_err(|e| anyhow::anyhow!("connecting to handoff control socket: {e}"))?;
    let req_byte = if dry_run {
        crate::handoff::protocol::ctl_wire::REQUEST_HANDOFF_DRY_RUN
    } else {
        crate::handoff::protocol::ctl_wire::REQUEST_HANDOFF
    };
    stream.write_all(&[req_byte]).await?;
    stream.flush().await?;
    let mut response = [0u8; 1];
    if stream.read(&mut response).await? == 0 {
        anyhow::bail!("handoff control socket closed without response");
    }
    match response[0] {
        crate::handoff::protocol::ctl_wire::RESPONSE_ACCEPTED => Ok(()),
        crate::handoff::protocol::ctl_wire::RESPONSE_BUSY => {
            anyhow::bail!("handoff already in progress")
        }
        crate::handoff::protocol::ctl_wire::RESPONSE_UNSUPPORTED => {
            anyhow::bail!("daemon does not support handoff over control socket")
        }
        other => anyhow::bail!("unexpected response byte: 0x{:02x}", other),
    }
}

fn is_valid_export_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 128 {
        return false;
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false; // unreachable: checked is_empty above
    };
    first.is_ascii_alphanumeric()
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
}

/// Public test wrapper for `handle_request`.
#[cfg(feature = "test-utils")]
#[allow(dead_code)]
pub async fn handle_request_for_test<B>(
    router: Arc<ExportRouter>,
    req: Request<B>,
) -> Result<Response<BoxBody>, Infallible>
where
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: std::fmt::Display,
{
    handle_request(router, req).await
}

/// Create, fork, re-attach, or resize a volume — the body of
/// `PUT /api/exports/{name}`. Inputs are fully logical: `req` carries no
/// physical coordinates and `from` is the parsed logical source ref. This
/// function owns the create/fork/re-attach/resize decision and feeds the
/// existing physical machinery (`create_export`) the coordinates it resolved.
async fn create_or_attach_volume(
    router: &Arc<ExportRouter>,
    name: &str,
    req: &CreateVolumeRequest,
    from: &FromRef,
    intent: Intent,
    req_pool: Option<String>,
    req_inc: Option<u128>,
    who: crate::head::Holder,
) -> Response<BoxBody> {
    if let Some(q) = req.ublk_queues
        && !glidefs_kernels::ublk_admit_kernel::queues_request_ok(q)
    {
        return error_response(
            StatusCode::BAD_REQUEST,
            &format!(
                "ublk_queues_invalid: ublk_queues must be from 1 to {}, got {q}",
                glidefs_kernels::ublk_admit_kernel::MAX_DEVICE_QUEUES
            ),
        );
    }
    // Hold the export set steady against a handoff: the predecessor fences it
    // from HELLO on, so an export is either in the snapshot the successor
    // takes over or created after the successor serves. Held across create,
    // persist and device registration.
    let _set = router.export_set_changing().await;

    // Single-attach fencing token: high half = orchestrator placement
    // generation, low half = node-lease claim revision. 0/0 is Grant only
    // against an unfenced volume; a lease-only token still
    // participates.
    let my_gen = req.generation.unwrap_or(0);
    let my_lease = req.lease_revision.unwrap_or(0);

    // Already attached on this node → resize-or-noop (idempotent create). The record the caller names, if it names one, is the export's.
    let looked_up = router.get_export_info(name).await;
    router.after_map_lookup().await; // test seam: a no-op unless a test holds it here
    if let Some(export) = looked_up {
        if req_pool.as_deref().is_some_and(|p| p != export.pool)
            || req_inc.is_some_and(|i| i != export.inc)
        {
            return record_error(name, RouterError::StaleRecord(name.to_string()));
        }
        // A create of this name is between its recheck and the acknowledgement of its head's `Live` PUT: its export is in the map but must not be
        // handed to a retry (a device, a 200) until the create answers. The map is read FIRST and the hold second: the create inserts the hold
        // before the export becomes visible and drops it after the `Live` ack, so an export seen here with no hold has an acknowledged head.
        if router.is_going_live(name) {
            return going_live_response(name);
        }
        // Re-PUT of an already-attached export: re-run the fence. A strictly
        // higher composite token (the same instance re-placed cross-node OR
        // re-forked same-node) seizes and is honored; a stale token is rejected.
        match router
            .enforce_attach_fence(name, my_gen, my_lease, Some(who))
            .await
        {
            Ok(crate::block::fence::Fence::Grant) => {}
            Ok(crate::block::fence::Fence::Reject) => {
                return error_response(
                    StatusCode::CONFLICT,
                    &format!(
                        "attach rejected: volume '{name}' is owned by a newer token \
                         than (generation={my_gen}, lease_revision={my_lease}) (fenced)"
                    ),
                );
            }
            Err(e) => {
                return error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("attach fence failed for '{name}': {e}"),
                );
            }
        }
        let current_size_gb = export.size as f64 / 1_073_741_824.0;
        if req.size_gb > current_size_gb {
            return match router.resize_export(name, req.size_gb).await {
                Ok(()) => {
                    let transport = export.transport.as_str();
                    #[cfg(target_os = "linux")]
                    if let Err(e) = router.register_device(name, transport).await {
                        warn!(export = %name, error = %e, "device re-registration after resize failed");
                        if transport == "ublk" {
                            return device_error_response(name, &e);
                        }
                    }
                    let _ = transport;
                    match router.get_export_info(name).await {
                        Some(info) => {
                            json_response(StatusCode::OK, &ExportInfoResponse::from(info))
                        }
                        None => error_response(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Export resized but not found in map",
                        ),
                    }
                }
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            };
        }
        // A ublk export attached here with no block device is unusable: a create that was cut off after
        // `create_export` but before `register_device` (the process was killed mid-request) left it
        // so. Register the device now, so the caller's idempotent re-PUT is the heal; a failure is the
        // create path's own answer (507 `ublk_capacity` or a 500 naming the device), never a 200 with
        // `device` null. An NBD export is also served over TCP, so a missing /dev/nbdN is not a failure.
        #[cfg(target_os = "linux")]
        if export.device.is_none() && export.transport == "ublk" {
            if let Err(e) = router.register_device(name, "ublk").await {
                return device_error_response(name, &e);
            }
            return match router.get_export_info(name).await {
                Some(info) => json_response(StatusCode::OK, &ExportInfoResponse::from(info)),
                None => error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Export device registered but export not found in map",
                ),
            };
        }
        return json_response(StatusCode::OK, &ExportInfoResponse::from(export));
    }

    // Not attached here. Resolve the durable, name-keyed index (export.json):
    // if this volume already exists in S3 (created on another node, or before
    // this node booted), recover its pool and ATTACH the real data — never
    // create a fresh empty volume at the wrong pool. Resolve-by-name.
    // The source is read in the same round trip (its answer is used only when the name is not already defined): the two reads are
    // independent, and a create or fork pays for the slower one, not both.
    #[cfg(not(feature = "mut_serial_resolve"))]
    let (resolved, source) =
        futures::future::join(router.resolve_export(name), router.resolve_source(from)).await;
    #[cfg(feature = "mut_serial_resolve")]
    let (resolved, source) = {
        let resolved = router.resolve_export(name).await;
        (resolved, router.resolve_source(from).await)
    };
    let resolved = match resolved {
        Ok(r) => r,
        Err(e) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("failed to resolve export '{}': {}", name, e),
            );
        }
    };

    // An attach never creates (T4.5): its pool is the caller's (or its source's), the head there must exist and be the caller's incarnation,
    // and the definition must agree with the pool. Absent is `lineage_lost`; a stale record is 409.
    if intent == Intent::Attach {
        let pool = match req_pool
            .clone()
            .or_else(|| source.as_ref().ok().and_then(|s| s.pool.clone()))
        {
            Some(p) => p,
            None => {
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "missing_pool: an attach names the pool of the volume's record",
                );
            }
        };
        match router.admit_record(name, &pool, req_inc).await {
            Ok(()) => {}
            Err(RouterError::ExportNotFound(_)) => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    &format!("lineage_lost: no head of '{name}' in pool '{pool}'"),
                );
            }
            Err(e) => return record_error(name, e),
        }
        match &resolved {
            Some(def) if def.s3_prefix() == pool => {}
            Some(_) => return record_error(name, RouterError::StaleRecord(name.to_string())),
            None => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    &format!("lineage_lost: no definition of '{name}'"),
                );
            }
        }
    }
    // A create's pool is its source's; naming another is refused, never silently overridden (T4.2).
    if intent == Intent::Create
        && let (Some(want), Ok(src)) = (&req_pool, &source)
        && let Some(have) = &src.pool
        && want != have
    {
        return error_response(
            StatusCode::BAD_REQUEST,
            &format!("pool_mismatch: the source of '{name}' lives in pool '{have}', not '{want}'"),
        );
    }
    if intent == Intent::Create
        && let (Some(want), Some(def)) = (&req_pool, &resolved)
        && def.s3_prefix() != want
    {
        return error_response(
            StatusCode::CONFLICT,
            &format!(
                "name_exists: '{name}' exists in pool '{}', not '{want}'",
                def.s3_prefix()
            ),
        );
    }

    // The definition was read as absent: a new volume's definition is written create-only, with no second read of the key.
    let defined = resolved.is_some();
    let (config, fork_manifest, fork_seq) = if let Some(existing) = resolved {
        // RE-ATTACH: adopt the persisted pool + on-disk geometry (these MUST
        // match the stored data); honor runtime prefs; never re-fork, never
        // shrink. `from` is ignored — the volume already exists.
        let config = ExportConfig {
            name: name.to_string(),
            size_gb: req.size_gb.max(existing.size_gb),
            s3_prefix: existing.s3_prefix.clone(),
            block_size: req.block_size.or(existing.block_size),
            flush_threshold: req.flush_threshold.or(existing.flush_threshold),
            flush_mode: req.flush_mode.clone().or(existing.flush_mode.clone()),
            transport: req.transport.clone().or(existing.transport.clone()),
            compaction_cooldown: req.compaction_cooldown.or(existing.compaction_cooldown),
            source: existing.source.clone(),
            kind: ExportKind::on_reattach(existing.kind, req.kind),
            ublk_queues: req.ublk_queues.or(existing.ublk_queues),
        };
        info!(
            export = %name,
            s3_prefix = %config.s3_prefix(),
            "re-attaching volume from persisted index"
        );
        (config, None, None)
    } else {
        // CREATE or FORK: resolve the logical source to physical coordinates.
        // The source's pool becomes the new volume's pool so CoW pack sharing
        // works; blank volumes get their own pool (= their name).
        let src = match source {
            Ok(s) => s,
            Err(RouterError::SourceNotFound(s)) => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    &format!("{SOURCE_NOT_FOUND_PREFIX} {s}"),
                );
            }
            Err(e @ RouterError::BaseNotByImage(_)) => {
                return error_response(StatusCode::BAD_REQUEST, &e.to_string());
            }
            Err(e @ RouterError::InvalidFromRef(_)) => {
                return error_response(StatusCode::BAD_REQUEST, &e.to_string());
            }
            Err(e) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
        };
        // D29: a restore in place (a snapshot of this very volume as its own source) is refused. The collector's soundness (Theorem H)
        // covers a copy into a NEW manifest name; no production state reaches this, and a refusal is cheaper than a proof for it.
        if src.snapshot_sequence.is_some() && src.manifest_name.as_deref() == Some(name) {
            return error_response(
                StatusCode::CONFLICT,
                &format!(
                    "restore in place is not supported: {name} cannot be restored from its own snapshot"
                ),
            );
        }
        let config = ExportConfig {
            name: name.to_string(),
            size_gb: req.size_gb,
            s3_prefix: src.pool.or(req_pool),
            block_size: req.block_size,
            flush_threshold: req.flush_threshold,
            flush_mode: req.flush_mode.clone(),
            transport: req.transport.clone(),
            compaction_cooldown: req.compaction_cooldown,
            source: from.as_source(),
            kind: req.kind,
            ublk_queues: req.ublk_queues,
        };
        (config, src.manifest_name, src.snapshot_sequence)
    };

    let transport = config.transport.as_deref().unwrap_or("nbd").to_string();
    let is_fork = fork_manifest.is_some();

    let t_handler = Instant::now();
    let t_create = Instant::now();
    // A new volume's attempt is in memory (`begin_unsaved`): its nonce rides on the manifests it writes, and its unwind deletes only those.
    let mut attempt = if defined {
        None
    } else {
        let pool = config.s3_prefix.clone().unwrap_or_else(|| name.to_string());
        Some(router.begin_unsaved(name, &pool, my_gen, my_lease))
    };
    let create_result = router
        .create_export_deferred(
            config.clone(),
            req.readonly,
            fork_manifest.as_deref(),
            fork_seq,
            attempt.as_ref(),
            Some(who),
        )
        .await;
    let create_ms = t_create.elapsed().as_millis() as u64;

    match create_result {
        Ok(pending) => {
            // The create found the export already in the map (another create of the name): the same rule as the re-PUT above, hold read after the map.
            if pending.is_none() && router.is_going_live(name) {
                return going_live_response(name);
            }
            // From here the export is in the map without its definition or its device: if the client goes away (this future is dropped)
            // before the attach is whole, the guard asks `attach_kernel::attach_fate` and unwinds it.
            let needs_device = cfg!(target_os = "linux") && transport == "ublk";
            if let Some(a) = &attempt {
                router.stamp_writer(name, a);
            }
            // A fork's head is still `Creating`: its `Live` PUT runs beside the io below, and nothing answers success until it is acknowledged.
            let (head_create_ms, recheck_ms) = pending
                .as_ref()
                .map_or((0, 0), |p| (p.head_create_ms, p.recheck_ms));
            let live_handle = pending.as_ref().map(PendingLive::handle);
            let mut attach = AttachGuard::new(
                router,
                name,
                &transport,
                needs_device,
                attempt.take(),
                pending,
            );
            // Attach-time fence + seize, BEFORE persisting the index, registering
            // the device, or serving any I/O. A rejected attach has uploaded zero
            // data packs, so there is nothing to orphan — this is what prevents
            // the at-sync orphaned-packs data loss. (0,0) is Grant only
            // against an unfenced volume.
            match router
                .enforce_attach_fence(name, my_gen, my_lease, Some(who))
                .await
            {
                Ok(crate::block::fence::Fence::Grant) => {}
                Ok(crate::block::fence::Fence::Reject) => {
                    attach.finish();
                    unwind_unsaved(router, name, &transport, attach.attempt.as_ref(), false).await;
                    return error_response(
                        StatusCode::CONFLICT,
                        &format!(
                            "attach rejected: volume '{name}' is owned by a newer token \
                             than (generation={my_gen}, lease_revision={my_lease}) (fenced)"
                        ),
                    );
                }
                Err(e) => {
                    attach.finish();
                    unwind_unsaved(router, name, &transport, attach.attempt.as_ref(), false).await;
                    return error_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &format!("attach fence failed for '{name}': {e}"),
                    );
                }
            }

            // export.json records the size the export really has: a fork is at least as large as its
            // base whatever size_gb asked for, and recovery reopens the cache at the recorded size.
            let mut effective = config.clone();
            if let Some(h) = router.get_handler(name).await {
                effective.size_gb = h.device_size() as f64 / 1_073_741_824.0;
            }

            // Persist the index entry and register the device concurrently.
            // save_export MUST succeed; register_device must succeed for a transport that exists only as its device.
            let t_io = Instant::now();
            // A registration still running when the client goes away is not cancelled with this future (the device is made by blocking
            // work): `registering` tells the guard's drop, which never counts it as a device (`attach_kernel::drop_fate`).
            #[cfg(target_os = "linux")]
            {
                attach.registering = true;
            }
            let saved_seen = Arc::clone(&attach.saved_seen);
            let save = async {
                let r = save_definition(router, &effective, defined).await;
                if r.is_ok() {
                    saved_seen.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                r
            };
            let t_live = Instant::now();
            let live = async {
                match &live_handle {
                    Some(h) => {
                        let r = h.live().await;
                        (r, t_live.elapsed().as_millis() as u64)
                    }
                    None => (Ok(()), 0),
                }
            };
            #[cfg(target_os = "linux")]
            let (save_result, register_result, (live_result, live_ms)) =
                tokio::join!(save, router.register_device(name, &transport), live,);
            #[cfg(target_os = "linux")]
            {
                attach.registering = false;
            }
            #[cfg(not(target_os = "linux"))]
            let (save_result, (live_result, live_ms)) = tokio::join!(save, live);
            attach.saved = save_result.is_ok();
            // The head is `Live` (acknowledged), or the create needed no `Live`: the only state `attach_fate` keeps.
            attach.live = live_result.is_ok();
            if let Err(e) = &live_result {
                router.count_create_live_failure();
                error!(export = %name, error = %e, "the head's Creating -> Live PUT failed beside the attach's io: unwinding the create");
            }
            #[cfg(target_os = "linux")]
            {
                attach.registered = register_result.is_ok();
            }
            #[cfg(not(target_os = "linux"))]
            {
                attach.registered = true;
            }

            // The kernel decides whether the export stays. Without its definition, a retry would hit create_export's idempotency check
            // and never re-attempt the S3 write; a ublk export without its device is unusable and a retry would hit the same check:
            // tear it down and say why, never answer 201 with no device. An NBD export is also served over TCP, so a missing /dev/nbdN
            // is not a failure.
            if attach_kernel::attach_fate(
                needs_device,
                attach.registered,
                attach.saved,
                attach.live,
            ) == attach_kernel::Fate::Unwind
            {
                attach.finish();
                unwind_unsaved(
                    router,
                    name,
                    &transport,
                    attach.attempt.as_ref(),
                    !attach.live && attach.saved,
                )
                .await;
                if let Err(e) = live_result {
                    return error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        &format!(
                            "Export head not made live ({e}); in-memory state cleaned up, retry the request"
                        ),
                    );
                }
                if let Err(e) = save_result {
                    return error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        &format!(
                            "Export definition not persisted to S3 ({e}); \
                             in-memory state cleaned up, retry the request"
                        ),
                    );
                }
                #[cfg(target_os = "linux")]
                if let Err(e) = register_result {
                    return device_error_response(name, &e);
                }
                return error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!(
                        "attach of '{name}' did not complete; in-memory state cleaned up, retry the request"
                    ),
                );
            }
            #[cfg(target_os = "linux")]
            if let Err(e) = register_result {
                warn!(export = %name, error = %e, "device registration failed");
            }
            attach.finish();
            let _ = transport;

            tracing::info!(
                target: "glidefs.timing",
                export = %name,
                fork = is_fork,
                create_export_ms = create_ms,
                head_create_ms,
                recheck_ms,
                live_ms,
                io_ms = t_io.elapsed().as_millis() as u64,
                total_ms = t_handler.elapsed().as_millis() as u64,
                "PUT /api/exports timing"
            );

            match router.get_export_info(name).await {
                Some(info) => json_response(StatusCode::CREATED, &ExportInfoResponse::from(info)),
                None => error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Export created but not found in map",
                ),
            }
        }
        // 410 Gone: the volume exists in the index but its lineage (fork
        // manifest) is lost. Retrying cannot help -- the caller must re-fork.
        Err(e @ RouterError::LineageLost { .. }) => {
            error_response(StatusCode::GONE, &format!("lineage_lost: {e}"))
        }
        // 409: restore in place is refused (D29); the caller forks the snapshot to a new name.
        Err(e @ RouterError::RestoreInPlace(_)) => {
            error_response(StatusCode::CONFLICT, &e.to_string())
        }
        // 503: the fork's source volume has a head its create has not made Live; the retry reads it once acknowledged.
        Err(e @ RouterError::SourceNotLive(_)) => {
            error_response(StatusCode::SERVICE_UNAVAILABLE, &e.to_string())
        }
        // 404: the volume's manifest is not in the store. Typed, so a client never reads the text of a 500.
        Err(e @ RouterError::ManifestMissing(_)) => error_response(
            StatusCode::NOT_FOUND,
            &format!("{MANIFEST_MISSING_PREFIX} {e}"),
        ),
        Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

/// The volume name a route carries, in the one segment position that carries it (the routes of `handle_request`): `exports/{name}[/..]`,
/// `resolve/{name}`, `images/{name}`, `manifests/{prefix}/{name}`, `manifests/{prefix}/bases/{name}`, `bless|profile/{prefix}/{name}`. A pool
/// prefix, a snapshot sequence or an owner is not a volume name.
fn volume_name_of<'a>(parts: &[&'a str]) -> Option<&'a str> {
    match parts {
        ["api", "exports", name, ..] | ["api", "images", name] => Some(name),
        ["api", "manifests", _, "bases", name] | ["api", "manifests", _, name] => Some(name),
        ["api", "bless" | "profile", _, name] => Some(name),
        _ => None,
    }
}

/// A create of `name` has not yet acknowledged its head's `Live` PUT: every other request for the name is told to retry.
fn going_live_response(name: &str) -> Response<BoxBody> {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        &format!("create of '{name}' is still completing its head; retry the request"),
    )
}

/// Write a volume's definition: create-only when the request read it as absent (`defined` false), else the read-and-compare save.
async fn save_definition(
    router: &ExportRouter,
    config: &ExportConfig,
    defined: bool,
) -> Result<(), RouterError> {
    if defined {
        router.save_export(config).await
    } else {
        router.save_new_export(config).await
    }
}

/// Unwind a failed attach (`unwind_failed_create`): a volume this create made (no definition before it: `defined` false) also loses the store
/// state the create wrote, decided by `attach_kernel::unwind_purge`; a re-attach of a defined volume only leaves the map. A failed purge is
/// counted and its durable intent stays for the sweep.
/// `saved_here`: the attach's head never went `Live` and it saved the definition itself (see `unwind_failed_create_with`); else false.
async fn unwind_unsaved(
    router: &ExportRouter,
    name: &str,
    transport: &str,
    attempt: Option<&UnsavedAttempt>,
    saved_here: bool,
) {
    if let Err(e) = router
        .unwind_failed_create_with(name, transport, attempt, saved_here)
        .await
    {
        error!(export = %name, error = %e, "unwind of a failed create left its store state to the sweep");
    }
}

/// The attach of a volume between `create_export` and the end of `create_or_attach_volume`. If the future is dropped before
/// [`Self::finish`] (the client went away, the request was cancelled), the drop asks `attach_kernel::attach_fate` with what the attach had
/// done and, when it says `Unwind`, tears the export down in the background (`cleanup_failed_create`), so no export is left without its
/// block device. The idempotent re-PUT then creates it afresh.
struct AttachGuard {
    router: Arc<ExportRouter>,
    name: String,
    transport: String,
    needs_device: bool,
    /// The attempt, when the volume was new (no definition before this create): its unwind deletes what the create wrote, and its intent is
    /// already durable, so a drop whose spawned unwind never runs leaves an intent the sweep decides.
    attempt: Option<UnsavedAttempt>,
    registered: bool,
    saved: bool,
    /// The head is `Live` (acknowledged), or its create left none pending. False while a fork's `Live` PUT is unacknowledged.
    live: bool,
    /// The definition's save completed (set by the save arm itself, so a cancelled join still tells): the drop's unwind owns what it wrote.
    saved_seen: Arc<std::sync::atomic::AtomicBool>,
    /// The fork head's pending `Live` (and its hold on the name): kept until the attach ends, and handed to the spawned unwind of a dropped one.
    pending: Option<PendingLive>,
    /// `register_device` is in flight (set before the join, cleared after it): true at a drop means the registration was cut off.
    registering: bool,
    finished: bool,
}

impl AttachGuard {
    fn new(
        router: &Arc<ExportRouter>,
        name: &str,
        transport: &str,
        needs_device: bool,
        attempt: Option<UnsavedAttempt>,
        pending: Option<PendingLive>,
    ) -> Self {
        Self {
            router: Arc::clone(router),
            name: name.to_string(),
            transport: transport.to_string(),
            needs_device,
            attempt,
            registered: false,
            saved: false,
            live: pending.is_none(),
            saved_seen: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            pending,
            registering: false,
            finished: false,
        }
    }

    /// The attach ended on its own path (success, or it has unwound the export itself): nothing for the drop to do.
    fn finish(&mut self) {
        self.finished = true;
    }
}

impl Drop for AttachGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if attach_kernel::drop_fate(
            self.needs_device,
            self.registered,
            self.saved,
            self.live,
            self.registering,
        ) == attach_kernel::Fate::Keep
        {
            return;
        }
        warn!(export = %self.name, "attach interrupted before it was whole; tearing the export down");
        let router = Arc::clone(&self.router);
        let (name, transport, attempt) = (
            std::mem::take(&mut self.name),
            std::mem::take(&mut self.transport),
            self.attempt.take(),
        );
        let pending = self.pending.take();
        // The head never went `Live` and the definition's save had completed: the unwind owns the definition (`unwind_failed_create_with`), counted
        // with the live failures. A save still in flight when the join was cut off is not known to have landed: it stays for the retry, which
        // completes the same head by its definition.
        let unlive = !self.live && pending.is_some();
        let saved_here = unlive && self.saved_seen.load(std::sync::atomic::Ordering::SeqCst);
        if unlive {
            router.count_create_live_failure();
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // The attempt moves into the task: it stays live (the sweep leaves its intent) until the unwind has run. So does the head's hold on the
            // name: a re-PUT is not handed an export whose head is still `Creating` until the unwind has removed it.
            handle.spawn(async move {
                unwind_unsaved(&router, &name, &transport, attempt.as_ref(), saved_here).await;
                drop(pending);
            });
        } else {
            // No runtime on this thread. The guard lives in the create's spawned task (`handle_request`), so this is reached only when the task is
            // dropped off a runtime thread, i.e. while a runtime is being torn down (the process is exiting). Unwind it anyway, synchronously, on a
            // private runtime: the export leaves the map, its device goes, the head and the definition are purged, and only then is the name
            // released, so the same code is right if a server is still serving.
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => {
                    rt.block_on(unwind_unsaved(
                        &router,
                        &name,
                        &transport,
                        attempt.as_ref(),
                        saved_here,
                    ));
                    drop(pending);
                }
                Err(e) => {
                    // Nothing can unwind it: owed whole to the sweep, counted (a registered device is left too), and the name stays held for the
                    // life of the process, never released into a re-PUT that would be handed an export whose head is `Creating`.
                    router.count_skipped_unwind(&name, attempt.as_ref());
                    if self.registered {
                        router.count_device_left(&name);
                    }
                    if let Some(p) = pending {
                        std::mem::forget(p);
                    }
                    error!(export = %name, error = %e, "attach interrupted with no runtime and none could be built: its intent is left to the sweep, the name stays held");
                }
            }
        }
    }
}

/// Handle API requests.
async fn handle_request<B>(
    router: Arc<ExportRouter>,
    req: Request<B>,
) -> Result<Response<BoxBody>, Infallible>
where
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: std::fmt::Display,
{
    let start = std::time::Instant::now();
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri.path().to_string();
    let path_parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();

    // Every request that names a held name, other than the create's own PUT (which orders its own check after the map read), is refused while
    // that name's create waits on its head's `Live` PUT: a DELETE (purge), drain, snapshot, tag, promote, a bless or profile or a manifest HEAD
    // must not read or act on a head still `Creating`. Only the segment that carries a volume name is read (`volume_name_of`): a pool
    // prefix, a snapshot sequence or an owner that equals a held name is not that volume. instd's cleanup DELETE of a held name gets this 503
    // only while the create is in flight; the hold is released when the create ends (acknowledged or unwound).
    let is_create_put =
        method == Method::PUT && matches!(path_parts.as_slice(), ["api", "exports", _]);
    if !is_create_put
        && let Some(held) = volume_name_of(&path_parts)
        && router.is_going_live(held)
    {
        return Ok(going_live_response(held));
    }

    // Every name-addressed route takes the caller's `{pool, inc}` (T4.12) and refuses a stale one (T4.13): one gate, before any handler. The
    // PUT is the exception: its intent decides what the record must be (`create_or_attach_volume`). A purge also runs for a head that is
    // absent (an earlier purge finished) or `Purging` (it resumes): only a stale record is refused there.
    let mut record: Option<(String, u128)> = None;
    if let ["api", "exports", name, rest @ ..] = path_parts.as_slice()
        && !(method == Method::PUT && rest.is_empty())
        && !cfg!(feature = "mut_gate_skips_pool")
    {
        let (pool, inc) = match record_query(&uri).record() {
            Ok(r) => r,
            Err(resp) => return Ok(resp),
        };
        // A purge on the caller's read (`expect_ver`) takes ONE GET of the head, its own: the gate reads none for a name not attached here.
        let conditional = method == Method::DELETE
            && rest.is_empty()
            && record_query(&uri).expect_ver.is_some()
            && !router.is_attached(name);
        match if conditional {
            Ok(())
        } else {
            router.admit_record(name, &pool, Some(inc)).await
        } {
            Ok(()) => {}
            Err(RouterError::ExportNotFound(_) | RouterError::PurgeRunning(_))
                if method == Method::DELETE && rest.is_empty() => {}
            Err(e) => return Ok(record_error(name, e)),
        }
        record = Some((pool, inc));
    }

    let response = match (method.clone(), path_parts.as_slice()) {
        // GET /api/exports - List all exports
        (Method::GET, ["api", "exports"]) => {
            let exports = router.list_exports().await;
            let responses: Vec<_> = exports.into_iter().map(ExportInfoResponse::from).collect();
            json_response(StatusCode::OK, &ListExportsResponse { exports: responses })
        }

        // PUT /api/exports/{name} - Create or resize export (idempotent)
        //
        // The "smart" endpoint for orchestrators:
        // - Export doesn't exist → create with specified size
        // - Export exists, requested size larger → grow it
        // - Export exists, requested size same/smaller → no-op (success)
        (Method::PUT, ["api", "exports", name]) => {
            if !is_valid_export_name(name) {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    &format!(
                        "Invalid export name '{}': must be 1-128 chars, alphanumeric/hyphen/underscore/dot, starting with alphanumeric",
                        name
                    ),
                ));
            }

            // The intent and the caller's record (T4.12): a create names no incarnation yet; an attach names the volume's own.
            let rq = record_query(&uri);
            let intent = match rq.intent.as_deref() {
                Some("create") => Intent::Create,
                Some("attach") => Intent::Attach,
                Some(_) => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        "invalid_intent: intent is 'create' or 'attach'",
                    ));
                }
                None => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        "missing_intent: a PUT says whether it creates or attaches",
                    ));
                }
            };
            let who = match rq.holder() {
                Ok(w) => w,
                Err(resp) => return Ok(resp),
            };
            let req_pool = match rq.pool.is_some() {
                true => match rq.pool() {
                    Ok(p) => Some(p),
                    Err(resp) => return Ok(resp),
                },
                false => None,
            };
            let req_inc = match rq.inc.is_some() {
                true => match rq.inc() {
                    Ok(i) => Some(i),
                    Err(resp) => return Ok(resp),
                },
                false => None,
            };

            let body = match req.collect().await {
                Ok(b) => {
                    let bytes = b.to_bytes();
                    if bytes.len() > 65_536 {
                        return Ok(error_response(
                            StatusCode::BAD_REQUEST,
                            "Request body too large (max 64KB)",
                        ));
                    }
                    bytes
                }
                Err(e) => return Ok(error_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };

            let put_req: CreateVolumeRequest = match serde_json::from_slice(&body) {
                Ok(r) => r,
                Err(e) => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        &format!("Invalid JSON: {}", e),
                    ));
                }
            };

            if !put_req.size_gb.is_finite() || put_req.size_gb <= 0.0 || put_req.size_gb > 16384.0 {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    &format!(
                        "Invalid size_gb {}: must be between 0 and 16384",
                        put_req.size_gb
                    ),
                ));
            }

            if let Some(bs) = put_req.block_size
                && (!bs.is_power_of_two() || !(4096..=1_048_576).contains(&bs))
            {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    &format!(
                        "Invalid block_size {}: must be a power of 2 between 4096 and 1048576",
                        bs
                    ),
                ));
            }

            if let Some(ref fm) = put_req.flush_mode
                && fm != "auto"
                && fm != "manual"
            {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid flush_mode '{}': must be 'auto' or 'manual'", fm),
                ));
            }

            if let Some(ref t) = put_req.transport {
                match t.as_str() {
                    "nbd" => {}
                    "ublk" => {
                        if !ExportRouter::device_available("ublk") {
                            return Ok(error_response(
                                StatusCode::BAD_REQUEST,
                                "Transport 'ublk' is not available on this platform/build",
                            ));
                        }
                    }
                    _ => {
                        return Ok(error_response(
                            StatusCode::BAD_REQUEST,
                            &format!("Invalid transport '{}': must be 'nbd' or 'ublk'", t),
                        ));
                    }
                }
            }

            // Parse the logical source ref (`from`). GlideFS resolves it to a
            // pool + manifest internally — callers never supply physical coords.
            let from = match FromRef::parse(put_req.from.as_deref()) {
                Ok(f) => f,
                Err(e) => {
                    return Ok(error_response(StatusCode::BAD_REQUEST, &e.to_string()));
                }
            };

            // Run the create to completion even if the client goes away. hyper drops the handler
            // future when its connection closes, and a drop between `create_export` and
            // `register_device` leaves an export in the map with no block device. A spawned task is
            // not dropped with the request; the client that went away simply never reads the reply.
            // An attach names the volume it attaches: its pool and incarnation, unless a source names the pool (a re-attach on a node that
            // keeps no record). A blank source has no pool to give, so the record is required whole.
            if intent == Intent::Attach && matches!(from, FromRef::Blank) {
                if let Err(resp) = rq.record() {
                    return Ok(resp);
                }
            }
            let router = Arc::clone(&router);
            let name = name.to_string();
            match tokio::spawn(async move {
                create_or_attach_volume(
                    &router, &name, &put_req, &from, intent, req_pool, req_inc, who,
                )
                .await
            })
            .await
            {
                Ok(resp) => resp,
                Err(e) => error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("create task failed: {e}"),
                ),
            }
        }

        // GET /api/exports/{name} - Get export info
        (Method::GET, ["api", "exports", name]) => {
            match router.get_export_info(name).await {
                Some(export) => json_response(StatusCode::OK, &ExportInfoResponse::from(export)),
                // Boot withheld it (`boot_fate`): a typed error, never a 404 that reads as "gone".
                None => match router.withheld_answer(name) {
                    Some((glidefs_kernels::export_lifecycle::Fate::Withhold410, msg)) => {
                        error_response(StatusCode::GONE, &format!("lineage_lost: {msg}"))
                    }
                    Some((_, msg)) => error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        &format!("recovery_failed: {msg}"),
                    ),
                    None => match record.as_ref() {
                        // Not attached here: the head at the caller's pool answers (the gate admitted the record).
                        Some((pool, _)) => match router.stored_export_info(name, pool).await {
                            Ok(Some(info)) => {
                                json_response(StatusCode::OK, &ExportInfoResponse::from(info))
                            }
                            Ok(None) => error_response(
                                StatusCode::NOT_FOUND,
                                &format!("Export '{}' not found", name),
                            ),
                            Err(e) => {
                                error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string())
                            }
                        },
                        None => error_response(
                            StatusCode::NOT_FOUND,
                            &format!("Export '{}' not found", name),
                        ),
                    },
                },
            }
        }

        // GET /api/images/{name} - Resolve a logical image's physical location
        // from the durable image index. Lets any node locate an image (and thus
        // fork from it via `from: "image:<name>"`) by name alone.
        (Method::GET, ["api", "images", name]) => {
            if !is_valid_export_name(name) {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid name '{}'", name),
                ));
            }
            match router.load_image_entry(name).await {
                Ok(Some(entry)) => json_response(StatusCode::OK, &entry),
                Ok(None) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Image '{}' not found", name),
                ),
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // POST /api/exports/{name}/drain - Drain export to S3
        (Method::POST, ["api", "exports", name, "drain"]) => {
            match router.drain_export(name).await {
                Ok(()) => json_response(
                    StatusCode::OK,
                    &ApiResponse::success(format!("Export '{}' drained", name)),
                ),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}'", name),
                ),
                // A newer fence token owns the volume: this export has nothing
                // left to drain and must not write. Stable typed signal (body
                // prefix `superseded:`) for callers that release the export
                // without data movement; the volume's S3 state is untouched.
                Err(RouterError::Cache(e @ CacheError::Fenced { .. })) => error_response(
                    StatusCode::CONFLICT,
                    &format!(
                        "{SUPERSEDED_PREFIX} volume '{name}' is owned by a newer fence token ({e})"
                    ),
                ),
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // POST /api/exports/{name}/snapshot - Snapshot export to S3 manifest
        (Method::POST, ["api", "exports", name, "snapshot"]) => {
            // Parse optional body for tag
            let (tag, owner) = match req.into_body().collect().await {
                Ok(b) => {
                    let bytes = b.to_bytes();
                    if bytes.is_empty() {
                        (None, None)
                    } else {
                        match serde_json::from_slice::<SnapshotRequest>(&bytes) {
                            Ok(r) => (r.tag, r.owner),
                            Err(e) => {
                                return Ok(error_response(
                                    StatusCode::BAD_REQUEST,
                                    &format!("Invalid JSON: {}", e),
                                ));
                            }
                        }
                    }
                }
                Err(_) => (None, None),
            };
            match router
                .snapshot_export_owned(name, tag.as_deref(), owner.as_deref())
                .await
            {
                Ok(result) => json_response(StatusCode::OK, &result),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}'", name),
                ),
                Err(RouterError::Cache(e @ CacheError::OwnerClosed(_))) => {
                    error_response(StatusCode::CONFLICT, &e.to_string())
                }
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // POST /api/exports/{name}/snapshot-owners/{owner}/close - Close an owner tag: a later cut under it that cut nothing is refused
        // (409 `owner_closed:`), so after this returns the tag's listing only shrinks. Idempotent.
        (Method::POST, ["api", "exports", name, "snapshot-owners", owner, "close"]) => {
            match router.close_snapshot_owner(name, owner).await {
                Ok(()) => json_response(StatusCode::OK, &serde_json::json!({})),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}' or owner '{}'", name, owner),
                ),
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // POST /api/exports/{name}/tag - Tag export manifest under a name
        (Method::POST, ["api", "exports", name, "tag"]) => {
            let body = match req.into_body().collect().await {
                Ok(b) => b.to_bytes(),
                Err(e) => return Ok(error_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let tag_req: TagRequest = match serde_json::from_slice(&body) {
                Ok(r) => r,
                Err(e) => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        &format!("Invalid JSON: {}", e),
                    ));
                }
            };
            match router.tag_export(name, &tag_req.tag).await {
                Ok(()) => json_response(
                    StatusCode::OK,
                    &ApiResponse::success(format!("Tagged '{}' as '{}'", name, tag_req.tag)),
                ),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => {
                    error_response(StatusCode::BAD_REQUEST, "Invalid export or tag name")
                }
                Err(e @ RouterError::Fenced { .. }) => {
                    error_response(StatusCode::CONFLICT, &e.to_string())
                }
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // GET /api/exports/{name}/snapshots - List snapshot sequences
        (Method::GET, ["api", "exports", name, "snapshots"]) => {
            match router.list_export_snapshots(name).await {
                Ok(sequences) => json_response(StatusCode::OK, &sequences),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}'", name),
                ),
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // GET /api/exports/{name}/snapshot-owners/{owner} - The sequences cut under an owner tag. A distinct
        // route, not a query on the list: a daemon that predates it answers 404, never every sequence of the export.
        (Method::GET, ["api", "exports", name, "snapshot-owners", owner]) => {
            match router.list_export_snapshots_owned(name, Some(owner)).await {
                Ok(sequences) => json_response(StatusCode::OK, &sequences),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}' or owner '{}'", name, owner),
                ),
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // GET /api/exports/{name}/snapshots/{sequence} - A snapshot's stored bytes,
        // from its own manifest (no attached export needed). `stored_bytes` is
        // omitted when an exact figure cannot be given; never partial.
        (Method::GET, ["api", "exports", name, "snapshots", seq_str]) => {
            match seq_str.parse::<u64>() {
                Err(_) => error_response(
                    StatusCode::BAD_REQUEST,
                    "snapshot sequence must be a valid u64",
                ),
                Ok(sequence) => match router
                    .snapshot_stored_bytes(
                        name,
                        record.as_ref().map_or(name, |r| r.0.as_str()),
                        record.as_ref().map_or(0, |r| r.1),
                        sequence,
                    )
                    .await
                {
                    Ok(stored_bytes) => json_response(
                        StatusCode::OK,
                        &SnapshotInfoResponse {
                            name: name.to_string(),
                            sequence,
                            stored_bytes,
                        },
                    ),
                    Err(RouterError::ExportNotFound(_) | RouterError::SnapshotNotFound(..)) => {
                        error_response(
                            StatusCode::NOT_FOUND,
                            &format!("Snapshot {sequence} of '{name}' not found"),
                        )
                    }
                    Err(RouterError::InvalidExportName(_)) => error_response(
                        StatusCode::BAD_REQUEST,
                        &format!("Invalid export name '{}'", name),
                    ),
                    Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
                },
            }
        }

        // DELETE /api/exports/{name}/snapshots/{sequence} - Delete a snapshot
        (Method::DELETE, ["api", "exports", name, "snapshots", seq_str]) => {
            match seq_str.parse::<u64>() {
                Err(_) => error_response(
                    StatusCode::BAD_REQUEST,
                    "snapshot sequence must be a valid u64",
                ),
                Ok(sequence) => match router.delete_export_snapshot(name, sequence).await {
                    Ok(()) => json_response(
                        StatusCode::OK,
                        &ApiResponse::success(format!(
                            "Snapshot seq={} deleted for '{}'",
                            sequence, name
                        )),
                    ),
                    Err(RouterError::ExportNotFound(name)) => error_response(
                        StatusCode::NOT_FOUND,
                        &format!("Export '{}' not found", name),
                    ),
                    Err(RouterError::InvalidExportName(_)) => error_response(
                        StatusCode::BAD_REQUEST,
                        &format!("Invalid export name '{}'", name),
                    ),
                    Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
                },
            }
        }

        // POST /api/exports/{name}/promote - Promote readonly to read-write
        (Method::POST, ["api", "exports", name, "promote"]) => {
            let (generation, lease_revision) = request_token(&req);
            match router
                .promote_export(name, generation, lease_revision)
                .await
            {
                Ok(()) => json_response(
                    StatusCode::OK,
                    &ApiResponse::success(format!("Export '{}' promoted to read-write", name)),
                ),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}'", name),
                ),
                Err(e @ RouterError::Fenced { .. }) => {
                    error_response(StatusCode::CONFLICT, &e.to_string())
                }
                Err(e @ RouterError::HolderUnreadable { .. }) => {
                    error_response(StatusCode::SERVICE_UNAVAILABLE, &e.to_string())
                }
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // POST /api/exports/{name}/promote-base - Publish a snapshot's manifest
        // under bases/{base_name} (no data re-upload; forkable + profileable)
        (Method::POST, ["api", "exports", name, "promote-base"]) => {
            let body = match req.into_body().collect().await {
                Ok(b) => b.to_bytes(),
                Err(e) => return Ok(error_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let promote_req: PromoteBaseRequest = match serde_json::from_slice(&body) {
                Ok(r) => r,
                Err(e) => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        &format!("Invalid JSON: {}", e),
                    ));
                }
            };
            match router
                .promote_snapshot_to_base(
                    name,
                    promote_req.sequence,
                    &promote_req.base_name,
                    promote_req.request_id.as_deref(),
                )
                .await
            {
                Ok(promoted) => json_response(
                    StatusCode::OK,
                    &ApiResponse::success(if promoted {
                        format!(
                            "Promoted snapshot seq={} of '{}' to bases/{}",
                            promote_req.sequence, name, promote_req.base_name
                        )
                    } else {
                        format!("bases/{} already exists", promote_req.base_name)
                    }),
                ),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => {
                    error_response(StatusCode::BAD_REQUEST, "Invalid export or base name")
                }
                Err(RouterError::Manifest(m)) => error_response(StatusCode::NOT_FOUND, &m),
                Err(e @ RouterError::BaseConflict(_)) => {
                    error_response(StatusCode::CONFLICT, &e.to_string())
                }
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // GET /api/exports/{name}/metrics - Get I/O metrics
        (Method::GET, ["api", "exports", name, "metrics"]) => {
            match router.get_export_metrics(name).await {
                Some(metrics) => json_response(StatusCode::OK, &metrics),
                None => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
            }
        }

        // DELETE /api/exports/{name} - Remove export
        (Method::DELETE, ["api", "exports", name]) => {
            // Check for ?purge=true query param
            let purge = req
                .uri()
                .query()
                .map(|q| {
                    form_urlencoded::parse(q.as_bytes()).any(|(k, v)| k == "purge" && v == "true")
                })
                .unwrap_or(false);

            let _set = router.export_set_changing().await;
            let (generation, lease_revision) = request_token(&req);
            let pool = record.as_ref().map(|r| r.0.as_str()).unwrap_or(name);
            // `expect_ver`: a purge on the caller's earlier read of the head (instd's staging eviction). 409 `expect_mismatch:` leaves the head alone.
            let rq = record_query(&uri);
            let expect = match (rq.expect_ver.as_deref(), rq.expect_inc.as_deref()) {
                (None, None) => None,
                (Some(v), Some(i)) => match (v.parse::<u64>(), parse_inc(i)) {
                    (Ok(v), Some(i)) => Some((v, i)),
                    _ => {
                        return Ok(error_response(
                            StatusCode::BAD_REQUEST,
                            "invalid_expect: expect_ver is a number and expect_inc 32 lowercase hex digits",
                        ));
                    }
                },
                _ => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        "invalid_expect: expect_ver and expect_inc come together",
                    ));
                }
            };
            let removed = if purge {
                router
                    .purge_export_at(
                        name,
                        pool,
                        generation,
                        lease_revision,
                        expect,
                        record.as_ref().map(|r| r.1),
                    )
                    .await
            } else {
                router.detach_export(name).await
            };
            match removed {
                Ok(()) => json_response(
                    StatusCode::OK,
                    &ApiResponse::success(format!("Export '{}' removed", name)),
                ),
                Err(RouterError::ExportNotFound(name)) => error_response(
                    StatusCode::NOT_FOUND,
                    &format!("Export '{}' not found", name),
                ),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}'", name),
                ),
                Err(e @ RouterError::ExpectMismatch(_)) => {
                    error_response(StatusCode::CONFLICT, &e.to_string())
                }
                Err(e @ RouterError::Fenced { .. }) => {
                    error_response(StatusCode::CONFLICT, &e.to_string())
                }
                Err(e @ RouterError::HolderUnreadable { .. }) => {
                    error_response(StatusCode::SERVICE_UNAVAILABLE, &e.to_string())
                }
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // HEAD /api/manifests/{s3_prefix}/{name} - Check manifest existence
        (Method::HEAD, ["api", "manifests", s3_prefix, manifest_name]) => {
            // Reject path traversal
            if s3_prefix.contains("..") || manifest_name.contains("..") {
                return Ok(error_response(StatusCode::BAD_REQUEST, "Invalid path"));
            }
            match router.head_manifest(s3_prefix, manifest_name).await {
                Ok(true) => empty_response(StatusCode::OK),
                Ok(false) => empty_response(StatusCode::NOT_FOUND),
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // HEAD /api/manifests/{s3_prefix}/bases/{name} - Check base manifest existence
        (Method::HEAD, ["api", "manifests", s3_prefix, "bases", name]) => {
            if s3_prefix.contains("..") || name.contains("..") {
                return Ok(error_response(StatusCode::BAD_REQUEST, "Invalid path"));
            }
            let manifest_name = format!("bases/{}", name);
            match router.head_manifest(s3_prefix, &manifest_name).await {
                Ok(true) => empty_response(StatusCode::OK),
                Ok(false) => empty_response(StatusCode::NOT_FOUND),
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // POST /api/bless/{s3_prefix}/{name} - Start OCI image bless
        (Method::POST, ["api", "bless", s3_prefix, name]) => {
            if s3_prefix.contains("..") || name.contains("..") {
                return Ok(error_response(StatusCode::BAD_REQUEST, "Invalid path"));
            }
            if !is_valid_export_name(name) {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid name '{}'", name),
                ));
            }

            let body = match req.collect().await {
                Ok(b) => {
                    let bytes = b.to_bytes();
                    if bytes.len() > 65_536 {
                        return Ok(error_response(
                            StatusCode::BAD_REQUEST,
                            "Request body too large (max 64KB)",
                        ));
                    }
                    bytes
                }
                Err(e) => return Ok(error_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };

            let bless_req: BlessRequest = match serde_json::from_slice(&body) {
                Ok(r) => r,
                Err(e) => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        &format!("Invalid JSON: {}", e),
                    ));
                }
            };

            if bless_req.oci_image.is_empty() {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    "oci_image is required",
                ));
            }

            let credentials = match (bless_req.username, bless_req.password) {
                (Some(u), Some(p)) => oci_registry::Credentials::UsernamePassword {
                    username: u,
                    password: p,
                },
                _ => oci_registry::Credentials::Anonymous,
            };

            match router
                .bless_oci_image(
                    s3_prefix,
                    name,
                    &bless_req.oci_image,
                    credentials,
                    bless_req.insecure,
                )
                .await
            {
                Ok(status) => {
                    let code = if status.state == "complete" {
                        StatusCode::OK
                    } else {
                        StatusCode::ACCEPTED
                    };
                    json_response(code, &status)
                }
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // GET /api/bless/{s3_prefix}/{name} - Poll bless status
        (Method::GET, ["api", "bless", s3_prefix, name]) => {
            if s3_prefix.contains("..") || name.contains("..") {
                return Ok(error_response(StatusCode::BAD_REQUEST, "Invalid path"));
            }

            let key = format!("{s3_prefix}/{name}");
            if let Some(status) = router.get_bless_status(&key).await {
                json_response(StatusCode::OK, &status)
            } else {
                // No in-flight task — check S3 for completed manifest.
                let manifest_name = format!("bases/{}", name);
                match router.head_manifest(s3_prefix, &manifest_name).await {
                    Ok(true) => json_response(
                        StatusCode::OK,
                        &crate::block::router::BlessStatus {
                            state: "complete".to_string(),
                            oci_image: String::new(),
                        },
                    ),
                    Ok(false) => empty_response(StatusCode::NOT_FOUND),
                    Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
                }
            }
        }

        // POST /api/profile/{s3_prefix}/{name} - Start a boot-set profile of bases/{name}
        (Method::POST, ["api", "profile", s3_prefix, name]) => {
            if s3_prefix.contains("..") || name.contains("..") {
                return Ok(error_response(StatusCode::BAD_REQUEST, "Invalid path"));
            }
            if !is_valid_export_name(name) {
                return Ok(error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid name '{}'", name),
                ));
            }

            let body = match req.collect().await {
                Ok(b) => {
                    let bytes = b.to_bytes();
                    if bytes.len() > 65_536 {
                        return Ok(error_response(
                            StatusCode::BAD_REQUEST,
                            "Request body too large (max 64KB)",
                        ));
                    }
                    bytes
                }
                Err(e) => return Ok(error_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let profile_req: ProfileRequest = if body.is_empty() {
                serde_json::from_slice(b"{}").unwrap()
            } else {
                match serde_json::from_slice(&body) {
                    Ok(r) => r,
                    Err(e) => {
                        return Ok(error_response(
                            StatusCode::BAD_REQUEST,
                            &format!("Invalid JSON: {}", e),
                        ));
                    }
                }
            };

            let params = crate::block::router::ProfileParams {
                cmd: profile_req.cmd,
                seed_paths: profile_req.seed_paths,
                fs_type: profile_req.fs_type,
                runs: profile_req.runs,
                timeout_secs: profile_req.timeout_secs,
                force: profile_req.force,
                untrusted: profile_req.untrusted,
                max_blocks: profile_req.max_blocks,
            };
            match router.start_profile(s3_prefix, name, params).await {
                Ok(status) => json_response(StatusCode::ACCEPTED, &status),
                Err(RouterError::Profile(m)) => error_response(StatusCode::SERVICE_UNAVAILABLE, &m),
                Err(RouterError::InvalidExportName(_)) => {
                    error_response(StatusCode::BAD_REQUEST, &format!("Invalid name '{}'", name))
                }
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            }
        }

        // GET /api/profile/{s3_prefix}/{name} - Poll profile status.
        // running → in-flight; complete → .boot-set.meta exists; 404 → neither
        // (never profiled, or the last attempt failed).
        (Method::GET, ["api", "profile", s3_prefix, name]) => {
            if s3_prefix.contains("..") || name.contains("..") {
                return Ok(error_response(StatusCode::BAD_REQUEST, "Invalid path"));
            }

            let key = format!("{s3_prefix}/{name}");
            if let Some(status) = router.get_profile_status(&key).await {
                json_response(StatusCode::OK, &status)
            } else {
                match router.boot_set_meta_exists(s3_prefix, name).await {
                    Ok(true) => json_response(
                        StatusCode::OK,
                        &crate::block::router::ProfileStatus {
                            state: "complete".to_string(),
                        },
                    ),
                    Ok(false) => empty_response(StatusCode::NOT_FOUND),
                    Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
                }
            }
        }

        // Liveness check (process alive)
        (Method::GET, ["health"]) => {
            json_response(StatusCode::OK, &ApiResponse::success("healthy"))
        }

        // Readiness check (exports serving, cache writable)
        (Method::GET, ["health", "ready"]) => {
            let status = router.readiness_check().await;
            let code = if status.ready {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            json_response(code, &status)
        }

        // GET /api/stats - aggregate stats for host pressure monitoring
        (Method::GET, ["api", "stats"]) => {
            let stats = router.aggregate_stats().await;
            json_response(StatusCode::OK, &stats)
        }

        // POST /admin/handoff - trigger a graceful zero-downtime handoff
        // Optional query string: ?dry_run=true performs WARMING then aborts.
        // Same effect as `kill -HUP $(pidof glidefs)` or `glidefs handoff`.
        (Method::POST, ["admin", "handoff"]) => {
            let dry_run = uri
                .query()
                .map(|q| q.contains("dry_run=true") || q.contains("dry_run=1"))
                .unwrap_or(false);
            // Proxy to the control socket. The local serve_with_router
            // task listens on it and routes to the handoff dispatcher.
            let socket_path = std::path::PathBuf::from(crate::handoff::DEFAULT_HANDOFF_CTL_SOCKET);
            match crate::block::api::trigger_handoff_via_ctl(&socket_path, dry_run).await {
                Ok(()) => json_response(
                    StatusCode::ACCEPTED,
                    &ApiResponse::success(format!("handoff request accepted (dry_run={dry_run})")),
                ),
                Err(e) => error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("handoff trigger failed: {e}"),
                ),
            }
        }

        // GET /metrics - Prometheus metrics for all exports
        (Method::GET, ["metrics"]) => {
            let mut output = String::from(prometheus_header());
            for (name, snapshot) in router.all_export_metrics().await {
                output.push_str(&snapshot.to_prometheus(&name));
            }
            // Global scrubber metrics
            {
                use std::sync::atomic::Ordering;
                let sm = router.scrubber_metrics();
                let checked = sm.blocks_checked.load(Ordering::Relaxed);
                let evicted = sm.blocks_evicted.load(Ordering::Relaxed);
                // writeln! to String is infallible
                use std::fmt::Write;
                let _ = writeln!(
                    output,
                    "# HELP glidefs_scrubber_blocks_checked_total Blocks verified by background scrubber"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_scrubber_blocks_checked_total counter"
                );
                let _ = writeln!(output, "glidefs_scrubber_blocks_checked_total {checked}");
                let _ = writeln!(
                    output,
                    "# HELP glidefs_scrubber_blocks_evicted_total Corrupted blocks evicted by scrubber"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_scrubber_blocks_evicted_total counter"
                );
                let _ = writeln!(output, "glidefs_scrubber_blocks_evicted_total {evicted}");
            }
            {
                use std::fmt::Write;
                let (hit_304, hit_200) = router.base_cache().hits();
                let _ = writeln!(
                    output,
                    "# HELP glidefs_base_cache_bytes Bytes held by this node's base manifest and boot-set cache"
                );
                let _ = writeln!(output, "# TYPE glidefs_base_cache_bytes gauge");
                let _ = writeln!(
                    output,
                    "glidefs_base_cache_bytes {}",
                    router.base_cache().usage()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_base_cache_hits_total Revalidating reads of a base manifest or boot-set by the store's answer (304: served from the cache; 200: a body)"
                );
                let _ = writeln!(output, "# TYPE glidefs_base_cache_hits_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_base_cache_hits_total{{result=\"304\"}} {hit_304}"
                );
                let _ = writeln!(
                    output,
                    "glidefs_base_cache_hits_total{{result=\"200\"}} {hit_200}"
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_unsaved_unwind_failures_total Failed steps of a failed create's unwind: its manifest may remain in the store until the purge of the name (alert: increase over 15m > 0)"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_unsaved_unwind_failures_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_unsaved_unwind_failures_total {}",
                    router.unsaved_unwind_failures()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_cleanup_failures_total Failed-create unwinds that left a kernel device or an owed teardown behind (alert: increase over 15m > 0)"
                );
                let _ = writeln!(output, "# TYPE glidefs_cleanup_failures_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_cleanup_failures_total {}",
                    router.cleanup_failures()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_pressure_flush_timeouts_total Pressure flushes abandoned after their budget while the SSD was under pressure (alert: increase over 15m > 0)"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_pressure_flush_timeouts_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_pressure_flush_timeouts_total {}",
                    router.pressure_flush_timeouts()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_unlink_dir_sync_failures_total Directory fsyncs that failed after the flushing file was unlinked (every FLUSH retries it and fails until it succeeds)"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_unlink_dir_sync_failures_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_unlink_dir_sync_failures_total {}",
                    crate::block::write_cache::UNLINK_DIR_SYNC_FAILURES
                        .load(std::sync::atomic::Ordering::Relaxed)
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_profile_cgroup_failures_total Profiling cgroup limit writes, kills and removals that failed (a run without its limits, or with processes the kill did not reach)"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_profile_cgroup_failures_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_profile_cgroup_failures_total {}",
                    crate::oci::sandbox::cgroup::CGROUP_FAILURES
                        .load(std::sync::atomic::Ordering::Relaxed)
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_handoff_ctl_socket_failures_total Handoff control socket listeners that exited with an error (no handoff can be requested while it is down)"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_handoff_ctl_socket_failures_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_handoff_ctl_socket_failures_total {}",
                    crate::failloud::HANDOFF_CTL_FAILURES
                        .load(std::sync::atomic::Ordering::Relaxed)
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_bless_failures_total Background OCI blesses that failed (the next poll starts one again)"
                );
                let _ = writeln!(output, "# TYPE glidefs_bless_failures_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_bless_failures_total {}",
                    router.bless_failures()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_local_file_remove_failures_total Exports whose local cache, WAL or metadata file could not be removed by a failed-create unwind or a handoff forget: the file stays until the name is purged (alert: increase over 15m > 0)"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_local_file_remove_failures_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_local_file_remove_failures_total {}",
                    router.local_file_remove_failures()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_create_live_failures_total Creates unwound because the head's Creating -> Live PUT, run beside the attach's io, failed"
                );
                let _ = writeln!(output, "# TYPE glidefs_create_live_failures_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_create_live_failures_total {}",
                    router.unlive_creates()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_fork_rollback_failures_total Failed forks whose child manifest could not be removed or read: it may remain and pins its packs"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_fork_rollback_failures_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_fork_rollback_failures_total {}",
                    router.fork_rollback_failures()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_unindexed_bases_total Bases a refused promote left unindexed: unreachable by any fork, still a GC root"
                );
                let _ = writeln!(output, "# TYPE glidefs_unindexed_bases_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_unindexed_bases_total {}",
                    router.unindexed_bases()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_owed_cleanups Cleanups of failed creates and purges the store would not take after its retries: each is replayed until it lands (alert: > 0 for 15m)"
                );
                let _ = writeln!(output, "# TYPE glidefs_owed_cleanups gauge");
                let _ = writeln!(output, "glidefs_owed_cleanups {}", router.owed_cleanups());
                let _ = writeln!(
                    output,
                    "# HELP glidefs_owed_attempts_total Replays of owed cleanups attempted (a rate that stays up is a store that will not take the delete)"
                );
                let _ = writeln!(output, "# TYPE glidefs_owed_attempts_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_owed_attempts_total {}",
                    router.owed_attempts_total()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_conditional_delete_timeouts_total Conditional DELETE tries (head and index deletes) that got no answer within the request timeout"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_conditional_delete_timeouts_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_conditional_delete_timeouts_total {}",
                    crate::parse_object_store::conditional_delete_timeouts()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_owed_purge_failures_total Purges that failed and were booked owed, by error kind"
                );
                let _ = writeln!(output, "# TYPE glidefs_owed_purge_failures_total counter");
                for (kind, n) in router.owed_purge_failures() {
                    let _ = writeln!(
                        output,
                        "glidefs_owed_purge_failures_total{{kind=\"{kind}\"}} {n}"
                    );
                }
                let _ = writeln!(
                    output,
                    "# HELP glidefs_owed_oldest_age_seconds Age of the oldest owed cleanup, 0 when none (alert: > 3600)"
                );
                let _ = writeln!(output, "# TYPE glidefs_owed_oldest_age_seconds gauge");
                let _ = writeln!(
                    output,
                    "glidefs_owed_oldest_age_seconds {}",
                    router.owed_oldest_age_secs()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_owed_journal_failures_total Owed-cleanup journal writes or removals that failed: a restart would lose or replay the entry"
                );
                let _ = writeln!(output, "# TYPE glidefs_owed_journal_failures_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_owed_journal_failures_total {}",
                    router.owed_journal_failures()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_owed_fork_children Child manifests of failed forks whose delete is owed: each pins its packs until the name is created again"
                );
                let _ = writeln!(output, "# TYPE glidefs_owed_fork_children gauge");
                let _ = writeln!(
                    output,
                    "glidefs_owed_fork_children {}",
                    router.owed_fork_children()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_owed_markers Pending-publish markers of failed uploads whose delete the store has not confirmed: each pins its pack until a later publish deletes it"
                );
                let _ = writeln!(output, "# TYPE glidefs_owed_markers gauge");
                let _ = writeln!(
                    output,
                    "glidefs_owed_markers {}",
                    crate::block::content_store::owed_markers()
                );
            }
            // Effects that failed and left something behind (failloud): alert on any increase.
            crate::failloud::write_prometheus(&mut output);
            crate::metastore::write_prometheus(&mut output);
            crate::head::write_prometheus(&mut output);
            #[cfg(all(feature = "ublk", target_os = "linux"))]
            {
                use std::fmt::Write;
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_id_hint_taken_total Devices added at any id because the export's previous device id was taken by another device"
                );
                let _ = writeln!(output, "# TYPE glidefs_ublk_id_hint_taken_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_ublk_id_hint_taken_total {}",
                    crate::block::ublk::device::UBLK_ID_HINT_TAKEN
                        .load(std::sync::atomic::Ordering::Relaxed)
                );
            }
            {
                use std::fmt::Write;
                let (c412, c409) = crate::block::content_store::publish_delete_race();
                let _ = writeln!(
                    output,
                    "# HELP glidefs_manifest_publish_abandoned_total Manifest publishes abandoned because the key was deleted under them (a purge or a fork rollback), by the store's refusal"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_manifest_publish_abandoned_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_manifest_publish_abandoned_total{{cause=\"412\"}} {c412}"
                );
                let _ = writeln!(
                    output,
                    "glidefs_manifest_publish_abandoned_total{{cause=\"409\"}} {c409}"
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_manifest_publish_raced_total Manifest publishes that lost every rebase attempt; terminal, the dirty blocks stay on the SSD"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_manifest_publish_raced_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_manifest_publish_raced_total {}",
                    crate::block::content_store::manifest_raced()
                );
            }
            {
                use std::fmt::Write;
                let _ = writeln!(
                    output,
                    "# HELP glidefs_take_back_failed_total Deletes of an object whose PUT errored (so it may have landed) that failed too; the key stays owed and is retried"
                );
                let _ = writeln!(output, "# TYPE glidefs_take_back_failed_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_take_back_failed_total {}",
                    crate::block::content_store::take_backs_failed()
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_slot_lost_unreadable_total Writers fenced because the stored manifest of a slot-lost commit could not be read"
                );
                let _ = writeln!(output, "# TYPE glidefs_slot_lost_unreadable_total counter");
                let _ = writeln!(
                    output,
                    "glidefs_slot_lost_unreadable_total {}",
                    crate::block::content_store::slot_lost_unreadable()
                );
            }
            {
                use crate::block::pack::{
                    ABORT_ABANDONED, ABORT_ABORTED, ABORT_RETRIED, ABORT_SHUTDOWN_PENDING,
                    ABORT_UNSCHEDULED,
                };
                use std::fmt::Write;
                use std::sync::atomic::Ordering;
                let _ = writeln!(
                    output,
                    "# HELP glidefs_multipart_abort_total How multipart uploads that did not complete ended: aborted, retried (a failed abort attempt), abandoned (retries spent: parts stay billed until the bucket lifecycle rule runs), unscheduled (dropped with no runtime to abort on), shutdown_pending (a drop-spawned abort unfinished at shutdown)"
                );
                let _ = writeln!(output, "# TYPE glidefs_multipart_abort_total counter");
                for (result, c) in [
                    ("aborted", &ABORT_ABORTED),
                    ("retried", &ABORT_RETRIED),
                    ("abandoned", &ABORT_ABANDONED),
                    ("unscheduled", &ABORT_UNSCHEDULED),
                    ("shutdown_pending", &ABORT_SHUTDOWN_PENDING),
                ] {
                    let _ = writeln!(
                        output,
                        "glidefs_multipart_abort_total{{result=\"{result}\"}} {}",
                        c.load(Ordering::Relaxed)
                    );
                }
            }
            // S3 circuit breaker state (0=closed, 1=open, 2=half-open)
            {
                use crate::circuit_breaker::CircuitState;
                use std::fmt::Write;
                let cb_value = match router.s3_circuit_state() {
                    CircuitState::Closed { .. } => 0,
                    CircuitState::Open => 1,
                    CircuitState::HalfOpen { .. } => 2,
                };
                let _ = writeln!(
                    output,
                    "# HELP glidefs_s3_circuit_breaker_state S3 circuit breaker state (0=closed, 1=open, 2=half-open)"
                );
                let _ = writeln!(output, "# TYPE glidefs_s3_circuit_breaker_state gauge");
                let _ = writeln!(output, "glidefs_s3_circuit_breaker_state {cb_value}");
            }
            // (pack index metric removed — replaced by ChunkMetaCache)
            // SSD capacity
            {
                use std::fmt::Write;
                let utilization = router.ssd_utilization();
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ssd_utilization_ratio Fraction of local SSD capacity used"
                );
                let _ = writeln!(output, "# TYPE glidefs_ssd_utilization_ratio gauge");
                let _ = writeln!(output, "glidefs_ssd_utilization_ratio {utilization:.6}");
            }
            // ublk worker pool capacity — per-worker slot occupancy and
            // hosted queue counts. Lets ops see hot-spotting (one worker
            // approaching capacity while others idle) before an AddQueue
            // returns AtCapacity to a user-facing API call. Cheap (a few
            // relaxed atomic loads per worker, no message roundtrip).
            #[cfg(all(target_os = "linux", feature = "ublk"))]
            {
                use std::fmt::Write;
                let snap = router.ublk_worker_capacity().await;
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_worker_slots_used Currently-occupied executor task slots per ublk worker"
                );
                let _ = writeln!(output, "# TYPE glidefs_ublk_worker_slots_used gauge");
                for (idx, used, _cap, _hq) in &snap {
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_worker_slots_used{{worker=\"{idx}\"}} {used}"
                    );
                }
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_worker_slots_capacity Maximum executor task slots per ublk worker"
                );
                let _ = writeln!(output, "# TYPE glidefs_ublk_worker_slots_capacity gauge");
                for (idx, _used, cap, _hq) in &snap {
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_worker_slots_capacity{{worker=\"{idx}\"}} {cap}"
                    );
                }
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_worker_hosted_queues Number of ublk queues hosted on each worker"
                );
                let _ = writeln!(output, "# TYPE glidefs_ublk_worker_hosted_queues gauge");
                for (idx, _used, _cap, hq) in &snap {
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_worker_hosted_queues{{worker=\"{idx}\"}} {hq}"
                    );
                }

                // USER_COPY bounce pool diagnostics: total acquires, backpressure
                // waits (transient exhaustion — pool full, futures park, RSS stays
                // bounded), heap fallbacks (init OOM — pool couldn't be mmap'd, so
                // the worker serves from elastic heap buffers and the RSS bound is
                // broken until it recovers), and how many worker pools are live.
                use crate::block::ublk::buffer_pool::{
                    GLOBAL_ACQUIRES, GLOBAL_BACKPRESSURE_WAITS, GLOBAL_HEAP_ALLOC_FAILURES,
                    GLOBAL_HEAP_FALLBACKS, GLOBAL_POOLS_INITIALIZED,
                };
                use std::sync::atomic::Ordering;
                let acq = GLOBAL_ACQUIRES.load(Ordering::Relaxed);
                let waits = GLOBAL_BACKPRESSURE_WAITS.load(Ordering::Relaxed);
                let pools = GLOBAL_POOLS_INITIALIZED.load(Ordering::Relaxed);
                let heap_fallbacks = GLOBAL_HEAP_FALLBACKS.load(Ordering::Relaxed);
                let heap_alloc_failures = GLOBAL_HEAP_ALLOC_FAILURES.load(Ordering::Relaxed);
                {
                    use crate::block::ublk::teardown::{
                        TEARDOWN_ATTEMPTS_FAILED, TEARDOWNS_BACKGROUNDED, TEARDOWNS_COMPLETED,
                    };
                    let bg = TEARDOWNS_BACKGROUNDED.load(Ordering::Relaxed);
                    let done = TEARDOWNS_COMPLETED.load(Ordering::Relaxed);
                    let failed = TEARDOWN_ATTEMPTS_FAILED.load(Ordering::Relaxed);
                    let _ = writeln!(
                        output,
                        "# HELP glidefs_ublk_teardowns_backgrounded_total ublk devices whose teardown (rollback or DELETE) did not finish in time or failed a control command and was handed to the background retry"
                    );
                    let _ = writeln!(
                        output,
                        "# TYPE glidefs_ublk_teardowns_backgrounded_total counter"
                    );
                    let _ = writeln!(output, "glidefs_ublk_teardowns_backgrounded_total {bg}");
                    let _ = writeln!(
                        output,
                        "# HELP glidefs_ublk_teardowns_pending ublk devices in background teardown, not yet deleted; each keeps its queue slots counted. Non-zero for minutes means DEL_DEV keeps failing"
                    );
                    let _ = writeln!(output, "# TYPE glidefs_ublk_teardowns_pending gauge");
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_teardowns_pending {}",
                        bg.saturating_sub(done)
                    );
                    let _ = writeln!(
                        output,
                        "# HELP glidefs_ublk_teardown_attempts_failed_total STOP_DEV or DEL_DEV commands of a teardown that failed (retried)"
                    );
                    let _ = writeln!(
                        output,
                        "# TYPE glidefs_ublk_teardown_attempts_failed_total counter"
                    );
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_teardown_attempts_failed_total {failed}"
                    );
                    for (name, help, v) in [
                        (
                            "glidefs_ublk_del_async_unsupported_total",
                            "Times the kernel answered DEL_DEV_ASYNC as an opcode it does not know; every delete after is the slower synchronous DEL_DEV. Non-zero means a host kernel without DEL_DEV_ASYNC (delete throughput under churn is capped by one SRCU wait per device)",
                            crate::block::ublk::teardown::DEL_ASYNC_UNSUPPORTED
                                .load(Ordering::Relaxed),
                        ),
                        (
                            "glidefs_ublk_del_sync_total",
                            "ublk devices deleted with the synchronous DEL_DEV (a kernel without DEL_DEV_ASYNC)",
                            crate::block::ublk::teardown::DEL_SYNC.load(Ordering::Relaxed),
                        ),
                        (
                            "glidefs_ublk_del_release_probe_failed_total",
                            "Release polls (GET_DEV_INFO after DEL_DEV_ASYNC) that failed with an error other than the device being gone or still present; the step fails and is retried",
                            crate::block::ublk::teardown::DEL_RELEASE_PROBE_FAILED
                                .load(Ordering::Relaxed),
                        ),
                        (
                            "glidefs_ublk_del_unreleased_total",
                            "DEL_DEV_ASYNC commands the kernel took whose device was not released within the wait (the step failed, the device keeps its slots and is retried)",
                            crate::block::ublk::teardown::DEL_NOT_RELEASED.load(Ordering::Relaxed),
                        ),
                        (
                            "glidefs_ublk_reservation_releases_total",
                            "ublk reservations given back because their register failed (the creator got the error; the name and slots are free again)",
                            crate::block::ublk::RESERVATION_RELEASES.load(Ordering::Relaxed),
                        ),
                        (
                            "glidefs_ublk_add_deadline_expired_total",
                            "ublk adds that did not finish in time (a register or the device-map write hung): the creator got an error; the name stays reserved until the register returns (glidefs_ublk_late_register_cleanups_total)",
                            crate::block::ublk::ADD_DEADLINES_EXPIRED.load(Ordering::Relaxed),
                        ),
                        (
                            "glidefs_ublk_late_register_cleanups_total",
                            "ublk registers that returned after their caller gave up at the deadline: a device they built was deleted and the name released (never published)",
                            crate::block::ublk::LATE_REGISTER_CLEANUPS.load(Ordering::Relaxed),
                        ),
                        (
                            "glidefs_ublk_reservations_abandoned_total",
                            "ublk reservations dropped without a settle (a register whose task was cancelled); the next table operation released the name",
                            crate::block::ublk::RESERVATIONS_ABANDONED.load(Ordering::Relaxed),
                        ),
                    ] {
                        let _ = writeln!(output, "# HELP {name} {help}");
                        let _ = writeln!(output, "# TYPE {name} counter");
                        let _ = writeln!(output, "{name} {v}");
                    }
                }
                {
                    use crate::block::device_map::{
                        GIVE_UPS, QUARANTINED, UNREGISTER_FAILURES, WRITE_FAILURES,
                    };
                    let _ = writeln!(
                        output,
                        "# HELP glidefs_ublk_device_map_write_failures_total writes of ublk_devices.json that failed (each is retried with backoff; a create or delete waits on it). Rising means the cache dir is unwritable"
                    );
                    let _ = writeln!(
                        output,
                        "# TYPE glidefs_ublk_device_map_write_failures_total counter"
                    );
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_device_map_write_failures_total {}",
                        WRITE_FAILURES.load(Ordering::Relaxed)
                    );
                    let _ = writeln!(
                        output,
                        "# HELP glidefs_ublk_device_map_give_ups_total changes of ublk_devices.json given up on after bounded retries (the waiting create or delete got an error)"
                    );
                    let _ = writeln!(
                        output,
                        "# TYPE glidefs_ublk_device_map_give_ups_total counter"
                    );
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_device_map_give_ups_total {}",
                        GIVE_UPS.load(Ordering::Relaxed)
                    );
                    let _ = writeln!(
                        output,
                        "# HELP glidefs_ublk_unregister_failures_total ublk devices that could not be taken down after their device-map write failed at registration (each is leaked)"
                    );
                    let _ = writeln!(
                        output,
                        "# TYPE glidefs_ublk_unregister_failures_total counter"
                    );
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_unregister_failures_total {}",
                        UNREGISTER_FAILURES.load(Ordering::Relaxed)
                    );
                    let _ = writeln!(
                        output,
                        "# HELP glidefs_ublk_device_map_quarantined_total startup files ublk_devices.json that existed and could not be read or parsed, set aside as .corrupt"
                    );
                    let _ = writeln!(
                        output,
                        "# TYPE glidefs_ublk_device_map_quarantined_total counter"
                    );
                    let _ = writeln!(
                        output,
                        "glidefs_ublk_device_map_quarantined_total {}",
                        QUARANTINED.load(Ordering::Relaxed)
                    );
                    let _ = writeln!(
                        output,
                        "# HELP glidefs_nbd_disconnect_failures_total kernel NBD disconnects that failed for a reason other than the device being gone already: the device may still be connected"
                    );
                    let _ = writeln!(
                        output,
                        "# TYPE glidefs_nbd_disconnect_failures_total counter"
                    );
                    let _ = writeln!(
                        output,
                        "glidefs_nbd_disconnect_failures_total {}",
                        crate::block::nbd::DISCONNECT_FAILURES.load(Ordering::Relaxed)
                    );
                }
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_acquires_total USER_COPY bounce buffers acquired from per-worker pool"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_ublk_buffer_pool_acquires_total counter"
                );
                let _ = writeln!(output, "glidefs_ublk_buffer_pool_acquires_total {acq}");
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_backpressure_waits_total USER_COPY bounce-buffer acquires that had to park because the per-worker pool was full. Throughput drops gracefully; RSS stays bounded. Sustained non-zero means the pool is undersized for the workload — raise POOL_SLOTS."
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_ublk_buffer_pool_backpressure_waits_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_ublk_buffer_pool_backpressure_waits_total {waits}"
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_workers_initialized Number of ublk worker threads that have allocated their per-thread buffer pool"
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_ublk_buffer_pool_workers_initialized gauge"
                );
                let _ = writeln!(
                    output,
                    "glidefs_ublk_buffer_pool_workers_initialized {pools}"
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_heap_fallbacks_total USER_COPY I/Os served from a heap buffer because the worker's pool could not be mmap'd (host OOM at worker init). Daemon stays up but RSS is unbounded for that worker. Sustained growth means a worker is stuck degraded — investigate host memory."
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_ublk_buffer_pool_heap_fallbacks_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_ublk_buffer_pool_heap_fallbacks_total {heap_fallbacks}"
                );
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_heap_alloc_failures_total USER_COPY I/Os failed with EIO because neither the per-worker pool nor the heap fallback could be allocated (host critically OOM). The daemon stays up and fails only the single starved I/O instead of aborting. Any non-zero value means the host is out of memory — page hard."
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_ublk_buffer_pool_heap_alloc_failures_total counter"
                );
                let _ = writeln!(
                    output,
                    "glidefs_ublk_buffer_pool_heap_alloc_failures_total {heap_alloc_failures}"
                );
            }
            Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                .body(Full::new(Bytes::from(output)))
                .unwrap()
        }

        // 404 for everything else
        _ => error_response(StatusCode::NOT_FOUND, "Not found"),
    };

    let status = response.status().as_u16();
    let elapsed_us = start.elapsed().as_micros();
    if status >= 500 {
        warn!(method = %method, path = %path, status, elapsed_us, "API request");
    } else {
        info!(method = %method, path = %path, status, elapsed_us, "API request");
    }

    Ok(response)
}

/// HTTP API server for export management.
pub struct ApiServer {
    router: Arc<ExportRouter>,
    addr: SocketAddr,
    /// Cap on concurrent HTTP connections. Each accepted connection holds
    /// an `OwnedSemaphorePermit` until its task ends. Past the cap, new
    /// connections are dropped immediately to prevent OOM from connection
    /// flooding.
    connection_limiter: Arc<Semaphore>,
    /// Listener-fd registry for handoff (see `NBDServer::listener_registry`).
    listener_registry: Option<crate::handoff::listener_registry::ListenerRegistry>,
    /// Inherited listener fd from a handoff predecessor (see
    /// `NBDServer::inherited_listener`).
    inherited_listener: parking_lot::Mutex<Option<std::os::fd::OwnedFd>>,
}

impl ApiServer {
    /// Create a new API server with an unlimited connection budget. Test
    /// only — production callers use `new_with_limiter`. Available under
    /// `cfg(test)` or the `test-utils` feature.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new(router: Arc<ExportRouter>, addr: SocketAddr) -> Self {
        Self::new_with_limiter(
            router,
            addr,
            Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
        )
    }

    /// Create a new API server bounded by `connection_limiter`.
    pub fn new_with_limiter(
        router: Arc<ExportRouter>,
        addr: SocketAddr,
        connection_limiter: Arc<Semaphore>,
    ) -> Self {
        Self {
            router,
            addr,
            connection_limiter,
            listener_registry: None,
            inherited_listener: parking_lot::Mutex::new(None),
        }
    }

    /// Attach a `ListenerRegistry` so that `start` records the bound
    /// listener fd for later handoff via SCM_RIGHTS.
    pub fn with_listener_registry(
        mut self,
        registry: crate::handoff::listener_registry::ListenerRegistry,
    ) -> Self {
        self.listener_registry = Some(registry);
        self
    }

    /// Attach an inherited listener fd (received via SCM_RIGHTS from a
    /// handoff predecessor). When set, `start` reuses it instead of
    /// calling `bind`.
    pub fn with_inherited_listener(self, fd: std::os::fd::OwnedFd) -> Self {
        *self.inherited_listener.lock() = Some(fd);
        self
    }

    /// Start the API server.
    pub async fn start(self, shutdown: CancellationToken) -> std::io::Result<()> {
        use std::os::fd::AsRawFd;
        let listener = if let Some(fd) = self.inherited_listener.lock().take() {
            info!(
                "HTTP API server inheriting listener fd from handoff predecessor (target {})",
                self.addr
            );
            let std_listener = std::net::TcpListener::from(fd);
            std_listener.set_nonblocking(true)?;
            TcpListener::from_std(std_listener)?
        } else {
            let l = TcpListener::bind(self.addr).await?;
            info!("HTTP API server listening on {}", self.addr);
            l
        };
        if let Some(reg) = &self.listener_registry {
            reg.register(
                crate::handoff::listener_registry::ListenerKind::HttpApi,
                listener.as_raw_fd(),
            );
        }

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    info!("API server shutting down");
                    break;
                }
                result = listener.accept() => {
                    match result {
                        Ok((stream, _addr)) => {
                            let permit = match Arc::clone(&self.connection_limiter).try_acquire_owned() {
                                Ok(p) => p,
                                Err(_) => {
                                    warn!(
                                        cap = self.connection_limiter.available_permits(),
                                        "HTTP API connection budget exhausted; rejecting client",
                                    );
                                    drop(stream);
                                    continue;
                                }
                            };
                            let router = Arc::clone(&self.router);
                            let io = TokioIo::new(stream);

                            // Supervised: a panic in one HTTP handler must
                            // not bring down the API for other clients. The
                            // connection's hyper service drops on unwind.
                            // The permit is moved into the task and drops
                            // on completion (or panic), releasing budget.
                            let _handle = task::spawn_supervised("http-conn", async move {
                                let _permit = permit;
                                let service = service_fn(move |req| {
                                    let router = Arc::clone(&router);
                                    handle_request(router, req)
                                });

                                if let Err(e) = http1::Builder::new()
                                    .serve_connection(io, service)
                                    .await
                                {
                                    error!("HTTP connection error: {}", e);
                                }
                            });
                        }
                        Err(e) => {
                            error!("Failed to accept connection: {}", e);
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    /// A registration still running when the attach is dropped is not a device (`attach_kernel::drop_fate`,
    /// `thm_a_registration_running_when_the_attach_is_dropped_leaves_no_export_without_a_device`): the guard's drop asks `drop_fate` (never
    /// `attach_fate` alone), the handler sets `registering` before the join and clears it after, and sets `registered` only from the join's
    /// result, after it.
    #[test]
    fn the_guard_never_counts_a_running_registration() {
        let src = include_str!("api.rs");
        let prod = &src[..src
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("tests module")];
        let drop_impl = &prod[prod.find("impl Drop for AttachGuard").expect("Drop")..];
        assert!(drop_impl.contains("attach_kernel::drop_fate(self.needs_device, self.registered, self.saved, self.live, self.registering)"));
        assert!(
            !drop_impl[..drop_impl.find("\n}\n").unwrap()].contains("attach_kernel::attach_fate(")
        );
        let set = prod
            .find("attach.registering = true;")
            .expect("registering set");
        let join = prod.find("tokio::join!(").expect("join");
        let clear = prod
            .find("attach.registering = false;")
            .expect("registering cleared");
        let registered = prod
            .find("attach.registered = register_result.is_ok();")
            .expect("registered set");
        assert!(
            set < join && join < clear && clear < registered,
            "registering brackets the join; registered is set after it"
        );
    }

    use super::*;
    use crate::block::cache::SimpleBlockCache;
    use crate::block::router::RouterConfig;
    use tempfile::TempDir;

    async fn create_test_router(temp_dir: &TempDir) -> Arc<ExportRouter> {
        let s3: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        Arc::new(
            ExportRouter::new(RouterConfig {
                object_store: s3,
                db_path: "test".to_string(),
                cache_dir: temp_dir.path().to_path_buf(),
                block_size: 128 * 1024,
                clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
                pack_index_cache: None,
                max_s3_uploads: 0,
                max_s3_downloads: 0,
                default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
                ublk_nr_queues: 1,
                ublk_max_devices: None,
                nbd_dead_conn_timeout: 0,
                max_exports: 10_000,
                base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
                profile: None,
            })
            .await
            .expect("failed to create test router"),
        )
    }

    /// Helper to make a request and get the response. A name-addressed URL with no `pool` gets the record a caller holding the volume would
    /// send: a PUT is `intent=create`; any other route carries the pool and incarnation of the export attached here, or of the head at pool =
    /// name. The raw request is [`request_raw`]; the tests of the missing, malformed and stale record use it.
    async fn request(
        router: &Arc<ExportRouter>,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> Response<BoxBody> {
        let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        let mut q = query.to_string();
        if let ["api", "exports", name, rest @ ..] = parts.as_slice()
            && !query.split('&').any(|kv| kv.starts_with("pool="))
        {
            let sep = |q: &str| if q.is_empty() { "" } else { "&" };
            if method == Method::PUT && rest.is_empty() {
                if !query.split('&').any(|kv| kv.starts_with("intent=")) {
                    q = format!("{q}{}intent=create", sep(&q));
                }
                if !query.split('&').any(|kv| kv.starts_with("holder=")) {
                    q = format!("{q}{}holder=1:1&class=instance", sep(&q));
                }
            } else {
                let (pool, inc) = match router.get_export_info(name).await {
                    Some(i) => (i.pool, i.inc),
                    None => (
                        name.to_string(),
                        router
                            .head_incarnation(name, name)
                            .await
                            .ok()
                            .flatten()
                            .unwrap_or(0),
                    ),
                };
                q = format!("{q}{}pool={pool}&inc={}", sep(&q), inc_hex(inc));
            }
        }
        let uri = if q.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{q}")
        };
        request_raw(router, method, &uri, body).await
    }

    async fn request_raw(
        router: &Arc<ExportRouter>,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> Response<BoxBody> {
        let body_bytes = body.unwrap_or("").to_string();
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .body(Full::new(Bytes::from(body_bytes)))
            .unwrap();
        handle_request(Arc::clone(router), req).await.unwrap()
    }

    // =========================================================================
    // is_valid_export_name tests
    // =========================================================================

    #[test]
    fn test_valid_export_names() {
        assert!(is_valid_export_name("vol1"));
        assert!(is_valid_export_name("my-vol"));
        assert!(is_valid_export_name("test.img"));
        assert!(is_valid_export_name("a"));
        assert!(is_valid_export_name("A123"));
        assert!(is_valid_export_name("vol_1"));
    }

    #[test]
    fn test_invalid_export_names() {
        assert!(!is_valid_export_name(""));
        assert!(!is_valid_export_name("-dash-start"));
        assert!(!is_valid_export_name(".dot-start"));
        assert!(!is_valid_export_name("_underscore-start"));
        assert!(!is_valid_export_name(&"x".repeat(129)));
        assert!(!is_valid_export_name("has/slash"));
        assert!(!is_valid_export_name("has space"));
        assert!(!is_valid_export_name("has@symbol"));
    }

    #[test]
    fn test_path_traversal_rejected() {
        // Dots are allowed within names but ".." sequences should be examined
        assert!(!is_valid_export_name(".."));
        assert!(!is_valid_export_name("../escape"));
        // Note: ".." starts with a dot, which is not alphanumeric, so it's rejected
        // by the first-char check. "a.." is technically valid per current rules.
        assert!(is_valid_export_name("a..b")); // dots allowed mid-name
    }

    #[test]
    fn test_max_length_boundary() {
        assert!(is_valid_export_name(&"a".repeat(128)));
        assert!(!is_valid_export_name(&"a".repeat(129)));
    }

    // =========================================================================
    // HTTP handler tests
    // =========================================================================

    #[tokio::test]
    async fn test_health_endpoint() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::GET, "/health", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_readiness_endpoint() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::GET, "/health/ready", None).await;
        // May be OK or SERVICE_UNAVAILABLE depending on state
        assert!(
            resp.status() == StatusCode::OK || resp.status() == StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn test_unknown_route_returns_404() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::GET, "/nonexistent", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    /// `ublk_queues` outside 1..=4 is a typed 400 before any export exists; 1 and 4 are accepted. Red under `mut_queues_unbounded`.
    #[tokio::test]
    async fn a_ublk_queues_request_outside_one_to_four_is_a_typed_400() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        for (i, q) in [0u32, 5, 17, 65535].into_iter().enumerate() {
            let body = format!(r#"{{"size_gb": 0.01, "ublk_queues": {q}}}"#);
            let resp = request(
                &router,
                Method::PUT,
                &format!("/api/exports/bad-{i}"),
                Some(&body),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "ublk_queues {q}");
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert!(
                v["error"]
                    .as_str()
                    .unwrap()
                    .starts_with("ublk_queues_invalid"),
                "{v}"
            );
            let gone = request(&router, Method::GET, &format!("/api/exports/bad-{i}"), None).await;
            assert_eq!(
                gone.status(),
                StatusCode::NOT_FOUND,
                "a refused request leaves no export"
            );
        }
        for (i, q) in [1u32, 4].into_iter().enumerate() {
            let body = format!(r#"{{"size_gb": 0.01, "ublk_queues": {q}}}"#);
            let resp = request(
                &router,
                Method::PUT,
                &format!("/api/exports/ok-{i}"),
                Some(&body),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::CREATED, "ublk_queues {q}");
        }
    }

    #[tokio::test]
    async fn test_put_creates_export() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        // Response includes transport (default "nbd") and device fields.
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let info: ExportInfoResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(info.name, "vol1");
        assert_eq!(info.transport, "nbd");
        // On macOS, device is None (no kernel device manager).
        // On Linux, would be Some("/dev/nbdN").
    }

    #[tokio::test]
    async fn test_put_existing_export_is_noop() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        // Create
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        // Same PUT again — should be OK (idempotent)
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    // =========================================================================
    // Phase 1: resolve-by-name + re-attach across nodes (shared S3, fresh node)
    // =========================================================================

    async fn body_json(resp: Response<BoxBody>) -> serde_json::Value {
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    /// Seed a persisted volume binding directly (simulating a forked volume
    /// whose CoW pool differs from its name), bypassing the device layer.
    fn custom_pool_config(name: &str, pool: &str) -> ExportConfig {
        ExportConfig {
            name: name.to_string(),
            size_gb: 0.01,
            s3_prefix: Some(pool.to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: Some(format!("volume:{pool}")),
            kind: None,
            ublk_queues: None,
        }
    }

    /// Re-attaching by name on a fresh node must adopt the persisted custom
    /// pool — NOT create a fresh empty volume at the wrong pool and clobber
    /// export.json.
    #[tokio::test]
    async fn test_reattach_by_name_adopts_persisted_pool() {
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());

        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        node_a
            .save_export(&custom_pool_config("vol1", "custompool"))
            .await
            .unwrap();
        // A real fork persists its manifest at creation (a forked volume with
        // no manifest is refused as LineageLost); seed the one this fork has.
        let cs = crate::block::content_store::ContentStore::new_for_test(
            Arc::clone(&shared),
            "test/exports/custompool",
        );
        let seed = crate::block::volume_manifest::VolumeManifest::new(10 * 1024 * 1024, 128 * 1024);
        let made = cs
            .heads()
            .unwrap()
            .create_unheld(
                "vol1",
                0,
                crate::head::HeadLife::Live,
                bytes::Bytes::from_static(b"{}"),
                seed.serialize().unwrap().into(),
            )
            .await
            .unwrap();
        assert!(matches!(made, crate::head::Created::Created(_)));

        // Node B re-attaches by name alone (no physical coords exist anymore).
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        // The binding survived: a THIRD fresh node still resolves to custompool,
        // proving node B adopted the pool instead of overwriting export.json.
        let temp_c = TempDir::new().unwrap();
        let node_c = create_test_router_with_store(&temp_c, Arc::clone(&shared)).await;
        assert_eq!(
            node_c
                .resolve_export("vol1")
                .await
                .unwrap()
                .unwrap()
                .s3_prefix(),
            "custompool"
        );
    }

    /// An evacuated source's release: node A's export is superseded by node B's
    /// newer fence token. A drain answers a typed 409 `superseded:` (not a 500),
    /// the retained delete releases the export promptly instead of retrying a
    /// drain that cannot succeed, and node B's manifest is untouched.
    #[tokio::test]
    async fn test_drain_of_superseded_export_is_409_and_delete_releases_without_writing() {
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());

        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let resp = request(
            &node_a,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 5}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        // A DIRTY writer owes its blocks, so its drain must hear that it was fenced (a clean one owes nothing and is answered 200:
        // `test_clean_drain_of_superseded_export_is_ok_and_writes_nothing`, T7.2).
        node_a
            .get_handler("vol1")
            .await
            .unwrap()
            .write(0, &[0xEE; 4096], false)
            .await
            .unwrap();

        // Node B (the new owner) takes the volume at generation 6.
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 6}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        let cs = crate::block::content_store::ContentStore::new_for_test(
            Arc::clone(&shared),
            "test/exports/vol1",
        );
        let owner_before = cs.heads().unwrap().read("vol1").await.unwrap().unwrap();

        // The old owner's release-time drain: typed, stable, repeatable.
        for _ in 0..2 {
            let resp = request(&node_a, Method::POST, "/api/exports/vol1/drain", None).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            let body = body_json(resp).await;
            assert!(
                body["error"]
                    .as_str()
                    .unwrap()
                    .starts_with(SUPERSEDED_PREFIX),
                "stable body prefix, got {body}"
            );
        }

        // (A dirty fenced export is not released by the retained delete: it owes its blocks, `detach_kernel::remaining_after_drain(Fenced, dirty, ..)`.
        // The release of a CLEAN one is `test_clean_drain_of_superseded_export_is_ok_and_writes_nothing`.)

        // The old owner never wrote: the new owner's manifest is byte-identical
        // and it still serves the volume.
        let owner_after = cs.heads().unwrap().read("vol1").await.unwrap().unwrap();
        assert_eq!(owner_after, owner_before);
        let resp = request(&node_b, Method::POST, "/api/exports/vol1/drain", None).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "the new owner still drains fine"
        );
    }

    /// T7.2 (L6): a CLEAN superseded export owes nothing, so its drain commits nothing and cannot learn it was fenced: 200, twice, writing nothing
    /// (the new owner's head is byte-identical), and the retained delete releases it. The next attach on that node meets the fence (409).
    #[tokio::test]
    async fn test_clean_drain_of_superseded_export_is_ok_and_writes_nothing() {
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let resp = request(
            &node_a,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 5}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 6}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let cs = crate::block::content_store::ContentStore::new_for_test(
            Arc::clone(&shared),
            "test/exports/vol1",
        );
        let owner_before = cs.heads().unwrap().read("vol1").await.unwrap().unwrap();

        for _ in 0..2 {
            let resp = request(&node_a, Method::POST, "/api/exports/vol1/drain", None).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "a clean drain owes nothing and writes nothing"
            );
        }
        let resp = request(&node_a, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            node_a.get_export_info("vol1").await.is_none(),
            "export dropped"
        );
        assert_eq!(
            cs.heads().unwrap().read("vol1").await.unwrap().unwrap(),
            owner_before,
            "the old owner never wrote"
        );

        // The next attach on the old owner's node meets the fence.
        let resp = request(
            &node_a,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 5}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "the attach is fenced");
        let resp = request(&node_b, Method::POST, "/api/exports/vol1/drain", None).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "the new owner still drains fine"
        );
    }

    /// Single-attach generation fence: two nodes sharing one object store cannot
    /// both own a volume. A stale generation is rejected (409); a newer one wins
    /// and fences the old owner's stale re-attach.
    #[tokio::test]
    async fn test_attach_generation_fence_prevents_split_brain() {
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());

        // Node A attaches vol1 at generation 5 → wins and seizes the manifest.
        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let resp = request(
            &node_a,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 5}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let info: ExportInfoResponse =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(info.generation, Some(5), "node A owns generation 5");

        // Node B attaches with a STALE generation 4 → fenced (409), no clobber.
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 4}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CONFLICT,
            "a stale generation must be fenced out"
        );

        // Node B attaches with a NEWER generation 6 → wins, bumps the manifest.
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 6}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let info: ExportInfoResponse =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(
            info.generation,
            Some(6),
            "node B took ownership at generation 6"
        );

        // The old owner (gen 5) tries to re-attach on a fresh node → now fenced,
        // because the volume is owned by the strictly-newer generation 6.
        let temp_a2 = TempDir::new().unwrap();
        let node_a2 = create_test_router_with_store(&temp_a2, Arc::clone(&shared)).await;
        let resp = request(
            &node_a2,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 5}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CONFLICT,
            "the superseded owner must not be able to re-attach"
        );

        // Re-attach at the SAME winning generation 6 is idempotent (>= rule).
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 6}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "re-attaching the owning generation must be admitted"
        );
    }

    /// Same-node re-fork fence: a node-death re-fork onto the SAME node does NOT
    /// advance the orchestrator placement generation — only the node-lease claim
    /// revision advances. The composite token `(generation, lease_revision)` is
    /// what fences here: at a fixed generation, the higher lease_revision seizes
    /// and the stale incarnation is rejected. This is the case the widening
    /// exists for.
    #[tokio::test]
    async fn test_attach_lease_revision_fence_same_node() {
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());

        // Incarnation A attaches vol1 at generation 7, lease_revision 1 → wins
        // and seizes the manifest.
        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let resp = request(
            &node_a,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 7, "lease_revision": 1}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let info: ExportInfoResponse =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(info.generation, Some(7));
        assert_eq!(
            info.lease_revision,
            Some(1),
            "incarnation A owns lease rev 1"
        );

        // The SAME-node re-fork: generation is unchanged (7), but the node-lease
        // revision advances to 2 → the fresher incarnation seizes the volume.
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 7, "lease_revision": 2}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "the same-generation, higher-lease-revision incarnation must seize"
        );
        let info: ExportInfoResponse =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(info.generation, Some(7));
        assert_eq!(
            info.lease_revision,
            Some(2),
            "incarnation B took ownership at lease rev 2"
        );

        // The stale predecessor (gen 7, lease rev 1) re-attaches on a fresh node →
        // now fenced, because the volume is owned by the strictly-newer composite
        // token (7, 2) — the orchestrator generation never moved.
        let temp_a2 = TempDir::new().unwrap();
        let node_a2 = create_test_router_with_store(&temp_a2, Arc::clone(&shared)).await;
        let resp = request(
            &node_a2,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 7, "lease_revision": 1}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CONFLICT,
            "the stale same-node predecessor must not be able to re-attach"
        );

        // Re-attach at the SAME winning token (7, 2) is idempotent (>= rule).
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 7, "lease_revision": 2}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "re-attaching the owning token must be admitted"
        );
    }

    /// A caller that omits generation (token 0,0) is admitted only against an
    /// unfenced volume. Once the volume holds a real token, (0,0) is 409.
    #[tokio::test]
    async fn test_attach_without_generation_is_fenced() {
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());

        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        request(
            &node_a,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 9}"#),
        )
        .await;

        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(
            &node_b,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CONFLICT,
            "a (0,0) caller must not attach a volume already owned at gen 9"
        );
    }

    /// A blank volume (no `from`) gets its own pool (= its name).
    #[tokio::test]
    async fn test_create_blank_volume_owns_pool() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/v2",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(
            body_json(request(&router, Method::GET, "/api/exports/v2", None).await).await["pool"],
            "v2"
        );
    }

    /// The name-addressed routes, one request each (T4.12). The PUT is checked by its own tests (its record depends on the intent).
    fn name_routes() -> Vec<(Method, &'static str, Option<&'static str>)> {
        vec![
            (Method::GET, "/api/exports/vol1", None),
            (Method::POST, "/api/exports/vol1/drain", None),
            (Method::POST, "/api/exports/vol1/snapshot", None),
            (
                Method::POST,
                "/api/exports/vol1/snapshot-owners/o1/close",
                None,
            ),
            (
                Method::POST,
                "/api/exports/vol1/tag",
                Some(r#"{"tag": "t1"}"#),
            ),
            (Method::GET, "/api/exports/vol1/snapshots", None),
            (Method::GET, "/api/exports/vol1/snapshot-owners/o1", None),
            (Method::GET, "/api/exports/vol1/snapshots/1", None),
            (Method::DELETE, "/api/exports/vol1/snapshots/1", None),
            (Method::POST, "/api/exports/vol1/promote", None),
            (
                Method::POST,
                "/api/exports/vol1/promote-base",
                Some(r#"{"sequence": 1, "base_name": "b1"}"#),
            ),
            (Method::GET, "/api/exports/vol1/metrics", None),
            (Method::DELETE, "/api/exports/vol1", None),
        ]
    }

    /// A name-addressed call without a pool or an incarnation is 400 and changes nothing: glidefs never searches pools (`mut_resolve_by_name_kept`).
    #[tokio::test]
    async fn every_name_route_refuses_a_missing_pool() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let put = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(put.status(), StatusCode::CREATED);
        for (method, uri, body) in name_routes() {
            let resp = request_raw(&router, method.clone(), uri, body).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{method} {uri}");
            assert!(
                body_json(resp).await["error"]
                    .as_str()
                    .unwrap()
                    .starts_with("missing_pool:"),
                "{method} {uri}"
            );
            let resp =
                request_raw(&router, method.clone(), &format!("{uri}?pool=vol1"), body).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{method} {uri}");
            assert!(
                body_json(resp).await["error"]
                    .as_str()
                    .unwrap()
                    .starts_with("missing_inc:"),
                "{method} {uri}"
            );
            let resp = request_raw(
                &router,
                method.clone(),
                &format!("{uri}?pool=vol1&inc=12"),
                body,
            )
            .await;
            assert!(
                body_json(resp).await["error"]
                    .as_str()
                    .unwrap()
                    .starts_with("invalid_inc:"),
                "{method} {uri}"
            );
        }
        let resp = request_raw(&router, Method::GET, "/api/exports/vol1", None).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "the export is still there and still guarded"
        );
    }

    /// A record of another incarnation or another pool is 409 `stale_record:` on EVERY route, for an export attached here (`mut_map_ignores_inc`).
    #[tokio::test]
    async fn a_stale_record_is_409_on_every_route() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let put = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(put.status(), StatusCode::CREATED);
        let info = body_json(put).await;
        let (pool, inc) = (
            info["pool"].as_str().unwrap().to_string(),
            info["inc"].as_str().unwrap().to_string(),
        );
        assert_eq!(inc.len(), 32);
        let other = inc_hex(parse_inc(&inc).unwrap() ^ 1);
        for (method, uri, body) in name_routes() {
            for q in [
                format!("pool={pool}&inc={other}"),
                format!("pool=elsewhere&inc={inc}"),
            ] {
                let resp = request_raw(&router, method.clone(), &format!("{uri}?{q}"), body).await;
                assert_eq!(resp.status(), StatusCode::CONFLICT, "{method} {uri}?{q}");
                assert!(
                    body_json(resp).await["error"]
                        .as_str()
                        .unwrap()
                        .starts_with("stale_record:"),
                    "{method} {uri}?{q}"
                );
            }
        }
        let ok = request_raw(
            &router,
            Method::GET,
            &format!("/api/exports/vol1?pool={pool}&inc={inc}"),
            None,
        )
        .await;
        assert_eq!(
            ok.status(),
            StatusCode::OK,
            "the current record is admitted"
        );
    }

    /// The create reply carries the head's `{pool, inc}`; a retry of the same create answers the same ones (T4.2).
    #[tokio::test]
    async fn a_create_reply_carries_the_record_and_a_retry_returns_the_same() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let a = body_json(
            request_raw(
                &router,
                Method::PUT,
                "/api/exports/vol1?intent=create&holder=1:1&class=instance",
                Some(r#"{"size_gb": 0.01}"#),
            )
            .await,
        )
        .await;
        let b = body_json(
            request_raw(
                &router,
                Method::PUT,
                "/api/exports/vol1?intent=create&holder=1:1&class=instance",
                Some(r#"{"size_gb": 0.01}"#),
            )
            .await,
        )
        .await;
        assert_eq!((&a["pool"], &a["inc"]), (&b["pool"], &b["inc"]));
        let none = request_raw(
            &router,
            Method::PUT,
            "/api/exports/vol2",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(none.status(), StatusCode::BAD_REQUEST);
        assert!(
            body_json(none).await["error"]
                .as_str()
                .unwrap()
                .starts_with("missing_intent:")
        );
    }

    /// An attach never creates: no head at the pool is 404 `lineage_lost:`, and it needs the whole record (`mut_attach_creates_absent`).
    #[tokio::test]
    async fn an_attach_of_an_absent_volume_is_404_and_creates_nothing() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let zero = inc_hex(0);
        let resp = request_raw(
            &router,
            Method::PUT,
            &format!(
                "/api/exports/ghost?intent=attach&pool=ghost&inc={zero}&holder=1:1&class=instance"
            ),
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert!(
            router
                .head_incarnation("ghost", "ghost")
                .await
                .unwrap()
                .is_none(),
            "nothing was created"
        );
        let resp = request_raw(
            &router,
            Method::PUT,
            "/api/exports/ghost?intent=attach&holder=1:1&class=instance",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    /// A purge with `expect_ver` is conditional on the caller's read: another version is 409 `expect_mismatch:` and the head is untouched
    /// (`mut_purge_ignores_expect`).
    #[tokio::test]
    async fn a_purge_on_a_stale_read_is_409_and_leaves_the_head() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let info = body_json(
            request(
                &router,
                Method::PUT,
                "/api/exports/vol1",
                Some(r#"{"size_gb": 0.01}"#),
            )
            .await,
        )
        .await;
        let (pool, inc) = (
            info["pool"].as_str().unwrap().to_string(),
            info["inc"].as_str().unwrap().to_string(),
        );
        let resp = request_raw(&router, Method::DELETE, &format!("/api/exports/vol1?pool={pool}&inc={inc}&purge=true&expect_ver=99999&expect_inc={inc}"), None).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        assert!(
            body_json(resp).await["error"]
                .as_str()
                .unwrap()
                .starts_with("expect_mismatch:")
        );
        assert!(
            router
                .head_incarnation("vol1", &pool)
                .await
                .unwrap()
                .is_some(),
            "the head stands"
        );
    }

    /// A conditional purge of a clean head takes ONE GET of it and deletes on that read (`delete_clean_at`): `mut_expect_path_rereads` reads
    /// again (`delete_clean`), `mut_purge_ignores_expect` ignores the version. The same purge at the head's own `{ver, inc}` lands.
    #[tokio::test]
    async fn a_conditional_purge_reads_the_head_once_and_deletes_on_that_read() {
        let store = Arc::new(PutFailingStore::new());
        let temp = TempDir::new().unwrap();
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let info = body_json(
            request(
                &router,
                Method::PUT,
                "/api/exports/vol1",
                Some(r#"{"size_gb": 0.01}"#),
            )
            .await,
        )
        .await;
        let (pool, inc) = (
            info["pool"].as_str().unwrap().to_string(),
            info["inc"].as_str().unwrap().to_string(),
        );
        assert_eq!(
            request(&router, Method::DELETE, "/api/exports/vol1", None)
                .await
                .status(),
            StatusCode::OK,
            "detached: not attached here"
        );
        let heads = router.content_store_for_test(&pool).heads().unwrap();
        let ver = heads.read("vol1").await.unwrap().unwrap().head().ver;
        let wrong = request_raw(
            &router,
            Method::DELETE,
            &format!(
                "/api/exports/vol1?pool={pool}&inc={inc}&purge=true&expect_ver={}&expect_inc={inc}",
                ver + 1
            ),
            None,
        )
        .await;
        assert_eq!(wrong.status(), StatusCode::CONFLICT);
        assert!(
            heads.read("vol1").await.unwrap().is_some(),
            "a mismatch leaves the head"
        );
        store
            .head_gets
            .store(0, std::sync::atomic::Ordering::SeqCst);
        let ok = request_raw(&router, Method::DELETE, &format!("/api/exports/vol1?pool={pool}&inc={inc}&purge=true&expect_ver={ver}&expect_inc={inc}"), None).await;
        assert_eq!(ok.status(), StatusCode::OK, "{:?}", body_json(ok).await);
        assert_eq!(
            store.head_gets.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "one GET of the head, then the delete on that read"
        );
        assert!(heads.read("vol1").await.unwrap().is_none());
    }

    /// A purge that crashed after its claim leaves the head `Purging`; a conditional purge carrying the Purging head's `{ver, inc}` adopts that
    /// read as the claim and finishes it. Another version is 409 and the head stays.
    #[tokio::test]
    async fn a_conditional_purge_finishes_a_claimed_purge_that_crashed() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let info = body_json(
            request(
                &router,
                Method::PUT,
                "/api/exports/vol1",
                Some(r#"{"size_gb": 0.01}"#),
            )
            .await,
        )
        .await;
        let (pool, inc) = (
            info["pool"].as_str().unwrap().to_string(),
            info["inc"].as_str().unwrap().to_string(),
        );
        assert_eq!(
            request(&router, Method::DELETE, "/api/exports/vol1", None)
                .await
                .status(),
            StatusCode::OK
        );
        let heads = router.content_store_for_test(&pool).heads().unwrap();
        let live = heads.read("vol1").await.unwrap().unwrap();
        drop(heads.claim_at("vol1", live).await.unwrap()); // the purge's claim landed; the process died
        let claimed = heads.read("vol1").await.unwrap().unwrap();
        assert_eq!(claimed.head().life, crate::head::HeadLife::Purging);
        let ver = claimed.head().ver;
        let q = |v: u64| {
            format!(
                "/api/exports/vol1?pool={pool}&inc={inc}&purge=true&expect_ver={v}&expect_inc={inc}"
            )
        };
        assert_eq!(
            request_raw(&router, Method::DELETE, &q(ver + 1), None)
                .await
                .status(),
            StatusCode::CONFLICT
        );
        assert!(
            heads.read("vol1").await.unwrap().is_some(),
            "another version: the head stays"
        );
        let ok = request_raw(&router, Method::DELETE, &q(ver), None).await;
        assert_eq!(ok.status(), StatusCode::OK, "{:?}", body_json(ok).await);
        assert!(
            heads.read("vol1").await.unwrap().is_none(),
            "the claimed purge is finished"
        );
    }

    /// Forking from a logical source that doesn't exist → 404.
    #[tokio::test]
    async fn test_create_from_unknown_image_returns_404() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/v3",
            Some(r#"{"size_gb": 0.01, "from": "image:ghost"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let body = body_json(resp).await;
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .starts_with(SOURCE_NOT_FOUND_PREFIX),
            "stable body prefix, got {body}"
        );
    }

    /// A manifest the store does not hold is the typed `ManifestMissing`, whose text is the one a text-matching client already knew, and the
    /// two 404 prefixes are the stable codes a typed client reads.
    #[test]
    fn test_manifest_missing_is_typed_and_keeps_its_text() {
        assert_eq!(
            RouterError::ManifestMissing("vol1".to_string()).to_string(),
            "Manifest error: manifest 'vol1' not found"
        );
        assert_eq!(MANIFEST_MISSING_PREFIX, "manifest_missing:");
        assert_eq!(SOURCE_NOT_FOUND_PREFIX, "source_not_found:");
    }

    /// A malformed `from` ref → 400.
    #[tokio::test]
    async fn test_create_from_invalid_ref_returns_400() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/v4",
            Some(r#"{"size_gb": 0.01, "from": "bogus:x"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    /// `GET /api/resolve/{name}` is gone (T4.12): glidefs never maps a name to a pool, so there is nothing to resolve.
    #[tokio::test]
    async fn the_resolve_route_is_gone() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request_raw(
            &router,
            Method::PUT,
            "/api/exports/vol1?intent=create&holder=1:1&class=instance",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        let resp = request_raw(&router, Method::GET, "/api/resolve/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    /// Wraps `InMemory` and fails `put_opts` when armed. Used to simulate
    /// the S3 outage that makes `save_export` return `Err` mid-PUT.
    struct PutFailingStore {
        inner: object_store::memory::InMemory,
        fail_puts: std::sync::atomic::AtomicBool,
        /// The next this-many PUTs of the definition `vol1/export.json` fail without landing: the create has written its manifest, then cannot save.
        fail_definition_puts: std::sync::atomic::AtomicU32,
        /// The next this-many If-Match PUTs of the volume `vol1`'s head (`Creating -> Live`) fail without landing.
        fail_live_puts: std::sync::atomic::AtomicU32,
        /// While set, the `Creating -> Live` PUT of `vol1`'s head never answers (it signals `live_stalled` first): the create's join is cut off there.
        stall_live: std::sync::atomic::AtomicBool,
        live_stalled: tokio::sync::Notify,
        /// Signalled when `vol1`'s definition PUT has landed.
        def_saved: tokio::sync::Notify,
        /// The next this-many DELETEs of the volume `vol1`'s head fail.
        fail_manifest_deletes: std::sync::atomic::AtomicU32,
        /// GETs of any volume head (`.../h/{4 hex}/{name}`) served: a conditional purge reads the head once.
        head_gets: std::sync::atomic::AtomicU32,
    }

    impl PutFailingStore {
        fn new() -> Self {
            Self {
                inner: object_store::memory::InMemory::new(),
                fail_puts: std::sync::atomic::AtomicBool::new(false),
                fail_definition_puts: std::sync::atomic::AtomicU32::new(0),
                fail_live_puts: std::sync::atomic::AtomicU32::new(0),
                stall_live: std::sync::atomic::AtomicBool::new(false),
                live_stalled: tokio::sync::Notify::new(),
                def_saved: tokio::sync::Notify::new(),
                fail_manifest_deletes: std::sync::atomic::AtomicU32::new(0),
                head_gets: std::sync::atomic::AtomicU32::new(0),
            }
        }

        fn set_fail(&self, fail: bool) {
            self.fail_puts
                .store(fail, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl std::fmt::Display for PutFailingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PutFailingStore")
        }
    }

    impl std::fmt::Debug for PutFailingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PutFailingStore")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for PutFailingStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if self.fail_puts.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "PutFailingStore",
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "simulated S3 PUT outage",
                    )),
                });
            }
            if location.as_ref().ends_with("/vol1/export.json")
                && self
                    .fail_definition_puts
                    .fetch_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| n.checked_sub(1),
                    )
                    .is_ok()
            {
                return Err(object_store::Error::Generic {
                    store: "PutFailingStore",
                    source: Box::new(std::io::Error::other(
                        "503 SlowDown: the definition was not saved",
                    )),
                });
            }
            if location.as_ref().ends_with(&crate::head::key_of("vol1"))
                && matches!(opts.mode, object_store::PutMode::Update(_))
                && self.stall_live.load(std::sync::atomic::Ordering::SeqCst)
            {
                self.live_stalled.notify_one();
                std::future::pending::<()>().await;
            }
            if location.as_ref().ends_with(&crate::head::key_of("vol1"))
                && matches!(opts.mode, object_store::PutMode::Update(_))
                && self
                    .fail_live_puts
                    .fetch_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| n.checked_sub(1),
                    )
                    .is_ok()
            {
                return Err(object_store::Error::Generic {
                    store: "PutFailingStore",
                    source: Box::new(std::io::Error::other(
                        "503 SlowDown: the head was not made live",
                    )),
                });
            }
            let is_definition = location.as_ref().ends_with("/vol1/export.json");
            let r = self.inner.put_opts(location, payload, opts).await;
            if is_definition && r.is_ok() {
                self.def_saved.notify_one();
            }
            r
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if !options.head && location.as_ref().contains("/h/") {
                self.head_gets
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            if location
                .as_ref()
                .ends_with(&format!("/{}", crate::head::key_of("vol1")))
                && self
                    .fail_manifest_deletes
                    .fetch_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| n.checked_sub(1),
                    )
                    .is_ok()
            {
                return Err(object_store::Error::Generic {
                    store: "PutFailingStore",
                    source: Box::new(std::io::Error::other("simulated DELETE failure")),
                });
            }
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    async fn create_test_router_with_store(
        temp_dir: &TempDir,
        store: Arc<dyn object_store::ObjectStore>,
    ) -> Arc<ExportRouter> {
        Arc::new(
            ExportRouter::new(RouterConfig {
                object_store: store,
                db_path: "test".to_string(),
                cache_dir: temp_dir.path().to_path_buf(),
                block_size: 128 * 1024,
                clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
                pack_index_cache: None,
                max_s3_uploads: 0,
                max_s3_downloads: 0,
                default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
                ublk_nr_queues: 1,
                ublk_max_devices: None,
                nbd_dead_conn_timeout: 0,
                max_exports: 10_000,
                base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
                profile: None,
            })
            .await
            .expect("failed to create test router"),
        )
    }

    /// Full HTTP-stack verification of Stage 2b: when `save_export` fails
    /// after `create_export` succeeded, the PUT must respond 503 AND clear
    /// the in-memory entry so a subsequent retry re-runs from scratch.
    ///
    /// Without the fix, the second PUT would hit `create_export`'s
    /// idempotency check, return 200 immediately, and S3 would still have
    /// no export.json — silent data loss on the next daemon restart.
    #[tokio::test]
    async fn test_put_503_on_save_failure_cleans_up_and_retry_succeeds() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;

        // Arm the failure: the definition's PUT (save_export) returns Err; the volume's head is already written and is unwound.
        store
            .fail_definition_puts
            .store(1, std::sync::atomic::Ordering::SeqCst);
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "save_export failure must surface as 503"
        );

        // In-memory state must be gone. The bug: without cleanup_failed_create
        // the export sits in `self.exports` and GET would return 200.
        let resp = request(&router, Method::GET, "/api/exports/vol1", None).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "in-memory state must be torn down after save_export failure"
        );

        // S3 recovers — retry succeeds. This is the "idempotent retry actually
        // works" assertion: without cleanup, this PUT would hit the idempotency
        // check and 200 with no S3 write.
        store.set_fail(false);
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "retry after S3 recovery must re-run create_export and save_export"
        );

        // Confirm the export now exists in-memory.
        let resp = request(&router, Method::GET, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// A create that wrote its manifest and then fails (here: the definition cannot be saved) leaves nothing in the store: the unwind (the volume
    /// has no definition, so no later purge can find a custom pool) deletes the manifest the create wrote. `exports/{pool}/manifests/{name}`
    /// stayed in S3 for ever when only the in-memory export was torn down. (A PUT that errored after it landed is owned by the content store.)
    #[tokio::test]
    async fn a_create_whose_definition_save_fails_leaves_no_object() {
        use futures::TryStreamExt;
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;

        store
            .fail_definition_puts
            .store(1, std::sync::atomic::Ordering::SeqCst);
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "the definition save's error is the create's"
        );
        assert_eq!(
            store
                .fail_definition_puts
                .load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the PUT was injected"
        );

        let left: Vec<object_store::ObjectMeta> =
            object_store::ObjectStore::list(store.as_ref(), None)
                .try_collect()
                .await
                .unwrap();
        let left: Vec<_> = left.iter().map(|m| m.location.to_string()).collect();
        assert!(
            left.is_empty(),
            "a failed create left objects in the store: {left:?}"
        );

        // The retry creates the volume afresh.
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    async fn keys(store: &PutFailingStore) -> Vec<String> {
        use futures::TryStreamExt;
        let all: Vec<object_store::ObjectMeta> = object_store::ObjectStore::list(store, None)
            .try_collect()
            .await
            .unwrap();
        all.iter().map(|m| m.location.to_string()).collect()
    }

    /// The purge of a failed create fails (a DELETE error): the failure is counted and returned, and the manifest stays for the purge of the
    /// name (`purge_absent_export`: a name with no definition), which deletes it. A failed unwind is never a quiet leak.
    #[tokio::test]
    async fn a_failed_unwind_purge_is_counted_and_left_to_the_purge_of_the_name() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;

        store
            .fail_definition_puts
            .store(1, std::sync::atomic::Ordering::SeqCst);
        store
            .fail_manifest_deletes
            .store(100, std::sync::atomic::Ordering::SeqCst); // an outage: past the delete's bounded retry
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let left = keys(&store).await;
        assert!(
            left.iter()
                .any(|k| k.ends_with(&format!("/{}", crate::head::key_of("vol1")))),
            "the failed purge left the manifest: {left:?}"
        );
        assert!(
            router.unsaved_unwind_failures() >= 1,
            "the failure is counted"
        );
        store
            .fail_manifest_deletes
            .store(0, std::sync::atomic::Ordering::SeqCst); // the outage ends

        // The create's token: a head the unwind could not delete is unclaimed (an uncut head takes no claim) and holds the creator's token, so a
        // tokenless purge is fenced as it is for any held volume; the owed sweep and instd purge with the token.
        let resp = request(
            &router,
            Method::DELETE,
            "/api/exports/vol1?purge=true&generation=1&lease_revision=1",
            None,
        )
        .await;
        let status = resp.status();
        let body = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .map(|b| b.to_bytes())
            .unwrap_or_default();
        assert!(
            status.is_success(),
            "{status} {}",
            String::from_utf8_lossy(&body)
        );
        assert!(
            keys(&store).await.is_empty(),
            "the purge left objects: {:?}",
            keys(&store).await
        );
    }

    /// The unwind of a failed create cannot delete its manifest (the store 503s past its retries): the cleanup is owed, counted, and journaled,
    /// and a later pass finishes it, also in a process that started after the failure (a restart over the same cache dir). Red under
    /// `mut_owed_forgets_failed` (the failed cleanup leaves the books and the manifest stays for ever).
    #[tokio::test]
    async fn a_failed_unwind_is_owed_and_a_later_pass_finishes_it() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;

        store
            .fail_definition_puts
            .store(1, std::sync::atomic::Ordering::SeqCst);
        store
            .fail_manifest_deletes
            .store(100, std::sync::atomic::Ordering::SeqCst); // an outage: past the delete's bounded retry
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            keys(&store)
                .await
                .iter()
                .any(|k| k.ends_with(&format!("/{}", crate::head::key_of("vol1")))),
            "the failed purge left the manifest"
        );
        assert_eq!(
            router.owed_cleanups(),
            1,
            "the failed cleanup is owed, not left to a purge nobody may send"
        );

        // A restart over the same cache dir resumes it, and its pass deletes the manifest.
        store
            .fail_manifest_deletes
            .store(0, std::sync::atomic::Ordering::SeqCst); // the outage ends
        drop(router);
        let restarted = create_test_router_with_store(&temp, store.clone()).await;
        assert_eq!(
            restarted.owed_cleanups(),
            1,
            "the journal survives the restart"
        );
        restarted.settle_owed().await;
        assert!(
            keys(&store).await.is_empty(),
            "the pass left objects: {:?}",
            keys(&store).await
        );
        assert_eq!(
            restarted.owed_cleanups(),
            0,
            "a finished cleanup leaves the books"
        );
        assert_eq!(restarted.owed_journal_failures(), 0);
        let again = create_test_router_with_store(&temp, store.clone()).await;
        assert_eq!(again.owed_cleanups(), 0, "and its journal entry");
    }

    /// A purge whose manifest DELETE fails answers an error and leaves the export's definition (the retry handle); if the caller never retries,
    /// the owed purge is finished by a later pass with the token it was admitted with.
    #[tokio::test]
    async fn a_failed_purge_is_owed_and_a_later_pass_finishes_it() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        store
            .fail_manifest_deletes
            .store(100, std::sync::atomic::Ordering::SeqCst); // an outage: past the delete's bounded retry
        let resp = request(
            &router,
            Method::DELETE,
            "/api/exports/vol1?purge=true&generation=1&lease_revision=1",
            None,
        )
        .await;
        assert!(
            !resp.status().is_success(),
            "the purge could not finish: {}",
            resp.status()
        );
        assert_eq!(router.owed_cleanups(), 1);
        assert!(!keys(&store).await.is_empty());

        // The first replay fails too (the store still 503s): the entry stays, is counted, and waits before the next attempt.
        store
            .fail_manifest_deletes
            .store(100, std::sync::atomic::Ordering::SeqCst); // an outage: past the delete's bounded retry
        router.settle_owed().await;
        assert_eq!(
            (router.owed_cleanups(), router.owed_attempts_total()),
            (1, 1)
        );
        router.settle_owed().await;
        assert_eq!(
            router.owed_attempts_total(),
            1,
            "an entry still inside its wait was attempted again"
        );
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        store
            .fail_manifest_deletes
            .store(0, std::sync::atomic::Ordering::SeqCst); // the outage ends

        router.settle_owed().await;
        assert!(
            keys(&store).await.is_empty(),
            "the pass left objects: {:?}",
            keys(&store).await
        );
        assert_eq!(router.owed_cleanups(), 0);
        assert_eq!(router.owed_attempts_total(), 2);
    }

    fn blank_config() -> crate::config::ExportConfig {
        crate::config::ExportConfig {
            name: "vol1".to_string(),
            size_gb: 0.01,
            s3_prefix: None,
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        }
    }

    /// An attempt as the handler runs it: begin, create, stamp, seize. Its manifest carries its nonce.
    async fn attempt_through_seize(
        router: &Arc<ExportRouter>,
    ) -> crate::block::router::UnsavedAttempt {
        let a = router.begin_unsaved("vol1", "vol1", 1, 1);
        router
            .create_export(blank_config(), false, None, None)
            .await
            .unwrap();
        router.stamp_writer("vol1", &a);
        assert_eq!(
            router
                .enforce_attach_fence("vol1", 1, 1, None)
                .await
                .unwrap(),
            crate::block::fence::Fence::Grant
        );
        a
    }

    /// `defined` is read before the attach: a definition saved for the name by the time of the purge (another node's equal-token save) is not
    /// purged. The unwind re-reads it (`attach_kernel::unwind_purge`).
    #[tokio::test]
    async fn an_unwind_never_purges_a_volume_defined_since_the_attach_began() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let a = attempt_through_seize(&router).await;
        // Another writer saves the definition under the same token, after `defined` was read as false.
        router.save_export(&blank_config()).await.unwrap();

        router
            .unwind_failed_create("vol1", "nbd", Some(&a))
            .await
            .unwrap();
        let left = keys(&store).await;
        assert!(
            left.iter()
                .any(|k| k.ends_with(&format!("/{}", crate::head::key_of("vol1")))),
            "a defined volume's manifest was purged: {left:?}"
        );
        assert!(
            left.iter().any(|k| k.ends_with("/vol1/export.json")),
            "its definition was purged: {left:?}"
        );
    }

    /// The reviewer's race: attempt A's unwind runs after a same-token attempt B has written the manifest. A's claim reads a manifest that
    /// carries B's nonce, so nothing of B's is deleted. Red under `mut_unwind_ignores_identity` (an equal token is admitted, and A purges B's
    /// live volume).
    #[tokio::test]
    async fn an_unwind_never_purges_a_live_same_token_attach() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let a = router.begin_unsaved("vol1", "vol1", 1, 1);
        // B: a live attempt, its manifest PUT by the seize.
        let _b = attempt_through_seize(&router).await;

        let _ = router.unwind_failed_create("vol1", "nbd", Some(&a)).await;
        let left = keys(&store).await;
        assert!(
            left.iter()
                .any(|k| k.ends_with(&format!("/{}", crate::head::key_of("vol1")))),
            "B's live manifest was purged: {left:?}"
        );
    }

    /// The mapping a full ublk server takes to the wire: 507 `ublk_capacity`, and any other
    /// registration failure a 500. Neither is ever a 201.
    #[cfg(target_os = "linux")]
    #[test]
    fn device_registration_failures_are_never_a_created() {
        let full = RouterError::DeviceCapacity {
            name: "v".into(),
            held: 4,
            need: 1,
            capacity: 4,
        };
        assert_eq!(
            device_error_response("v", &full).status(),
            StatusCode::INSUFFICIENT_STORAGE
        );
        let other = RouterError::Io(std::io::Error::other("boom"));
        assert_eq!(
            device_error_response("v", &other).status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    /// A full ublk server fails the PUT with 507 and leaves nothing behind: no deviceless export,
    /// stats at the cap, and a delete frees a slot. Needs root and /dev/ublk-control; fails (never
    /// skips) without them. Run: `sudo -E cargo test -p glidefs --lib ublk_capacity -- --ignored`.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs root and /dev/ublk-control"]
    async fn ublk_capacity_is_a_507_not_a_deviceless_201() {
        assert!(
            ExportRouter::device_available("ublk")
                && std::fs::File::open("/dev/ublk-control").is_ok(),
            "needs root and /dev/ublk-control"
        );
        let temp = TempDir::new().unwrap();
        let s3: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let router = Arc::new(
            ExportRouter::new(RouterConfig {
                object_store: s3,
                db_path: "test".to_string(),
                cache_dir: temp.path().to_path_buf(),
                block_size: 128 * 1024,
                clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
                pack_index_cache: None,
                max_s3_uploads: 0,
                max_s3_downloads: 0,
                default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
                ublk_nr_queues: 1,
                ublk_max_devices: Some(UBLK_CAP),
                nbd_dead_conn_timeout: 0,
                max_exports: 10_000,
                base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
                profile: None,
            })
            .await
            .unwrap(),
        );
        // A failed assertion must not strand kernel devices (user-recovery parks them), so the
        // checks run in a task and every export is deleted whatever they did.
        let checks = tokio::spawn(ublk_capacity_checks(Arc::clone(&router)));
        let result = checks.await;
        for i in 0..=UBLK_CAP {
            request(
                &router,
                Method::DELETE,
                &format!("/api/exports/cap-{i}"),
                None,
            )
            .await;
        }
        if let Err(e) = result {
            std::panic::resume_unwind(e.into_panic());
        }
    }

    #[cfg(all(target_os = "linux", feature = "ublk"))]
    const UBLK_CAP: usize = 16;

    /// The pool counts queue slots, not devices: with 16 slots, a 4-queue device takes four of them, so three 4-queue devices and four 1-queue
    /// devices fill it, and a fifth 1-queue device (or a second 4-queue one past 12 slots) is refused 507. `ublk_queues` is the stats' count.
    /// Needs root and /dev/ublk-control; fails (never skips) without them. Run: `sudo -E cargo test -p glidefs --lib ublk_queue_slots -- --ignored`.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs root and /dev/ublk-control"]
    async fn ublk_queue_slots_are_what_the_pool_counts() {
        assert!(
            ExportRouter::device_available("ublk")
                && std::fs::File::open("/dev/ublk-control").is_ok(),
            "needs root and /dev/ublk-control"
        );
        let temp = TempDir::new().unwrap();
        let s3: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let router = Arc::new(
            ExportRouter::new(RouterConfig {
                object_store: s3,
                db_path: "test".to_string(),
                cache_dir: temp.path().to_path_buf(),
                block_size: 128 * 1024,
                clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
                pack_index_cache: None,
                max_s3_uploads: 0,
                max_s3_downloads: 0,
                default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
                ublk_nr_queues: 1,
                ublk_max_devices: Some(UBLK_CAP),
                nbd_dead_conn_timeout: 0,
                max_exports: 10_000,
                base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
                profile: None,
            })
            .await
            .unwrap(),
        );
        let checks = tokio::spawn(ublk_queue_slot_checks(Arc::clone(&router)));
        let result = checks.await;
        for i in 0..8 {
            request(
                &router,
                Method::DELETE,
                &format!("/api/exports/q-{i}"),
                None,
            )
            .await;
        }
        if let Err(e) = result {
            std::panic::resume_unwind(e.into_panic());
        }
    }

    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn ublk_queue_slot_checks(router: Arc<ExportRouter>) {
        let put = |i: usize, queues: u16| {
            let router = Arc::clone(&router);
            async move {
                let body =
                    format!(r#"{{"size_gb": 0.01, "transport": "ublk", "ublk_queues": {queues}}}"#);
                request(
                    &router,
                    Method::PUT,
                    &format!("/api/exports/q-{i}"),
                    Some(&body),
                )
                .await
            }
        };
        for i in 0..3 {
            let r = put(i, 4).await;
            let status = r.status();
            assert_eq!(
                status,
                StatusCode::CREATED,
                "4-queue device {i}: {}",
                body_json(r).await
            );
        }
        let stats = body_json(request(&router, Method::GET, "/api/stats", None).await).await;
        assert_eq!(
            stats["ublk_queues"], 12,
            "three 4-queue devices hold 12 slots, not 3"
        );
        // Past the per-device cap is the caller's mistake, not a full pool.
        let r = put(3, 5).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        // Four 1-queue devices fit in the 4 free slots.
        for i in 3..7 {
            let r = put(i, 1).await;
            let status = r.status();
            assert_eq!(
                status,
                StatusCode::CREATED,
                "1-queue device {i}: {}",
                body_json(r).await
            );
        }
        let r = put(7, 1).await;
        assert_eq!(
            r.status(),
            StatusCode::INSUFFICIENT_STORAGE,
            "16 of 16 slots held"
        );
        let r = put(7, 4).await;
        assert_eq!(
            r.status(),
            StatusCode::INSUFFICIENT_STORAGE,
            "a 4-queue device does not fit either, and leaves nothing behind"
        );
        let stats = body_json(request(&router, Method::GET, "/api/stats", None).await).await;
        assert_eq!(stats["ublk_queues"], 16);
        assert_eq!(stats["ublk_queue_capacity"], 16);
        // Zero queues is the caller's mistake, not a device.
        let r = put(7, 0).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    }

    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn ublk_capacity_checks(router: Arc<ExportRouter>) {
        const CAP: usize = UBLK_CAP;
        const TRIES: usize = CAP + 4;
        let put = |i: usize| {
            let router = Arc::clone(&router);
            async move {
                request(
                    &router,
                    Method::PUT,
                    &format!("/api/exports/cap-{i}"),
                    Some(r#"{"size_gb": 0.01, "transport": "ublk"}"#),
                )
                .await
            }
        };
        let mut created = 0;
        for i in 0..TRIES {
            let resp = put(i).await;
            let status = resp.status();
            let body = body_json(resp).await;
            if i < CAP {
                assert_eq!(status, StatusCode::CREATED, "export {i}: {body}");
                let dev = body["device"].as_str().unwrap_or_default();
                assert!(
                    dev.starts_with("/dev/ublkb"),
                    "export {i} created without a device: {body}"
                );
                created += 1;
            } else {
                assert_eq!(
                    status,
                    StatusCode::INSUFFICIENT_STORAGE,
                    "export {i} past the cap: {body}"
                );
                assert!(
                    body["error"].as_str().unwrap().starts_with("ublk_capacity"),
                    "{body}"
                );
            }
        }
        assert_eq!(created, CAP);

        let listed = body_json(request(&router, Method::GET, "/api/exports", None).await).await;
        assert_eq!(
            listed["exports"].as_array().unwrap().len(),
            CAP,
            "refused exports must not stay registered"
        );
        let stats = body_json(request(&router, Method::GET, "/api/stats", None).await).await;
        assert_eq!(stats["ublk_queues"], CAP, "one queue each");
        assert_eq!(stats["ublk_queue_capacity"], CAP);

        // Free one: the next PUT, which was refused before, now gets a device.
        let resp = request(&router, Method::DELETE, "/api/exports/cap-0", None).await;
        assert!(resp.status().is_success(), "{}", resp.status());
        let resp = put(CAP).await;
        let status = resp.status();
        let body = body_json(resp).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        assert!(
            body["device"]
                .as_str()
                .unwrap_or_default()
                .starts_with("/dev/ublkb"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn test_get_existing_export() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(&router, Method::GET, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_get_missing_export_returns_404() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::GET, "/api/exports/nope", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_list_exports() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(&router, Method::GET, "/api/exports", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_delete_export() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(&router, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_delete_with_purge() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(
            &router,
            Method::DELETE,
            "/api/exports/vol1?purge=true",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// Theorem W (`export_lifecycle::mutation_gate`, `mut_purge_admits_stale`, `mut_promote_admits_stale`): a purge or promote carrying a token
    /// below the store's is refused (409) and changes nothing; at the store's token it is admitted.
    #[tokio::test]
    async fn test_a_stale_token_cannot_purge_or_promote() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 5, "lease_revision": 2}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        for url in [
            "/api/exports/vol1?purge=true",
            "/api/exports/vol1?purge=true&generation=5&lease_revision=1",
            "/api/exports/vol1?purge=true&generation=4&lease_revision=9",
        ] {
            let resp = request(&router, Method::DELETE, url, None).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT, "{url}");
        }
        for url in [
            "/api/exports/vol1/promote",
            "/api/exports/vol1/promote?generation=5&lease_revision=1",
        ] {
            let resp = request(&router, Method::POST, url, None).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT, "{url}");
        }
        let resp = request(&router, Method::GET, "/api/exports/vol1", None).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "the refused purge deleted nothing"
        );

        let resp = request(
            &router,
            Method::POST,
            "/api/exports/vol1/promote?generation=5&lease_revision=2",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = request(
            &router,
            Method::DELETE,
            "/api/exports/vol1?purge=true&generation=5&lease_revision=2",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// A data volume's life as instd drives it, on two nodes sharing one store: created with `kind: data_volume`, tagged under its own
    /// name and parked on node A; re-attached on A without a kind (the marker is sticky) and parked again; purged from node B, which never
    /// held it. The kind is in the definition and `GET /api/resolve` answers it; the purge deletes the volume's own image-index entry
    /// (`purge_gate::image_entry_goes`, `mut_purge_gate_skips_image_index`) and its definition, and leaves another volume's entry.
    #[tokio::test]
    async fn a_purge_of_a_parked_volume_deletes_its_own_image_entry() {
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        async fn kind_of(router: &Arc<ExportRouter>, name: &str) -> Option<ExportKind> {
            let resp = request(router, Method::GET, &format!("/api/exports/{name}"), None).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let r: ExportInfoResponse =
                serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            r.kind
        }
        for name in ["vol1", "vol2"] {
            let resp = request(
                &node_a,
                Method::PUT,
                &format!("/api/exports/{name}"),
                Some(r#"{"size_gb": 0.01, "kind": "data_volume"}"#),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::CREATED);
            let resp = request(
                &node_a,
                Method::POST,
                &format!("/api/exports/{name}/tag"),
                Some(&format!(r#"{{"tag": "{name}"}}"#)),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
            // The tag writes no index entry now; the entry a release before this one wrote for it is what the purge still cleans.
            node_a
                .save_image_entry(&crate::block::registry::ImageEntry::new(name, name, name))
                .await
                .unwrap();
            let resp = request(
                &node_a,
                Method::DELETE,
                &format!("/api/exports/{name}"),
                None,
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
        }
        assert_eq!(
            kind_of(&node_b, "vol1").await,
            Some(ExportKind::DataVolume),
            "the definition records the kind"
        );

        // A re-attach that declares no kind keeps the stored one.
        let resp = request(
            &node_a,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert!(resp.status().is_success(), "{}", resp.status());
        // So does a resize, which rewrites the definition.
        let resp = request(
            &node_a,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.02}"#),
        )
        .await;
        assert!(resp.status().is_success(), "{}", resp.status());
        let resp = request(&node_a, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            kind_of(&node_b, "vol1").await,
            Some(ExportKind::DataVolume),
            "a re-attach and a resize keep the kind"
        );

        let resp = request(
            &node_b,
            Method::DELETE,
            "/api/exports/vol1?purge=true",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = request(&node_b, Method::GET, "/api/images/vol1", None).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "the purge deleted the volume's own image-index entry"
        );
        assert!(
            node_b.resolve_export("vol1").await.unwrap().is_none(),
            "and its definition"
        );
        let resp = request(&node_b, Method::GET, "/api/images/vol2", None).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "another volume's entry stays"
        );
        assert_eq!(kind_of(&node_b, "vol2").await, Some(ExportKind::DataVolume));

        // A purge again is idempotent.
        let resp = request(
            &node_b,
            Method::DELETE,
            "/api/exports/vol1?purge=true",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// A holder that was fenced out cannot name a manifest: node B takes the volume at a newer generation, then node A's tag (its own name, which is
    /// the live manifest, and another name, which nobody CASes) is `409`, counted, and writes nothing; the holder's own tag still lands. Red under
    /// `mut_tag_unconditional`.
    #[tokio::test]
    async fn a_fenced_holders_tag_is_refused_409_and_writes_nothing() {
        use futures::TryStreamExt;
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let put = |g: u32| format!(r#"{{"size_gb": 0.01, "generation": {g}}}"#);
        assert_eq!(
            request(&node_a, Method::PUT, "/api/exports/vol1", Some(&put(5)))
                .await
                .status(),
            StatusCode::CREATED
        );
        assert_eq!(
            request(&node_b, Method::PUT, "/api/exports/vol1", Some(&put(6)))
                .await
                .status(),
            StatusCode::CREATED
        );
        let before: Vec<String> = shared
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        let refused = crate::head::tag_fenced_total();
        for tag in ["vol1", "rel"] {
            let resp = request(
                &node_a,
                Method::POST,
                "/api/exports/vol1/tag",
                Some(&format!(r#"{{"tag": "{tag}"}}"#)),
            )
            .await;
            assert_eq!(
                resp.status(),
                StatusCode::CONFLICT,
                "a fenced holder's tag `{tag}` is refused"
            );
        }
        assert_eq!(
            crate::head::tag_fenced_total(),
            refused + 2,
            "each refusal is counted"
        );
        let after: Vec<String> = shared
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(before, after, "a refused tag writes nothing");
        let resp = request(
            &node_b,
            Method::POST,
            "/api/exports/vol1/tag",
            Some(r#"{"tag": "vol1"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK, "the holder's own tag lands");
    }

    /// A purge carrying the overriding token `(u64::MAX, u64::MAX)` (instd's `datavolume:` delete) claims a volume a zombie still holds on
    /// another node at a fenced token: the purge goes through, and afterwards the zombie's drain (its manifest sync) and its release are
    /// refused or write nothing, so no key of the volume is re-created in the store (`manifest_publish::on_conflict`: a purged object is `Gone`).
    #[tokio::test]
    async fn a_maximal_purge_fences_a_zombie_holder_and_nothing_recreates_the_volume() {
        use futures::TryStreamExt;
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let zombie = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let purger = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(
            &zombie,
            Method::PUT,
            "/api/exports/vol1",
            Some(
                r#"{"size_gb": 0.01, "generation": 5, "lease_revision": 3, "kind": "data_volume"}"#,
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(
            &zombie,
            Method::POST,
            "/api/exports/vol1/tag",
            Some(r#"{"tag": "vol1"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // A token-0 purge is refused by the holder's token; the maximal one is admitted.
        let resp = request(
            &purger,
            Method::DELETE,
            "/api/exports/vol1?purge=true",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let max = format!(
            "/api/exports/vol1?purge=true&generation={}&lease_revision={}",
            u64::MAX,
            u64::MAX
        );
        let resp = request(&purger, Method::DELETE, &max, None).await;
        assert_eq!(resp.status(), StatusCode::OK);

        // The zombie writes and drains: the manifest it read is gone, so its sync is refused and nothing is published.
        let handler = zombie.get_handler("vol1").await.unwrap();
        let _ = handler.write(0, &[0xAB; 4096], false).await;
        drop(handler); // a reference held past the teardown makes any removal owed
        let resp = request(&zombie, Method::POST, "/api/exports/vol1/drain", None).await;
        assert!(
            !resp.status().is_success(),
            "a fenced zombie's drain must be refused, got {}",
            resp.status()
        );
        // A retaining release answers promptly (a purged manifest ends the drain as a superseded holder's does) and, with a write it could
        // not commit, reports no detach: it writes nothing.
        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            request(&zombie, Method::DELETE, "/api/exports/vol1", None),
        )
        .await
        .expect("a purged volume's release must end promptly, not retry the drain");
        assert!(
            !resp.status().is_success(),
            "a detach owing an uncommittable write is not reported, got {}",
            resp.status()
        );
        // What instd does for a volume whose lineage is gone: purge this node's copy. No definition is left, so nothing is claimed.
        let resp = request(
            &zombie,
            Method::DELETE,
            "/api/exports/vol1?purge=true",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            zombie.get_export_info("vol1").await.is_none(),
            "export dropped"
        );
        assert!(
            !temp_a.path().join("vol1.cache").exists(),
            "the zombie's local cache file is gone"
        );

        let keys: Vec<String> = shared
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        // A pack the zombie uploaded before its publish was refused is garbage by the slot rule (no root names it, its incarnation has no head):
        // a purge deletes no pack (D13) and the `p/` collector reclaims it. Every other key family of the volume stays gone.
        let named: Vec<&String> = keys
            .iter()
            .filter(|k| {
                !k.contains("/chunks/")
                    && !k.contains("/p/")
                    && !k.ends_with(".purged")
                    && k.contains("vol1")
            })
            .collect();
        assert!(
            named.is_empty(),
            "no key of the purged volume is re-created: {named:?}"
        );
        assert!(purger.resolve_export("vol1").await.unwrap().is_none());
    }

    /// An export created without a kind records none, and its resolve answer carries none: instd's `datavolume:` delete refuses it.
    #[tokio::test]
    async fn an_export_created_without_a_kind_records_none() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vm1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::GET, "/api/exports/vm1", None).await;
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(v.get("kind").is_none(), "{v}");
    }

    #[tokio::test]
    async fn test_drain_missing_export_returns_404() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::POST, "/api/exports/nope/drain", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_invalid_export_name_returns_400() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/-bad-name",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_invalid_size_returns_400() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": -1.0}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_ublk_transport_unavailable_returns_400() {
        // On macOS (test platform), ublk is never available.
        if ExportRouter::device_available("ublk") {
            return; // Skip on Linux+ublk builds where it would succeed.
        }
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "transport": "ublk"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_invalid_transport_returns_400() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "transport": "scsi"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_nbd_transport_accepted() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "transport": "nbd"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn test_invalid_json_returns_400() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some("not json")).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_metrics_endpoint() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::GET, "/metrics", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    // =========================================================================
    // Drain / Promote / Snapshot endpoint tests
    // =========================================================================

    #[tokio::test]
    async fn test_drain_export_success() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(&router, Method::POST, "/api/exports/vol1/drain", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_promote_export_success() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        // Create a readonly export
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "readonly": true}"#),
        )
        .await;

        let resp = request(&router, Method::POST, "/api/exports/vol1/promote", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_promote_nonexistent_export_returns_404() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::POST, "/api/exports/nope/promote", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_promote_base_lifecycle() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        let resp = request(&router, Method::POST, "/api/exports/vol1/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let snap: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let sequence = snap["sequence"].as_u64().unwrap();

        // Promote the snapshot to a base manifest.
        let promote_body = format!(r#"{{"base_name": "rootfs-test", "sequence": {sequence}}}"#);
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/vol1/promote-base",
            Some(&promote_body),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // The promoted base is visible to the manifest HEAD endpoint.
        let resp = request(
            &router,
            Method::HEAD,
            "/api/manifests/vol1/bases/rootfs-test",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // Idempotent re-promote.
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/vol1/promote-base",
            Some(&promote_body),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // Missing snapshot sequence → 404, nothing published.
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/vol1/promote-base",
            Some(r#"{"base_name": "rootfs-bad", "sequence": 999}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_promote_base_invalid_body_returns_400() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/vol1/promote-base",
            Some("not json"),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_profile_disabled_returns_503() {
        // Test routers have no [profile] config — the POST must be rejected
        // with an explanatory 503, not spawn anything.
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::POST, "/api/profile/pfx/base1", Some("{}")).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_profile_status_unknown_returns_404() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        // No in-flight task and no .boot-set.meta sidecar → 404.
        let resp = request(&router, Method::GET, "/api/profile/pfx/base1", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    /// A snapshot's size comes from its own manifest, so it answers after the
    /// export is gone, and a snapshot that does not exist is a 404.
    #[tokio::test]
    async fn test_snapshot_stored_bytes_outlives_the_export() {
        use http_body_util::BodyExt;
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        let resp = request(&router, Method::POST, "/api/exports/vol1/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let seq = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["sequence"]
            .as_u64()
            .unwrap();

        let size = |resp: Response<BoxBody>| async move {
            assert_eq!(resp.status(), StatusCode::OK);
            let b = resp.into_body().collect().await.unwrap().to_bytes();
            serde_json::from_slice::<serde_json::Value>(&b).unwrap()
        };
        let uri = format!("/api/exports/vol1/snapshots/{seq}");
        let live = size(request(&router, Method::GET, &uri, None).await).await;
        assert_eq!(
            live["stored_bytes"], 0,
            "a blank volume stores nothing: {live}"
        );

        let gone = request(&router, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(gone.status(), StatusCode::OK);
        let after = size(request(&router, Method::GET, &uri, None).await).await;
        assert_eq!(
            after["stored_bytes"], 0,
            "still answers with the export released"
        );

        let missing = request(
            &router,
            Method::GET,
            "/api/exports/vol1/snapshots/9999",
            None,
        )
        .await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        let bad = request(&router, Method::GET, "/api/exports/vol1/snapshots/x", None).await;
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_snapshot_export_success() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(&router, Method::POST, "/api/exports/vol1/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// `POST .../snapshot {"owner"}` is idempotent per owner and `GET .../snapshot-owners/{owner}` lists by it.
    #[tokio::test]
    async fn test_snapshot_owner_is_idempotent_and_listed() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let body = Some(r#"{"owner":"cap-1"}"#);
        let a = body_json(request(&router, Method::POST, "/api/exports/vol1/snapshot", body).await)
            .await;
        let b = body_json(request(&router, Method::POST, "/api/exports/vol1/snapshot", body).await)
            .await;
        assert_eq!(
            a["sequence"], b["sequence"],
            "the same owner's retry is one cut"
        );

        let mine = body_json(
            request(
                &router,
                Method::GET,
                "/api/exports/vol1/snapshot-owners/cap-1",
                None,
            )
            .await,
        )
        .await;
        assert_eq!(mine, serde_json::json!([a["sequence"]]));
        let other = body_json(
            request(
                &router,
                Method::GET,
                "/api/exports/vol1/snapshot-owners/cap-2",
                None,
            )
            .await,
        )
        .await;
        assert_eq!(other, serde_json::json!([]));

        let bad = request(
            &router,
            Method::POST,
            "/api/exports/vol1/snapshot",
            Some(r#"{"owner":"a/b"}"#),
        )
        .await;
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_snapshot_nonexistent_export_returns_404() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::POST, "/api/exports/nope/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_delete_snapshot_invalid_sequence_returns_400() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(
            &router,
            Method::DELETE,
            "/api/exports/vol1/snapshots/not-a-number",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_api_fork_from_snapshot() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;

        // Create source volume.
        request(
            &router,
            Method::PUT,
            "/api/exports/source",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        // Snapshot it → GlideFS assigns a stable snapshot id.
        let resp = request(&router, Method::POST, "/api/exports/source/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let snap = body_json(resp).await;
        let id = snap["snapshot_id"]
            .as_str()
            .expect("snapshot response carries a stable snapshot_id")
            .to_string();

        // Fork a new volume from the snapshot by logical id alone — no pool,
        // no manifest, no sequence.
        let body = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{}"}}"#, id);
        let resp = request(&router, Method::PUT, "/api/exports/fork1", Some(&body)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        // fork1 was placed in source's pool for CoW sharing.
        assert_eq!(
            body_json(request(&router, Method::GET, "/api/exports/fork1", None).await).await["pool"],
            "source"
        );
    }

    /// A fork into a NEW name has no prior owner: it must not inherit its source's fence stamp, or a child whose placement
    /// generation is below the source's is refused (409) on the attach of a volume nobody else can hold.
    #[tokio::test]
    async fn test_fork_into_a_new_name_starts_unfenced() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        // The source is owned at (5, 2).
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/source",
            Some(r#"{"size_gb": 0.01, "generation": 5, "lease_revision": 2}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/source/snapshot", None).await;
        let id = body_json(resp).await["snapshot_id"]
            .as_str()
            .unwrap()
            .to_string();

        // A child at generation 1 forks it: granted, and owned at its own token, not the source's.
        let body = format!(
            r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 1, "lease_revision": 1}}"#
        );
        let resp = request(&router, Method::PUT, "/api/exports/child", Some(&body)).await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "a fork into a new name is not fenced by its source's stamp"
        );
        let info = body_json(request(&router, Method::GET, "/api/exports/child", None).await).await;
        assert_eq!(info["generation"], 1);
        assert_eq!(info["lease_revision"], 1);

        // A fork with no token at all starts unstamped (granted against (0,0)).
        let body = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}"}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/child2", Some(&body)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        // The source itself is untouched: a lower token is still refused there.
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/source",
            Some(r#"{"size_gb": 0.01, "generation": 1}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CONFLICT,
            "the source keeps its own fence"
        );
    }

    /// A reconstitute into the SAME name (instd's purge re-attaches a parked volume from its own manifest) keeps the stamp:
    /// the volume has an owner, and a lower token must still be refused.
    #[tokio::test]
    async fn test_same_name_reconstitute_keeps_the_stamp() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "generation": 5}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        // Park it: the export goes, the manifest stays, stamped.
        let resp = request(&router, Method::DELETE, "/api/exports/vol1", None).await;
        assert!(resp.status().is_success());
        // Reconstitute it from its own manifest at a lower generation: refused.
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "from": "volume:vol1", "generation": 3}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CONFLICT,
            "a same-name fork keeps the stamp, so the lower token is fenced"
        );
        // At the owning generation it is granted.
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01, "from": "volume:vol1", "generation": 5}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn test_api_fork_from_image() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;

        // Create + snapshot a source volume, then promote the snapshot to a
        // named image — this registers the logical image index entry.
        request(
            &router,
            Method::PUT,
            "/api/exports/golden",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        let resp = request(&router, Method::POST, "/api/exports/golden/snapshot", None).await;
        let seq = body_json(resp).await["sequence"].as_u64().unwrap();
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/golden/promote-base",
            Some(&format!(
                r#"{{"sequence": {}, "base_name": "ubuntu"}}"#,
                seq
            )),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // The image is now resolvable by logical name.
        let resp = request(&router, Method::GET, "/api/images/ubuntu", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let img = body_json(resp).await;
        assert_eq!(img["pool"], "golden");
        assert_eq!(img["manifest"], "bases/ubuntu");

        // Fork a new volume from the image by logical name alone.
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vm1",
            Some(r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        // vm1 was placed in the image's pool (CoW sharing) and records lineage.
        assert_eq!(
            body_json(request(&router, Method::GET, "/api/exports/vm1", None).await).await["pool"],
            "golden"
        );
    }

    /// A fork is at least as large as its base whatever size_gb asked for. export.json must record the
    /// size the export really has, and recovery of an export.json that still says the request (written
    /// before this) must open the cache at the manifest's size, not refuse with "Cannot shrink device":
    /// that refusal failed the export's recovery on every restart and handoff.
    #[tokio::test]
    async fn test_fork_smaller_than_base_records_effective_size_and_recovers() {
        let temp = TempDir::new().unwrap();
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let mk = || {
            let store = Arc::clone(&store);
            let dir = temp.path().to_path_buf();
            async move {
                Arc::new(
                    ExportRouter::new(RouterConfig {
                        object_store: store,
                        db_path: "test".to_string(),
                        cache_dir: dir,
                        block_size: 128 * 1024,
                        clean_cache: Arc::new(SimpleBlockCache::new(64 * 1024 * 1024)),
                        pack_index_cache: None,
                        max_s3_uploads: 0,
                        max_s3_downloads: 0,
                        default_flush_threshold: crate::block::pack::DEFAULT_FLUSH_THRESHOLD,
                        ublk_nr_queues: 1,
                        ublk_max_devices: None,
                        nbd_dead_conn_timeout: 0,
                        max_exports: 10_000,
                        base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
                        profile: None,
                    })
                    .await
                    .unwrap(),
                )
            }
        };
        let r1 = mk().await;
        request(
            &r1,
            Method::PUT,
            "/api/exports/golden",
            Some(r#"{"size_gb": 0.1}"#),
        )
        .await;
        let resp = request(&r1, Method::POST, "/api/exports/golden/snapshot", None).await;
        let seq = body_json(resp).await["sequence"].as_u64().unwrap();
        let resp = request(
            &r1,
            Method::POST,
            "/api/exports/golden/promote-base",
            Some(&format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = request(
            &r1,
            Method::PUT,
            "/api/exports/vm1",
            Some(r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        let recorded = r1
            .discover_exports()
            .await
            .unwrap()
            .into_iter()
            .find(|c| c.name == "vm1")
            .expect("vm1's export.json");
        assert!(
            recorded.size_gb >= 0.0999,
            "export.json must record the 0.1 GB the fork really has, not the 0.01 requested: {}",
            recorded.size_gb
        );

        // An export.json from before the fix: the request, not the size.
        let mut legacy = recorded.clone();
        legacy.size_gb = 0.01;
        r1.save_export(&legacy).await.unwrap();
        r1.shutdown().await.unwrap();
        drop(r1);

        let r2 = mk().await;
        r2.create_export(legacy, false, None, None)
            .await
            .expect("recovery must open the cache at the manifest's size");
    }

    #[tokio::test]
    async fn test_a_tag_is_not_forkable_as_image() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;

        // Create a volume and tag its current manifest under a name.
        request(
            &router,
            Method::PUT,
            "/api/exports/work",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/work/tag",
            Some(r#"{"tag": "setup-v1"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // The tag is a pointer to the snapshot its cut landed (CT 3.5): an image-index entry of kind tag, resolvable by name, never a create source.
        let resp = request(&router, Method::GET, "/api/images/setup-v1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/deploy",
            Some(r#"{"size_gb": 0.01, "from": "image:setup-v1"}"#),
        )
        .await;
        assert!(
            resp.status().is_client_error(),
            "a tag is refused as a create source: {}",
            resp.status()
        );
    }

    // =========================================================================
    // Transport / device path response tests
    // =========================================================================

    #[tokio::test]
    async fn test_get_export_includes_transport_and_device() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(&router, Method::GET, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let info: ExportInfoResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(info.name, "vol1");
        assert_eq!(info.transport, "nbd");
        // On macOS: no kernel device manager, so device is None.
        // On Linux: would have a device path after registration.
    }

    #[tokio::test]
    async fn test_list_exports_includes_transport() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;

        let resp = request(&router, Method::GET, "/api/exports", None).await;
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let list: ListExportsResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(list.exports.len(), 1);
        assert_eq!(list.exports[0].transport, "nbd");
    }

    #[tokio::test]
    async fn test_put_idempotent_returns_export_info() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;

        // First PUT — creates
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let info: ExportInfoResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(info.transport, "nbd");

        // Second PUT — idempotent, returns ExportInfoResponse too
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let info: ExportInfoResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(info.name, "vol1");
        assert_eq!(info.transport, "nbd");
    }

    /// An object store that counts every request by (verb, key shape): the store a create or a delete cycle is measured against.
    /// A key's shape is the key with the export names replaced by `<n>`, so a count reads "one GET of an `export.json`".
    #[derive(Debug, Default)]
    struct CountingStore {
        inner: object_store::memory::InMemory,
        seen: std::sync::Mutex<Vec<(&'static str, String)>>,
        /// When set, a GET of a key containing the first string and a GET of a key containing the second wait for each other (2 s): the two
        /// reads are in flight together or the one that arrives first fails the request.
        rendezvous:
            std::sync::Mutex<Option<(&'static str, &'static str, Arc<tokio::sync::Barrier>)>>,
        /// Milliseconds every GET, HEAD and PUT waits before it is served: a stand-in for an S3 round trip.
        latency_ms: std::sync::atomic::AtomicU64,
        /// Body bytes of every GET that returned a body (a 304 returns none).
        get_bytes: std::sync::atomic::AtomicU64,
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore")
        }
    }

    impl CountingStore {
        async fn rtt(&self) {
            let ms = self.latency_ms.load(std::sync::atomic::Ordering::Relaxed);
            if ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
            }
        }
        fn note(&self, verb: &'static str, key: &object_store::path::Path) {
            self.seen.lock().unwrap().push((verb, key.to_string()));
        }
        /// Forget what was counted so far (the next phase starts at zero).
        fn reset(&self) {
            self.get_bytes
                .store(0, std::sync::atomic::Ordering::Relaxed);
            self.seen.lock().unwrap().clear();
        }
        /// Count of `verb` requests whose key contains `needle`.
        fn count(&self, verb: &str, needle: &str) -> usize {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .filter(|(v, k)| *v == verb && k.contains(needle))
                .count()
        }
        /// Index in the request log of the first `verb` request whose key contains `needle`.
        fn position(&self, verb: &str, needle: &str) -> Option<usize> {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .position(|(v, k)| *v == verb && k.contains(needle))
        }
        /// Take the boot-prefetch's requests out of the log and count them: the prefetch is a background task of the create (the
        /// `.boot-set` sidecar GET; this base has no chunks, so no index GETs), awaited by `settle_boot_prefetch` before this is called, so
        /// it never lands in another op's window.
        fn take_boot_prefetch(&self) -> Reqs {
            let mut seen = self.seen.lock().unwrap();
            let n = seen
                .iter()
                .filter(|(v, k)| *v == "GET" && k.ends_with(".boot-set"))
                .count();
            seen.retain(|(v, k)| !(*v == "GET" && k.ends_with(".boot-set")));
            (n, 0, 0, 0, 0, 0)
        }
        fn total(&self, verb: &str) -> usize {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .filter(|(v, _)| *v == verb)
                .count()
        }
        /// `verb key` lines, sorted, for a failure message and the before/after table.
        fn table(&self) -> String {
            let mut lines: Vec<String> = self
                .seen
                .lock()
                .unwrap()
                .iter()
                .map(|(v, k)| format!("{v} {k}"))
                .collect();
            lines.sort();
            lines.join("\n")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.note("PUT", location);
            self.rtt().await;
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.note("PUT", location);
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.note(if options.head { "HEAD" } else { "GET" }, location);
            let gate = self
                .rendezvous
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|(a, b, bar)| {
                    let k = location.to_string();
                    (!options.head && (k.contains(a) || k.contains(b))).then(|| Arc::clone(bar))
                });
            if let Some(bar) = gate {
                if tokio::time::timeout(std::time::Duration::from_secs(2), bar.wait())
                    .await
                    .is_err()
                {
                    return Err(object_store::Error::Generic {
                        store: "CountingStore",
                        source: "rendezvous: the other read was never started".into(),
                    });
                }
            }
            self.rtt().await;
            let head = options.head;
            let got = self.inner.get_opts(location, options).await;
            if let (Ok(r), false) = (&got, head) {
                self.get_bytes.fetch_add(
                    r.range.end - r.range.start,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            got
        }
        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            self.note("DELETE", location);
            self.inner.delete(location).await
        }
        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.note("LIST", &prefix.cloned().unwrap_or_default());
            self.inner.list(prefix)
        }
        fn list_with_offset(
            &self,
            prefix: Option<&object_store::path::Path>,
            offset: &object_store::path::Path,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.note("LIST", &prefix.cloned().unwrap_or_default());
            self.inner.list_with_offset(prefix, offset)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.note("LIST", &prefix.cloned().unwrap_or_default());
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.note("COPY", to);
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.note("COPY", to);
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// One restore-create (a fork of a snapshot) then its purge, against a counting store: the S3 requests of each, by verb and key.
    #[tokio::test]
    async fn s3_requests_of_a_fork_and_of_its_purge() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"]
            .as_str()
            .unwrap_or_else(|| panic!("snapshot reply: {body}"))
            .to_string();

        store.reset();
        // The name's definition and the source's index entry are read together: each GET waits for the other to be in flight, so a serial
        // resolve (`mut_serial_resolve`) fails its first read and the fork is not created.
        *store.rendezvous.lock().unwrap() = Some((
            "/fork1/export.json",
            "/ix/",
            Arc::new(tokio::sync::Barrier::new(2)),
        ));
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}"}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/fork1", Some(&from)).await;
        *store.rendezvous.lock().unwrap() = None;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "the fork's two reads are concurrent"
        );
        eprintln!("== FORK requests ==\n{}", store.table());
        // A new volume's definition is read once (`resolve_export`) and written once, create-only: no second read, no HEAD.
        assert_eq!(
            store.count("GET", "/fork1/export.json"),
            1,
            "{}",
            store.table()
        );
        assert_eq!(
            store.count("HEAD", "/fork1/export.json"),
            0,
            "{}",
            store.table()
        );
        assert_eq!(
            store.count("PUT", "/fork1/export.json"),
            1,
            "{}",
            store.table()
        );
        assert_eq!(
            store.total("LIST"),
            0,
            "a fork lists nothing:\n{}",
            store.table()
        );
        // Pin: a fork PUT is 6 GETs (one more than a cached source: the snapshot manifest is read, not cached) (the name's `export.json`, the source's index entry, the snapshot's manifest (uncached since DESIGN-v5.2 T5), the boot-set, and the source volume's head: a snapshot is read only through an acknowledged head, `SourceNotLive`), 1 HEAD (the recheck of the
        // snapshot's manifest and of its tomb (P7d, CT 4.6) after the child head is created), 3 PUTs (the child
        // head `Creating`, the child head `Live`, the definition), 0 LISTs. v5.1 s6: one more PUT than the manifest-object fork it replaces (see the PR).
        assert_eq!(
            (
                store.total("GET"),
                store.total("HEAD"),
                store.total("PUT"),
                store.total("LIST")
            ),
            (6, 2, 3, 0),
            "{}",
            store.table()
        );
        eprintln!(
            "FORK totals: GET {} LIST {} PUT {} HEAD {} DELETE {}",
            store.total("GET"),
            store.total("LIST"),
            store.total("PUT"),
            store.total("HEAD"),
            store.total("DELETE")
        );

        // Re-attach on a node that does not hold the volume (a second router over the same store): the caller sends no `from`, so the source
        // is blank and costs no request: no index entry is read.
        let temp2 = TempDir::new().unwrap();
        let router2 = create_test_router_with_store(&temp2, store.clone()).await;
        store.reset();
        let resp = request(
            &router2,
            Method::PUT,
            "/api/exports/fork1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert!(resp.status().is_success(), "re-attach: {}", resp.status());
        assert_eq!(
            store.count("GET", "/ix/"),
            0,
            "a re-attach with no `from` reads no source:\n{}",
            store.table()
        );
        // A fork PUT re-sent to a node that does not hold the volume (`from` still set) also reads the source, in the same round trip as the
        // definition: one extra GET and no extra latency. Callers that re-attach send no `from` (instd's `fork_inner`).
        let router3 = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        store.reset();
        let resp = request(&router3, Method::PUT, "/api/exports/fork1", Some(&from)).await;
        assert!(
            resp.status().is_success(),
            "re-sent fork: {}",
            resp.status()
        );
        assert_eq!(store.count("GET", "/ix/"), 1, "{}", store.table());
        store.reset();
        let resp = request(
            &router,
            Method::DELETE,
            "/api/exports/fork1?purge=true",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        eprintln!("== PURGE requests ==\n{}", store.table());
        eprintln!(
            "PURGE totals: GET {} LIST {} PUT {} HEAD {} DELETE {}",
            store.total("GET"),
            store.total("LIST"),
            store.total("PUT"),
            store.total("HEAD"),
            store.total("DELETE")
        );
        // A never-snapshotted fork's purge takes `purge_plan`'s fast path: no LIST at all (it listed its two per-name prefixes before).
        assert_eq!(store.count("LIST", "/ix/"), 0, "{}", store.table());
        assert_eq!(store.total("LIST"), 0, "{}", store.table());
    }

    /// P6a-1: a create from an index entry that names a tag is refused 400 and writes nothing.
    #[tokio::test]
    async fn a_create_from_a_tag_is_refused_400() {
        use object_store::ObjectStore as _;
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/src",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let entry =
            serde_json::json!({"name": "old", "pool": "src", "manifest": "old", "kind": "tag"})
                .to_string();
        store
            .inner
            .put(
                &object_store::path::Path::from("test/index/images/old.json"),
                entry.into_bytes().into(),
            )
            .await
            .unwrap();
        store.reset();
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/kid",
            Some(r#"{"size_gb": 0.01, "from": "image:old"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{}", store.table());
        assert_eq!(
            store.total("PUT"),
            0,
            "a refused source writes nothing:\n{}",
            store.table()
        );
    }

    /// D29: a snapshot restored into its own volume's name is refused with 409 and writes nothing.
    #[tokio::test]
    async fn restore_in_place_is_refused_with_409() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        // A node that holds no definition of `base` (the definition is read from the store, so drop it): the name is new to it.
        use futures::TryStreamExt;
        use object_store::ObjectStore as _;
        let defs: Vec<_> = store
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .filter(|m| m.location.as_ref().ends_with("base/export.json"))
            .collect();
        assert_eq!(defs.len(), 1, "{defs:?}");
        store.inner.delete(&defs[0].location).await.unwrap();
        let router = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        store.reset();
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}"}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(&from)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "{}", store.table());
        assert_eq!(
            store.total("PUT"),
            0,
            "a refused restore writes nothing:\n{}",
            store.table()
        );
    }

    /// The fleet's create and delete: a fork of a source (the index GET is the one `index/images/` is for an image) carrying an attach token, then its purge under that token, against a counting store.
    /// The table is the S3 request count of one sandbox's create and one delete, by verb and key (`GET index/images/` is the shared hot prefix).
    #[tokio::test]
    async fn s3_requests_of_a_tokened_image_fork_and_of_its_purge() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();

        store.reset();
        let from = format!(
            r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#
        );
        let from = from.as_str();
        let resp = request(&router, Method::PUT, "/api/exports/box1", Some(from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        eprintln!("== TOKENED FORK requests ==\n{}", store.table());
        eprintln!(
            "TOKENED FORK totals: GET {} LIST {} PUT {} HEAD {} DELETE {}",
            store.total("GET"),
            store.total("LIST"),
            store.total("PUT"),
            store.total("HEAD"),
            store.total("DELETE")
        );

        store.reset();
        let resp = request(
            &router,
            Method::DELETE,
            "/api/exports/box1?purge=true&generation=2&lease_revision=1",
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        eprintln!("== TOKENED PURGE requests ==\n{}", store.table());
        eprintln!(
            "TOKENED PURGE totals: GET {} LIST {} PUT {} HEAD {} DELETE {}",
            store.total("GET"),
            store.total("LIST"),
            store.total("PUT"),
            store.total("HEAD"),
            store.total("DELETE")
        );
    }

    /// A fork that carries an attach token PUTs its child manifest once, stamped with the caller's token and attempt nonce: the attach fence
    /// finds the stored token equal to the caller's and stamps nothing (`fence_kernel::attach_seize`: equal tokens grant, `seize` false), so
    /// the create is one PUT of `manifests/{id}` where it was two (a create-only PUT of token 0, then the seize). The fence is unchanged: the
    /// volume holds the caller's token, and a lower token is refused. Red under `mut_fork_unstamped_child` (the second PUT returns).
    #[tokio::test]
    async fn a_tokened_fork_puts_its_manifest_once() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();

        store.reset();
        let from = format!(
            r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#
        );
        let resp = request(&router, Method::PUT, "/api/exports/box1", Some(&from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        eprintln!("== TOKENED FORK requests ==\n{}", store.table());
        eprintln!(
            "TOKENED FORK totals: GET {} LIST {} PUT {} HEAD {} DELETE {}",
            store.total("GET"),
            store.total("LIST"),
            store.total("PUT"),
            store.total("HEAD"),
            store.total("DELETE")
        );
        let head_key = format!("/{}", crate::head::key_of("box1"));
        assert_eq!(
            store.count("PUT", &head_key),
            2,
            "the child head is PUT twice, Creating then Live, never a third time (a seize):\n{}",
            store.table()
        );
        assert_eq!(
            store.total("PUT"),
            3,
            "the child head twice and the definition:\n{}",
            store.table()
        );

        // The head carries the caller's token from its first PUT, and the manifest the attempt's nonce, as the seize would have written them.
        let stored = object_store::ObjectStore::get(
            &store.inner,
            &object_store::path::Path::from(format!(
                "test/exports/base/{}",
                crate::head::key_of("box1")
            )),
        )
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
        let (fresh, body) = crate::head::decode(&crate::head::key_of("box1"), &stored).unwrap();
        assert_eq!(fresh.head().tok, crate::block::fence::compose_token(2, 1));
        let vm =
            crate::block::volume_manifest::VolumeManifest::deserialize(&body.manifest).unwrap();
        assert_ne!(
            vm.writer, 0,
            "the attempt's nonce rides on the manifest, so its unwind deletes it"
        );

        // The fence is unchanged: a node attaching the name with a lower token is refused, the same token is granted.
        let router2 = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        let resp = request(
            &router2,
            Method::PUT,
            "/api/exports/box1",
            Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 9}"#),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CONFLICT,
            "an older token attaches a volume held by (2,1)"
        );
        let resp = request(
            &router2,
            Method::PUT,
            "/api/exports/box1",
            Some(r#"{"size_gb": 0.01, "generation": 2, "lease_revision": 1}"#),
        )
        .await;
        assert!(resp.status().is_success(), "{}", resp.status());
    }

    /// A tokened fork that fails after its child PUT (its definition cannot be saved) is unwound by its own nonce: the child manifest it PUT
    /// stamped goes, nothing stays in the store.
    #[tokio::test]
    async fn a_tokened_fork_that_fails_its_definition_save_leaves_nothing() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        let before = keys(&store).await;

        store
            .fail_definition_puts
            .store(1, std::sync::atomic::Ordering::SeqCst);
        let from = format!(
            r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#
        );
        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(&from)).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let mut after = keys(&store).await;
        let mut before = before;
        after.sort();
        before.sort();
        assert_eq!(
            after, before,
            "a failed tokened fork left objects in the store"
        );
    }

    /// The fork's `Creating -> Live` PUT runs beside the definition save and the device registration. When it fails, the create answers 503, the
    /// export (and the device it registered, if any) leaves the map, the child head the create wrote is deleted, and the failure is counted: the
    /// attach is kept only for a head acknowledged `Live` (`attach_kernel::attach_fate`). Red under `mut_attach_answers_before_live` (201 on a `Creating` head).
    /// The same name then creates cleanly.
    #[tokio::test]
    async fn a_fork_whose_live_put_fails_is_unwound_and_answers_503() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        let mut before = keys(&store).await;
        before.sort();

        store
            .fail_live_puts
            .store(1, std::sync::atomic::Ordering::SeqCst);
        let from = format!(
            r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#
        );
        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(&from)).await;
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "a head that is not Live is never answered 201"
        );
        assert!(
            router.get_export_info("vol1").await.is_none(),
            "the export (and its device) left the map"
        );
        assert!(!router.is_going_live("vol1"), "the name is released");
        assert_eq!(
            router.unlive_creates(),
            1,
            "the compensation is counted, once"
        );
        assert_eq!(
            store
                .fail_live_puts
                .load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the fault fired"
        );
        let mut after = keys(&store).await;
        after.sort();
        assert_eq!(
            after, before,
            "the child head the create wrote was deleted: nothing stays in the store"
        );

        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(&from)).await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "the retry creates the volume"
        );
        assert_eq!(router.unlive_creates(), 1);
    }

    /// A fork's `Live` PUT is unacknowledged: every request that names the export other than the create's own is answered 503 (the PUT, a DELETE,
    /// a GET), for an export that is in the map. The map is read before the hold (`create_or_attach_volume`), so an export seen with no hold is
    /// acknowledged. Red before: the PUT and DELETE were answered with the export / purged it.
    #[tokio::test]
    async fn a_name_whose_head_is_not_yet_live_answers_503_to_every_request() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let snap = router.snapshot_export("base", None).await.unwrap();

        // The create stops where the handler's join starts: export in the map, head Creating, name held.
        let config = crate::config::ExportConfig {
            name: "vol1".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("base".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        let pending = router
            .create_export_deferred(
                config,
                false,
                Some("base"),
                Some((router.export_inc("base").unwrap(), snap.sequence)),
                None,
                None,
            )
            .await
            .unwrap()
            .expect("a fork into a new name is deferred");
        assert!(router.get_export_info("vol1").await.is_some());
        for (m, uri) in [
            (Method::PUT, "/api/exports/vol1"),
            (Method::DELETE, "/api/exports/vol1"),
            (Method::GET, "/api/exports/vol1"),
            (Method::POST, "/api/exports/vol1/drain"),
        ] {
            let body = (m == Method::PUT).then_some(r#"{"size_gb": 0.01}"#);
            let resp = request(&router, m.clone(), uri, body).await;
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{m} {uri}");
        }
        assert!(
            router.get_export_info("vol1").await.is_some(),
            "the DELETE did not purge it"
        );
        drop(pending);
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_ne!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "released: the re-PUT is answered"
        );
    }

    /// A fork whose source is a held name (`{"from":"volume:<held>"}`) is refused: its head is `Creating`, nobody has acknowledged it.
    #[tokio::test]
    async fn a_fork_from_a_held_volume_is_refused_until_its_head_is_live() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let snap = router.snapshot_export("base", None).await.unwrap();
        let config = crate::config::ExportConfig {
            name: "vol1".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("base".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        let pending = router
            .create_export_deferred(
                config,
                false,
                Some("base"),
                Some((router.export_inc("base").unwrap(), snap.sequence)),
                None,
                None,
            )
            .await
            .unwrap()
            .expect("deferred");
        // The definition the create saves beside its `Live` PUT, so the source resolves by name and the request reaches the source read.
        save_definition(
            &router,
            &crate::config::ExportConfig {
                name: "vol1".to_string(),
                size_gb: 0.01,
                s3_prefix: Some("base".to_string()),
                block_size: None,
                flush_threshold: None,
                flush_mode: None,
                transport: None,
                compaction_cooldown: None,
                source: None,
                kind: None,
                ublk_queues: None,
            },
            false,
        )
        .await
        .unwrap();
        let body = r#"{"size_gb": 0.01, "from": "volume:vol1"}"#;
        let resp = request(&router, Method::PUT, "/api/exports/child", Some(body)).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            router.get_export_info("child").await.is_none(),
            "nothing was forked from the held head"
        );
        // The handler holds no check of its own: the source read refuses a `Creating` head, so a fork that read the hold before the
        // source's create inserted it (the window) still gets no copy. Called on the router, below the handler.
        let child = |n: &str| crate::config::ExportConfig {
            name: n.to_string(),
            size_gb: 0.01,
            s3_prefix: Some("base".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        let e = router
            .create_export(child("direct"), false, Some("vol1"), None)
            .await
            .unwrap_err();
        assert!(
            matches!(e, RouterError::SourceNotLive(_)),
            "volume source: {e}"
        );
        let e = router
            .create_export(
                child("direct-snap"),
                false,
                Some("vol1"),
                Some((0x7e57u128, 1)),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(e, RouterError::SourceNotLive(_)),
            "snapshot of the volume: {e}"
        );
        assert!(
            router.get_export_info("direct").await.is_none()
                && router.get_export_info("direct-snap").await.is_none()
        );
        // Released with the head still `Creating`: the source is still refused (no hold needed). Acknowledged `Live`: the fork is answered.
        drop(pending);
        let resp = request(&router, Method::PUT, "/api/exports/child", Some(body)).await;
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "a Creating head is refused even with no hold"
        );
    }

    /// The gate reads the one segment that carries a volume name: a snapshot sequence or a manifest prefix equal to a held name is not that volume.
    #[tokio::test]
    async fn the_held_name_gate_reads_only_the_volume_name_segment() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let snap = router.snapshot_export("base", None).await.unwrap();
        let config = crate::config::ExportConfig {
            name: "vol1".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("base".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        let pending = router
            .create_export_deferred(
                config,
                false,
                Some("base"),
                Some((router.export_inc("base").unwrap(), snap.sequence)),
                None,
                None,
            )
            .await
            .unwrap()
            .expect("deferred");
        for (m, uri) in [
            (Method::GET, "/api/exports/base/snapshots/vol1"),
            (Method::HEAD, "/api/manifests/vol1/other"),
            (Method::HEAD, "/api/manifests/vol1/bases/other"),
            (Method::GET, "/api/bless/vol1/other"),
        ] {
            let resp = request(&router, m.clone(), uri, None).await;
            assert_ne!(
                resp.status(),
                StatusCode::SERVICE_UNAVAILABLE,
                "{m} {uri}: the held name is not in the volume-name position"
            );
        }
        for (m, uri) in [
            (Method::HEAD, "/api/manifests/p/vol1"),
            (Method::HEAD, "/api/manifests/p/bases/vol1"),
            (Method::GET, "/api/bless/p/vol1"),
            (Method::GET, "/api/profile/p/vol1"),
            (Method::GET, "/api/exports/vol1/snapshots"),
        ] {
            let resp = request(&router, m.clone(), uri, None).await;
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{m} {uri}");
        }
        drop(pending);
    }

    /// A PUT that read the map before a create of the same name inserted its hold and export, and meets that export in `create_export`
    /// (`Ok(None)`), is answered 503: the hold is read after the map. Pinned with a test-only seam between the two reads (`after_map_lookup`).
    #[tokio::test]
    async fn a_put_that_read_the_map_before_the_create_is_refused_while_the_head_is_creating() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let snap = router.snapshot_export("base", None).await.unwrap();

        let gate = Arc::new(crate::block::router::LookupGate::default());
        router.set_lookup_gate(Some(Arc::clone(&gate)));
        let put = {
            let router = Arc::clone(&router);
            let from = format!("snapshot:{}", snap.snapshot_id);
            tokio::spawn(async move {
                let put_req: CreateVolumeRequest =
                    serde_json::from_str(r#"{"size_gb": 0.01}"#).unwrap();
                let from_ref = FromRef::parse(Some(&from)).unwrap();
                create_or_attach_volume(
                    &router,
                    "vol1",
                    &put_req,
                    &from_ref,
                    Intent::Create,
                    None,
                    None,
                    crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance),
                )
                .await
                .status()
            })
        };
        gate.reached.notified().await; // the PUT has read the map: no export, and has not read the hold
        router.set_lookup_gate(None);
        let config = crate::config::ExportConfig {
            name: "vol1".to_string(),
            size_gb: 0.01,
            s3_prefix: Some("base".to_string()),
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        let pending = router
            .create_export_deferred(
                config,
                false,
                Some("base"),
                Some((router.export_inc("base").unwrap(), snap.sequence)),
                None,
                None,
            )
            .await
            .unwrap()
            .expect("deferred");
        gate.release.notify_one();
        assert_eq!(
            put.await.unwrap(),
            StatusCode::SERVICE_UNAVAILABLE,
            "the export is in the map with its head Creating"
        );
        drop(pending);
    }

    /// An attach dropped on a thread with no runtime (reached only while a runtime is torn down) unwinds synchronously on a private runtime,
    /// then releases the name: the export leaves the map, the head is purged, the hold is released, and it is counted.
    #[test]
    fn a_guard_dropped_with_no_runtime_unwinds_then_releases_the_name() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let temp = TempDir::new().unwrap();
        let (router, guard) = rt.block_on(async {
            let store = Arc::new(PutFailingStore::new());
            let router = create_test_router_with_store(&temp, store).await;
            let resp = request(
                &router,
                Method::PUT,
                "/api/exports/base",
                Some(r#"{"size_gb": 0.01}"#),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::CREATED);
            let snap = router.snapshot_export("base", None).await.unwrap();
            let config = crate::config::ExportConfig {
                name: "vol1".to_string(),
                size_gb: 0.01,
                s3_prefix: Some("base".to_string()),
                block_size: None,
                flush_threshold: None,
                flush_mode: None,
                transport: None,
                compaction_cooldown: None,
                source: None,
                kind: None,
                ublk_queues: None,
            };
            let pending = router
                .create_export_deferred(
                    config,
                    false,
                    Some("base"),
                    Some((router.export_inc("base").unwrap(), snap.sequence)),
                    None,
                    None,
                )
                .await
                .unwrap()
                .expect("deferred");
            let guard = AttachGuard::new(&router, "vol1", "nbd", false, None, Some(pending));
            (router, guard)
        });
        assert!(router.is_going_live("vol1"));
        drop(guard); // this thread is in no runtime: the unwind runs on a private one
        assert!(!router.is_going_live("vol1"), "released after the unwind");
        assert!(
            rt.block_on(router.get_export_info("vol1")).is_none(),
            "the export left the map"
        );
        assert_eq!(router.unlive_creates(), 1, "counted");
    }

    /// The re-PUT reads the map first and the hold second (the create inserts the hold before the export is visible and drops it after the `Live`
    /// ack), in the PUT's own lookup and after a create that found the export in the map. The order is the fix of a check-then-look race.
    #[test]
    fn the_put_reads_the_map_before_the_hold() {
        let src = include_str!("api.rs");
        let prod = &src[..src
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("tests module")];
        let f = &prod[prod.find("async fn create_or_attach_volume(").unwrap()..];
        let lookup = f.find("router.get_export_info(name).await").unwrap();
        let hold = f.find("router.is_going_live(name)").unwrap();
        assert!(lookup < hold, "the hold is read after the map");
        assert!(
            f.contains("pending.is_none() && router.is_going_live(name)"),
            "a create that found the export in the map reads the hold after it"
        );
    }

    /// A create cut off (its client gone) after its definition was saved and while its head's `Live` PUT is unacknowledged is unwound whole: the
    /// export leaves the map, the definition and the head are deleted, the name is released, and it is counted with the live failures.
    #[tokio::test]
    async fn a_create_cut_off_before_its_head_is_live_unwinds_the_definition_it_saved() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        let mut before = keys(&store).await;
        before.sort();

        store
            .stall_live
            .store(true, std::sync::atomic::Ordering::SeqCst);
        {
            // Called directly: the PUT handler runs the create in a spawned task that a client going away does not cancel
            // (`handle_request`), so the guard's drop is reached by cancelling the create itself (task abort, shutdown, panic).
            let put_req: CreateVolumeRequest = serde_json::from_str(&format!(
                r#"{{"size_gb": 0.01, "generation": 2, "lease_revision": 1}}"#
            ))
            .unwrap();
            let from_ref = FromRef::parse(Some(&format!("snapshot:{id}"))).unwrap();
            let mut req = Box::pin(create_or_attach_volume(
                &router,
                "vol1",
                &put_req,
                &from_ref,
                Intent::Create,
                None,
                None,
                crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance),
            ));
            let both = async {
                store.live_stalled.notified().await;
                store.def_saved.notified().await;
            };
            tokio::select! {
                _ = &mut req => panic!("the create answered while its Live PUT never does"),
                _ = both => {}
            }
            drop(req); // the client went away with the join in flight
        }
        store
            .stall_live
            .store(false, std::sync::atomic::Ordering::SeqCst); // the unwind's own head PUTs answer
        for _ in 0..500 {
            if !router.is_going_live("vol1") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            !router.is_going_live("vol1"),
            "the spawned unwind ran and released the name"
        );
        assert!(
            router.get_export_info("vol1").await.is_none(),
            "the export left the map"
        );
        assert_eq!(router.unlive_creates(), 1, "counted with the live failures");
        let mut after = keys(&store).await;
        after.sort();
        assert_eq!(
            after, before,
            "the definition and the Creating head are gone"
        );
    }

    /// DESIGN-v5.2 T5.6, the measurement: `BENCH_N` (default 30) forks from one blessed base against a store that holds every GET, HEAD and PUT
    /// for `BENCH_RTT_MS` (default 10): per-fork latency p50/p95 and S3 GET body bytes per fork, cold node then warm. The same test runs on the
    /// tree before the change (the `before` run) and after it. Asserts what the cache is for: a warm fork reads no body of the base's manifest
    /// or boot-set (two 304s), a changed base is read in full, and the forks all succeed.
    #[tokio::test]
    async fn base_fork_bytes_and_latency_n30() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/golden",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/golden/snapshot", None).await;
        let seq = body_json(resp).await["sequence"].as_u64().unwrap();
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/golden/promote-base",
            Some(&format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        // The base's boot-set: 50 000 device blocks.
        let boot_key = {
            let k = store
                .seen
                .lock()
                .unwrap()
                .iter()
                .rev()
                .find(|(v, k)| *v == "PUT" && k.ends_with("manifests/bases/ubuntu"))
                .map(|(_, k)| k.clone())
                .expect("the base PUT");
            format!("{k}.boot-set")
        };
        let blocks: Vec<u64> = (0..50_000u64).map(|i| i * 3).collect();
        let boot = crate::block::manifest::serialize_block_list(&blocks);
        use object_store::ObjectStore as _;
        store
            .inner
            .put(
                &object_store::path::Path::from(boot_key.as_str()),
                boot.clone().into(),
            )
            .await
            .unwrap();

        let n: usize = std::env::var("BENCH_N")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30);
        let rtt: u64 = std::env::var("BENCH_RTT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
        store
            .latency_ms
            .store(rtt, std::sync::atomic::Ordering::Relaxed);
        let mut ms = Vec::new();
        let mut bytes = Vec::new();
        for i in 0..n {
            store.reset();
            let t = std::time::Instant::now();
            let resp = request(
                &router,
                Method::PUT,
                &format!("/api/exports/bf{i}"),
                Some(r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#),
            )
            .await;
            ms.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(resp.status(), StatusCode::CREATED, "{}", store.table());
            // The boot prefetch runs after the PUT returns: let its reads finish before the bytes are read.
            for _ in 0..200 {
                if store.count("GET", ".boot-set") > 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(rtt * 3 + 20)).await;
            bytes.push(store.get_bytes.load(std::sync::atomic::Ordering::Relaxed));
            if i == 1 {
                eprintln!("== warm base fork requests ==\n{}", store.table());
            }
        }
        let cold = bytes[0];
        let mut warm: Vec<u64> = bytes[1..].to_vec();
        warm.sort();
        let mut sorted = ms.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let (p50, p95) = (
            sorted[sorted.len() / 2],
            sorted[(sorted.len() * 95 / 100).min(sorted.len() - 1)],
        );
        let (h304, h200) = router.base_cache().hits();
        eprintln!(
            "BENCH base fork n={n} rtt={rtt}ms: create p50 {p50:.1} ms p95 {p95:.1} ms; GET body bytes per fork: cold {cold}, warm p50 {} max {} (boot-set {} B); cache 304={h304} 200={h200}",
            warm[warm.len() / 2],
            warm[warm.len() - 1],
            boot.len()
        );
        assert!(
            h304 as usize >= 2 * (n - 1),
            "every warm fork revalidated its manifest and boot-set with a 304: {h304} of {}",
            2 * (n - 1)
        );
        assert!(
            warm[warm.len() - 1] < (boot.len() / 4) as u64,
            "a warm fork reads neither the manifest nor the boot-set body: {warm:?}"
        );
        assert!(
            cold >= boot.len() as u64,
            "a cold node reads the boot-set once"
        );
    }

    /// DESIGN-v5.2 T1.2: a fork of a base is born Live. `create_kernel::step(Req::Base, ..)` needs no recheck, so the child head is ONE create-only
    /// PUT (Live): no Creating head, no recheck HEAD of the base's manifest, no Live CAS. Red under `mut_base_fork_creating`.
    #[tokio::test]
    async fn a_base_fork_is_born_live() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/golden",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/golden/snapshot", None).await;
        let seq = body_json(resp).await["sequence"].as_u64().unwrap();
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/golden/promote-base",
            Some(&format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        store.reset();
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vm1",
            Some(r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let head = crate::head::key_of("vm1");
        assert_eq!(
            store.count("PUT", &format!("/{head}")),
            1,
            "the child head is one PUT:\n{}",
            store.table()
        );
        assert_eq!(
            store.count("HEAD", "manifests/bases/ubuntu"),
            0,
            "a base fork rechecks nothing:\n{}",
            store.table()
        );
        assert_eq!(store.total("HEAD"), 0, "{}", store.table());
        // Pin the whole fork: the head is ONE PUT (was a Creating PUT then a Live CAS PUT), plus the definition's: 2 PUTs, 0 HEAD, 0 LIST. The
        // GETs are the name's `export.json`, the index entry, the base manifest and the boot-set, each a conditional read of the base cache.
        assert_eq!(
            (store.total("HEAD"), store.total("PUT"), store.total("LIST")),
            (0, 2, 0),
            "a base fork is two PUTs (head, definition):\n{}",
            store.table()
        );
        let resp = request(&router, Method::GET, "/api/exports/vm1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// A blank create is decided by `create_kernel::step(Req::Blank, ..)`: no recheck is needed, so the head is ONE create-only PUT and is born
    /// `Live` (a `Creating` head is never served and nothing completes a blank one). Red under `mut_blank_bypasses_step`.
    #[tokio::test]
    async fn a_blank_create_is_born_live_through_step() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/blank1",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let head = crate::head::key_of("blank1");
        assert_eq!(
            store.count("PUT", &format!("/{head}")),
            1,
            "the head is one create-only PUT:\n{}",
            store.table()
        );
        let cs = crate::block::content_store::ContentStore::new_for_test(
            store.clone() as Arc<dyn object_store::ObjectStore>,
            "test/exports/blank1",
        );
        let read = cs
            .heads()
            .unwrap()
            .read("blank1")
            .await
            .unwrap()
            .expect("the head exists");
        assert_eq!(
            read.head().life,
            crate::head::HeadLife::Live,
            "a blank create is born Live"
        );
    }

    /// DESIGN-v5.2 T1.2: a `bases/...` manifest name that did not come through `image:` is refused with 400: a snapshot entry that names a base's
    /// manifest as its volume is not a way to fork a base. Red under `mut_born_live_without_base_entry`.
    #[tokio::test]
    async fn a_bases_manifest_name_is_refused() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        use object_store::ObjectStore as _;
        let evil = crate::block::registry::snapshot_id("evil", 1, 1); // an id cannot carry a slash: the entry names the base
        let entry = crate::block::registry::SnapshotEntry {
            id: evil.clone(),
            pool: "golden".into(),
            volume: "bases/ubuntu".into(),
            inc: 1,
            sequence: 1,
            label: None,
            parent: None,
        };
        store
            .inner
            .put(
                &crate::block::registry::snapshot_index_path("test", &evil).unwrap(),
                serde_json::to_vec(&entry).unwrap().into(),
            )
            .await
            .unwrap();
        store.reset();
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vm2",
            Some(&format!(
                r#"{{"size_gb": 0.01, "from": "snapshot:{evil}"}}"#
            )),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            store.total("PUT"),
            0,
            "a refused fork writes nothing:\n{}",
            store.table()
        );
    }

    /// A base whose object changed under a warm node is read in full by the next fork (the store answers 200, `cache_kernel::serve` replaces the
    /// entry): no stale manifest is ever served. Red under `mut_cache_serves_without_revalidation` and `mut_cache_keeps_on_200`.
    #[tokio::test]
    async fn a_changed_base_is_refetched_on_a_warm_node() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/golden",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/golden/snapshot", None).await;
        let seq = body_json(resp).await["sequence"].as_u64().unwrap();
        let resp = request(
            &router,
            Method::POST,
            "/api/exports/golden/promote-base",
            Some(&format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let base_key = store
            .seen
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(v, k)| *v == "PUT" && k.ends_with("manifests/bases/ubuntu"))
            .map(|(_, k)| k.clone())
            .expect("the base PUT");
        let path = object_store::path::Path::from(base_key.as_str());
        let from = r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#;
        for name in ["w0", "w1"] {
            let resp = request(
                &router,
                Method::PUT,
                &format!("/api/exports/{name}"),
                Some(from),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::CREATED);
        }
        assert_eq!(router.base_cache().hits().0, 1, "the second fork was a 304");
        // The object moves: same bytes under a new ETag (what a Retired rewrite, or any change, looks like to the cache).
        use object_store::ObjectStore as _;
        let bytes = store.inner.get(&path).await.unwrap().bytes().await.unwrap();
        store.inner.put(&path, bytes.into()).await.unwrap();
        store.reset();
        let (h304, _) = router.base_cache().hits();
        let resp = request(&router, Method::PUT, "/api/exports/w2", Some(from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(
            router.base_cache().hits().0,
            h304,
            "the moved base was not a 304:\n{}",
            store.table()
        );
        assert!(
            store.get_bytes.load(std::sync::atomic::Ordering::Relaxed) > 0,
            "the new object was read in full:\n{}",
            store.table()
        );
        let resp = request(&router, Method::PUT, "/api/exports/w3", Some(from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(
            router.base_cache().hits().0,
            h304 + 1,
            "the entry was replaced: the next fork is a 304 again"
        );
    }

    /// Requests of one op, as (GET, HEAD, PUT, LIST, DELETE, COPY).
    type Reqs = (usize, usize, usize, usize, usize, usize);

    fn reqs_of(store: &CountingStore) -> Reqs {
        (
            store.total("GET"),
            store.total("HEAD"),
            store.total("PUT"),
            store.total("LIST"),
            store.total("DELETE"),
            store.total("COPY"),
        )
    }

    /// T8.3 request budget: the S3 requests of each op of a sandbox's life, driven through the HTTP API in the order instd sends them
    /// (create from a base, detach = drain + tag + retaining delete, purge; a churn purges a detached volume by re-attaching it from its tag
    /// first). Each op's budget is EXACT: a count below budget is a skipped fence or recheck, so it fails too (`mut_budget_at_most` in
    /// gate-design.py is the gate that refuses a `<=` here). The numbers below are what layout-v51 does TODAY (DESIGN-v5.2-delta T-COUNTS,
    /// "today" column); every PR that changes a request count changes a number here, deliberately, and says why.
    ///
    /// The boot-prefetch of a create / re-attach is a background task: the test awaits it (`settle_boot_prefetch`) and counts its requests as their own
    /// line, so no count depends on timing. COPY is its own class (0 everywhere today): a PUT turned into a COPY changes a number.
    ///
    /// X (T7.6, the unattributed request of the measured AWS cycle) is NOT in these numbers and not in any hermetic run: it is a request
    /// glidefs does not make against this store. It stays a separately named line until the AWS measurement attributes it (`X_UNATTRIBUTED`).
    const X_UNATTRIBUTED: &str = "the 15th PUT of the AWS cycle (s3-attrib): not attributed, measured separately (T7.6); not folded into any budget below";

    /// T7 (commit_needed + one drain) moved three numbers to 0 PUTs: a clean detach writes nothing (the drain, the tag and the delete's head writes are elided
    /// commits; the tag's image-index entry went with P6a-1).
    /// P6a-1 moved two numbers: a detach's tag writes no `index/images/{tag}` entry (GET 1 -> 0, PUT 2 -> 1), and the held purge has no such entry
    /// to delete (DELETE 5 -> 4).
    /// The budgets, per op, with the base blessed and the node warm (the node that blessed the base) and cold (a node that has read nothing).
    /// Measured on layout-v51 e538b334 (n = 1: the in-memory store is deterministic). Against T-COUNTS "today": a clean detach is 7 PUTs here (drain 1, tag
    /// 2, retaining delete 4: the four head writes of T7.1 are the delete's), create from a base is R4 H1 W3 (the head twice and `export.json`), and the
    /// held purge is R2 H1 W1 L2 D5. The cold node reads the same objects as the warm one: this store has no latency to hide a cache behind, so a cache
    /// change (T5) moves a COUNT only where a request disappears. Not driven here (no HTTP write path): a dirty detach (N packs + 1 commit, T7.5), the
    /// collector's pass, and the DynamoDB variant (needs the MetaStore call counter of #301).
    ///
    /// P7d adds two ops: "tag: a cut and a pointer" (CT 3.5: a tag is a cut, 1 PUT more for the image-index pointer, never a manifest copy; GET 6 = the tag-of-export refusal and the fence check of #336, the cut's head and recheck, the image entry) and "snapshot delete: tomb"
    /// (CT 4.6: PUT the tomb, DELETE the index entry, LIST the owner markers; no object DELETE, the collector removes the object). "cut, nothing dirty" is GET 2 (was 1):
    /// the `cut_recheck` re-reads the head (T2.2).
    ///
    /// Re-pinned after #308/#314 (the base went red at 337d7c5c): "cut, nothing dirty" is PUT 4 because #314's W-cut (`commit_cut`, CE-11) commits
    /// the head (`h/<hash>/<vol>`, the 4th PUT) even when no block is dirty, so every cut owns a slot; the rest is `copy.epoch`, the snapshot
    /// manifest and its `index/snapshots` entry. "churn: reattach" is LIST 0 because #314 deleted the attach's `cut_sequences` seeding
    /// (`seed_sequence`), the two LISTs of `snapshots/<vol>` and `snapshot-owners/<vol>`.
    /// The tag is one GET dearer (`HeadHandle::holds`: it reads the stored head to refuse a fenced holder's tag, `a_fenced_holders_tag_is_refused_409_and_writes_nothing`).
    const BUDGET_WARM: &[(&str, Reqs)] = &[
        ("create from a base", (3, 0, 2, 0, 0, 0)),
        ("create: boot prefetch", (1, 0, 0, 0, 0, 0)),
        ("cut, nothing dirty", (2, 1, 4, 0, 0, 0)),
        ("tag: a cut and a pointer", (6, 1, 5, 0, 0, 0)),
        ("snapshot delete: tomb", (0, 0, 1, 1, 1, 0)),
        ("detach clean: drain", (0, 0, 0, 0, 0, 0)),
        ("detach clean: tag", (1, 0, 0, 0, 0, 0)),
        ("detach clean: retaining delete", (0, 0, 0, 0, 0, 0)),
        ("churn: reattach from the tag", (4, 1, 1, 0, 0, 0)),
        ("churn: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("purge, held on this node", (2, 1, 2, 2, 3, 0)),
    ];
    const BUDGET_COLD: &[(&str, Reqs)] = &[
        ("create from a base", (3, 0, 2, 0, 0, 0)),
        ("create: boot prefetch", (1, 0, 0, 0, 0, 0)),
        ("cut, nothing dirty", (2, 1, 4, 0, 0, 0)),
        ("tag: a cut and a pointer", (6, 1, 5, 0, 0, 0)),
        ("snapshot delete: tomb", (0, 0, 1, 1, 1, 0)),
        ("detach clean: drain", (0, 0, 0, 0, 0, 0)),
        ("detach clean: tag", (1, 0, 0, 0, 0, 0)),
        ("detach clean: retaining delete", (0, 0, 0, 0, 0, 0)),
        ("churn: reattach from the tag", (4, 1, 1, 0, 0, 0)),
        ("churn: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("purge, held on this node", (2, 1, 2, 2, 3, 0)),
    ];

    /// One sandbox's life on `router`, measured op by op on `store`: create from the base `ubuntu`, a cut of the clean volume, a clean detach
    /// (drain, tag, retaining delete), the churn's re-attach from its tag, and the purge while held.
    async fn drive_sandbox_life(
        router: &Arc<ExportRouter>,
        store: &CountingStore,
        vol: &str,
    ) -> Vec<(&'static str, Reqs)> {
        let mut out = Vec::new();
        let op =
            |out: &mut Vec<(&'static str, Reqs)>, label: &'static str, store: &CountingStore| {
                out.push((label, reqs_of(store)));
                store.reset();
            };
        store.reset();
        let from =
            r#"{"size_gb": 0.01, "from": "image:ubuntu", "generation": 2, "lease_revision": 1}"#;
        let resp = request(
            router,
            Method::PUT,
            &format!("/api/exports/{vol}"),
            Some(from),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "create {vol}:\n{}",
            store.table()
        );
        router.settle_boot_prefetch(vol).await;
        let prefetch = store.take_boot_prefetch();
        op(&mut out, "create from a base", store);
        out.push(("create: boot prefetch", prefetch));
        let resp = request(
            router,
            Method::POST,
            &format!("/api/exports/{vol}/snapshot"),
            None,
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "cut {vol}:\n{}",
            store.table()
        );
        op(&mut out, "cut, nothing dirty", store);
        let resp = request(
            router,
            Method::POST,
            &format!("/api/exports/{vol}/tag"),
            Some(&format!(r#"{{"tag": "{vol}-pin"}}"#)),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "tag a cut {vol}:\n{}",
            store.table()
        );
        op(&mut out, "tag: a cut and a pointer", store);
        let resp = request(
            router,
            Method::DELETE,
            &format!("/api/exports/{vol}/snapshots/1"),
            None,
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "snapshot delete {vol}:\n{}",
            store.table()
        );
        op(&mut out, "snapshot delete: tomb", store);
        let resp = request(
            router,
            Method::POST,
            &format!("/api/exports/{vol}/drain"),
            None,
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "drain {vol}:\n{}",
            store.table()
        );
        op(&mut out, "detach clean: drain", store);
        let resp = request(
            router,
            Method::POST,
            &format!("/api/exports/{vol}/tag"),
            Some(&format!(r#"{{"tag": "{vol}"}}"#)),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "tag {vol}:\n{}",
            store.table()
        );
        op(&mut out, "detach clean: tag", store);
        let resp = request(router, Method::DELETE, &format!("/api/exports/{vol}"), None).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "retaining delete {vol}:\n{}",
            store.table()
        );
        op(&mut out, "detach clean: retaining delete", store);
        let again = format!(
            r#"{{"size_gb": 0.01, "from": "image:{vol}", "generation": 2, "lease_revision": 1}}"#
        );
        let resp = request(
            router,
            Method::PUT,
            &format!("/api/exports/{vol}"),
            Some(&again),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "reattach {vol}:\n{}",
            store.table()
        );
        router.settle_boot_prefetch(vol).await;
        let prefetch = store.take_boot_prefetch();
        op(&mut out, "churn: reattach from the tag", store);
        out.push(("churn: boot prefetch", prefetch));
        let resp = request(
            router,
            Method::DELETE,
            &format!("/api/exports/{vol}?purge=true&generation=2&lease_revision=1"),
            None,
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "purge {vol}:\n{}",
            store.table()
        );
        op(&mut out, "purge, held on this node", store);
        out
    }

    /// The ops that moved off their budget, as one line each (empty: every op is exactly on budget). Prints the table either way.
    fn check_budget(
        name: &str,
        got: &[(&'static str, Reqs)],
        want: &[(&str, Reqs)],
    ) -> Vec<String> {
        let mut table = String::new();
        let mut bad = Vec::new();
        for (i, (label, g)) in got.iter().enumerate() {
            let (wl, w) = want[i];
            assert_eq!(
                *label, wl,
                "{name}: the budget table and the drive are in the same order"
            );
            table.push_str(&format!(
                "  {label:<34} GET {} HEAD {} PUT {} LIST {} DELETE {} COPY {}   (budget {w:?})\n",
                g.0, g.1, g.2, g.3, g.4, g.5
            ));
            if *g != w {
                bad.push(format!("{label}: got {g:?}, budget {w:?}"));
            }
        }
        eprintln!("== request_budget ({name}); X: {X_UNATTRIBUTED} ==\n{table}");
        bad.into_iter().map(|b| format!("{name}: {b}")).collect()
    }

    /// The request budget of the sandbox cycle (T8.3): exact counts per op on a warm node and on a cold one.
    #[tokio::test]
    async fn request_budget() {
        let store = Arc::new(CountingStore::default());
        let warm = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        // Setup, not budgeted: a blessed base (`ubuntu`).
        assert_eq!(
            request(
                &warm,
                Method::PUT,
                "/api/exports/golden",
                Some(r#"{"size_gb": 0.01}"#)
            )
            .await
            .status(),
            StatusCode::CREATED
        );
        let seq =
            body_json(request(&warm, Method::POST, "/api/exports/golden/snapshot", None).await)
                .await["sequence"]
                .as_u64()
                .unwrap();
        let promote = format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#);
        assert_eq!(
            request(
                &warm,
                Method::POST,
                "/api/exports/golden/promote-base",
                Some(&promote)
            )
            .await
            .status(),
            StatusCode::OK
        );

        let mut moved = check_budget(
            "warm node",
            &drive_sandbox_life(&warm, &store, "box-warm").await,
            BUDGET_WARM,
        );

        // A node that has read nothing: every cache is empty, the store is the same.
        let cold = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        moved.extend(check_budget(
            "cold node",
            &drive_sandbox_life(&cold, &store, "box-cold").await,
            BUDGET_COLD,
        ));
        assert!(
            moved.is_empty(),
            "the request budget moved (exact, in either direction): update the number deliberately and say why:\n{}",
            moved.join("\n")
        );
    }

    /// Hermetic bench (run with `-- --ignored --nocapture`): 60 fork PUTs against a store that holds every GET and PUT for 10 ms, as S3 would.
    /// Prints p50 and p95 of the PUT's latency; `--features mut_serial_resolve` is the serial "before".
    #[tokio::test]
    #[ignore]
    async fn bench_fork_put_with_store_latency() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/base",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        let rtt: u64 = std::env::var("BENCH_RTT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
        store
            .latency_ms
            .store(rtt, std::sync::atomic::Ordering::Relaxed);
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}"}}"#);
        let mut ms = Vec::new();
        for i in 0..60 {
            let t = std::time::Instant::now();
            let resp = request(
                &router,
                Method::PUT,
                &format!("/api/exports/bf{i}"),
                Some(&from),
            )
            .await;
            ms.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(resp.status(), StatusCode::CREATED);
        }
        ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
        eprintln!(
            "BENCH fork PUT n=60 {rtt}ms/request: p50 {:.1} ms p95 {:.1} ms",
            ms[29], ms[56]
        );
    }

    /// A purge deletes no snapshot object (D13): after a cut and a purge the snapshot's object is still in the store, its index entry is gone,
    /// and the incarnation tomb says the snapshots are dead. `mut_purge_deletes_snapshot_object` (the gate) turns the gate red.
    #[tokio::test]
    async fn a_purge_deletes_no_snapshot_object_and_puts_the_inc_tomb() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/vol/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        store.reset();
        let resp = request(&router, Method::DELETE, "/api/exports/vol?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        use futures::TryStreamExt;
        let keys: Vec<String> = object_store::ObjectStore::list(store.as_ref(), None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        assert!(
            keys.iter()
                .any(|k| k.contains("/s/") && !k.ends_with(".purged")),
            "the snapshot object stays for the collector: {keys:?}"
        );
        assert!(
            keys.iter().any(|k| k.ends_with(".purged")),
            "the incarnation tomb: {keys:?}"
        );
        assert!(
            !keys.iter().any(|k| k.contains("/ix/")),
            "the index entry went: {keys:?}"
        );
        assert_eq!(store.count("DELETE", "/s/"), 0, "{}", store.table());
    }

    /// A never-snapshotted volume's purge is one conditional DELETE of its head: no claim PUT, no LIST, no inc tomb
    /// (`mut_fast_path_claims` makes it claim first and turns this red).
    #[tokio::test]
    async fn a_never_snapshotted_volumes_purge_is_one_delete() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(
            &router,
            Method::PUT,
            "/api/exports/vol",
            Some(r#"{"size_gb": 0.01}"#),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        store.reset();
        let resp = request(&router, Method::DELETE, "/api/exports/vol?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(store.total("PUT"), 0, "{}", store.table());
        assert_eq!(store.total("LIST"), 0, "{}", store.table());
        assert_eq!(store.count("DELETE", "/h/"), 1, "{}", store.table());
        assert_eq!(store.count("DELETE", ".purged"), 0, "{}", store.table());
    }
}
