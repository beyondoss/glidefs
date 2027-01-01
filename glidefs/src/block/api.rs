#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! HTTP API for dynamic export management.
//!
//! Provides REST endpoints for creating, draining, promoting, and removing exports.
//! Used by orchestrators for microVM scale-to-zero and live migration.

/// The store layout this build implements (DESIGN v5.2). Served at `GET /api/version`; instd drives exactly one layout and checks it at start.
pub const STORE_LAYOUT: &str = "v5.2";

mod refusal;
use refusal::refusal;

use crate::block::metrics::prometheus_header;
use glidefs_kernels::attach_kernel;
use crate::block::registry::FromRef;
use crate::block::router::{AttachHold, ExportInfo, ExportRouter, PendingLive, RouterError, UnsavedAttempt};
use crate::config::{ExportConfig, ExportKind, FlushMode};
use crate::task;
use bytes::Bytes;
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

/// Stable body prefix of the 409 a drain, snapshot or close-owner answers when a newer fence token owns
/// the volume, or it was purged. Callers match this prefix, never the free-form remainder.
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

/// Body of POST /api/exports/{name}/flush-mode.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlushModeRequest {
    pub mode: FlushMode,
    /// Monotonic within this incarnation, independent of the attachment token.
    pub generation: Option<u64>,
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
    /// Original issue time of the owner in Unix milliseconds, unchanged across retries.
    #[serde(default)]
    pub issued_at_ms: Option<u64>,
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
    /// Cache losses accepted for the volume (`POST /api/exports/{name}/rollback`), of the head this answer is about: a consumer that must not
    /// trust older state (a saved memory image) compares it. Absent when the export holds no head: trust nothing older then.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub rollbacks: Option<u64>,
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
            rollbacks: e.rollbacks,
        }
    }
}

/// `GET /api/heads`: the heads a holder holds.
#[derive(Debug, Serialize, Deserialize)]
pub struct HeadsResponse {
    pub heads: Vec<HeadRow>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HeadRow {
    pub name: String,
    /// The head's incarnation: 32 lowercase hex digits (the `inc=` of every name-addressed call).
    pub inc: String,
    pub ver: u64,
    /// `creating | live | purging`.
    pub life: String,
    /// `<node_id>:<incarnation>`, decimal u64s (as the PUT's `holder`).
    pub holder: String,
    pub class: String,
    /// Something was committed, cut or indexed under it.
    pub written: bool,
    /// Cache losses an operator accepted for the volume (`POST /api/exports/{name}/rollback`); a consumer that must not trust older state keys on it.
    pub rollbacks: u64,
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
    /// Unpublished blocks a DELETE dropped with a superseded export.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped_blocks: Option<u64>,
    /// The writer attach a `cache_lost` refusal reports, to be named by the rollback that accepts its loss: the mark (32 hex) and the head
    /// version it was set at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<u64>,
    /// `cache_lost`: whose loss it is, the marked head's holder, `<node_id>:<incarnation>` (as in [`HeadRow`]), and its incarnation. `stale_record`: the
    /// head that stands at the pool asked. Absent when not known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inc: Option<String>,
}

impl ApiResponse {
    fn success(message: impl Into<String>) -> Self {
        Self {
            success: true,
            message: Some(message.into()),
            error: None,
            dropped_blocks: None,
            mark: None,
            since: None,
            holder: None,
            inc: None,
        }
    }

    fn error(error: impl Into<String>) -> Self {
        Self {
            success: false,
            message: None,
            dropped_blocks: None,
            error: Some(error.into()),
            mark: None,
            since: None,
            holder: None,
            inc: None,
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

/// `503` with `Retry-After: 1`: the caller retries with backoff (a create onto its own head while a purge of it runs, T4.2).
fn retry_later_response(message: &str) -> Response<BoxBody> {
    let mut resp = error_response(StatusCode::SERVICE_UNAVAILABLE, message);
    resp.headers_mut().insert("Retry-After", hyper::header::HeaderValue::from_static("1"));
    resp
}

/// 503 `retry_later`: a resize holds the name, or left its detach owed; the request repeated is answered once that ends.
fn resize_retry_response(e: &RouterError) -> Response<BoxBody> {
    retry_later_response(&format!("retry_later: {e}"))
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

/// The fence token a purge, a promote or a detach carries: `?generation=` and `?lease_revision=` (one that is absent or unparsable is 0). `None`: neither
/// is there. A purge and a promote read that as the lowest token, which only an unfenced volume admits; a detach is then not judged by one.
fn request_token<B>(req: &Request<B>) -> Option<(u64, u64)> {
    let mut token = None;
    if let Some(q) = req.uri().query() {
        for (k, v) in form_urlencoded::parse(q.as_bytes()) {
            match k.as_ref() {
                "generation" => token.get_or_insert((0, 0)).0 = v.parse().unwrap_or(0),
                "lease_revision" => token.get_or_insert((0, 0)).1 = v.parse().unwrap_or(0),
                _ => {}
            }
        }
    }
    token
}

/// Unlike a legacy detach, a retirement must name every component, even a zero token.
fn retirement(uri: &hyper::Uri) -> Result<Option<(u64, u64)>, Response<BoxBody>> {
    let query = uri.query().unwrap_or_default().as_bytes();
    if !form_urlencoded::parse(query).any(|(k, _)| k == "retire") {
        return Ok(None);
    }
    let bad = || error_response(StatusCode::BAD_REQUEST, "retire=true requires purge=true, pool, generation and lease_revision exactly once");
    let mut fields = std::collections::HashMap::new();
    for (k, v) in form_urlencoded::parse(query) {
        if fields.insert(k, v).is_some() { return Err(bad()); }
    }
    if !["retire", "purge"].iter().all(|k| fields.get(*k).is_some_and(|v| v == "true")) {
        return Err(bad());
    }
    let number = |k: &str| match fields.get(k).map(|v| v.parse::<u64>()) {
        Some(Ok(n)) => Ok(n),
        Some(Err(_)) | None => Err(bad()),
    };
    Ok(Some((number("generation")?, number("lease_revision")?)))
}

fn error_response(status: StatusCode, message: &str) -> Response<BoxBody> {
    json_response(status, &ApiResponse::error(message))
}

/// `409 cache_lost:`, carrying the name a rollback must send back (`mark`, `since`) and whose loss it is (`holder`, `inc`).
fn cache_lost_response(e: &RouterError, attach_id: u128, since_version: u64, holder: u128, inc: u128) -> Response<BoxBody> {
    let body = ApiResponse {
        mark: Some(format!("{attach_id:032x}")),
        since: Some(since_version),
        holder: (holder != 0).then(|| holder_text(holder)),
        inc: (inc != 0).then(|| inc_hex(inc)),
        ..ApiResponse::error(format!("cache_lost: {e}"))
    };
    json_response(StatusCode::CONFLICT, &body)
}

fn stale_record_text(name: &str) -> String {
    format!("stale_record: the record of '{name}' is not its current incarnation; re-read it")
}

/// `409 stale_record:`, carrying the incarnation that stands at the pool asked and its holder (left out when not known).
fn stale_record_response(name: &str, inc: u128, holder: u128) -> Response<BoxBody> {
    let body = ApiResponse { inc: Some(inc_hex(inc)), holder: (holder != 0).then(|| holder_text(holder)), ..ApiResponse::error(stale_record_text(name)) };
    json_response(StatusCode::CONFLICT, &body)
}

/// A holder as the PUT's `holder` writes it: `<node_id>:<incarnation>`, both decimal u64.
fn holder_text(holder: u128) -> String {
    format!("{}:{}", (holder >> 64) as u64, holder as u64)
}

/// The 32 lowercase hex digits an `inc` travels as (T4.13): fixed width, no bigint needed by a Go or JS client.
pub fn inc_hex(inc: u128) -> String {
    format!("{inc:032x}")
}

/// An `inc` as [`inc_hex`] writes it; any other width or digit set is `None`.
fn parse_inc(s: &str) -> Option<u128> {
    (s.len() == 32 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))).then(|| u128::from_str_radix(s, 16).ok()).flatten()
}

/// The caller's record and intent, from the query string of every name-addressed route (T4.12): `?intent=&pool=&inc=`.
#[derive(Default)]
struct RecordQuery {
    intent: Option<String>,
    pool: Option<String>,
    inc: Option<String>,
    expect_ver: Option<String>,
    expect_inc: Option<String>,
    mark: Option<String>,
    since: Option<String>,
    holder: Option<String>,
    class: Option<String>,
    /// The record of a volume source (`from=volume:V`): the pool and incarnation the caller holds for V (T4.12).
    from_pool: Option<String>,
    from_inc: Option<String>,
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
                "mark" => q.mark = Some(v.into_owned()),
                "since" => q.since = Some(v.into_owned()),
                "holder" => q.holder = Some(v.into_owned()),
                "class" => q.class = Some(v.into_owned()),
                "from_pool" => q.from_pool = Some(v.into_owned()),
                "from_inc" => q.from_inc = Some(v.into_owned()),
                _ => {}
            }
        }
    }
    q
}

/// A pool is a path under the db: non-empty, no empty or dot segment, no backslash.
fn valid_pool(pool: &str) -> bool {
    !pool.is_empty() && pool.len() <= 512 && !pool.contains('\\') && pool.split('/').all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

impl RecordQuery {
    /// `pool` as the request gave it: absent is `missing_pool`, malformed is `invalid_pool` (never guessed).
    fn pool(&self) -> Result<String, Response<BoxBody>> {
        match &self.pool {
            None => Err(error_response(StatusCode::BAD_REQUEST, "missing_pool: every name-addressed call carries the pool of the volume's record")),
            Some(p) if !valid_pool(p) => Err(error_response(StatusCode::BAD_REQUEST, "invalid_pool: not a pool name")),
            Some(p) => Ok(p.clone()),
        }
    }

    /// `inc` as the request gave it: absent is `missing_inc`, not 32 lowercase hex digits is `invalid_inc`.
    fn inc(&self) -> Result<u128, Response<BoxBody>> {
        match &self.inc {
            None => Err(error_response(StatusCode::BAD_REQUEST, "missing_inc: every name-addressed call carries the incarnation of the volume's record")),
            Some(i) => parse_inc(i).ok_or_else(|| error_response(StatusCode::BAD_REQUEST, "invalid_inc: an incarnation is 32 lowercase hex digits")),
        }
    }

    /// Who the PUT is (`?holder=<node_id>:<incarnation>&class=`, T4.14 r17): both required on every PUT.
    fn holder(&self) -> Result<crate::head::Holder, Response<BoxBody>> {
        use crate::head::HeadClass;
        let h = self.holder.as_deref().ok_or_else(|| error_response(StatusCode::BAD_REQUEST, "missing_holder: a PUT names its node and incarnation (holder=<node_id>:<incarnation>)"))?;
        let (node, inc) = h
            .split_once(':')
            .and_then(|(n, i)| Some((n.parse::<u64>().ok()?, i.parse::<u64>().ok()?)))
            .ok_or_else(|| error_response(StatusCode::BAD_REQUEST, "invalid_holder: holder is <node_id>:<incarnation>, both decimal u64"))?;
        let class = match self.class.as_deref() {
            None => return Err(error_response(StatusCode::BAD_REQUEST, "missing_class: a PUT names the class of the volume")),
            Some("instance") => HeadClass::Instance,
            Some("data_volume") => HeadClass::DataVolume,
            Some("node_scoped") => HeadClass::NodeScoped,
            Some(_) => return Err(error_response(StatusCode::BAD_REQUEST, "invalid_class: class is instance, data_volume or node_scoped")),
        };
        Ok(crate::head::Holder::new(node, inc, class))
    }

    /// The full record, pool first.
    fn record(&self) -> Result<(String, u128), Response<BoxBody>> {
        let pool = self.pool()?;
        Ok((pool, self.inc()?))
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
    from_volume: Option<(String, u128)>,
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

    // One attach of a name at a time (`attach_kernel::attach_admit`): held from before the map is read until this attach has ended, unwind
    // included. So an export found below was installed by no attach still running, and what this one unwinds it installed itself.
    let Some(hold) = router.hold_attach(name) else {
        return held_response(name);
    };

    // A resize holds the name: every other PUT of it waits (a second resize included). A resize that left its detach owed is finished first, so
    // the same request repeated attaches at the new size.
    if router.is_resizing(name) {
        return resize_retry_response(&RouterError::Resizing(name.to_string()));
    }
    if let Err(e) = router.finish_resize_detach(name).await {
        return resize_retry_response(&e);
    }

    // Already attached on this node → resize-or-noop (idempotent create). The record the caller names, if it names one, is the export's.
    let mut looked_up = router.get_export_info(name).await;
    router.after_map_lookup().await; // test seam: a no-op unless a test holds it here
    // A create is a new volume: an export kept of a volume that is gone never answers it.
    if intent == Intent::Create && looked_up.is_some() {
        match router.close_gone_resident(name).await {
            Ok(true) => looked_up = None,
            Ok(false) => {}
            Err(e) => return refusal(name, e),
        }
    }
    if let Some(export) = looked_up.take() {
        if req_pool.as_deref().is_some_and(|p| p != export.pool) || req_inc.is_some_and(|i| i != export.inc) {
            // An older incarnation than the caller's current record is superseded, not a stale record: closed here, opened again below.
            let older = match req_inc {
                Some(want) => router.resident_is_older_incarnation(name, req_pool.as_deref().unwrap_or(&export.pool), want).await,
                _ => Ok(false),
            };
            match older {
                Ok(true) => {
                    if let Err(e) = router.close_superseded(name).await {
                        return refusal(name, e);
                    }
                }
                Ok(false) => return refusal(name, RouterError::StaleRecord { name: name.to_string(), now: None }),
                Err(e) => return refusal(name, e),
            }
        } else {
            // Re-PUT of an already-attached export: re-run the fence. A strictly
            // higher composite token (the same instance re-placed cross-node OR
            // re-forked same-node) seizes and is honored; a stale token is rejected.
            match router.enforce_attach_fence(name, my_gen, my_lease, Some(who)).await {
                Ok(crate::block::fence::Fence::Grant) => looked_up = Some(export),
                Ok(crate::block::fence::Fence::Reject) => {
                    return error_response(
                        StatusCode::CONFLICT,
                        &format!(
                            "attach rejected: volume '{name}' is owned by a newer token \
                             than (generation={my_gen}, lease_revision={my_lease}) (fenced)"
                        ),
                    );
                }
                // Another node attached since this cache held the head (`cache_loss::superseded`): closed here, then attached below as on
                // a node that never had it.
                Err(RouterError::Superseded(_)) => {
                    if let Err(e) = router.close_superseded(name).await {
                        return refusal(name, e);
                    }
                }
                // No head of a resident export: answered as an attach of a volume with none, and nothing of the export is touched.
                Err(e @ RouterError::HeadAbsent(_)) => return error_response(StatusCode::NOT_FOUND, &format!("lineage_lost: {e}")),
                Err(e @ RouterError::Resizing(_)) => return resize_retry_response(&e),
                Err(e) => {
                    error!(export = %name, error = %e, "attach fence failed");
                    return refusal(name, e);
                }
            }
        }
    }

    // Already attached on this node → resize-or-noop (idempotent create).
    if let Some(export) = looked_up {
        let current_size_gb = export.size as f64 / 1_073_741_824.0;
        if req.size_gb > current_size_gb {
            return match router.resize_export(name, req.size_gb).await {
                Ok(()) => {
                    // The resize gives back the device the export had. One that had none (a create cut off before its device) gets it here.
                    #[cfg(target_os = "linux")]
                    if router.get_export_info(name).await.is_some_and(|i| i.device.is_none())
                        && let Err(e) = router.register_device(name, &export.transport).await
                    {
                        warn!(export = %name, error = %e, "device registration after resize failed");
                        if export.transport == "ublk" {
                            return device_error_response(name, &e);
                        }
                    }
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
                Err(e @ RouterError::Resizing(_)) => resize_retry_response(&e),
                Err(e) => refusal(name, e),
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

    // Not attached here. The definition is the head's (`head.def`): an attach reads it from the head at the caller's pool, a create writes it.
    // Nothing is looked up by name (T4.1): the pool is the caller's, or its source's.
    // A create of a head beside a source read: the grant's check of the table (CE-D1) is a round trip of its own, asked for here so it runs
    // beside the source's read instead of after it. An attach and a blank create write no fork head, so they ask for nothing.
    let (source, grant) = if intent == Intent::Create && !matches!(from, FromRef::Blank) {
        let (source, grant) = tokio::join!(router.resolve_source(from, from_volume.as_ref().map(|(p, i)| (p.as_str(), *i))), router.ask_create_grant());
        (source, Some(grant))
    } else {
        (router.resolve_source(from, from_volume.as_ref().map(|(p, i)| (p.as_str(), *i))).await, None)
    };

    // An attach never creates (T4.5): its pool is the caller's (or its source's), the head there must exist and be the caller's incarnation.
    // Absent is `lineage_lost`; a stale record is 409.
    let (resolved, admitted) = if intent == Intent::Attach {
        let pool = match req_pool.clone().or_else(|| source.as_ref().ok().and_then(|s| s.pool.clone())) {
            Some(p) => p,
            // No pool given and none from the source: a source that failed to resolve is that failure, never "missing_pool" (a store read
            // that timed out on the destination answered 400 and read as a request the caller got wrong).
            None => {
                return match source {
                    Err(e) => refusal(name, e),
                    Ok(_) => error_response(StatusCode::BAD_REQUEST, "missing_pool: an attach names the pool of the volume's record"),
                };
            }
        };
        match router.admit_record_def(name, &pool, req_inc).await {
            Ok(Some((def, read))) if def.s3_prefix() == pool => (Some(def), Some(read)),
            Ok(Some(_)) => return refusal(name, RouterError::StaleRecord { name: name.to_string(), now: None }),
            Ok(None) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, &format!("attach of '{name}': the export is in the map but was not found there")),
            Err(RouterError::ExportNotFound(_)) => return error_response(StatusCode::NOT_FOUND, &format!("lineage_lost: no head of '{name}' in pool '{pool}'")),
            Err(e) => return refusal(name, e),
        }
    } else {
        (None, None)
    };
    // A create's pool is its source's; naming another is refused, never silently overridden (T4.2).
    if intent == Intent::Create
        && let (Some(want), Ok(src)) = (&req_pool, &source)
        && let Some(have) = &src.pool
        && want != have
    {
        return error_response(StatusCode::BAD_REQUEST, &format!("pool_mismatch: the source of '{name}' lives in pool '{have}', not '{want}'"));
    }

    // A create writes its head create-only; a head it finds there is adopted when it is its own (T4.2, `create_export_once`). An attach never
    // reaches the create arm.
    let defined = resolved.is_some();
    let (config, fork_manifest, fork_seq, fork_base) = if let Some(existing) = resolved {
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
            "re-attaching volume from its head"
        );
        (config, None, None, None)
    } else {
        // CREATE or FORK: resolve the logical source to physical coordinates.
        // The source's pool becomes the new volume's pool so CoW pack sharing
        // works; blank volumes get their own pool (= their name).
        let src = match source {
            Ok(s) => s,
            Err(e) => return refusal(name, e),
        };
        // D29: a restore in place (a snapshot of this very volume as its own source) is refused. The collector's soundness (Theorem H)
        // covers a copy into a NEW manifest name; no production state reaches this, and a refusal is cheaper than a proof for it.
        if src.snapshot_sequence.is_some() && src.manifest_name.as_deref() == Some(name) {
            return error_response(StatusCode::CONFLICT, &format!("restore in place is not supported: {name} cannot be restored from its own snapshot"));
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
        (config, src.manifest_name, src.snapshot_sequence, src.base)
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
        .create_export_deferred(config.clone(), req.readonly, fork_manifest.as_deref(), fork_seq, crate::block::router::Intake { base: fork_base, head: admitted.clone(), grant, reopen: false, token: Some(crate::block::fence::compose_token(my_gen, my_lease)) }, attempt.as_ref(), Some(who), &hold)
        .await;
    let create_ms = t_create.elapsed().as_millis() as u64;

    match create_result {
        Ok(pending) => {
            // From here the export is in the map without its definition or its device: if the client goes away (this future is dropped)
            // before the attach is whole, the guard asks `attach_kernel::attach_fate` and unwinds it.
            let needs_device = cfg!(target_os = "linux") && transport == "ublk";
            if let Some(a) = &attempt {
                router.stamp_writer(name, a);
            }
            // A fork's head is still `Creating`: its `Live` PUT runs beside the io below, and nothing answers success until it is acknowledged.
            let (head_create_ms, recheck_ms) = pending.as_ref().map_or((0, 0), |p| (p.head_create_ms, p.recheck_ms));
            let live_handle = pending.as_ref().map(PendingLive::handle);
            let mut attach = AttachGuard::new(router, hold, &transport, needs_device, attempt.take(), pending);
            // Attach-time fence + seize, BEFORE persisting the index, registering
            // the device, or serving any I/O. A rejected attach has uploaded zero
            // data packs, so there is nothing to orphan — this is what prevents
            // the at-sync orphaned-packs data loss. (0,0) is Grant only
            // against an unfenced volume.
            match router.enforce_attach_fence_on(name, my_gen, my_lease, Some(who), admitted).await {
                Ok(crate::block::fence::Fence::Grant) => {}
                Ok(crate::block::fence::Fence::Reject) => {
                    attach.unwind().await;
                    return error_response(
                        StatusCode::CONFLICT,
                        &format!(
                            "attach rejected: volume '{name}' is owned by a newer token \
                             than (generation={my_gen}, lease_revision={my_lease}) (fenced)"
                        ),
                    );
                }
                Err(e) => {
                    attach.unwind().await;
                    error!(export = %name, error = %e, "attach fence failed");
                    return refusal(name, e);
                }
            }

            // The definition is the head's, written by the create that made the head (T4.1): there is no second object to save, so no step here
            // can leave an export without its definition. `saved` is that fact for `attach_kernel::attach_fate`.
            attach.saved = true;
            let t_io = Instant::now();
            // A registration still running when the client goes away is not cancelled with this future (the device is made by blocking
            // work): `registering` tells the guard's drop, which never counts it as a device (`attach_kernel::drop_fate`).
            #[cfg(target_os = "linux")]
            {
                attach.registering = true;
            }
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
            let (register_result, (live_result, live_ms), ()) = tokio::join!(router.register_device(name, &transport), live, router.await_restamps(Some(name)));
            #[cfg(target_os = "linux")]
            {
                attach.registering = false;
            }
            #[cfg(not(target_os = "linux"))]
            let ((live_result, live_ms), ()) = tokio::join!(live, router.await_restamps(Some(name)));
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

            // The kernel decides whether the export stays. A ublk export without its device is unusable and a retry would hit the idempotency
            // check: tear it down and say why, never answer 201 with no device. An NBD export is also served over TCP, so a missing /dev/nbdN
            // is not a failure.
            if attach_kernel::attach_fate(needs_device, attach.registered, attach.saved, attach.live) == attach_kernel::Fate::Unwind {
                attach.unwind().await;
                if let Err(e) = live_result {
                    return error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        &format!("Export head not made live ({e}); in-memory state cleaned up, retry the request"),
                    );
                }
                #[cfg(target_os = "linux")]
                if let Err(e) = register_result {
                    return device_error_response(name, &e);
                }
                return error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("attach of '{name}' did not complete; in-memory state cleaned up, retry the request"),
                );
            }
            #[cfg(target_os = "linux")]
            if let Err(e) = register_result {
                warn!(export = %name, error = %e, "device registration failed");
            }
            // A head a failed create or purge still owes the delete of is taken over before it is anyone's (`attach_kernel::may_keep`).
            if !attach_kernel::may_keep(attach.owes, false) {
                if let Err(e) = router.take_over_owed_head(name).await {
                    attach.unwind().await;
                    error!(export = %name, error = %e, "a head still owed a delete could not be taken over");
                    return refusal(name, e);
                }
                attach.owes = false;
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
        // 503: a resize of the name began since this request looked.
        Err(e @ RouterError::Resizing(_)) => resize_retry_response(&e),
        Err(e) => refusal(name, e),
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

/// An attach or a removal holds the name.
fn held_response(name: &str) -> Response<BoxBody> {
    retry_later_response(&format!("retry_later: another attach or removal of '{name}' is in progress; retry the request"))
}

/// A create of `name` has not yet acknowledged its head's `Live` PUT: every other request for the name is told to retry.
fn going_live_response(name: &str) -> Response<BoxBody> {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        &format!("create of '{name}' is still completing its head; retry the request"),
    )
}

/// Unwind a failed attach (`unwind_failed_create`): a head this create wrote is also deleted (`attach_kernel::unwind_purge`); a re-attach, and a
/// create that adopted a head, only leave the map. A failed purge is counted and its durable intent stays for the sweep.
async fn unwind_unsaved(router: &ExportRouter, hold: &AttachHold, transport: &str, attempt: Option<&UnsavedAttempt>) {
    if let Err(e) = router.unwind_failed_create(hold, transport, attempt).await {
        error!(export = %hold.name(), error = %e, "unwind of a failed create left its store state to the sweep");
    }
}

/// The attach of a volume between `create_export` and the end of `create_or_attach_volume`. If the future is dropped before
/// [`Self::finish`] (the client went away, the request was cancelled), the drop asks `attach_kernel::attach_fate` with what the attach had
/// done and, when it says `Unwind`, tears the export down in the background (`cleanup_failed_create`), so no export is left without its
/// block device. The idempotent re-PUT then creates it afresh.
struct AttachGuard {
    router: Arc<ExportRouter>,
    /// The name's hold: released when the guard drops, or when the unwind its drop spawned has run.
    hold: Option<AttachHold>,
    transport: String,
    needs_device: bool,
    /// The attempt, when this request is a create: its unwind deletes the head only if this create wrote it.
    attempt: Option<UnsavedAttempt>,
    registered: bool,
    saved: bool,
    /// The head is `Live` (acknowledged), or its create left none pending. False while a fork's `Live` PUT is unacknowledged.
    live: bool,
    /// The fork head's pending `Live`.
    pending: Option<PendingLive>,
    /// `register_device` is in flight (set before the join, cleared after it): true at a drop means the registration was cut off.
    registering: bool,
    /// An earlier failed create or purge of the name still owes a delete and this attach has not taken the head over
    /// (`attach_kernel::may_keep`). The hold keeps the answer true for the life of the guard: none is booked or replayed meanwhile.
    owes: bool,
    finished: bool,
}

impl AttachGuard {
    fn new(router: &Arc<ExportRouter>, hold: AttachHold, transport: &str, needs_device: bool, attempt: Option<UnsavedAttempt>, pending: Option<PendingLive>) -> Self {
        Self {
            router: Arc::clone(router),
            owes: router.owes_delete(hold.name()),
            hold: Some(hold),
            transport: transport.to_string(),
            needs_device,
            attempt,
            registered: false,
            saved: false,
            live: pending.is_none(),
            pending,
            registering: false,
            finished: false,
        }
    }

    /// The attach ended on its own path (success, or it has unwound the export itself): nothing for the drop to do.
    fn finish(&mut self) {
        self.finished = true;
    }

    /// The attach failed on its own path: unwind what it installed, its hold on the name kept until that is done.
    async fn unwind(&mut self) {
        self.finish();
        if let Some(hold) = &self.hold {
            unwind_unsaved(&self.router, hold, &self.transport, self.attempt.as_ref()).await;
        }
    }
}

impl Drop for AttachGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let saved = self.saved && attach_kernel::may_keep(self.owes, false);
        if attach_kernel::drop_fate(self.needs_device, self.registered, saved, self.live, self.registering) == attach_kernel::Fate::Keep {
            self.finish();
            return;
        }
        let Some(hold) = self.hold.take() else { return };
        warn!(export = %hold.name(), "attach interrupted before it was whole; tearing the export down");
        let router = Arc::clone(&self.router);
        let (transport, attempt) = (std::mem::take(&mut self.transport), self.attempt.take());
        // The head never went `Live`: counted with the live failures; the unwind purges it (a retry creates afresh or adopts, T4.2).
        let unlive = !self.live && self.pending.is_some();
        if unlive {
            router.count_create_live_failure();
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // The attempt moves into the task: it stays live (the sweep leaves its intent) until the unwind has run. So does the hold on the name:
            // no other attach installs an export the unwind would remove, and no request is handed one whose head is still `Creating`.
            handle.spawn(async move {
                unwind_unsaved(&router, &hold, &transport, attempt.as_ref()).await;
            });
        } else {
            // No runtime on this thread. The guard lives in the create's spawned task (`handle_request`), so this is reached only when the task is
            // dropped off a runtime thread, i.e. while a runtime is being torn down (the process is exiting). Unwind it anyway, synchronously, on a
            // private runtime: the export leaves the map, its device goes, the head and the definition are purged, and only then is the name
            // released, so the same code is right if a server is still serving.
            match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt.block_on(unwind_unsaved(&router, &hold, &transport, attempt.as_ref())),
                Err(e) => {
                    // Nothing can unwind it: owed whole to the sweep, counted (a registered device is left too), and the name stays held for the
                    // life of the process, never released into a re-PUT that would be handed an export whose head is `Creating`.
                    router.count_skipped_unwind(hold.name(), attempt.as_ref());
                    if self.registered {
                        router.count_device_left(hold.name());
                    }
                    error!(export = %hold.name(), error = %e, "attach interrupted with no runtime and none could be built: its intent is left to the sweep, the name stays held");
                    std::mem::forget(hold);
                }
            }
        }
    }
}

/// Handle API requests: every request of the server passes here, whatever its route. A stopping daemon's answers are
/// `stop_answer::answers`'s, asked before the route runs and again when it has answered.
async fn handle_request<B>(
    router: Arc<ExportRouter>,
    req: Request<B>,
) -> Result<Response<BoxBody>, Infallible>
where
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: std::fmt::Display,
{
    use glidefs_kernels::stop_answer::{At, Route, answers};
    let start = std::time::Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let kind = match (&method, path.as_str()) {
        (&Method::GET, "/health" | "/api/version" | "/metrics") => Route::Process,
        (&Method::PUT | &Method::POST, _) => Route::Work,
        _ => Route::Other,
    };
    let response = if answers(router.is_stopping(), kind, At::Arrival) {
        let response = route(Arc::clone(&router), req).await?;
        // Asked again: the stop may have begun, and emptied the map, while the route ran.
        if answers(router.is_stopping(), kind, At::Answer { success: response.status().is_success() }) {
            response
        } else {
            stopping_response()
        }
    } else {
        stopping_response()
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

/// 503 `retry_later`: the daemon is stopping and cannot say; its successor answers the request repeated.
fn stopping_response() -> Response<BoxBody> {
    retry_later_response("retry_later: the daemon is stopping; repeat the request")
}

/// The routes.
async fn route<B>(
    router: Arc<ExportRouter>,
    req: Request<B>,
) -> Result<Response<BoxBody>, Infallible>
where
    B: hyper::body::Body + Send + 'static,
    B::Data: Send,
    B::Error: std::fmt::Display,
{
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri.path().to_string();
    let path_parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();

    // Every request that names a held name, other than the create's own PUT (which orders its own check after the map read), is refused while
    // that name's create waits on its head's `Live` PUT: a DELETE (purge), drain, snapshot, tag, promote, a bless or profile or a manifest HEAD
    // must not read or act on a head still `Creating`. Only the segment that carries a volume name is read (`volume_name_of`): a pool
    // prefix, a snapshot sequence or an owner that equals a held name is not that volume. instd's cleanup DELETE of a held name gets this 503
    // only while the create is in flight; the hold is released when the create ends (acknowledged or unwound).
    let is_create_put = method == Method::PUT && matches!(path_parts.as_slice(), ["api", "exports", _]);
    if !is_create_put
        && let Some(held) = volume_name_of(&path_parts)
        && router.is_going_live(held)
    {
        return Ok(going_live_response(held));
    }

    // Every name-addressed route takes the caller's `{pool, inc}` (T4.12) and refuses a stale one (T4.13): one gate, before any handler. The
    // PUT is the exception: its intent decides what the record must be (`create_or_attach_volume`). A purge also runs for a head that is
    // absent (an earlier purge finished) or `Purging` (it resumes): only a stale record is refused there.
    // A retirement with no inc is a conditional write on a missing key only, never permission to delete.
    let mut missing_pool = None;
    let retire = if method == Method::DELETE && matches!(path_parts.as_slice(), ["api", "exports", _]) {
        match retirement(&uri) {
            Ok(Some(token)) => {
                let q = record_query(&uri);
                if q.inc.is_none() {
                    if q.expect_inc.is_some() || q.expect_ver.is_some() {
                        return Ok(error_response(StatusCode::BAD_REQUEST, "a conditional purge requires an incarnation"));
                    }
                    missing_pool = match q.pool() {
                        Ok(pool) => Some(pool),
                        Err(resp) => return Ok(resp),
                    };
                }
                Some(token)
            }
            Ok(None) => None,
            Err(resp) => return Ok(resp),
        }
    } else { None };
    let mut record: Option<(String, u128)> = None;
    if let ["api", "exports", name, rest @ ..] = path_parts.as_slice()
        && missing_pool.is_none()
        && !(method == Method::PUT && rest.is_empty())
        && !cfg!(feature = "mut_gate_skips_pool")
    {
        let (pool, inc) = match record_query(&uri).record() {
            Ok(r) => r,
            Err(resp) => return Ok(resp),
        };
        // A purge on the caller's read (`expect_ver`) takes ONE GET of the head, its own: the gate reads none for a name not attached here.
        let conditional = method == Method::DELETE && rest.is_empty() && record_query(&uri).expect_ver.is_some() && !router.is_attached(name);
        match if conditional { Ok(()) } else { router.admit_record(name, &pool, Some(inc)).await } {
            Ok(()) => {}
            Err(RouterError::ExportNotFound(_) | RouterError::PurgeRunning(_)) if method == Method::DELETE && rest.is_empty() => {}
            // No head in the store, but this node holds files of the name and withholds it: not "gone".
            Err(e) => {
                let withheld = matches!(e, RouterError::ExportNotFound(_)).then(|| router.withheld_answer(name)).flatten();
                return Ok(withheld.map_or_else(|| refusal(name, e), |(fate, message)| withheld_response(fate, &message)));
            }
        }
        record = Some((pool, inc));
    }

    let response = match (method.clone(), path_parts.as_slice()) {
        // GET /api/heads?pool=&node= - the heads of a pool that `node` (a u64 node id) holds. One LIST of the pool's head store and one GET per
        // head, no index (T4.14 r17); with `&name=`, that one head and no LIST. Reads only; a store failure is 503 `retry_later`, never a short answer.
        (Method::GET, ["api", "heads"]) => {
            let q = record_query(&uri);
            let node = form_urlencoded::parse(uri.query().unwrap_or("").as_bytes()).find(|(k, _)| k == "node").and_then(|(_, v)| v.parse::<u64>().ok());
            let only = form_urlencoded::parse(uri.query().unwrap_or("").as_bytes()).find(|(k, _)| k == "name").map(|(_, v)| v.into_owned());
            if let Some(Err(e)) = only.as_deref().map(crate::block::router::validate_export_name) {
                return Ok(error_response(StatusCode::BAD_REQUEST, &e.to_string()));
            }
            match (q.pool.as_deref().filter(|p| valid_pool(p)), node) {
                (None, _) => error_response(StatusCode::BAD_REQUEST, "missing_pool: GET /api/heads takes ?pool=<pool>&node=<node_id>"),
                (_, None) => error_response(StatusCode::BAD_REQUEST, "missing_node: GET /api/heads takes ?pool=<pool>&node=<node_id> (decimal u64)"),
                (Some(pool), Some(node)) => match router.heads_held_by(pool, node, only.as_deref()).await {
                    Ok(rows) => json_response(
                        StatusCode::OK,
                        &HeadsResponse {
                            heads: rows
                                .into_iter()
                                .map(|h| HeadRow {
                                    name: h.name,
                                    inc: inc_hex(h.inc),
                                    ver: h.ver,
                                    life: format!("{:?}", h.life).to_lowercase(),
                                    holder: holder_text(h.holder),
                                    class: match h.class {
                                        crate::head::HeadClass::Instance => "instance",
                                        crate::head::HeadClass::DataVolume => "data_volume",
                                        crate::head::HeadClass::NodeScoped => "node_scoped",
                                    }
                                    .to_string(),
                                    written: h.written,
                                    rollbacks: h.rollbacks,
                                })
                                .collect(),
                        },
                    ),
                    Err(e) => error_response(StatusCode::SERVICE_UNAVAILABLE, &format!("retry_later: {e}")),
                },
            }
        }

        // GET /api/exports - List all exports
        (Method::GET, ["api", "exports"]) => {
            let exports = router.list_exports().await;
            let responses: Vec<_> = exports
                .into_iter()
                .map(ExportInfoResponse::from)
                .collect();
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
                Some(_) => return Ok(error_response(StatusCode::BAD_REQUEST, "invalid_intent: intent is 'create' or 'attach'")),
                None => return Ok(error_response(StatusCode::BAD_REQUEST, "missing_intent: a PUT says whether it creates or attaches")),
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
                            &format!(
                                "Invalid transport '{}': must be 'nbd' or 'ublk'",
                                t
                            ),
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
            // A volume source takes the caller's record of the source (`from_pool`, `from_inc`, both or `400`): a name is never looked up (T4.12).
            let from_volume = match &from {
                FromRef::Volume(_) => {
                    let pool = match rq.from_pool.as_deref() {
                        Some(p) if valid_pool(p) => p.to_string(),
                        Some(_) => return Ok(error_response(StatusCode::BAD_REQUEST, "invalid_pool: from_pool is not a pool name")),
                        None => return Ok(error_response(StatusCode::BAD_REQUEST, "missing_pool: a volume source names the pool of its record (from_pool)")),
                    };
                    let inc = match rq.from_inc.as_deref() {
                        Some(i) => match parse_inc(i) {
                            Some(i) => i,
                            None => return Ok(error_response(StatusCode::BAD_REQUEST, "invalid_inc: from_inc is 32 lowercase hex digits")),
                        },
                        None => return Ok(error_response(StatusCode::BAD_REQUEST, "missing_inc: a volume source names the incarnation of its record (from_inc)")),
                    };
                    Some((pool, inc))
                }
                _ => None,
            };
            let router = Arc::clone(&router);
            let name = name.to_string();
            match tokio::spawn(async move {
                create_or_attach_volume(&router, &name, &put_req, &from, from_volume, intent, req_pool, req_inc, who).await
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
                Some(export) => json_response(
                    StatusCode::OK,
                    &ExportInfoResponse::from(export),
                ),
                // Boot withheld it (`boot_fate`): a typed error, never a 404 that reads as "gone".
                None => match router.withheld_answer(name) {
                    Some((fate, msg)) => withheld_response(fate, &msg),
                    None => match record.as_ref() {
                        // Not attached here: the head at the caller's pool answers (the gate admitted the record).
                        Some((pool, _)) => match router.stored_export_info(name, pool).await {
                            Ok(Some(info)) => json_response(StatusCode::OK, &ExportInfoResponse::from(info)),
                            Ok(None) => error_response(StatusCode::NOT_FOUND, &format!("Export '{}' not found", name)),
                            Err(e) => refusal(name, e),
                        },
                        None => error_response(StatusCode::NOT_FOUND, &format!("Export '{}' not found", name)),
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
                Err(e) => refusal(name, e),
            }
        }

        // POST /api/exports/{name}/flush-mode?pool=&inc= - switch a served export between background upload and drain-only. Idempotent.
        (Method::POST, ["api", "exports", name, "flush-mode"]) => {
            let body = match req.into_body().collect().await {
                Ok(b) => b.to_bytes(),
                Err(e) => return Ok(error_response(StatusCode::BAD_REQUEST, &e.to_string())),
            };
            let FlushModeRequest { mode, generation } = match serde_json::from_slice::<FlushModeRequest>(&body) {
                Ok(r) => r,
                Err(e) => return Ok(error_response(StatusCode::BAD_REQUEST, &format!("Invalid JSON: {e}"))),
            };
            let router = Arc::clone(&router);
            let name = name.to_string();
            // Run to completion if the client goes away, so the live mode does not stay behind a head already written.
            match tokio::spawn(async move { router.set_flush_mode_at(&name, mode, generation, record).await.map_err(|e| (name, e)) }).await {
                Ok(Ok(())) => {
                    let mut response = json_response(StatusCode::OK, &ApiResponse::success(format!("flush mode is {}", mode.as_str())));
                    if let Some(n) = generation {
                        response.headers_mut().insert("x-glidefs-flush-generation", n.to_string().parse().expect("decimal header"));
                    }
                    response
                }
                Ok(Err((_, e @ RouterError::Resizing(_)))) => resize_retry_response(&e),
                Ok(Err((name, e))) => refusal(&name, e),
                Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &format!("flush-mode task failed: {e}")),
            }
        }

        // POST /api/exports/{name}/drain - Drain export to S3
        (Method::POST, ["api", "exports", name, "drain"]) => {
            match router.drain_export(name).await {
                Ok(()) => json_response(
                    StatusCode::OK,
                    &ApiResponse::success(format!("Export '{}' drained", name)),
                ),
                Err(e) => refusal(name, e),
            }
        }

        // POST /api/exports/{name}/rollback?pool=&inc=&mark=&since= - accept a cache loss (bug 22). An attach refused `cache_lost` found the volume's head marked by a
        // writer whose cache is gone: its acknowledged writes are unpublished. This clears the mark (one CAS, idempotent) and counts the acceptance; the next
        // attach proceeds from the last published head. `mark` and `since` are the refusal's: a rollback that lands after another writer attached is
        // 409 `mark_moved:` and writes nothing.
        (Method::POST, ["api", "exports", name, "rollback"]) => {
            let Some((pool, _)) = record.clone() else {
                return Ok(error_response(StatusCode::BAD_REQUEST, "missing_pool: a rollback names the pool of the volume's record"));
            };
            let named = record_query(&uri);
            let (Some(mark), Some(since)) = (named.mark.as_deref().and_then(parse_inc), named.since.as_deref().and_then(|s| s.parse::<u64>().ok())) else {
                return Ok(error_response(StatusCode::BAD_REQUEST, "missing_mark: a rollback names the `mark` (32 hex) and `since` of the cache_lost refusal it accepts"));
            };
            match router.rollback_export(name, &pool, mark, since).await {
                Ok(rollbacks) => json_response(StatusCode::OK, &serde_json::json!({ "name": name, "rollbacks": rollbacks })),
                Err(e) => refusal(name, e),
            }
        }

        // POST /api/exports/{name}/snapshot - Snapshot export to S3 manifest
        (Method::POST, ["api", "exports", name, "snapshot"]) => {
            let bytes = match req.into_body().collect().await {
                Ok(body) => body.to_bytes(),
                Err(_) => return Ok(error_response(StatusCode::BAD_REQUEST, "Incomplete snapshot request")),
            };
            let (tag, owner, issued) = if bytes.is_empty() {
                (None, None, None)
            } else {
                match serde_json::from_slice::<SnapshotRequest>(&bytes) {
                    Ok(r) => (r.tag, r.owner, r.issued_at_ms),
                    Err(e) => return Ok(error_response(StatusCode::BAD_REQUEST, &format!("Invalid JSON: {e}"))),
                }
            };
            // Include the time before the first read. A delayed delivery or a retry
            // must not get another full window after an owner's close marker expires.
            let received = Instant::now();
            if owner.is_some() && tag.is_some() {
                return Ok(error_response(StatusCode::BAD_REQUEST, "An owned cut cannot publish a separate tag"));
            }
            let started = match (&owner, issued) {
                (None, None) => received,
                (Some(_), Some(issued)) => {
                    let age = u64::try_from(chrono::Utc::now().timestamp_millis()).ok()
                        .and_then(|now| glidefs_kernels::snapshot_owner::ingress_age_ms(issued, now));
                    let Some(started) = age.and_then(|ms| received.checked_sub(std::time::Duration::from_millis(ms))) else {
                        return Ok(error_response(StatusCode::REQUEST_TIMEOUT, "Invalid or expired snapshot issue time"));
                    };
                    started
                }
                _ => return Ok(error_response(StatusCode::BAD_REQUEST, "owner and issued_at_ms must be supplied together")),
            };
            match router.snapshot_export_owned_at(name, tag.as_deref(), owner.as_deref(), started).await {
                Ok(result) => json_response(StatusCode::OK, &result),
                Err(e) => refusal(name, e),
            }
        }

        // POST /api/exports/{name}/snapshot-owners/{owner}/close - Close an owner tag: a later cut under it that cut nothing is refused
        // (409 `owner_closed:`), so after this returns the tag's listing only shrinks. Idempotent.
        (Method::POST, ["api", "exports", name, "snapshot-owners", owner, "close"]) => {
            match router.close_snapshot_owner(name, owner).await {
                Ok(()) => json_response(StatusCode::OK, &serde_json::json!({})),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}' or owner '{}'", name, owner),
                ),
                Err(e) => refusal(name, e),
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
                    &ApiResponse::success(format!(
                        "Tagged '{}' as '{}'",
                        name, tag_req.tag
                    )),
                ),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    "Invalid export or tag name",
                ),
                Err(e) => refusal(name, e),
            }
        }

        // GET /api/exports/{name}/snapshots - List snapshot sequences
        (Method::GET, ["api", "exports", name, "snapshots"]) => {
            // The store answers, for a volume served here or not: the gate admitted the record.
            let listed = match &record {
                Some((pool, inc)) => router.list_snapshots_at(name, pool, *inc, None).await,
                None => router.list_export_snapshots(name).await,
            };
            match listed {
                Ok(sequences) => json_response(StatusCode::OK, &sequences),
                Err(e) => refusal(name, e),
            }
        }

        // GET /api/exports/{name}/snapshot-owners/{owner} - The sequences cut under an owner tag. A distinct
        // route, not a query on the list: a daemon that predates it answers 404, never every sequence of the export.
        (Method::GET, ["api", "exports", name, "snapshot-owners", owner]) => {
            let listed = match &record {
                Some((pool, inc)) => router.list_snapshots_at(name, pool, *inc, Some(owner)).await,
                None => router.list_export_snapshots_owned(name, Some(owner)).await,
            };
            match listed {
                Ok(sequences) => json_response(StatusCode::OK, &sequences),
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid export name '{}' or owner '{}'", name, owner),
                ),
                Err(e) => refusal(name, e),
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
                Ok(sequence) => match router.snapshot_stored_bytes(name, record.as_ref().map_or(name, |r| r.0.as_str()), record.as_ref().map_or(0, |r| r.1), sequence).await {
                    Ok(stored_bytes) => json_response(
                        StatusCode::OK,
                        &SnapshotInfoResponse { name: name.to_string(), sequence, stored_bytes },
                    ),
                    Err(RouterError::ExportNotFound(_) | RouterError::SnapshotNotFound(..)) => {
                        error_response(
                            StatusCode::NOT_FOUND,
                            &format!("Snapshot {sequence} of '{name}' not found"),
                        )
                    }
                    Err(e) => refusal(name, e),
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
                Ok(sequence) => match match &record {
                    Some((pool, inc)) => router.delete_snapshot_at(name, pool, *inc, sequence).await,
                    None => router.delete_export_snapshot(name, sequence).await,
                } {
                    Ok(()) => json_response(
                        StatusCode::OK,
                        &ApiResponse::success(format!(
                            "Snapshot seq={} deleted for '{}'",
                            sequence, name
                        )),
                    ),
                    Err(e) => refusal(name, e),
                },
            }
        }

        // POST /api/exports/{name}/promote - Promote readonly to read-write
        (Method::POST, ["api", "exports", name, "promote"]) => {
            let (generation, lease_revision) = request_token(&req).unwrap_or_default();
            match router.promote_export(name, generation, lease_revision).await {
                Ok(()) => json_response(
                    StatusCode::OK,
                    &ApiResponse::success(format!("Export '{}' promoted to read-write", name)),
                ),
                Err(e) => refusal(name, e),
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
                .promote_snapshot_to_base(name, promote_req.sequence, &promote_req.base_name, promote_req.request_id.as_deref())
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
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    "Invalid export or base name",
                ),
                Err(e) => refusal(name, e),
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
            // A removal takes the name as an attach does (`attach_kernel::attach_admit`): run beside one, it can find nothing, answer Ok and
            // leave the attach to serve what it then installs.
            let Some(_hold) = router.hold_attach(name) else {
                return Ok(held_response(name));
            };
            let token = request_token(&req);
            let pool = record.as_ref().map(|r| r.0.as_str()).or(missing_pool.as_deref()).unwrap_or(name);
            // `expect_ver`: a purge on the caller's earlier read of the head (instd's staging eviction). 409 `expect_mismatch:` leaves the head alone.
            let rq = record_query(&uri);
            let expect = match (rq.expect_ver.as_deref(), rq.expect_inc.as_deref()) {
                (None, None) => None,
                (Some(v), Some(i)) => match (v.parse::<u64>(), parse_inc(i)) {
                    (Ok(v), Some(i)) => Some((v, i)),
                    _ => return Ok(error_response(StatusCode::BAD_REQUEST, "invalid_expect: expect_ver is a number and expect_inc 32 lowercase hex digits")),
                },
                _ => return Ok(error_response(StatusCode::BAD_REQUEST, "invalid_expect: expect_ver and expect_inc come together")),
            };
            let removed = if let Some((generation, lease_revision)) = retire {
                router.retire_export(name, pool, generation, lease_revision, expect, record.as_ref().map(|r| r.1)).await
            } else if purge {
                let (generation, lease_revision) = token.unwrap_or_default();
                router.purge_releasing(name, pool, generation, lease_revision, expect, record.as_ref().map(|r| r.1)).await
            } else {
                router.release_export(name, record.as_ref().map(|r| r.0.as_str()), record.as_ref().map(|r| r.1), token).await
            };
            let mut response = match removed {
                Ok(0) => json_response(
                    StatusCode::OK,
                    &ApiResponse::success(format!("Export '{}' removed", name)),
                ),
                Ok(dropped) => {
                    let why = if purge { "purged" } else { "superseded" };
                    let mut body = ApiResponse::success(format!("Export '{name}' removed: {why}, {dropped} unpublished blocks dropped"));
                    body.dropped_blocks = Some(dropped);
                    json_response(StatusCode::OK, &body)
                }
                Err(e) => refusal(name, e),
            };
            if retire.is_some() && response.status().is_success() {
                response.headers_mut().insert("x-glidefs-retired", hyper::header::HeaderValue::from_static("1"));
            }
            response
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
                Err(e) => refusal(manifest_name, e),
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
                Err(e) => refusal(name, e),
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
                (Some(u), Some(p)) => {
                    oci_registry::Credentials::UsernamePassword {
                        username: u,
                        password: p,
                    }
                }
                _ => oci_registry::Credentials::Anonymous,
            };

            match router.bless_oci_image(s3_prefix, name, &bless_req.oci_image, credentials, bless_req.insecure).await
            {
                Ok(status) => {
                    let code = if status.state == "complete" {
                        StatusCode::OK
                    } else {
                        StatusCode::ACCEPTED
                    };
                    json_response(code, &status)
                }
                Err(e) => refusal(name, e),
            }
        }

        // GET /api/bless/{s3_prefix}/{name} - Poll bless status
        (Method::GET, ["api", "bless", s3_prefix, name]) => {
            if s3_prefix.contains("..") || name.contains("..") {
                return Ok(error_response(StatusCode::BAD_REQUEST, "Invalid path"));
            }

            match router.bless_status(s3_prefix, name).await {
                Ok(Some(status)) => json_response(StatusCode::OK, &status),
                Ok(None) => empty_response(StatusCode::NOT_FOUND),
                Err(e) => refusal(name, e),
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
                Err(RouterError::Profile(m)) => {
                    error_response(StatusCode::SERVICE_UNAVAILABLE, &m)
                }
                Err(RouterError::InvalidExportName(_)) => error_response(
                    StatusCode::BAD_REQUEST,
                    &format!("Invalid name '{}'", name),
                ),
                Err(e) => refusal(name, e),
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
                    Err(e) => refusal(name, e),
                }
            }
        }

        // Liveness check (process alive)
        (Method::GET, ["health"]) => {
            json_response(StatusCode::OK, &ApiResponse::success("healthy"))
        }

        // The store layout this GlideFS writes and reads. instd refuses to start against a GlideFS that names another (`require_layout`): a node
        // whose two halves disagree on the layout fails closed at boot, never serves with the wrong keys.
        (Method::GET, ["api", "version"]) => json_response(
            StatusCode::OK,
            &serde_json::json!({ "layout": STORE_LAYOUT, "release": env!("CARGO_PKG_VERSION") }),
        ),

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
            let socket_path = std::path::PathBuf::from(
                crate::handoff::DEFAULT_HANDOFF_CTL_SOCKET,
            );
            match crate::block::api::trigger_handoff_via_ctl(&socket_path, dry_run).await {
                Ok(()) => json_response(
                    StatusCode::ACCEPTED,
                    &ApiResponse::success(format!(
                        "handoff request accepted (dry_run={dry_run})"
                    )),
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
                let _ = writeln!(output, "# HELP glidefs_scrubber_blocks_checked_total Blocks verified by background scrubber");
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_scrubber_blocks_checked_total counter"
                );
                let _ = writeln!(output, "glidefs_scrubber_blocks_checked_total {checked}");
                let _ = writeln!(output, "# HELP glidefs_scrubber_blocks_evicted_total Corrupted blocks evicted by scrubber");
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_scrubber_blocks_evicted_total counter"
                );
                let _ = writeln!(output, "glidefs_scrubber_blocks_evicted_total {evicted}");
            }
            {
                use std::fmt::Write;
                let (hit_304, hit_200) = router.base_cache().hits();
                let _ = writeln!(output, "# HELP glidefs_base_cache_bytes Bytes held by this node's base manifest and boot-set cache");
                let _ = writeln!(output, "# TYPE glidefs_base_cache_bytes gauge");
                let _ = writeln!(output, "glidefs_base_cache_bytes {}", router.base_cache().usage());
                let _ = writeln!(output, "# HELP glidefs_base_cache_hits_total Revalidating reads of a base manifest or boot-set by the store's answer (304: served from the cache; 200: a body)");
                let _ = writeln!(output, "# TYPE glidefs_base_cache_hits_total counter");
                let _ = writeln!(output, "glidefs_base_cache_hits_total{{result=\"304\"}} {hit_304}");
                let _ = writeln!(output, "glidefs_base_cache_hits_total{{result=\"200\"}} {hit_200}");
                let _ = writeln!(output, "# HELP glidefs_unsaved_unwind_failures_total Failed steps of a failed create's unwind: its manifest may remain in the store until the purge of the name (alert: increase over 15m > 0)");
                let _ = writeln!(output, "# TYPE glidefs_unsaved_unwind_failures_total counter");
                let _ = writeln!(output, "glidefs_unsaved_unwind_failures_total {}", router.unsaved_unwind_failures());
                let _ = writeln!(output, "# HELP glidefs_cleanup_failures_total Failed-create unwinds that left a kernel device or an owed teardown behind (alert: increase over 15m > 0)");
                let _ = writeln!(output, "# TYPE glidefs_cleanup_failures_total counter");
                let _ = writeln!(output, "glidefs_cleanup_failures_total {}", router.cleanup_failures());
                let _ = writeln!(output, "# HELP glidefs_pressure_flush_timeouts_total Pressure flushes abandoned after their budget while the SSD was under pressure (alert: increase over 15m > 0)");
                let _ = writeln!(output, "# TYPE glidefs_pressure_flush_timeouts_total counter");
                let _ = writeln!(output, "glidefs_pressure_flush_timeouts_total {}", router.pressure_flush_timeouts());
                let _ = writeln!(output, "# HELP glidefs_unlink_dir_sync_failures_total Directory fsyncs that failed after the flushing file was unlinked (every FLUSH retries it and fails until it succeeds)");
                let _ = writeln!(output, "# TYPE glidefs_unlink_dir_sync_failures_total counter");
                let _ = writeln!(output, "glidefs_unlink_dir_sync_failures_total {}", crate::block::write_cache::UNLINK_DIR_SYNC_FAILURES.load(std::sync::atomic::Ordering::Relaxed));
                let _ = writeln!(output, "# HELP glidefs_rotation_dir_sync_failures_total Directory fsyncs that failed before a rotation (the rotation did not run and the flush failed; the next flush retries it)");
                let _ = writeln!(output, "# TYPE glidefs_rotation_dir_sync_failures_total counter");
                let _ = writeln!(output, "glidefs_rotation_dir_sync_failures_total {}", crate::block::write_cache::ROTATION_DIR_SYNC_FAILURES.load(std::sync::atomic::Ordering::Relaxed));
                let _ = writeln!(output, "# HELP glidefs_slot_punch_failures_total Failed writes whose bytes could not be punched out of the cache file: that export refuses writes until a restart (alert: any increase)");
                let _ = writeln!(output, "# TYPE glidefs_slot_punch_failures_total counter");
                let _ = writeln!(output, "glidefs_slot_punch_failures_total {}", crate::block::write_cache::SLOT_PUNCH_FAILURES.load(std::sync::atomic::Ordering::Relaxed));
                let _ = writeln!(output, "# HELP glidefs_profile_cgroup_failures_total Profiling cgroup limit writes, kills and removals that failed (a run without its limits, or with processes the kill did not reach)");
                let _ = writeln!(output, "# TYPE glidefs_profile_cgroup_failures_total counter");
                let _ = writeln!(output, "glidefs_profile_cgroup_failures_total {}", crate::oci::sandbox::cgroup::CGROUP_FAILURES.load(std::sync::atomic::Ordering::Relaxed));
                let _ = writeln!(output, "# HELP glidefs_handoff_ctl_socket_failures_total Handoff control socket listeners that exited with an error (no handoff can be requested while it is down)");
                let _ = writeln!(output, "# TYPE glidefs_handoff_ctl_socket_failures_total counter");
                let _ = writeln!(output, "glidefs_handoff_ctl_socket_failures_total {}", crate::failloud::HANDOFF_CTL_FAILURES.load(std::sync::atomic::Ordering::Relaxed));
                let _ = writeln!(output, "# HELP glidefs_bless_failures_total Background OCI blesses that failed (the next poll starts one again)");
                let _ = writeln!(output, "# TYPE glidefs_bless_failures_total counter");
                let _ = writeln!(output, "glidefs_bless_failures_total {}", router.bless_failures());
                let _ = writeln!(output, "# HELP glidefs_local_file_remove_failures_total Exports whose local cache, WAL or metadata file could not be removed by a failed-create unwind or a handoff forget: the file stays until the name is purged (alert: increase over 15m > 0)");
                let _ = writeln!(output, "# TYPE glidefs_local_file_remove_failures_total counter");
                let _ = writeln!(output, "glidefs_local_file_remove_failures_total {}", router.local_file_remove_failures());
                let _ = writeln!(output, "# HELP glidefs_store_requests_given_up_total Object store requests not answered within the bound for their size");
                let _ = writeln!(output, "# TYPE glidefs_store_requests_given_up_total counter");
                let _ = writeln!(output, "glidefs_store_requests_given_up_total {}", crate::block::bounded_store::given_up());
                let _ = writeln!(output, "# HELP glidefs_superseded_dropped_blocks_total Unpublished blocks dropped with exports another node's attach superseded: they could never be published");
                let _ = writeln!(output, "# TYPE glidefs_superseded_dropped_blocks_total counter");
                let _ = writeln!(output, "glidefs_superseded_dropped_blocks_total {}", router.superseded_dropped_blocks());
                let _ = writeln!(output, "# HELP glidefs_exports_withheld Exports this node owes and does not serve (boot recovery or a grow's reopen failed): retried every 30 s (alert: > 0 for 5m)");
                let _ = writeln!(output, "# TYPE glidefs_exports_withheld gauge");
                let _ = writeln!(output, "glidefs_exports_withheld {}", router.withheld_count());
                let _ = writeln!(output, "# HELP glidefs_pool_record_missing_total Device-map names with no pool record: withheld, never treated as purged");
                let _ = writeln!(output, "# TYPE glidefs_pool_record_missing_total counter");
                let _ = writeln!(output, "glidefs_pool_record_missing_total {}", router.pool_record_missing());
                let _ = writeln!(output, "# HELP glidefs_local_file_damaged_total Local files GlideFS wrote that do not check: never read as absent");
                let _ = writeln!(output, "# TYPE glidefs_local_file_damaged_total counter");
                let _ = writeln!(output, "glidefs_local_file_damaged_total {}", crate::block::local_record::DAMAGED.load(std::sync::atomic::Ordering::Relaxed));
                let _ = writeln!(output, "# HELP glidefs_create_live_failures_total Creates unwound because the head's Creating -> Live PUT, run beside the attach's io, failed");
                let _ = writeln!(output, "# TYPE glidefs_create_live_failures_total counter");
                let _ = writeln!(output, "glidefs_create_live_failures_total {}", router.unlive_creates());
                let _ = writeln!(output, "# HELP glidefs_fork_rollback_failures_total Failed forks whose child manifest could not be removed or read: it may remain and pins its packs");
                let _ = writeln!(output, "# TYPE glidefs_fork_rollback_failures_total counter");
                let _ = writeln!(output, "glidefs_fork_rollback_failures_total {}", router.fork_rollback_failures());
                let _ = writeln!(output, "# HELP glidefs_unindexed_bases_total Bases a refused promote left unindexed: unreachable by any fork, still a GC root");
                let _ = writeln!(output, "# TYPE glidefs_unindexed_bases_total counter");
                let _ = writeln!(output, "glidefs_unindexed_bases_total {}", router.unindexed_bases());
                let _ = writeln!(output, "# HELP glidefs_owed_cleanups Cleanups of failed creates and purges the store would not take after its retries: each is replayed until it lands (alert: > 0 for 15m)");
                let _ = writeln!(output, "# TYPE glidefs_owed_cleanups gauge");
                let _ = writeln!(output, "glidefs_owed_cleanups {}", router.owed_cleanups());
                let _ = writeln!(output, "# HELP glidefs_owed_attempts_total Replays of owed cleanups attempted (a rate that stays up is a store that will not take the delete)");
                let _ = writeln!(output, "# TYPE glidefs_owed_attempts_total counter");
                let _ = writeln!(output, "glidefs_owed_attempts_total {}", router.owed_attempts_total());
                let _ = writeln!(output, "# HELP glidefs_conditional_delete_timeouts_total Conditional DELETE tries (head and index deletes) that got no answer within the request timeout");
                let _ = writeln!(output, "# TYPE glidefs_conditional_delete_timeouts_total counter");
                let _ = writeln!(output, "glidefs_conditional_delete_timeouts_total {}", crate::parse_object_store::conditional_delete_timeouts());
                let _ = writeln!(output, "# HELP glidefs_owed_purge_failures_total Purges that failed and were booked owed, by error kind");
                let _ = writeln!(output, "# TYPE glidefs_owed_purge_failures_total counter");
                for (kind, n) in router.owed_purge_failures() {
                    let _ = writeln!(output, "glidefs_owed_purge_failures_total{{kind=\"{kind}\"}} {n}");
                }
                let _ = writeln!(output, "# HELP glidefs_owed_oldest_age_seconds Age of the oldest owed cleanup, 0 when none (alert: > 3600)");
                let _ = writeln!(output, "# TYPE glidefs_owed_oldest_age_seconds gauge");
                let _ = writeln!(output, "glidefs_owed_oldest_age_seconds {}", router.owed_oldest_age_secs());
                let _ = writeln!(output, "# HELP glidefs_owed_journal_failures_total Owed-cleanup journal writes or removals that failed: a restart would lose or replay the entry");
                let _ = writeln!(output, "# TYPE glidefs_owed_journal_failures_total counter");
                let _ = writeln!(output, "glidefs_owed_journal_failures_total {}", router.owed_journal_failures());
                let _ = writeln!(output, "# HELP glidefs_owed_fork_children Child manifests of failed forks whose delete is owed: each pins its packs until the name is created again");
                let _ = writeln!(output, "# TYPE glidefs_owed_fork_children gauge");
                let _ = writeln!(output, "glidefs_owed_fork_children {}", router.owed_fork_children());
                let _ = writeln!(output, "# HELP glidefs_fork_cuts_leaked Cuts a fork of a live volume made of its source whose delete failed: each stays listed as a snapshot of the source until it is deleted");
                let _ = writeln!(output, "# TYPE glidefs_fork_cuts_leaked counter");
                let _ = writeln!(output, "glidefs_fork_cuts_leaked {}", router.fork_cuts_leaked());
                let _ = writeln!(output, "# HELP glidefs_owed_markers Pending-publish markers of failed uploads whose delete the store has not confirmed: each pins its pack until a later publish deletes it");
                let _ = writeln!(output, "# TYPE glidefs_owed_markers gauge");
                let _ = writeln!(output, "glidefs_owed_markers {}", crate::block::content_store::owed_markers());
            }
            // Effects that failed and left something behind (failloud): alert on any increase.
            crate::failloud::write_prometheus(&mut output);
            crate::metastore::write_prometheus(&mut output);
            crate::head::write_prometheus(&mut output);
            #[cfg(all(feature = "ublk", target_os = "linux"))]
            {
                use std::fmt::Write;
                let _ = writeln!(output, "# HELP glidefs_ublk_id_hint_taken_total Devices added at any id because the export's previous device id was taken by another device");
                let _ = writeln!(output, "# TYPE glidefs_ublk_id_hint_taken_total counter");
                let _ = writeln!(output, "glidefs_ublk_id_hint_taken_total {}", crate::block::ublk::device::UBLK_ID_HINT_TAKEN.load(std::sync::atomic::Ordering::Relaxed));
            }
            {
                use std::fmt::Write;
                let (c412, c409) = crate::block::content_store::publish_delete_race();
                let _ = writeln!(output, "# HELP glidefs_manifest_publish_abandoned_total Manifest publishes abandoned because the key was deleted under them (a purge or a fork rollback), by the store's refusal");
                let _ = writeln!(output, "# TYPE glidefs_manifest_publish_abandoned_total counter");
                let _ = writeln!(output, "glidefs_manifest_publish_abandoned_total{{cause=\"412\"}} {c412}");
                let _ = writeln!(output, "glidefs_manifest_publish_abandoned_total{{cause=\"409\"}} {c409}");
                let _ = writeln!(output, "# HELP glidefs_manifest_publish_raced_total Manifest publishes that lost every rebase attempt; terminal, the dirty blocks stay on the SSD");
                let _ = writeln!(output, "# TYPE glidefs_manifest_publish_raced_total counter");
                let _ = writeln!(output, "glidefs_manifest_publish_raced_total {}", crate::block::content_store::manifest_raced());
            }
            {
                use std::fmt::Write;
                let _ = writeln!(output, "# HELP glidefs_take_back_failed_total Deletes of an object whose PUT errored (so it may have landed) that failed too; the key stays owed and is retried");
                let _ = writeln!(output, "# TYPE glidefs_take_back_failed_total counter");
                let _ = writeln!(output, "glidefs_take_back_failed_total {}", crate::block::content_store::take_backs_failed());
                let _ = writeln!(output, "# HELP glidefs_slot_lost_unreadable_total Writers fenced because the stored manifest of a slot-lost commit could not be read");
                let _ = writeln!(output, "# TYPE glidefs_slot_lost_unreadable_total counter");
                let _ = writeln!(output, "glidefs_slot_lost_unreadable_total {}", crate::block::content_store::slot_lost_unreadable());
            }
            {
                use crate::block::pack::{ABORT_ABANDONED, ABORT_ABORTED, ABORT_RETRIED, ABORT_SHUTDOWN_PENDING, ABORT_UNSCHEDULED};
                use std::fmt::Write;
                use std::sync::atomic::Ordering;
                let _ = writeln!(output, "# HELP glidefs_multipart_abort_total How multipart uploads that did not complete ended: aborted, retried (a failed abort attempt), abandoned (retries spent: parts stay billed until the bucket lifecycle rule runs), unscheduled (dropped with no runtime to abort on), shutdown_pending (a drop-spawned abort unfinished at shutdown)");
                let _ = writeln!(output, "# TYPE glidefs_multipart_abort_total counter");
                for (result, c) in [("aborted", &ABORT_ABORTED), ("retried", &ABORT_RETRIED), ("abandoned", &ABORT_ABANDONED), ("unscheduled", &ABORT_UNSCHEDULED), ("shutdown_pending", &ABORT_SHUTDOWN_PENDING)] {
                    let _ = writeln!(output, "glidefs_multipart_abort_total{{result=\"{result}\"}} {}", c.load(Ordering::Relaxed));
                }
                use crate::block::pack::{DAMAGED_BLOCK, DAMAGED_PACK_INDEX};
                use crate::block::volume_manifest::DAMAGED_MANIFEST;
                let _ = writeln!(output, "# HELP glidefs_store_damaged_total Replies refused because their bytes are not what their writer wrote (a pack index: checksum, format or entries; a block: its hash; a manifest about to be copied or compared: checksum or format), by object; a read healed by the second try counts too");
                let _ = writeln!(output, "# TYPE glidefs_store_damaged_total counter");
                for (object, c) in [("pack_index", &DAMAGED_PACK_INDEX), ("block", &DAMAGED_BLOCK), ("manifest", &DAMAGED_MANIFEST)] {
                    let _ = writeln!(output, "glidefs_store_damaged_total{{object=\"{object}\"}} {}", c.load(Ordering::Relaxed));
                }
            }
            // S3 circuit breaker state (0=closed, 1=open, 2=half-open)
            {
                use crate::circuit_breaker::CircuitState;
                use std::fmt::Write;
                let _ = writeln!(output, "# HELP glidefs_restamp_owed Re-opened writers whose new name is not on their head yet: while non-zero, a rollback naming the old writer is still accepted (the store has not answered this node)");
                let _ = writeln!(output, "# TYPE glidefs_restamp_owed gauge");
                let _ = writeln!(output, "glidefs_restamp_owed {}", router.restamps_owed());
                let cb_value = match router.s3_circuit_state() {
                    CircuitState::Closed { .. } => 0,
                    CircuitState::Open => 1,
                    CircuitState::HalfOpen { .. } => 2,
                };
                let _ = writeln!(output, "# HELP glidefs_s3_circuit_breaker_state S3 circuit breaker state (0=closed, 1=open, 2=half-open)");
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
                use std::sync::atomic::Ordering;
                use crate::block::ublk::buffer_pool::{
                    GLOBAL_ACQUIRES, GLOBAL_BACKPRESSURE_WAITS, GLOBAL_HEAP_ALLOC_FAILURES,
                    GLOBAL_HEAP_FALLBACKS, GLOBAL_POOLS_INITIALIZED,
                };
                let acq = GLOBAL_ACQUIRES.load(Ordering::Relaxed);
                let waits = GLOBAL_BACKPRESSURE_WAITS.load(Ordering::Relaxed);
                let pools = GLOBAL_POOLS_INITIALIZED.load(Ordering::Relaxed);
                let heap_fallbacks = GLOBAL_HEAP_FALLBACKS.load(Ordering::Relaxed);
                let heap_alloc_failures = GLOBAL_HEAP_ALLOC_FAILURES.load(Ordering::Relaxed);
                {
                    use crate::block::ublk::teardown::{TEARDOWNS_BACKGROUNDED, TEARDOWNS_COMPLETED, TEARDOWN_ATTEMPTS_FAILED};
                    let bg = TEARDOWNS_BACKGROUNDED.load(Ordering::Relaxed);
                    let done = TEARDOWNS_COMPLETED.load(Ordering::Relaxed);
                    let failed = TEARDOWN_ATTEMPTS_FAILED.load(Ordering::Relaxed);
                    let _ = writeln!(output, "# HELP glidefs_ublk_teardowns_backgrounded_total ublk devices whose teardown (rollback or DELETE) did not finish in time or failed a control command and was handed to the background retry");
                    let _ = writeln!(output, "# TYPE glidefs_ublk_teardowns_backgrounded_total counter");
                    let _ = writeln!(output, "glidefs_ublk_teardowns_backgrounded_total {bg}");
                    let _ = writeln!(output, "# HELP glidefs_ublk_teardowns_pending ublk devices in background teardown, not yet deleted; each keeps its queue slots counted. Non-zero for minutes means DEL_DEV keeps failing");
                    let _ = writeln!(output, "# TYPE glidefs_ublk_teardowns_pending gauge");
                    let _ = writeln!(output, "glidefs_ublk_teardowns_pending {}", bg.saturating_sub(done));
                    let _ = writeln!(output, "# HELP glidefs_ublk_teardown_attempts_failed_total STOP_DEV or DEL_DEV commands of a teardown that failed (retried)");
                    let _ = writeln!(output, "# TYPE glidefs_ublk_teardown_attempts_failed_total counter");
                    let _ = writeln!(output, "glidefs_ublk_teardown_attempts_failed_total {failed}");
                    for (name, help, v) in [
                        ("glidefs_ublk_del_async_unsupported_total", "Times the kernel answered DEL_DEV_ASYNC as an opcode it does not know; every delete after is the slower synchronous DEL_DEV. Non-zero means a host kernel without DEL_DEV_ASYNC (delete throughput under churn is capped by one SRCU wait per device)", crate::block::ublk::teardown::DEL_ASYNC_UNSUPPORTED.load(Ordering::Relaxed)),
                        ("glidefs_ublk_del_sync_total", "ublk devices deleted with the synchronous DEL_DEV (a kernel without DEL_DEV_ASYNC)", crate::block::ublk::teardown::DEL_SYNC.load(Ordering::Relaxed)),
                        ("glidefs_ublk_del_release_probe_failed_total", "Release polls (GET_DEV_INFO after DEL_DEV_ASYNC) that failed with an error other than the device being gone or still present; the step fails and is retried", crate::block::ublk::teardown::DEL_RELEASE_PROBE_FAILED.load(Ordering::Relaxed)),
                        ("glidefs_ublk_del_unreleased_total", "DEL_DEV_ASYNC commands the kernel took whose device was not released within the wait (the step failed, the device keeps its slots and is retried)", crate::block::ublk::teardown::DEL_NOT_RELEASED.load(Ordering::Relaxed)),
                        ("glidefs_ublk_reservation_releases_total", "ublk reservations given back because their register failed (the creator got the error; the name and slots are free again)", crate::block::ublk::RESERVATION_RELEASES.load(Ordering::Relaxed)),
                        ("glidefs_ublk_add_deadline_expired_total", "ublk adds that did not finish in time (a register or the device-map write hung): the creator got an error; the name stays reserved until the register returns (glidefs_ublk_late_register_cleanups_total)", crate::block::ublk::ADD_DEADLINES_EXPIRED.load(Ordering::Relaxed)),
                        ("glidefs_ublk_scan_skipped_unowned_total", "ublk devices the startup scan found without glidefs's ownership mark and left alone", crate::block::ublk::SCAN_SKIPPED_UNOWNED.load(Ordering::Relaxed)),
                        ("glidefs_ublk_scan_reclaim_changed_total", "Leftover ublk devices the sweep left alone because the device at the id changed after the scan (reused, serving, or being built by this process)", crate::block::ublk::SCAN_RECLAIM_CHANGED.load(Ordering::Relaxed)),
                        ("glidefs_ublk_scan_reclaimed_total", "Leftover glidefs ublk devices the startup scan stopped and deleted (DEAD, or QUIESCED with no export to recover onto)", crate::block::ublk::SCAN_RECLAIMED.load(Ordering::Relaxed)),
                        ("glidefs_ublk_scan_unknown_devices_total", "Parked glidefs ublk devices the scan could not identify and left alone (alert: increase > 0)", crate::block::ublk::SCAN_UNKNOWN_DEVICES.load(Ordering::Relaxed)),
                        ("glidefs_ublk_recover_failures_total", "Recoveries of a parked ublk device that failed: it stays parked, its export withheld and retried (alert: increase > 0)", crate::block::ublk::RECOVER_FAILURES.load(Ordering::Relaxed)),
                        ("glidefs_ublk_scan_reclaim_failures_total", "Leftover glidefs ublk devices the startup scan could not delete: each is leaked and logged at error", crate::block::ublk::SCAN_RECLAIM_FAILURES.load(Ordering::Relaxed)),
                        ("glidefs_ublk_late_register_cleanups_total", "ublk registers that returned after their caller gave up at the deadline: a device they built was deleted and the name released (never published)", crate::block::ublk::LATE_REGISTER_CLEANUPS.load(Ordering::Relaxed)),
                        ("glidefs_ublk_reservations_abandoned_total", "ublk reservations dropped without a settle (a register whose task was cancelled); the next table operation released the name", crate::block::ublk::RESERVATIONS_ABANDONED.load(Ordering::Relaxed)),
                        ("glidefs_zc_ring_setup_failures_total", "zero-copy worker io_uring ring builds that failed (the add that asked failed with the errno; the next add tries again). Logged at error with the failing step", ublk_core::zc::ZC_RING_SETUP_FAILURES.load(Ordering::Relaxed)),
                    ] {
                        let _ = writeln!(output, "# HELP {name} {help}");
                        let _ = writeln!(output, "# TYPE {name} counter");
                        let _ = writeln!(output, "{name} {v}");
                    }
                }
                {
                    use crate::block::device_map::{GIVE_UPS, UNREGISTER_FAILURES, WRITE_FAILURES};
                    let _ = writeln!(output, "# HELP glidefs_ublk_device_map_write_failures_total writes of ublk_devices.json that failed (each is retried with backoff; a create or delete waits on it). Rising means the cache dir is unwritable");
                    let _ = writeln!(output, "# TYPE glidefs_ublk_device_map_write_failures_total counter");
                    let _ = writeln!(output, "glidefs_ublk_device_map_write_failures_total {}", WRITE_FAILURES.load(Ordering::Relaxed));
                    let _ = writeln!(output, "# HELP glidefs_ublk_device_map_give_ups_total changes of ublk_devices.json given up on after bounded retries (the waiting create or delete got an error)");
                    let _ = writeln!(output, "# TYPE glidefs_ublk_device_map_give_ups_total counter");
                    let _ = writeln!(output, "glidefs_ublk_device_map_give_ups_total {}", GIVE_UPS.load(Ordering::Relaxed));
                    let _ = writeln!(output, "# HELP glidefs_ublk_unregister_failures_total ublk devices that could not be taken down after their device-map write failed at registration (each is leaked)");
                    let _ = writeln!(output, "# TYPE glidefs_ublk_unregister_failures_total counter");
                    let _ = writeln!(output, "glidefs_ublk_unregister_failures_total {}", UNREGISTER_FAILURES.load(Ordering::Relaxed));
                    let _ = writeln!(output, "# HELP glidefs_ublk_device_map_stray_tmp_failures_total stray ublk_devices.json temporary files of a crashed run that could not be removed at startup (each stays on disk)");
                    let _ = writeln!(output, "# TYPE glidefs_ublk_device_map_stray_tmp_failures_total counter");
                    let _ = writeln!(output, "glidefs_ublk_device_map_stray_tmp_failures_total {}", crate::block::device_map::STRAY_TMP_FAILURES.load(Ordering::Relaxed));
                    let _ = writeln!(output, "# HELP glidefs_nbd_queue_param_failures_total nbd block-queue tuning writes (wbt_lat_usec, scheduler) the kernel refused: the device works, slower");
                    let _ = writeln!(output, "# TYPE glidefs_nbd_queue_param_failures_total counter");
                    let _ = writeln!(output, "glidefs_nbd_queue_param_failures_total {}", crate::block::nbd::QUEUE_PARAM_FAILURES.load(Ordering::Relaxed));
                    let _ = writeln!(output, "# HELP glidefs_nbd_disconnect_failures_total kernel NBD disconnects that failed for a reason other than the device being gone already: the device may still be connected");
                    let _ = writeln!(output, "# TYPE glidefs_nbd_disconnect_failures_total counter");
                    let _ = writeln!(output, "glidefs_nbd_disconnect_failures_total {}", crate::block::nbd::DISCONNECT_FAILURES.load(Ordering::Relaxed));
                }
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_acquires_total USER_COPY bounce buffers acquired from per-worker pool"
                );
                let _ = writeln!(output, "# TYPE glidefs_ublk_buffer_pool_acquires_total counter");
                let _ = writeln!(output, "glidefs_ublk_buffer_pool_acquires_total {acq}");
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_backpressure_waits_total USER_COPY bounce-buffer acquires that had to park because the per-worker pool was full. Throughput drops gracefully; RSS stays bounded. Sustained non-zero means the pool is undersized for the workload — raise POOL_SLOTS."
                );
                let _ = writeln!(
                    output,
                    "# TYPE glidefs_ublk_buffer_pool_backpressure_waits_total counter"
                );
                let _ = writeln!(output, "glidefs_ublk_buffer_pool_backpressure_waits_total {waits}");
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_workers_initialized Number of ublk worker threads that have allocated their per-thread buffer pool"
                );
                let _ = writeln!(output, "# TYPE glidefs_ublk_buffer_pool_workers_initialized gauge");
                let _ = writeln!(output, "glidefs_ublk_buffer_pool_workers_initialized {pools}");
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_heap_fallbacks_total USER_COPY I/Os served from a heap buffer because the worker's pool could not be mmap'd (host OOM at worker init). Daemon stays up but RSS is unbounded for that worker. Sustained growth means a worker is stuck degraded — investigate host memory."
                );
                let _ = writeln!(output, "# TYPE glidefs_ublk_buffer_pool_heap_fallbacks_total counter");
                let _ = writeln!(output, "glidefs_ublk_buffer_pool_heap_fallbacks_total {heap_fallbacks}");
                let _ = writeln!(
                    output,
                    "# HELP glidefs_ublk_buffer_pool_heap_alloc_failures_total USER_COPY I/Os failed with EIO because neither the per-worker pool nor the heap fallback could be allocated (host critically OOM). The daemon stays up and fails only the single starved I/O instead of aborting. Any non-zero value means the host is out of memory — page hard."
                );
                let _ = writeln!(output, "# TYPE glidefs_ublk_buffer_pool_heap_alloc_failures_total counter");
                let _ = writeln!(output, "glidefs_ublk_buffer_pool_heap_alloc_failures_total {heap_alloc_failures}");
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

    // A withheld export is not gone: a route that answered 404 because it is not open here says so, typed, instead.
    if response.status() == StatusCode::NOT_FOUND
        && let ["api", "exports", name, _, ..] = path_parts.as_slice()
        && let Some((fate, message)) = router.withheld_answer(name)
    {
        return Ok(withheld_response(fate, &message));
    }

    Ok(response)
}

/// The typed answer for a withheld export: `410 lineage_lost:`, `409 superseded:` or `503 recovery_failed:`.
fn withheld_response(fate: glidefs_kernels::export_lifecycle::Fate, message: &str) -> Response<BoxBody> {
    match fate {
        glidefs_kernels::export_lifecycle::Fate::Withhold410 => error_response(StatusCode::GONE, &format!("lineage_lost: {message}")),
        glidefs_kernels::export_lifecycle::Fate::Withhold409 => error_response(StatusCode::CONFLICT, &format!("{SUPERSEDED_PREFIX} {message}")),
        _ => error_response(StatusCode::SERVICE_UNAVAILABLE, &format!("recovery_failed: {message}")),
    }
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
        Self::new_with_limiter(router, addr, Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)))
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
            info!("HTTP API server inheriting listener fd from handoff predecessor (target {})", self.addr);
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
    /// `attach_fate` alone), the handler sets `registering` before the registration and clears it after, and sets `registered` only from the
    /// registration's result, after it.
    #[test]
    fn the_guard_never_counts_a_running_registration() {
        let src = include_str!("api.rs");
        let prod = &src[..src.find("\n#[cfg(test)]\nmod tests {").expect("tests module")];
        let drop_impl = &prod[prod.find("impl Drop for AttachGuard").expect("Drop")..];
        assert!(drop_impl.contains("attach_kernel::drop_fate(self.needs_device, self.registered, saved, self.live, self.registering)"));
        assert!(drop_impl.contains("let saved = self.saved && attach_kernel::may_keep(self.owes, false);"));
        assert!(!drop_impl[..drop_impl.find("\n}\n").unwrap()].contains("attach_kernel::attach_fate("));
        let set = prod.find("attach.registering = true;").expect("registering set");
        let join = prod.find("router.register_device(name, &transport)").expect("the registration");
        let clear = prod.find("attach.registering = false;").expect("registering cleared");
        let registered = prod.find("attach.registered = register_result.is_ok();").expect("registered set");
        assert!(set < join && join < clear && clear < registered, "registering brackets the registration; registered is set after it");
    }

    use super::*;
    use crate::block::write_cache::CacheError;
    use crate::block::cache::SimpleBlockCache;
    use crate::block::router::RouterConfig;
    use tempfile::TempDir;

    async fn create_test_router(temp_dir: &TempDir) -> Arc<ExportRouter> {
        create_test_router_on(temp_dir, Arc::new(object_store::memory::InMemory::new())).await
    }

    async fn create_test_router_on(temp_dir: &TempDir, s3: Arc<dyn object_store::ObjectStore>) -> Arc<ExportRouter> {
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
                    None => (name.to_string(), router.head_incarnation(name, name).await.ok().flatten().unwrap_or(0)),
                };
                q = format!("{q}{}pool={pool}&inc={}", sep(&q), inc_hex(inc));
            }
        }
        let uri = if q.is_empty() { path.to_string() } else { format!("{path}?{q}") };
        request_raw(router, method, &uri, body).await
    }

    /// The query of an attach of `name` at `pool`: the incarnation is the head's, read through `router` (any router over the store).
    async fn attach_q(router: &Arc<ExportRouter>, name: &str, pool: &str) -> String {
        let inc = router.head_incarnation(name, pool).await.unwrap().expect("a head to attach");
        format!("intent=attach&pool={pool}&inc={}&holder=1:1&class=instance", inc_hex(inc))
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
    // Resize of an attached volume, as instd attaches every one: with a token
    // =========================================================================

    const SMALL: &str = r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#;
    const BIG: &str = r#"{"size_gb": 0.02, "generation": 1, "lease_revision": 1}"#;
    const BIG_BYTES: u64 = (0.02 * 1_073_741_824.0) as u64;
    /// Past the 0.01 GiB the volume was created with.
    const PAST_SMALL: u64 = 16 * 1024 * 1024;

    async fn attached(temp: &TempDir, store: Arc<dyn object_store::ObjectStore>) -> Arc<ExportRouter> {
        let router = create_test_router_with_store(temp, store).await;
        let created = request(&router, Method::PUT, "/api/exports/vol1", Some(SMALL)).await;
        assert_eq!(created.status(), StatusCode::CREATED);
        write_block(&router, 0, 0x11).await;
        router
    }

    async fn write_block(router: &Arc<ExportRouter>, offset: u64, byte: u8) {
        let handler = router.get_handler("vol1").await.expect("attached");
        handler.write(offset, &[byte; 4096], false).await.unwrap();
        // A FLUSH, so a death keeps it.
        handler.flush().unwrap();
    }

    async fn assert_block(router: &Arc<ExportRouter>, offset: u64, byte: u8) {
        let got = router.get_handler("vol1").await.expect("attached").read(offset, 4096).await.unwrap();
        assert!(got.iter().all(|b| *b == byte), "offset {offset}: want {byte:#x}, got {:#x}", got[0]);
    }

    async fn resize(router: &Arc<ExportRouter>, body: &str) -> (StatusCode, String) {
        let q = attach_q(router, "vol1", "vol1").await;
        let resp = request_raw(router, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(body)).await;
        let status = resp.status();
        let text = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8_lossy(&text).into_owned())
    }

    /// The export is served at the new size, holds its token, keeps its data and takes writes past the old size.
    async fn assert_resized(router: &Arc<ExportRouter>) {
        let info = router.get_export_info("vol1").await.expect("attached");
        assert_eq!(info.size, BIG_BYTES);
        assert_eq!((info.generation, info.lease_revision), (1, 1), "the resize keeps the holder's token");
        assert_block(router, 0, 0x11).await;
        write_block(router, PAST_SMALL, 0x22).await;
        assert_block(router, PAST_SMALL, 0x22).await;
        router.drain_export("vol1").await.expect("the holder still publishes");
    }

    // =========================================================================
    // flush-mode: switched while the export is served
    // =========================================================================

    const MANUAL_5: &str = r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1, "flush_mode": "manual", "flush_threshold": 5}"#;
    const AUTO_5: &str = r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1, "flush_threshold": 5}"#;
    const TO_AUTO: &str = r#"{"mode": "auto"}"#;
    const TO_MANUAL: &str = r#"{"mode": "manual"}"#;

    async fn flush_mode_volume(temp: &TempDir, store: Arc<dyn object_store::ObjectStore>, body: &str) -> Arc<ExportRouter> {
        let router = create_test_router_with_store(temp, store).await;
        let created = request(&router, Method::PUT, "/api/exports/vol1", Some(body)).await;
        assert_eq!(created.status(), StatusCode::CREATED);
        router
    }

    async fn switch(router: &Arc<ExportRouter>, body: &str) -> (StatusCode, String) {
        let resp = request(router, Method::POST, "/api/exports/vol1/flush-mode", Some(body)).await;
        let status = resp.status();
        let text = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8_lossy(&text).into_owned())
    }

    /// Ten blocks from `first`, twice the threshold.
    async fn write_ten(router: &Arc<ExportRouter>, first: u64, byte: u8) {
        for i in first..first + 10 {
            write_block(router, i * 128 * 1024, byte).await;
        }
    }

    async fn dirty(router: &Arc<ExportRouter>) -> u64 {
        router.get_export_metrics("vol1").await.expect("attached").dirty_blocks.unwrap()
    }

    async fn assert_uploads(router: &Arc<ExportRouter>) {
        for _ in 0..500 {
            if dirty(router).await == 0 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("auto mode: {} blocks still dirty after 10 s", dirty(router).await);
    }

    async fn assert_holds_dirty(router: &Arc<ExportRouter>, at_least: u64) {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let got = dirty(router).await;
        assert!(got >= at_least, "manual mode uploaded: {got} dirty, want {at_least}");
    }

    async fn head_def(store: &Arc<dyn object_store::ObjectStore>) -> (Option<String>, String) {
        let key = object_store::path::Path::from(format!("test/exports/vol1/{}", crate::head::key_of("vol1")));
        let got = store.get(&key).await.unwrap();
        let etag = got.meta.e_tag.clone().expect("an etag");
        let (_, body) = crate::head::decode("vol1", &got.bytes().await.unwrap()).expect("a head");
        let def: ExportConfig = serde_json::from_slice(&body.def).unwrap();
        (def.flush_mode, etag)
    }

    fn memory() -> Arc<dyn object_store::ObjectStore> {
        Arc::new(object_store::memory::InMemory::new())
    }

    #[tokio::test]
    async fn switching_to_auto_uploads_what_is_dirty_with_no_further_write() {
        let (temp, store) = (TempDir::new().unwrap(), memory());
        let router = flush_mode_volume(&temp, store.clone(), MANUAL_5).await;
        write_ten(&router, 0, 0x11).await;
        assert_holds_dirty(&router, 10).await;

        let (status, body) = switch(&router, TO_AUTO).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_uploads(&router).await;
        assert_eq!(head_def(&store).await.0.as_deref(), Some("auto"));
        assert_block(&router, 9 * 128 * 1024, 0x11).await;
    }

    #[tokio::test]
    async fn switching_to_manual_stops_uploads_and_a_drain_still_works() {
        let (temp, store) = (TempDir::new().unwrap(), memory());
        let router = flush_mode_volume(&temp, store.clone(), AUTO_5).await;
        let (status, body) = switch(&router, TO_MANUAL).await;
        assert_eq!(status, StatusCode::OK, "{body}");

        write_ten(&router, 0, 0x22).await;
        assert_holds_dirty(&router, 10).await;
        assert_eq!(head_def(&store).await.0.as_deref(), Some("manual"));
        router.drain_export("vol1").await.unwrap();
        assert_eq!(dirty(&router).await, 0);
        assert_eq!(request(&router, Method::POST, "/api/exports/vol1/snapshot", None).await.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn a_flush_mode_generation_survives_resize_and_rejects_delayed_switches() {
        let (temp, store) = (TempDir::new().unwrap(), memory());
        let router = flush_mode_volume(&temp, store.clone(), AUTO_5).await;
        let uri = "/api/exports/vol1/flush-mode";
        let mode = r#"{"mode":"manual","generation":7}"#;
        let reply = request(&router, Method::POST, uri, Some(mode)).await;
        assert_eq!(reply.status(), StatusCode::OK);
        assert_eq!(reply.headers()["x-glidefs-flush-generation"], "7");
        assert_eq!(resize(&router, BIG).await.0, StatusCode::OK);
        let after = head_def(&store).await;
        assert_eq!(after.0.as_deref(), Some("manual"));
        assert_eq!(switch(&router, mode).await.0, StatusCode::OK);
        for late in [r#"{"mode":"auto","generation":6}"#, r#"{"mode":"auto","generation":7}"#, TO_AUTO] {
            let reply = request(&router, Method::POST, uri, Some(late)).await;
            assert_eq!(reply.status(), StatusCode::CONFLICT);
            assert_eq!(reply.headers()["x-glidefs-flush-stale"], "1");
        }
        assert_eq!(head_def(&store).await, after, "replays and refusals do not write");
        assert_eq!(switch(&router, r#"{"mode":"auto","generation":8}"#).await.0, StatusCode::OK);
        assert_eq!(head_def(&store).await.0.as_deref(), Some("auto"));
    }

    #[tokio::test]
    async fn a_retired_name_requires_a_new_birth_after_missing_and_present_purges() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let name = "/api/exports/vol1";
        let retire = format!("{name}?pool=vol1&purge=true&retire=true&generation=1&lease_revision=1");
        for _ in 0..2 {
            let reply = request_raw(&router, Method::DELETE, &retire, None).await;
            assert_eq!(reply.status(), StatusCode::OK);
            assert_eq!(reply.headers()["x-glidefs-retired"], "1");
        }
        let late = request(&router, Method::PUT, name, Some(SMALL)).await;
        assert_eq!(late.status(), StatusCode::CONFLICT);
        assert_eq!(late.headers()["x-glidefs-birth-fenced"], "1");
        let successor = r#"{"size_gb":0.01,"generation":1,"lease_revision":2}"#;
        let created = request(&router, Method::PUT, name, Some(successor)).await;
        assert_eq!(created.status(), StatusCode::CREATED);
        let inc = body_json(created).await["inc"].as_str().unwrap().to_owned();
        let next = retire.replace("revision=1", "revision=2");
        let race = request_raw(&router, Method::DELETE, &next, None).await;
        assert_eq!(race.status(), StatusCode::CONFLICT);
        assert_eq!(race.headers()["x-glidefs-retire-raced"], "1");
        for _ in 0..2 {
            let reply = request_raw(&router, Method::DELETE, &format!("{next}&inc={inc}"), None).await;
            assert_eq!(reply.status(), StatusCode::OK);
            assert_eq!(reply.headers()["x-glidefs-retired"], "1");
        }
        let late = request(&router, Method::PUT, name, Some(successor)).await;
        assert_eq!(late.status(), StatusCode::CONFLICT);
        assert_eq!(late.headers()["x-glidefs-birth-fenced"], "1");
    }

    #[tokio::test]
    async fn a_repeated_switch_writes_nothing() {
        let (temp, store) = (TempDir::new().unwrap(), memory());
        let router = flush_mode_volume(&temp, store.clone(), AUTO_5).await;
        assert_eq!(switch(&router, TO_MANUAL).await.0, StatusCode::OK);
        let first = head_def(&store).await;
        assert_eq!(switch(&router, TO_MANUAL).await.0, StatusCode::OK);
        assert_eq!(head_def(&store).await, first);
    }

    /// An explicit threshold of 0 is manual too: `auto` drops it.
    #[tokio::test]
    async fn auto_drops_a_zero_threshold() {
        let (temp, store) = (TempDir::new().unwrap(), memory());
        let router = flush_mode_volume(&temp, store, r#"{"size_gb": 0.01, "flush_threshold": 0}"#).await;
        assert_eq!(switch(&router, TO_AUTO).await.0, StatusCode::OK);
        let def = router.read_definition("vol1", "vol1").await.unwrap().unwrap();
        assert_eq!((def.flush_mode.as_deref(), def.flush_threshold), (Some("auto"), None));
    }

    #[tokio::test]
    async fn the_switched_mode_survives_a_restart_a_resize_and_a_reattach() {
        let (temp, store) = (TempDir::new().unwrap(), memory());
        let router = flush_mode_volume(&temp, store.clone(), AUTO_5).await;
        assert_eq!(switch(&router, TO_MANUAL).await.0, StatusCode::OK);
        write_ten(&router, 0, 0x11).await;

        // Restart: the definition is the head's, and recovered dirty blocks are not uploaded.
        router.stop_flush_schedulers().await;
        drop(router);
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let config = router.read_definition("vol1", "vol1").await.unwrap().expect("a head");
        assert_eq!(router.boot_recover(config).await, glidefs_kernels::export_lifecycle::Fate::Serve);
        assert_holds_dirty(&router, 10).await;

        let (status, body) = resize(&router, BIG).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        write_ten(&router, 10, 0x22).await;
        assert_holds_dirty(&router, 10).await;

        // Re-attach: a PUT that names no mode takes the recorded one.
        let uri = format!("/api/exports/vol1?{}", attach_q(&router, "vol1", "vol1").await);
        router.detach_export("vol1").await.unwrap();
        let attached = request_raw(&router, Method::PUT, &uri, Some(BIG)).await;
        assert!(attached.status().is_success(), "{}", attached.status());
        write_ten(&router, 20, 0x33).await;
        assert_holds_dirty(&router, 10).await;
        assert_eq!(head_def(&store).await.0.as_deref(), Some("manual"));

        // And back: auto survives the same resize path.
        assert_eq!(switch(&router, TO_AUTO).await.0, StatusCode::OK);
        assert_uploads(&router).await;
        router.stop_flush_schedulers().await;
        drop(router);
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let config = router.read_definition("vol1", "vol1").await.unwrap().expect("a head");
        assert_eq!(router.boot_recover(config).await, glidefs_kernels::export_lifecycle::Fate::Serve);
        write_ten(&router, 30, 0x44).await;
        assert_uploads(&router).await;
    }

    #[tokio::test]
    async fn a_flush_mode_request_that_cannot_apply_is_refused() {
        let (temp, store) = (TempDir::new().unwrap(), memory());
        let router = flush_mode_volume(&temp, store.clone(), AUTO_5).await;
        let before = head_def(&store).await;
        for body in [r#"{"mode": "off"}"#, r#"{"mode": "Manual"}"#, r#"{}"#, r#"{"mode": "manual", "x": 1}"#, ""] {
            assert_eq!(switch(&router, body).await.0, StatusCode::BAD_REQUEST, "{body}");
        }
        let stale = format!("/api/exports/vol1/flush-mode?pool=vol1&inc={}", inc_hex(1));
        let resp = request_raw(&router, Method::POST, &stale, Some(TO_MANUAL)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        assert!(body_json(resp).await["error"].as_str().unwrap().starts_with("stale_record:"));
        assert!(matches!(router.set_flush_mode("absent", FlushMode::Manual).await, Err(RouterError::ExportNotFound(_))));
        assert_eq!(head_def(&store).await, before, "a refusal writes nothing");
    }

    /// A writer another node replaced is refused, for a change and for a repeat of the mode it already has.
    #[tokio::test]
    async fn a_replaced_holders_switch_is_refused() {
        let shared = memory();
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = flush_mode_volume(&temp_a, shared.clone(), AUTO_5).await;
        let q = attach_q(&node_a, "vol1", "vol1").await;
        let node_b = create_test_router_with_store(&temp_b, shared.clone()).await;
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
        let taken = request_raw(&node_b, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 2}"#)).await;
        assert!(taken.status().is_success(), "{}", taken.status());
        let before = head_def(&shared).await;
        for body in [TO_MANUAL, TO_AUTO] {
            let (status, answer) = switch(&node_a, body).await;
            assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        }
        assert_eq!(head_def(&shared).await, before);
    }

    /// The head write fails: the answer is an error, both the recorded and the live mode stay, and the request repeated applies.
    #[tokio::test]
    async fn a_switch_that_cannot_be_recorded_changes_nothing_and_a_retry_applies_it() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let shared: Arc<dyn object_store::ObjectStore> = store.clone();
        let router = flush_mode_volume(&temp, shared.clone(), MANUAL_5).await;
        write_ten(&router, 0, 0x11).await;

        store.set_fail(true);
        let (status, body) = switch(&router, TO_AUTO).await;
        assert!(status.is_server_error(), "{status}: {body}");
        store.set_fail(false);
        assert_eq!(head_def(&shared).await.0.as_deref(), Some("manual"));
        assert_holds_dirty(&router, 10).await;

        let (status, body) = switch(&router, TO_AUTO).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_uploads(&router).await;
    }

    /// Red on the base: the reopen dropped the token, was refused `ManifestFenced`, answered 500 and left the volume detached. Red under
    /// `mut_resize_drops_the_token`.
    #[tokio::test]
    async fn a_token_attached_volume_is_resized() {
        let temp = TempDir::new().unwrap();
        let router = attached(&temp, Arc::new(object_store::memory::InMemory::new())).await;

        let (status, body) = resize(&router, BIG).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_resized(&router).await;
        // The same request repeated changes nothing.
        let (status, body) = resize(&router, BIG).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    #[tokio::test]
    async fn a_replaced_holders_resize_is_refused_before_it_changes_anything() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = attached(&temp_a, Arc::clone(&shared)).await;
        node_a.drain_export("vol1").await.unwrap();
        // The record node A holds, then node B takes the volume at a higher lease.
        let q = attach_q(&node_a, "vol1", "vol1").await;
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        // Node A is lost to the control plane: its cache is written off (`rollback`), and node B attaches.
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
        let taken = request_raw(&node_b, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 2}"#)).await;
        assert!(taken.status().is_success(), "{}", taken.status());
        let key = object_store::path::Path::from(format!("test/exports/vol1/{}", crate::head::key_of("vol1")));
        let before = shared.get(&key).await.unwrap().bytes().await.unwrap();

        let resp = request_raw(&node_a, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(BIG)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        assert_eq!(shared.get(&key).await.unwrap().bytes().await.unwrap(), before, "the head is untouched");
        assert_eq!(node_a.get_export_info("vol1").await.expect("untouched").size, (0.01 * 1_073_741_824.0) as u64);
    }

    /// A store outage at the resize's first write: it fails, the export is served as before, and the request repeated finishes it.
    #[tokio::test]
    async fn a_resize_that_cannot_record_the_size_leaves_the_volume_served() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = attached(&temp, store.clone()).await;
        router.drain_export("vol1").await.unwrap();
        let q = attach_q(&router, "vol1", "vol1").await;

        store.set_fail(true);
        let resp = request_raw(&router, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(BIG)).await;
        assert!(!resp.status().is_success());
        assert_eq!(router.get_export_info("vol1").await.expect("still served").size, (0.01 * 1_073_741_824.0) as u64);
        assert_block(&router, 0, 0x11).await;
        store.set_fail(false);

        let (status, body) = resize(&router, BIG).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_resized(&router).await;
    }

    /// The process dies at each step of a resize (its own runtime goes, every task with it); a new one over the same disk takes the same request
    /// and finishes it.
    #[test]
    fn a_resize_killed_at_any_step_is_finished_by_the_same_request() {
        let process = || tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        for step in 1..=3 {
            let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            let temp = TempDir::new().unwrap();

            let first = process();
            let (router, uri) = first.block_on(async {
                let router = attached(&temp, Arc::clone(&shared)).await;
                let q = attach_q(&router, "vol1", "vol1").await;
                let uri = format!("/api/exports/vol1?{q}");
                let gate = router.hold_resize_at(step);
                let (r, u) = (Arc::clone(&router), uri.clone());
                tokio::spawn(async move { request_raw(&r, Method::PUT, &u, Some(BIG)).await.status() });
                gate.reached.notified().await;
                (router, uri)
            });
            drop(first);
            drop(router);

            process().block_on(async {
                eprintln!("step {step}");
                let router = create_test_router_with_store(&temp, Arc::clone(&shared)).await;
                let resp = request_raw(&router, Method::PUT, &uri, Some(BIG)).await;
                let status = resp.status();
                let text = resp.into_body().collect().await.unwrap().to_bytes();
                assert!(status.is_success(), "killed at step {step}: {status} {}", String::from_utf8_lossy(&text));
                assert_resized(&router).await;
            });
        }
    }

    /// A detach that cannot finish (something still holds the cache) fails the resize loudly; the request repeated finishes both.
    #[tokio::test]
    async fn a_resize_whose_detach_is_owed_is_finished_by_the_same_request() {
        let temp = TempDir::new().unwrap();
        let router = attached(&temp, Arc::new(object_store::memory::InMemory::new())).await;
        let q = attach_q(&router, "vol1", "vol1").await;
        let uri = format!("/api/exports/vol1?{q}");

        let held = router.get_handler("vol1").await.unwrap();
        let resp = request_raw(&router, Method::PUT, &uri, Some(BIG)).await;
        assert!(!resp.status().is_success(), "the cache is held: {}", resp.status());
        drop(held);

        let resp = request_raw(&router, Method::PUT, &uri, Some(BIG)).await;
        assert!(resp.status().is_success(), "{}", resp.status());
        assert_resized(&router).await;
    }

    const SMALL_BYTES: u64 = (0.01 * 1_073_741_824.0) as u64;

    /// A grow that records the size and then cannot open the volume again (every read fails from the close on).
    async fn failed_reopen(temp: &TempDir) -> (Arc<ExportRouter>, Arc<PutFailingStore>, String) {
        let store = Arc::new(PutFailingStore::new());
        let router = attached(temp, store.clone()).await;
        router.drain_export("vol1").await.unwrap();
        let uri = format!("/api/exports/vol1?{}", attach_q(&router, "vol1", "vol1").await);
        let gate = router.hold_resize_at(3);
        let (r, u) = (Arc::clone(&router), uri.clone());
        let put = tokio::spawn(async move { request_raw(&r, Method::PUT, &u, Some(BIG)).await });
        gate.reached.notified().await;
        store.fail_gets.store(true, std::sync::atomic::Ordering::SeqCst);
        gate.release.notify_one();
        let resp = put.await.unwrap();
        let status = resp.status();
        let text = String::from_utf8_lossy(&resp.into_body().collect().await.unwrap().to_bytes()).into_owned();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{text}");
        assert!(text.contains("recovery_failed:"), "{text}");
        (router, store, uri)
    }

    fn heal(store: &PutFailingStore) {
        store.fail_gets.store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// The query of a name route of `vol1` (its record).
    fn record_of(attach_uri: &str) -> &str {
        attach_uri.split_once('?').unwrap().1
    }

    /// Red on the base: the reopen's one failure left no export, nothing retried it, and every route answered 404.
    #[tokio::test]
    async fn a_grow_whose_reopen_fails_is_served_again_with_no_request() {
        let temp = TempDir::new().unwrap();
        let (router, store, uri) = failed_reopen(&temp).await;
        assert_eq!(router.withheld_count(), 1, "the node still owes the export");
        heal(&store);
        // What the daemon runs, started after the grow failed.
        tokio::time::pause();
        let supervisor = tokio::spawn(Arc::clone(&router).supervise_withheld());
        tokio::time::sleep(std::time::Duration::from_secs(31)).await;
        tokio::time::resume();
        for _ in 0..500 {
            if router.withheld_count() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        supervisor.abort();
        assert_eq!(router.withheld_count(), 0, "served again with no request: {uri}");
        assert_resized(&router).await;
    }

    #[tokio::test]
    async fn a_request_on_a_grow_that_could_not_reopen_gets_a_typed_answer() {
        let temp = TempDir::new().unwrap();
        let (router, store, uri) = failed_reopen(&temp).await;
        // Still failing: the retry keeps it, at the size the head has.
        router.retry_withheld().await;
        assert_eq!(router.withheld_count(), 1);
        heal(&store);
        let q = record_of(&uri);
        for (method, path) in [
            (Method::GET, format!("/api/exports/vol1?{q}")),
            (Method::GET, format!("/api/exports/vol1/metrics?{q}")),
            (Method::POST, format!("/api/exports/vol1/snapshot?{q}")),
            (Method::POST, format!("/api/exports/vol1/drain?{q}")),
        ] {
            let resp = request_raw(&router, method.clone(), &path, None).await;
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{method} {path}");
        }
        // The store holds no head where the caller looks (a purged volume whose files came back): withheld here, so still not a 404.
        let no_head = q.split('&').map(|kv| if kv.starts_with("pool=") { "pool=elsewhere" } else { kv }).collect::<Vec<_>>().join("&");
        for path in ["", "/metrics"] {
            let resp = request_raw(&router, Method::GET, &format!("/api/exports/vol1{path}?{no_head}"), None).await;
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        }
        // A detach is not answered Ok: the retry would serve the volume again after it.
        let resp = request_raw(&router, Method::DELETE, &uri, None).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        router.retry_withheld().await;
        assert_resized(&router).await;
        let resp = request_raw(&router, Method::DELETE, &uri, None).await;
        assert_eq!(resp.status(), StatusCode::OK, "detached once it serves");
        assert_eq!(router.withheld_count(), 0);
    }

    #[tokio::test]
    async fn a_purge_of_a_withheld_export_works() {
        let temp = TempDir::new().unwrap();
        let (router, store, uri) = failed_reopen(&temp).await;
        heal(&store);
        let resp = request_raw(&router, Method::DELETE, &format!("{uri}&purge=true&generation=1&lease_revision=1"), None).await;
        let status = resp.status();
        let text = String::from_utf8_lossy(&resp.into_body().collect().await.unwrap().to_bytes()).into_owned();
        assert_eq!(status, StatusCode::OK, "{text}");
        assert_eq!(router.withheld_count(), 0, "nothing is retried");
        router.retry_withheld().await;
        assert!(router.get_export_info("vol1").await.is_none());
    }

    /// The caller's record still says the old size: the volume opens at the size the head has.
    #[tokio::test]
    async fn a_put_of_the_old_size_opens_a_withheld_export_at_the_heads_size() {
        let temp = TempDir::new().unwrap();
        let (router, store, uri) = failed_reopen(&temp).await;
        heal(&store);
        let resp = request_raw(&router, Method::PUT, &uri, Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#)).await;
        assert!(resp.status().is_success(), "{}", resp.status());
        assert_eq!(router.withheld_count(), 0);
        assert!(router.get_export_info("vol1").await.expect("attached").size > SMALL_BYTES);
        assert_resized(&router).await;
    }

    const UNFLUSHED: u64 = 1 << 20;

    /// A write acknowledged and covered by no FLUSH.
    async fn write_unflushed(router: &Arc<ExportRouter>, offset: u64, byte: u8) {
        let handler = router.get_handler("vol1").await.expect("attached");
        handler.write(offset, &[byte; 4096], false).await.unwrap();
    }

    fn fail_next_data_sync(router: &ExportRouter) {
        router.exports_map().get("vol1").unwrap().cache.fail_next_sync(crate::block::local_sync::SyncOf::Data);
    }

    /// The guest's FLUSH answers an I/O error: the cache is latched.
    async fn fail_a_flush(router: &Arc<ExportRouter>) {
        fail_next_data_sync(router);
        assert!(router.get_handler("vol1").await.expect("attached").flush().is_err());
    }

    /// No crash happened: every acknowledged write reads back after the resize, and the next FLUSH is Ok.
    async fn assert_kept_every_write(router: &Arc<ExportRouter>) {
        assert_block(router, UNFLUSHED, 0x33).await;
        router.get_handler("vol1").await.expect("attached").flush().unwrap();
        assert_resized(router).await;
        assert_block(router, UNFLUSHED, 0x33).await;
    }

    /// Red on the first form of this fix (the simulator's seed 4220) and under `mut_reopen_discards_unsynced`: the close saved no block map for a
    /// cache whose sync had failed, and the open after it dropped every write no FLUSH covered.
    #[tokio::test]
    async fn a_resize_after_a_failed_sync_keeps_every_acknowledged_write() {
        let temp = TempDir::new().unwrap();
        let router = attached(&temp, Arc::new(object_store::memory::InMemory::new())).await;
        fail_a_flush(&router).await;
        write_unflushed(&router, UNFLUSHED, 0x33).await;

        let (status, body) = resize(&router, BIG).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_kept_every_write(&router).await;
    }

    /// The sync that fails is the close's own.
    #[tokio::test]
    async fn a_sync_that_fails_in_the_close_of_a_resize_loses_nothing() {
        let temp = TempDir::new().unwrap();
        let router = attached(&temp, Arc::new(object_store::memory::InMemory::new())).await;
        write_unflushed(&router, UNFLUSHED, 0x33).await;
        let q = attach_q(&router, "vol1", "vol1").await;
        let uri = format!("/api/exports/vol1?{q}");

        let gate = router.hold_resize_at(2);
        let resizing = {
            let (router, uri) = (Arc::clone(&router), uri.clone());
            tokio::spawn(async move { request_raw(&router, Method::PUT, &uri, Some(BIG)).await.status() })
        };
        gate.reached.notified().await;
        fail_next_data_sync(&router);
        gate.release.notify_one();
        assert_eq!(resizing.await.unwrap(), StatusCode::OK);
        assert_kept_every_write(&router).await;
    }

    /// Red under `mut_stuck_drain_retries` (the simulator's seed 20057): the one pass of a failed cache is spent, so no drain of it can succeed. A
    /// resize, a drain and a detach end at once with that error instead of backing off for minutes under the volume's name, and a restart of
    /// glidefs still finds every write.
    #[tokio::test(start_paused = true)]
    async fn a_drain_of_a_latched_cache_that_can_never_rotate_ends_at_once() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = attached(&temp, store.clone()).await;
        write_unflushed(&router, 0, 0x22).await;
        router.get_handler("vol1").await.expect("attached").flush().unwrap();
        fail_a_flush(&router).await;
        write_unflushed(&router, UNFLUSHED, 0x33).await;
        let q = attach_q(&router, "vol1", "vol1").await;
        let uri = format!("/api/exports/vol1?{q}");
        store.set_fail(true);
        assert!(router.drain_export("vol1").await.is_err(), "the one pass is spent on a store that is down");
        store.set_fail(false);

        let started = tokio::time::Instant::now();
        for _ in 0..2 {
            let resp = request_raw(&router, Method::PUT, &uri, Some(BIG)).await;
            let (status, body) = (resp.status(), body_json(resp).await);
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
            assert!(body["error"].as_str().unwrap().contains("flushing file cannot be retired"), "{body}");
        }
        assert!(matches!(router.drain_export("vol1").await, Err(RouterError::Cache(CacheError::FlushStuck))));
        assert!(matches!(router.detach_export("vol1").await, Err(RouterError::Cache(CacheError::FlushStuck))));
        assert!(started.elapsed() < std::time::Duration::from_secs(1), "no backoff: {:?}", started.elapsed());
        assert_block(&router, 0, 0x22).await;
        assert_block(&router, UNFLUSHED, 0x33).await;

        // glidefs is restarted on the same directory: the open copies the flushing file back, which gives the drain its one pass again.
        router.stop_flush_schedulers().await;
        drop(router);
        let router = create_test_router_on(&temp, store.clone()).await;
        let resp = request_raw(&router, Method::PUT, &uri, Some(BIG)).await;
        assert!(resp.status().is_success(), "{}", resp.status());
        assert_block(&router, 0, 0x22).await;
        assert_block(&router, UNFLUSHED, 0x33).await;
        router.drain_export("vol1").await.expect("the restarted cache has its pass");
        router.detach_export("vol1").await.expect("and detaches");
        let resp = request_raw(&router, Method::PUT, &uri, Some(BIG)).await;
        assert!(resp.status().is_success(), "{}", resp.status());
        assert_block(&router, 0, 0x22).await;
        assert_block(&router, UNFLUSHED, 0x33).await;
    }

    /// Red under `mut_create_absent_is_gone` (the simulator's seeds 61535 and 64696): the create's head write gets no answer and did not land,
    /// so the read that settles it finds nothing. Nothing was purged: the create is told to try again, and the retry succeeds.
    #[tokio::test]
    async fn a_create_whose_head_write_is_not_answered_is_retried_not_superseded() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        assert_eq!(request(&router, Method::PUT, "/api/exports/src", Some(r#"{"size_gb": 0.01}"#)).await.status(), StatusCode::CREATED);
        let cut = body_json(request(&router, Method::POST, "/api/exports/src/snapshot", None).await).await;
        let fork = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{}"}}"#, cut["snapshot_id"].as_str().unwrap());
        for (name, body) in [("vol1", r#"{"size_gb": 0.01}"#.to_string()), ("child", fork)] {
            let uri = format!("/api/exports/{name}");
            store.set_fail(true);
            let resp = request(&router, Method::PUT, &uri, Some(&body)).await;
            let retry_after = resp.headers().contains_key("Retry-After");
            let (status, answer) = (resp.status(), body_json(resp).await);
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{name}: {answer}");
            assert!(retry_after && answer["error"].as_str().unwrap().starts_with("retry_later:"), "{name}: {answer}");
            store.set_fail(false);
            let resp = request(&router, Method::PUT, &uri, Some(&body)).await;
            assert_eq!(resp.status(), StatusCode::CREATED, "{name}: the retry");
        }
    }

    /// The only way to save a failed cache is an upload: while the store refuses it the resize fails, and the export is still served with every
    /// write. The upload that failed was the cache's one pass (**A failed sync**), so only a restart of the daemon finishes it from there.
    // Paused: a drain against a store that is down backs off for minutes.
    #[tokio::test(start_paused = true)]
    async fn a_resize_of_a_failed_cache_with_the_store_down_leaves_it_served() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = attached(&temp, store.clone()).await;
        fail_a_flush(&router).await;
        write_unflushed(&router, UNFLUSHED, 0x33).await;
        let q = attach_q(&router, "vol1", "vol1").await;
        let uri = format!("/api/exports/vol1?{q}");

        let gate = router.hold_resize_at(2);
        let resizing = {
            let (router, uri) = (Arc::clone(&router), uri.clone());
            tokio::spawn(async move { request_raw(&router, Method::PUT, &uri, Some(BIG)).await.status() })
        };
        gate.reached.notified().await;
        store.set_fail(true);
        gate.release.notify_one();
        assert!(!resizing.await.unwrap().is_success());
        assert_block(&router, 0, 0x11).await;
        assert_block(&router, UNFLUSHED, 0x33).await;
        store.set_fail(false);
        assert!(!request_raw(&router, Method::PUT, &uri, Some(BIG)).await.status().is_success());
        assert_block(&router, UNFLUSHED, 0x33).await;
    }

    /// The close's own sync fails and the store is down: the device is gone already, so the cache is kept, and nothing is reported done.
    #[tokio::test(start_paused = true)]
    async fn a_sync_that_fails_in_the_close_with_the_store_down_keeps_the_cache() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = attached(&temp, store.clone()).await;
        write_unflushed(&router, UNFLUSHED, 0x33).await;
        let q = attach_q(&router, "vol1", "vol1").await;
        let uri = format!("/api/exports/vol1?{q}");

        let gate = router.hold_resize_at(2);
        let resizing = {
            let (router, uri) = (Arc::clone(&router), uri.clone());
            tokio::spawn(async move { request_raw(&router, Method::PUT, &uri, Some(BIG)).await.status() })
        };
        gate.reached.notified().await;
        fail_next_data_sync(&router);
        store.set_fail(true);
        gate.release.notify_one();
        assert!(!resizing.await.unwrap().is_success());
        assert!(!request_raw(&router, Method::PUT, &uri, Some(BIG)).await.status().is_success());
        assert_eq!(router.loc_of("vol1"), glidefs_kernels::detach_handoff::Loc::Stranded);
    }

    /// While one resize runs, another of the same volume is told to retry, never 500.
    #[tokio::test]
    async fn two_resizes_at_once() {
        for step in 1..=3 {
            let temp = TempDir::new().unwrap();
            let router = attached(&temp, Arc::new(object_store::memory::InMemory::new())).await;
            let q = attach_q(&router, "vol1", "vol1").await;
            let uri = format!("/api/exports/vol1?{q}");

            let gate = router.hold_resize_at(step);
            let first = {
                let (router, uri) = (Arc::clone(&router), uri.clone());
                tokio::spawn(async move { request_raw(&router, Method::PUT, &uri, Some(BIG)).await.status() })
            };
            gate.reached.notified().await;
            let second = request_raw(&router, Method::PUT, &uri, Some(BIG)).await;
            assert_eq!(second.status(), StatusCode::SERVICE_UNAVAILABLE, "step {step}");
            gate.release.notify_one();
            assert_eq!(first.await.unwrap(), StatusCode::OK, "step {step}");
            assert_resized(&router).await;
        }
    }

    /// Every write the guest was told succeeded is read back after the resize.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_resize_while_the_guest_writes_keeps_every_acknowledged_write() {
        let temp = TempDir::new().unwrap();
        let router = attached(&temp, Arc::new(object_store::memory::InMemory::new())).await;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let guest = {
            let (router, stop) = (Arc::clone(&router), Arc::clone(&stop));
            tokio::spawn(async move {
                let mut acked = Vec::new();
                let mut n = 1u64;
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    // The handler is looked up per write and dropped with it, as a device that reconnects does.
                    if let Some(h) = router.get_handler("vol1").await {
                        let offset = (n % 2000) * 4096 + 4096;
                        if h.write(offset, &[(n % 251) as u8; 4096], false).await.is_ok() {
                            acked.push((offset, (n % 251) as u8));
                        }
                        n += 1;
                    }
                    tokio::task::yield_now().await;
                }
                acked
            })
        };
        // The writer never pauses: the resize does not wait for it. A request still in flight through a handler holds the cache for a moment.
        let (status, body) = resize(&router, BIG).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let acked = guest.await.unwrap();
        assert!(!acked.is_empty());
        let last: std::collections::BTreeMap<u64, u8> = acked.into_iter().collect();
        for (offset, byte) in last {
            assert_block(&router, offset, byte).await;
        }
        assert_resized_size_and_token(&router).await;
    }

    async fn assert_resized_size_and_token(router: &Arc<ExportRouter>) {
        let info = router.get_export_info("vol1").await.expect("attached");
        assert_eq!((info.size, info.generation, info.lease_revision), (BIG_BYTES, 1, 1));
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

    /// instd's start handshake (`require_layout`) reads exactly this: `{"layout": "v5.2"}`.
    #[tokio::test]
    async fn the_version_route_names_the_store_layout() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::GET, "/api/version", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let v = body_json(resp).await;
        assert_eq!(v["layout"], "v5.2");
        assert_eq!(v["release"], env!("CARGO_PKG_VERSION"));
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
            let resp = request(&router, Method::PUT, &format!("/api/exports/bad-{i}"), Some(&body)).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "ublk_queues {q}");
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert!(v["error"].as_str().unwrap().starts_with("ublk_queues_invalid"), "{v}");
            let gone = request(&router, Method::GET, &format!("/api/exports/bad-{i}"), None).await;
            assert_eq!(gone.status(), StatusCode::NOT_FOUND, "a refused request leaves no export");
        }
        for (i, q) in [1u32, 4].into_iter().enumerate() {
            let body = format!(r#"{{"size_gb": 0.01, "ublk_queues": {q}}}"#);
            let resp = request(&router, Method::PUT, &format!("/api/exports/ok-{i}"), Some(&body)).await;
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

    /// Re-attaching on a fresh node reads the definition from the head at the caller's `{pool, inc}`: it adopts the persisted pool, and no
    /// object other than the head holds the definition (T4.1).
    #[tokio::test]
    async fn test_reattach_adopts_the_pool_of_the_callers_record() {
        let shared: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());

        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let created = request(&node_a, Method::PUT, "/api/exports/vol1?pool=custompool&intent=create&holder=1:1&class=instance", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(created.status(), StatusCode::CREATED);
        let info = body_json(created).await;
        assert_eq!(info["pool"], "custompool");
        let inc = info["inc"].as_str().unwrap().to_string();
        assert_eq!(request(&node_a, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);

        // Node B attaches with the record it was given (no name lookup exists).
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(&node_b, Method::PUT, &format!("/api/exports/vol1?intent=attach&pool=custompool&inc={inc}&holder=1:1&class=instance"), Some(r#"{"size_gb": 0.01}"#)).await;
        assert!(resp.status().is_success(), "{}", resp.status());
        assert_eq!(body_json(resp).await["pool"], "custompool");
        let keys: Vec<String> = futures::TryStreamExt::try_collect::<Vec<_>>(shared.list(None)).await.unwrap().into_iter().map(|m| m.location.to_string()).collect();
        assert!(!keys.iter().any(|k| k.ends_with("export.json")), "no export.json exists: {keys:?}");
    }

    /// A wake re-attaches a parked volume at a higher lease: the create inside the attach seizes at the token the cache directory holds and sets this
    /// attach's mark, then the attach fence seizes again at the caller's token. The fence decides on the head the create already moved, never on the
    /// read the route made before it (bug 31: it decided over the stale clear mark, minted a second id and was refused `MarkHeld`; the sandbox wake
    /// failed after every clean sleep). Red under `mut_fence_decides_on_stale_read`.
    #[tokio::test]
    async fn a_reattach_at_a_higher_lease_is_not_refused_its_own_mark() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router_with_store(&temp, Arc::new(object_store::memory::InMemory::new())).await;
        let resp = request(&router, Method::PUT, "/api/exports/wake1", Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let pool = router.get_export_info("wake1").await.expect("attached").pool;
        assert_eq!(request(&router, Method::DELETE, "/api/exports/wake1", None).await.status(), StatusCode::OK);
        let q = attach_q(&router, "wake1", &pool).await;
        let resp = request(&router, Method::PUT, &format!("/api/exports/wake1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 2}"#)).await;
        assert!(resp.status().is_success(), "the wake's re-attach: {} {:?}", resp.status(), body_json(resp).await);
        // And again: the directory's id is still the head's mark, so the next sleep and wake go the same way.
        assert_eq!(request(&router, Method::DELETE, "/api/exports/wake1", None).await.status(), StatusCode::OK);
        let q = attach_q(&router, "wake1", &pool).await;
        let resp = request(&router, Method::PUT, &format!("/api/exports/wake1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 3}"#)).await;
        assert!(resp.status().is_success(), "the second wake's re-attach: {} {:?}", resp.status(), body_json(resp).await);
    }

    /// An attach that seizes the head and then cannot keep its token (the write of `.token` fails) leaves this directory's mark under a token the
    /// directory does not hold. A late detach of the attach before it opens the directory fenced and can clear nothing: it must keep the id the mark
    /// names, or every later attach on this node is `cache_lost` over writes that never existed. Red under `mut_id_gone_unsent`.
    #[tokio::test]
    async fn a_late_detach_after_a_failed_attach_keeps_the_marks_owner() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router_with_store(&temp, Arc::new(object_store::memory::InMemory::new())).await;
        let body = |lease: u64| format!(r#"{{"size_gb": 0.01, "generation": 1, "lease_revision": {lease}}}"#);
        assert_eq!(request(&router, Method::PUT, "/api/exports/vol1", Some(&body(1))).await.status(), StatusCode::CREATED);
        let pool = router.get_export_info("vol1").await.expect("attached").pool;
        let detach = "/api/exports/vol1?generation=1&lease_revision=1";
        assert_eq!(request(&router, Method::DELETE, detach, None).await.status(), StatusCode::OK);
        let attach = format!("/api/exports/vol1?{}", attach_q(&router, "vol1", &pool).await);

        // The attach at lease 2 cannot write its token: a directory holds the temporary file's name.
        let blocked = temp.path().join("vol1.token.tmp");
        std::fs::create_dir(&blocked).unwrap();
        let failed = request(&router, Method::PUT, &attach, Some(&body(2))).await;
        assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
        std::fs::remove_dir(&blocked).unwrap();

        assert_eq!(request(&router, Method::DELETE, detach, None).await.status(), StatusCode::OK);
        for lease in [2, 3] {
            let resp = request(&router, Method::PUT, &attach, Some(&body(lease))).await;
            assert!(resp.status().is_success(), "lease {lease}: {} {:?}", resp.status(), body_json(resp).await);
            let own = format!("/api/exports/vol1?generation=1&lease_revision={lease}");
            assert_eq!(request(&router, Method::DELETE, &own, None).await.status(), StatusCode::OK);
        }
        // A detach that could clear did: the directory owns no mark.
        assert!(!temp.path().join("vol1.attach").exists(), "the last detach cleared its mark");
    }

    /// A create PUT that finds its own head on another node (its reply was lost, or it is redelivered) adopts it: the same `{pool, inc}`, 200,
    /// and no second head (T4.2). A create of another definition under the name is `409 name_exists:`, never adopted
    /// (red under `mut_create_retry_adopts_other`).
    #[tokio::test]
    async fn a_create_onto_another_definition_is_name_exists_and_its_own_is_adopted() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (ta, tb) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_with_store(&ta, Arc::clone(&shared)).await;
        let node_b = create_test_router_with_store(&tb, Arc::clone(&shared)).await;
        let first = request(&node_a, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(first.status(), StatusCode::CREATED);
        let first = body_json(first).await;
        assert_eq!(request(&node_a, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);

        // The retry lands on another node: its own head, adopted.
        let retry = request(&node_b, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert!(retry.status().is_success(), "{}", retry.status());
        let retry = body_json(retry).await;
        assert_eq!((&retry["pool"], &retry["inc"]), (&first["pool"], &first["inc"]), "the adopt answers the head's own record");
        assert_eq!(request(&node_b, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);

        // Another definition under the same name is another volume.
        let other = request(&node_a, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.02}"#)).await;
        assert_eq!(other.status(), StatusCode::CONFLICT);
        assert!(body_json(other).await["error"].as_str().unwrap().starts_with("name_exists:"));
        assert!(node_a.get_export_info("vol1").await.is_none(), "a refused create attaches nothing");
    }

    /// A create adopts only its own retry: the same definition from another holder (node, incarnation) is `409 name_exists`, nothing attached
    /// (T4.2; red under `mut_create_adopts_other_holder`).
    #[tokio::test]
    async fn a_create_of_the_same_definition_from_another_holder_is_name_exists() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (ta, tb) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_with_store(&ta, Arc::clone(&shared)).await;
        let node_b = create_test_router_with_store(&tb, Arc::clone(&shared)).await;
        let first = request(&node_a, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(first.status(), StatusCode::CREATED);
        assert_eq!(request(&node_a, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);
        let other = request(&node_b, Method::PUT, "/api/exports/vol1?intent=create&holder=2:1&class=instance", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(other.status(), StatusCode::CONFLICT, "another holder's create is not this create's retry");
        assert!(body_json(other).await["error"].as_str().unwrap().starts_with("name_exists:"));
        assert!(node_b.get_export_info("vol1").await.is_none(), "a refused create attaches nothing");
    }

    /// A create onto its own head while a purge claims it waits: `503` with `Retry-After`, nothing written (T4.2; red under `mut_create_adopts_purging`).
    #[tokio::test]
    async fn a_create_onto_a_purging_head_is_retry_later() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (ta, tb) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_with_store(&ta, Arc::clone(&shared)).await;
        let node_b = create_test_router_with_store(&tb, Arc::clone(&shared)).await;
        let first = body_json(request(&node_a, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await).await;
        assert_eq!(request(&node_a, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);
        let cs = crate::block::content_store::ContentStore::new_for_test(Arc::clone(&shared), "test/exports/vol1");
        let inc = parse_inc(first["inc"].as_str().unwrap()).unwrap();
        cs.heads().unwrap().claim("vol1", inc).await.unwrap();

        let resp = request(&node_b, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers().get("Retry-After").and_then(|v| v.to_str().ok()), Some("1"));
        assert!(body_json(resp).await["error"].as_str().unwrap().starts_with("retry_later:"));
        assert!(node_b.get_export_info("vol1").await.is_none());
    }

    /// A volume source (`from=volume:V`) is the caller's record of V: its `{from_pool, from_inc}`. The head at another incarnation is not the
    /// source (`404 source_not_found:`), and a request with no record is `400` (red under `mut_volume_source_ignores_inc`).
    #[tokio::test]
    async fn a_volume_source_at_another_incarnation_is_not_found() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let src = body_json(request(&router, Method::PUT, "/api/exports/src", Some(r#"{"size_gb": 0.01}"#)).await).await;
        let (pool, inc) = (src["pool"].as_str().unwrap().to_string(), src["inc"].as_str().unwrap().to_string());
        let body = r#"{"size_gb": 0.01, "from": "volume:src"}"#;
        let none = request(&router, Method::PUT, "/api/exports/child0", Some(body)).await;
        assert_eq!(none.status(), StatusCode::BAD_REQUEST, "a volume source carries its record");
        let other = inc_hex(parse_inc(&inc).unwrap() ^ 1);
        let stale = request(&router, Method::PUT, &format!("/api/exports/child1?from_pool={pool}&from_inc={other}"), Some(body)).await;
        assert_eq!(stale.status(), StatusCode::NOT_FOUND);
        assert!(router.get_export_info("child1").await.is_none());
        let ok = request(&router, Method::PUT, &format!("/api/exports/child2?from_pool={pool}&from_inc={inc}"), Some(body)).await;
        assert_eq!(ok.status(), StatusCode::CREATED);
        assert_eq!(body_json(ok).await["pool"], pool.as_str(), "the fork lives in its source's pool");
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
        node_a.get_handler("vol1").await.unwrap().write(0, &[0xEE; 4096], false).await.unwrap();

        // Node B (the new owner) takes the volume at generation 6.
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        // Another node takes a volume whose holder never drained: the operator accepts that holder's loss first (bug 22: a fresh cache over an undrained head is refused `CacheLost`).
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
        let q = attach_q(&node_b, "vol1", "vol1").await.replace("holder=1:1", "holder=2:1");
        let resp = request(&node_b, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 6}"#)).await;
        assert!(resp.status().is_success(), "node B attaches: {}", resp.status());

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
                body["error"].as_str().unwrap().starts_with(SUPERSEDED_PREFIX),
                "stable body prefix, got {body}"
            );
        }

        // What it owes can never be published, so the retained delete releases it and says what it dropped (`cache_loss::superseded`).
        let resp = request(&node_a, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(body_json(resp).await["dropped_blocks"], 1);
        assert!(node_a.get_export_info("vol1").await.is_none(), "export dropped");

        // The old owner never wrote: the new owner's manifest is byte-identical
        // and it still serves the volume.
        let owner_after = cs.heads().unwrap().read("vol1").await.unwrap().unwrap();
        assert_eq!(owner_after, owner_before);
        let resp = request(&node_b, Method::POST, "/api/exports/vol1/drain", None).await;
        assert_eq!(resp.status(), StatusCode::OK, "the new owner still drains fine");
    }

    /// A write that lands after a detach's first drain is drained by its teardown. When a newer owner took the volume in between, that drain
    /// can never finish: the same DELETE releases the export and says what it dropped, instead of `500 Drain incomplete`.
    #[tokio::test]
    async fn a_detach_that_a_takeover_overtakes_releases_the_export() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let resp = request(&node_a, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01, "generation": 5}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let guest = node_a.get_handler("vol1").await.unwrap();
        let gate = Arc::new(crate::block::router::LookupGate::default());
        node_a.set_drained_gate(Some(Arc::clone(&gate)));
        let detaching = Arc::clone(&node_a);
        let detach = tokio::spawn(async move { request(&detaching, Method::DELETE, "/api/exports/vol1", None).await });
        gate.reached.notified().await;
        guest.write(0, &[0xEE; 4096], false).await.unwrap();
        drop(guest);
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
        let q = attach_q(&node_b, "vol1", "vol1").await.replace("holder=1:1", "holder=2:1");
        let resp = request(&node_b, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 6}"#)).await;
        assert!(resp.status().is_success(), "node B attaches: {}", resp.status());
        gate.release.notify_one();
        let resp = detach.await.unwrap();
        let (status, body) = (resp.status(), body_json(resp).await);
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["dropped_blocks"], 1, "{body}");
        assert!(node_a.get_export_info("vol1").await.is_none(), "export dropped");
    }

    /// A superseded writer's snapshot and close-owner, and the drain of a volume purged under its writer, are permanent: each answers the
    /// stable `409 superseded:`, never a 500 that reads as a failure that may pass. The message names the lease, not only the generation.
    #[tokio::test]
    async fn a_cut_that_can_never_succeed_answers_409_superseded() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        for vol in ["vol1", "gone"] {
            let resp = request(&node_a, Method::PUT, &format!("/api/exports/{vol}"), Some(r#"{"size_gb": 0.01, "generation": 5}"#)).await;
            assert_eq!(resp.status(), StatusCode::CREATED);
            node_a.get_handler(vol).await.unwrap().write(0, &[0xEE; 4096], false).await.unwrap();
        }
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
        let q = attach_q(&node_b, "vol1", "vol1").await.replace("holder=1:1", "holder=2:1");
        let resp = request(&node_b, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 6}"#)).await;
        assert!(resp.status().is_success(), "node B attaches: {}", resp.status());
        // The head of `gone` is removed, as a purge elsewhere leaves it.
        let heads: Vec<_> = futures::TryStreamExt::try_collect(shared.list(None)).await.unwrap();
        for m in heads.iter().filter(|m: &&object_store::ObjectMeta| m.location.as_ref().contains("/h/") && m.location.as_ref().ends_with("/gone")) {
            shared.delete(&m.location).await.unwrap();
        }

        let superseded = |resp: Response<BoxBody>| async move {
            let status = resp.status();
            let body = body_json(resp).await;
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            let error = body["error"].as_str().unwrap().to_string();
            assert!(error.starts_with(SUPERSEDED_PREFIX), "{error}");
            error
        };
        let why = superseded(request(&node_a, Method::POST, "/api/exports/vol1/snapshot", None).await).await;
        assert!(why.contains("generation 6 lease 0"), "{why}");
        superseded(request(&node_a, Method::POST, "/api/exports/gone/drain", None).await).await;
        superseded(request(&node_a, Method::POST, "/api/exports/gone/snapshot", None).await).await;
        // A fork of the live volume cuts it here. The refusal is about the source, so it never tells the caller to release the child's name.
        let inc = node_a.get_export_info("vol1").await.unwrap().inc;
        let uri = format!("/api/exports/child?from_pool=vol1&from_inc={}", inc_hex(inc));
        let fork = request(&node_a, Method::PUT, &uri, Some(r#"{"size_gb": 0.01, "from": "volume:vol1"}"#)).await;
        let (status, body) = (fork.status(), body_json(fork).await);
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body["error"].as_str().unwrap().starts_with("fork_source_not_held:"), "{body}");
        assert!(node_a.get_export_info("child").await.is_none(), "nothing was forked");
    }

    /// T7.2 (L6): a CLEAN superseded export owes nothing, so its drain commits nothing and cannot learn it was fenced: 200, twice, writing nothing
    /// (the new owner's head is byte-identical), and the retained delete releases it. The next attach on that node meets the fence (409).
    #[tokio::test]
    async fn test_clean_drain_of_superseded_export_is_ok_and_writes_nothing() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let temp_a = TempDir::new().unwrap();
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let resp = request(&node_a, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01, "generation": 5}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        // Another node takes a volume whose holder never drained: the operator accepts that holder's loss first (bug 22: a fresh cache over an undrained head is refused `CacheLost`).
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
        let resp = request(&node_b, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01, "generation": 6}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let cs = crate::block::content_store::ContentStore::new_for_test(Arc::clone(&shared), "test/exports/vol1");
        let owner_before = cs.heads().unwrap().read("vol1").await.unwrap().unwrap();

        for _ in 0..2 {
            let resp = request(&node_a, Method::POST, "/api/exports/vol1/drain", None).await;
            assert_eq!(resp.status(), StatusCode::OK, "a clean drain owes nothing and writes nothing");
        }
        let resp = request(&node_a, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(node_a.get_export_info("vol1").await.is_none(), "export dropped");
        assert_eq!(cs.heads().unwrap().read("vol1").await.unwrap().unwrap(), owner_before, "the old owner never wrote");

        // The next attach on the old owner's node meets the fence.
        let resp = request(&node_a, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01, "generation": 5}"#)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "the attach is fenced");
        let resp = request(&node_b, Method::POST, "/api/exports/vol1/drain", None).await;
        assert_eq!(resp.status(), StatusCode::OK, "the new owner still drains fine");
    }

    /// The simulator's `superseded-drain-ok-equal-bytes`: a superseded writer whose guest writes again what the volume already held owes a write and
    /// has nothing to commit. Its drain answers 409 `superseded:`, never Ok. Red under `mut_unwritten_flush_unasked`.
    #[tokio::test]
    async fn a_superseded_drain_with_nothing_to_commit_answers_superseded() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let temp_a = TempDir::new().unwrap();
        let node_a = attached(&temp_a, Arc::clone(&shared)).await;
        node_a.drain_export("vol1").await.unwrap();
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();

        write_block(&node_a, 0, 0x11).await;
        let resp = request(&node_a, Method::POST, "/api/exports/vol1/drain", None).await;
        let (status, body) = (resp.status(), body_json(resp).await);
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body["error"].as_str().unwrap().starts_with(SUPERSEDED_PREFIX), "{body}");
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
        let info: ExportInfoResponse = serde_json::from_slice(
            &resp.into_body().collect().await.unwrap().to_bytes(),
        )
        .unwrap();
        assert_eq!(info.generation, Some(5), "node A owns generation 5");

        // Node B attaches with a STALE generation 4 → fenced (409), no clobber.
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        // Another node takes a volume whose holder never drained: the operator accepts that holder's loss first (bug 22: a fresh cache over an undrained head is refused `CacheLost`).
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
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
        let info: ExportInfoResponse = serde_json::from_slice(
            &resp.into_body().collect().await.unwrap().to_bytes(),
        )
        .unwrap();
        assert_eq!(info.generation, Some(6), "node B took ownership at generation 6");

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
        let info: ExportInfoResponse = serde_json::from_slice(
            &resp.into_body().collect().await.unwrap().to_bytes(),
        )
        .unwrap();
        assert_eq!(info.generation, Some(7));
        assert_eq!(info.lease_revision, Some(1), "incarnation A owns lease rev 1");

        // The SAME-node re-fork: generation is unchanged (7), but the node-lease
        // revision advances to 2 → the fresher incarnation seizes the volume.
        let temp_b = TempDir::new().unwrap();
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        // Another node takes a volume whose holder never drained: the operator accepts that holder's loss first (bug 22: a fresh cache over an undrained head is refused `CacheLost`).
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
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
        let info: ExportInfoResponse = serde_json::from_slice(
            &resp.into_body().collect().await.unwrap().to_bytes(),
        )
        .unwrap();
        assert_eq!(info.generation, Some(7));
        assert_eq!(info.lease_revision, Some(2), "incarnation B took ownership at lease rev 2");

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

    // =========================================================================
    // A stopping daemon (`stop_answer`)
    // =========================================================================

    async fn retry_later(resp: Response<BoxBody>, what: &str) {
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{what}");
        assert_eq!(resp.headers().get("Retry-After").and_then(|v| v.to_str().ok()), Some("1"), "{what}");
        assert!(body_json(resp).await["error"].as_str().unwrap().starts_with("retry_later:"), "{what}");
    }

    /// Red under `mut_stop_answers_all`, and on a daemon that answers from the map its shutdown emptied (404, or `Ok` for a detach).
    #[tokio::test]
    async fn a_stopping_daemon_answers_retry_later_on_every_route() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let put = request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(put.status(), StatusCode::CREATED);
        let info = body_json(put).await;
        let q = format!("pool={}&inc={}", info["pool"].as_str().unwrap(), info["inc"].as_str().unwrap());
        router.shutdown().await.unwrap();

        let mut routes: Vec<(Method, String, Option<&str>)> = name_routes().into_iter().map(|(m, u, b)| (m, format!("{u}?{q}"), b)).collect();
        routes.extend([
            (Method::PUT, "/api/exports/vol2?intent=create&holder=1:1&class=instance".to_string(), Some(r#"{"size_gb": 0.01}"#)),
            (Method::POST, format!("/api/exports/vol1/rollback?{q}&mark=00000000000000000000000000000001&since=1"), None),
            (Method::GET, "/api/exports".to_string(), None),
            (Method::GET, "/api/heads?pool=vol1&node=1".to_string(), None),
            (Method::GET, "/api/stats".to_string(), None),
            (Method::HEAD, "/api/manifests/vol1/vol1".to_string(), None),
            (Method::GET, "/api/bless/vol1/b1".to_string(), None),
            (Method::GET, "/health/ready".to_string(), None),
            (Method::GET, "/no/such/route".to_string(), None),
        ]);
        for (method, uri, body) in routes {
            let what = format!("{method} {uri}");
            retry_later(request_raw(&router, method, &uri, body).await, &what).await;
        }
        for uri in ["/health", "/api/version", "/metrics"] {
            assert_eq!(request_raw(&router, Method::GET, uri, None).await.status(), StatusCode::OK, "{uri}: a fact about the process");
        }
    }

    /// A request already running when the stop begins: the handler has passed the gate and waits for its body while the shutdown empties the
    /// map. It ends as 503, never as 404 (a tag of a volume this node holds) or 409 `fork_source_not_held` (a fork of one).
    #[tokio::test]
    async fn a_request_running_when_the_stop_begins_is_never_answered_not_found() {
        for (method, uri, json) in [
            (Method::POST, "/api/exports/vol1/tag?{q}", r#"{"tag": "t1"}"#),
            (Method::PUT, "/api/exports/child?intent=create&holder=1:1&class=instance&from_pool={pool}&from_inc={inc}", r#"{"size_gb": 0.01, "from": "volume:vol1"}"#),
        ] {
            let temp = TempDir::new().unwrap();
            let router = create_test_router(&temp).await;
            let put = request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
            let info = body_json(put).await;
            let (pool, inc) = (info["pool"].as_str().unwrap(), info["inc"].as_str().unwrap());
            let uri = uri.replace("{q}", &format!("pool={pool}&inc={inc}")).replace("{pool}", pool).replace("{inc}", inc);

            let (running_tx, running_rx) = tokio::sync::oneshot::channel::<()>();
            let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
            let body = http_body_util::StreamBody::new(futures::stream::once(Box::pin(async move {
                running_tx.send(()).unwrap();
                go_rx.await.unwrap();
                Ok::<_, Infallible>(hyper::body::Frame::data(Bytes::from(json)))
            })));
            let req = Request::builder().method(method).uri(&uri).body(body).unwrap();
            let running = tokio::spawn(handle_request(Arc::clone(&router), req));
            running_rx.await.unwrap();
            router.shutdown().await.unwrap();
            go_tx.send(()).unwrap();
            retry_later(running.await.unwrap().unwrap(), &uri).await;
        }
    }

    /// A store that runs `on_head_put` once, before the first head PUT through it lands.
    struct BeforeHeadPut {
        inner: Arc<dyn object_store::ObjectStore>,
        on_head_put: parking_lot::Mutex<Option<futures::future::BoxFuture<'static, ()>>>,
    }

    impl std::fmt::Debug for BeforeHeadPut {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("BeforeHeadPut")
        }
    }

    impl std::fmt::Display for BeforeHeadPut {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("BeforeHeadPut")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for BeforeHeadPut {
        async fn put_opts(&self, l: &object_store::path::Path, p: object_store::PutPayload, o: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            let hook = l.as_ref().contains("/h/").then(|| self.on_head_put.lock().take()).flatten();
            if let Some(hook) = hook {
                hook.await;
            }
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(&self, l: &object_store::path::Path, o: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &object_store::path::Path, o: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(&self, p: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(&self, p: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(&self, a: &object_store::path::Path, b: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }

    /// Another writer marks the head between a new attach's cache open and its fence: the refusal names the lost cache (409 `cache_lost`), as
    /// the re-PUT's does, never a 500.
    #[tokio::test]
    async fn a_cache_lost_found_by_a_new_attachs_fence_is_409_cache_lost() {
        let memory: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (a_dir, b_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_on(&a_dir, Arc::clone(&memory)).await;
        let hooked = Arc::new(BeforeHeadPut { inner: memory, on_head_put: parking_lot::Mutex::new(None) });
        let b = create_test_router_on(&b_dir, Arc::clone(&hooked) as Arc<dyn object_store::ObjectStore>).await;
        let body = |generation: u64| format!(r#"{{"size_gb": 0.01, "generation": {generation}, "lease_revision": 1}}"#);
        let put = request(&a, Method::PUT, "/api/exports/vol1", Some(&body(1))).await;
        assert_eq!(put.status(), StatusCode::CREATED);
        let info = body_json(put).await;
        assert_eq!(info["rollbacks"].as_u64(), Some(0), "{info}");
        let q = format!("intent=attach&pool={}&inc={}&class=instance", info["pool"].as_str().unwrap(), info["inc"].as_str().unwrap());
        assert_eq!(request(&a, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);

        let (late, late_q, late_body) = (Arc::clone(&a), q.clone(), body(4));
        *hooked.on_head_put.lock() = Some(Box::pin(async move {
            let resp = request_raw(&late, Method::PUT, &format!("/api/exports/vol1?{late_q}&holder=1:1"), Some(&late_body)).await;
            assert!(resp.status().is_success(), "the late attach marks the head: {}", resp.status());
        }));
        let resp = request_raw(&b, Method::PUT, &format!("/api/exports/vol1?{q}&holder=2:1"), Some(&body(3))).await;
        assert!(hooked.on_head_put.lock().is_none(), "the hook ran");
        let status = resp.status();
        let json = body_json(resp).await;
        assert_eq!(status, StatusCode::CONFLICT, "{json}");
        assert!(json["error"].as_str().unwrap().starts_with("cache_lost"), "{json}");
        assert_eq!((json["holder"].as_str(), json["inc"].as_str()), (Some("1:1"), info["inc"].as_str()), "the late writer is named, not the caller: {json}");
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
        assert_eq!(body_json(request(&router, Method::GET, "/api/exports/v2", None).await).await["pool"], "v2");
    }

    /// The name-addressed routes, one request each (T4.12). The PUT is checked by its own tests (its record depends on the intent).
    fn name_routes() -> Vec<(Method, &'static str, Option<&'static str>)> {
        vec![
            (Method::GET, "/api/exports/vol1", None),
            (Method::POST, "/api/exports/vol1/drain", None),
            (Method::POST, "/api/exports/vol1/snapshot", None),
            (Method::POST, "/api/exports/vol1/snapshot-owners/o1/close", None),
            (Method::POST, "/api/exports/vol1/tag", Some(r#"{"tag": "t1"}"#)),
            (Method::GET, "/api/exports/vol1/snapshots", None),
            (Method::GET, "/api/exports/vol1/snapshot-owners/o1", None),
            (Method::GET, "/api/exports/vol1/snapshots/1", None),
            (Method::DELETE, "/api/exports/vol1/snapshots/1", None),
            (Method::POST, "/api/exports/vol1/promote", None),
            (Method::POST, "/api/exports/vol1/promote-base", Some(r#"{"sequence": 1, "base_name": "b1"}"#)),
            (Method::GET, "/api/exports/vol1/metrics", None),
            (Method::DELETE, "/api/exports/vol1", None),
        ]
    }

    /// A name-addressed call without a pool or an incarnation is 400 and changes nothing: glidefs never searches pools (`mut_resolve_by_name_kept`).
    #[tokio::test]
    async fn every_name_route_refuses_a_missing_pool() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let put = request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(put.status(), StatusCode::CREATED);
        for (method, uri, body) in name_routes() {
            let resp = request_raw(&router, method.clone(), uri, body).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{method} {uri}");
            assert!(body_json(resp).await["error"].as_str().unwrap().starts_with("missing_pool:"), "{method} {uri}");
            let resp = request_raw(&router, method.clone(), &format!("{uri}?pool=vol1"), body).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{method} {uri}");
            assert!(body_json(resp).await["error"].as_str().unwrap().starts_with("missing_inc:"), "{method} {uri}");
            let resp = request_raw(&router, method.clone(), &format!("{uri}?pool=vol1&inc=12"), body).await;
            assert!(body_json(resp).await["error"].as_str().unwrap().starts_with("invalid_inc:"), "{method} {uri}");
        }
        let resp = request_raw(&router, Method::GET, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "the export is still there and still guarded");
    }

    /// A record of another incarnation or another pool is 409 `stale_record:` on EVERY route, for an export attached here (`mut_map_ignores_inc`).
    #[tokio::test]
    async fn a_stale_record_is_409_on_every_route() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let put = request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(put.status(), StatusCode::CREATED);
        let info = body_json(put).await;
        let (pool, inc) = (info["pool"].as_str().unwrap().to_string(), info["inc"].as_str().unwrap().to_string());
        assert_eq!(inc.len(), 32);
        let other = inc_hex(parse_inc(&inc).unwrap() ^ 1);
        for (method, uri, body) in name_routes() {
            for q in [format!("pool={pool}&inc={other}"), format!("pool=elsewhere&inc={inc}")] {
                let resp = request_raw(&router, method.clone(), &format!("{uri}?{q}"), body).await;
                assert_eq!(resp.status(), StatusCode::CONFLICT, "{method} {uri}?{q}");
                assert!(body_json(resp).await["error"].as_str().unwrap().starts_with("stale_record:"), "{method} {uri}?{q}");
            }
        }
        let ok = request_raw(&router, Method::GET, &format!("/api/exports/vol1?pool={pool}&inc={inc}"), None).await;
        assert_eq!(ok.status(), StatusCode::OK, "the current record is admitted");
    }

    /// A `stale_record` answer names the head that stands: from the node that serves the volume its `inc`, from any other its `holder` too, and
    /// nothing at another pool. A node that never held the volume purges it with what it was told, and the holder cannot bring it back.
    #[tokio::test]
    async fn a_stale_record_names_the_head_that_stands_and_a_purge_by_it_is_final() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (a_dir, b_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_with_store(&a_dir, Arc::clone(&s3)).await;
        let b = create_test_router_with_store(&b_dir, Arc::clone(&s3)).await;
        let put = request_raw(&a, Method::PUT, "/api/exports/snap-1?intent=create&holder=7:3&class=instance", Some(r#"{"size_gb": 0.01, "generation": 5, "lease_revision": 3}"#)).await;
        assert_eq!(put.status(), StatusCode::CREATED);
        let inc = body_json(put).await["inc"].as_str().unwrap().to_string();
        let ask = |pool: &str| format!("/api/exports/snap-1?pool={pool}&inc={}", inc_hex(0));

        let served = body_json(request_raw(&a, Method::GET, &ask("snap-1"), None).await).await;
        assert_eq!((served["inc"].as_str(), served.get("holder")), (Some(inc.as_str()), None), "{served}");
        let elsewhere = body_json(request_raw(&a, Method::GET, &ask("other"), None).await).await;
        assert!(elsewhere["error"].as_str().unwrap().starts_with("stale_record:") && elsewhere.get("inc").is_none(), "{elsewhere}");
        let told = request_raw(&b, Method::GET, &ask("snap-1"), None).await;
        assert_eq!(told.status(), StatusCode::CONFLICT);
        let told = body_json(told).await;
        assert!(told["error"].as_str().unwrap().starts_with("stale_record:"), "{told}");
        assert_eq!((told["inc"].as_str(), told["holder"].as_str()), (Some(inc.as_str()), Some("7:3")), "{told}");

        let purge = format!("/api/exports/snap-1?pool=snap-1&inc={inc}&purge=true&generation={m}&lease_revision={m}", m = u64::MAX);
        assert_eq!(request_raw(&b, Method::DELETE, &purge, None).await.status(), StatusCode::OK);
        let handler = a.get_handler("snap-1").await.unwrap();
        let _ = handler.write(0, &[0xAB; 4096], false).await;
        drop(handler);
        let drain = request_raw(&a, Method::POST, &format!("/api/exports/snap-1/drain?pool=snap-1&inc={inc}"), None).await;
        assert!(!drain.status().is_success(), "the old holder publishes nothing: {}", drain.status());
        assert!(b.head_incarnation("snap-1", "snap-1").await.unwrap().is_none(), "no head came back");
    }

    /// A volume cut on one node and served on another: the first node, which no longer serves it, lists and deletes its cut by `{pool, inc}`. A later
    /// cut of the holder stands and forks, a repeat is success, a wrong incarnation is `stale_record`, and only a volume with no head is 404.
    #[tokio::test]
    async fn a_node_that_no_longer_serves_a_volume_lists_and_deletes_its_cut() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (a_dir, b_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = create_test_router_with_store(&a_dir, Arc::clone(&s3)).await;
        let b = create_test_router_with_store(&b_dir, Arc::clone(&s3)).await;
        let body = |generation: u64| format!(r#"{{"size_gb": 0.01, "generation": {generation}, "lease_revision": 1}}"#);
        let put = request_raw(&a, Method::PUT, "/api/exports/vm1?intent=create&holder=1:1&class=instance", Some(&body(1))).await;
        assert_eq!(put.status(), StatusCode::CREATED);
        let info = body_json(put).await;
        let r = format!("pool={}&inc={}", info["pool"].as_str().unwrap(), info["inc"].as_str().unwrap());
        let parked = a.snapshot_export_owned("vm1", None, Some("cap-a")).await.unwrap().sequence;
        assert_eq!(request_raw(&a, Method::DELETE, &format!("/api/exports/vm1?{r}"), None).await.status(), StatusCode::OK);
        let woke = request_raw(&b, Method::PUT, &format!("/api/exports/vm1?intent=attach&{r}&holder=2:1&class=instance"), Some(&body(2))).await;
        assert!(woke.status().is_success(), "{}", body_json(woke).await);
        let handler = b.get_handler("vm1").await.unwrap();
        handler.write(0, &[0xCD; 4096], false).await.unwrap();
        drop(handler);
        let kept = b.snapshot_export_owned("vm1", None, Some("cap-b")).await.unwrap().sequence;
        assert_ne!(parked, kept);

        let list = |owner: &str| format!("/api/exports/vm1/snapshot-owners/{owner}?{r}");
        assert_eq!(body_json(request_raw(&a, Method::GET, &list("cap-a"), None).await).await, serde_json::json!([parked]));
        let wrong = format!("/api/exports/vm1/snapshots/{parked}?pool=vm1&inc={}", inc_hex(0));
        assert_eq!(request_raw(&a, Method::DELETE, &wrong, None).await.status(), StatusCode::CONFLICT);
        let delete = format!("/api/exports/vm1/snapshots/{parked}?{r}");
        for _ in 0..2 {
            assert_eq!(request_raw(&a, Method::DELETE, &delete, None).await.status(), StatusCode::OK);
        }
        for node in [&a, &b] {
            assert_eq!(body_json(request_raw(node, Method::GET, &format!("/api/exports/vm1/snapshots?{r}"), None).await).await, serde_json::json!([kept]));
            assert_eq!(body_json(request_raw(node, Method::GET, &list("cap-a"), None).await).await, serde_json::json!([]));
        }
        let from = |sequence: u64| format!(r#"{{"size_gb": 0.01, "from": "snapshot:vm1@{}@{sequence}"}}"#, info["inc"].as_str().unwrap());
        let gone = request_raw(&b, Method::PUT, "/api/exports/f1?intent=create&holder=2:1&class=instance", Some(&from(parked))).await;
        assert_eq!(gone.status(), StatusCode::NOT_FOUND, "{}", body_json(gone).await);
        let fork = request_raw(&b, Method::PUT, "/api/exports/f2?intent=create&holder=2:1&class=instance", Some(&from(kept))).await;
        assert_eq!(fork.status(), StatusCode::CREATED, "{}", body_json(fork).await);

        let purge = format!("/api/exports/vm1?{r}&purge=true&generation=2&lease_revision=1");
        assert_eq!(request_raw(&b, Method::DELETE, &purge, None).await.status(), StatusCode::OK);
        assert_eq!(request_raw(&a, Method::DELETE, &delete, None).await.status(), StatusCode::NOT_FOUND, "no head: every snapshot went with the volume");
    }

    /// The create reply carries the head's `{pool, inc}`; a retry of the same create answers the same ones (T4.2).
    #[tokio::test]
    async fn a_create_reply_carries_the_record_and_a_retry_returns_the_same() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let a = body_json(request_raw(&router, Method::PUT, "/api/exports/vol1?intent=create&holder=1:1&class=instance", Some(r#"{"size_gb": 0.01}"#)).await).await;
        let b = body_json(request_raw(&router, Method::PUT, "/api/exports/vol1?intent=create&holder=1:1&class=instance", Some(r#"{"size_gb": 0.01}"#)).await).await;
        assert_eq!((&a["pool"], &a["inc"]), (&b["pool"], &b["inc"]));
        let none = request_raw(&router, Method::PUT, "/api/exports/vol2", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(none.status(), StatusCode::BAD_REQUEST);
        assert!(body_json(none).await["error"].as_str().unwrap().starts_with("missing_intent:"));
    }

    /// An attach never creates: no head at the pool is 404 `lineage_lost:`, and it needs the whole record (`mut_attach_creates_absent`).
    #[tokio::test]
    async fn an_attach_of_an_absent_volume_is_404_and_creates_nothing() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let zero = inc_hex(0);
        let resp = request_raw(&router, Method::PUT, &format!("/api/exports/ghost?intent=attach&pool=ghost&inc={zero}&holder=1:1&class=instance"), Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert!(router.head_incarnation("ghost", "ghost").await.unwrap().is_none(), "nothing was created");
        let resp = request_raw(&router, Method::PUT, "/api/exports/ghost?intent=attach&holder=1:1&class=instance", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    /// An attach whose source does not resolve answers the source's failure, never `missing_pool` (a cross-node wake's cut whose index entry
    /// could not be read answered 400 `missing_pool` for a request that named its source).
    #[tokio::test]
    async fn an_attach_whose_source_does_not_resolve_answers_the_source_not_missing_pool() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let inc = inc_hex(7);
        let body = format!(r#"{{"size_gb": 0.01, "from": "snapshot:ghost@{inc}@2"}}"#);
        let resp = request_raw(&router, Method::PUT, &format!("/api/exports/ghost?intent=attach&inc={inc}&holder=1:1&class=instance"), Some(&body)).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let err = body_json(resp).await["error"].as_str().unwrap().to_string();
        assert!(err.starts_with(SOURCE_NOT_FOUND_PREFIX) && !err.contains("missing_pool"), "{err}");
    }

    /// A purge with `expect_ver` is conditional on the caller's read: another version is 409 `expect_mismatch:` and the head is untouched
    /// (`mut_purge_ignores_expect`).
    #[tokio::test]
    async fn a_purge_on_a_stale_read_is_409_and_leaves_the_head() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let info = body_json(request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await).await;
        let (pool, inc) = (info["pool"].as_str().unwrap().to_string(), info["inc"].as_str().unwrap().to_string());
        let resp = request_raw(&router, Method::DELETE, &format!("/api/exports/vol1?pool={pool}&inc={inc}&purge=true&expect_ver=99999&expect_inc={inc}"), None).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        assert!(body_json(resp).await["error"].as_str().unwrap().starts_with("expect_mismatch:"));
        assert!(router.head_incarnation("vol1", &pool).await.unwrap().is_some(), "the head stands");
    }

    /// A conditional purge of a clean head takes ONE GET of it and deletes on that read (`delete_clean_at`): `mut_expect_path_rereads` reads
    /// again (`delete_clean`), `mut_purge_ignores_expect` ignores the version. The same purge at the head's own `{ver, inc}` lands.
    #[tokio::test]
    async fn a_conditional_purge_reads_the_head_once_and_deletes_on_that_read() {
        let store = Arc::new(PutFailingStore::new());
        let temp = TempDir::new().unwrap();
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let info = body_json(request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await).await;
        let (pool, inc) = (info["pool"].as_str().unwrap().to_string(), info["inc"].as_str().unwrap().to_string());
        assert_eq!(request(&router, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK, "detached: not attached here");
        let heads = router.content_store_for_test(&pool).heads().unwrap();
        let ver = heads.read("vol1").await.unwrap().unwrap().head().ver;
        let wrong = request_raw(&router, Method::DELETE, &format!("/api/exports/vol1?pool={pool}&inc={inc}&purge=true&expect_ver={}&expect_inc={inc}", ver + 1), None).await;
        assert_eq!(wrong.status(), StatusCode::CONFLICT);
        assert!(heads.read("vol1").await.unwrap().is_some(), "a mismatch leaves the head");
        store.head_gets.store(0, std::sync::atomic::Ordering::SeqCst);
        let ok = request_raw(&router, Method::DELETE, &format!("/api/exports/vol1?pool={pool}&inc={inc}&purge=true&expect_ver={ver}&expect_inc={inc}"), None).await;
        assert_eq!(ok.status(), StatusCode::OK, "{:?}", body_json(ok).await);
        assert_eq!(store.head_gets.load(std::sync::atomic::Ordering::SeqCst), 1, "one GET of the head, then the delete on that read");
        assert!(heads.read("vol1").await.unwrap().is_none());
    }

    /// A purge that crashed after its claim leaves the head `Purging`; a conditional purge carrying the Purging head's `{ver, inc}` adopts that
    /// read as the claim and finishes it. Another version is 409 and the head stays.
    #[tokio::test]
    async fn a_conditional_purge_finishes_a_claimed_purge_that_crashed() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let info = body_json(request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await).await;
        let (pool, inc) = (info["pool"].as_str().unwrap().to_string(), info["inc"].as_str().unwrap().to_string());
        assert_eq!(request(&router, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);
        let heads = router.content_store_for_test(&pool).heads().unwrap();
        let live = heads.read("vol1").await.unwrap().unwrap();
        drop(heads.claim_at("vol1", live).await.unwrap()); // the purge's claim landed; the process died
        let claimed = heads.read("vol1").await.unwrap().unwrap();
        assert_eq!(claimed.head().life, crate::head::HeadLife::Purging);
        let ver = claimed.head().ver;
        let q = |v: u64| format!("/api/exports/vol1?pool={pool}&inc={inc}&purge=true&expect_ver={v}&expect_inc={inc}");
        assert_eq!(request_raw(&router, Method::DELETE, &q(ver + 1), None).await.status(), StatusCode::CONFLICT);
        assert!(heads.read("vol1").await.unwrap().is_some(), "another version: the head stays");
        let ok = request_raw(&router, Method::DELETE, &q(ver), None).await;
        assert_eq!(ok.status(), StatusCode::OK, "{:?}", body_json(ok).await);
        assert!(heads.read("vol1").await.unwrap().is_none(), "the claimed purge is finished");
    }

    /// A rollback names the mark its `cache_lost` refusal reported: one that lands late, after the volume was rolled back and another node
    /// attached (or after the refused writer came back and attached again), is 409 `mark_moved:` and that writer's mark and token stand. Red
    /// under `mut_rollback_ignores_name` and `mut_seize_keeps_mark_since`.
    #[tokio::test]
    async fn a_late_rollback_is_409_once_another_writer_attached() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let dirs: Vec<TempDir> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let mut nodes = Vec::new();
        for d in &dirs {
            nodes.push(create_test_router_with_store(d, Arc::clone(&s3)).await);
        }
        let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
        let body = |generation: u64| format!(r#"{{"size_gb": 0.01, "generation": {generation}, "lease_revision": 1}}"#);
        assert_eq!(request(a, Method::PUT, "/api/exports/vol1", Some(&body(1))).await.status(), StatusCode::CREATED);
        let inc = inc_hex(a.head_incarnation("vol1", "vol1").await.unwrap().unwrap());
        let attach = |node: u64| format!("/api/exports/vol1?intent=attach&pool=vol1&inc={inc}&holder={node}:1&class=instance");
        let heads = c.content_store_for_test("vol1").heads().unwrap();
        let head = || async { heads.read("vol1").await.unwrap().unwrap().head().clone() };
        let rollback = |mark: u128, since: u64| format!("/api/exports/vol1/rollback?pool=vol1&inc={inc}&mark={mark:032x}&since={since}");

        let refused = request_raw(b, Method::PUT, &attach(2), Some(&body(2))).await;
        assert_eq!(refused.status(), StatusCode::CONFLICT);
        let refused = body_json(refused).await;
        let lost = head().await;
        assert_eq!((refused["holder"].as_str(), refused["inc"].as_str()), (Some(holder_text(lost.holder).as_str()), Some(inc.as_str())), "{refused}");

        // The writer the refusal named attaches again (its cache was not lost after all): the name the operator holds is stale.
        let resp = request_raw(a, Method::PUT, &attach(1), Some(&body(3))).await;
        assert_eq!(resp.status(), StatusCode::OK, "{:?}", body_json(resp).await);
        let back = head().await;
        assert_eq!(back.mark, lost.mark, "the same cache attaches under the same id");
        let late = request_raw(c, Method::POST, &rollback(lost.mark, lost.mark_since), None).await;
        assert_eq!(late.status(), StatusCode::CONFLICT, "{:?}", body_json(late).await);
        assert!(body_json(late).await["error"].as_str().unwrap().starts_with("mark_moved:"));
        assert_eq!(head().await, back, "nothing was written");

        // The operator asks again, accepts, and another node attaches; the request arrives a second time.
        let accept = rollback(back.mark, back.mark_since);
        let first = request_raw(c, Method::POST, &accept, None).await;
        assert_eq!(first.status(), StatusCode::OK);
        let first = body_json(first).await;
        let again = request_raw(c, Method::POST, &accept, None).await;
        assert_eq!(again.status(), StatusCode::OK);
        assert_eq!(body_json(again).await, first, "a repeat answers as the first did");
        let resp = request_raw(b, Method::PUT, &attach(2), Some(&body(4))).await;
        assert!(resp.status().is_success());
        let attached = body_json(resp).await;
        assert_eq!(attached["rollbacks"].as_u64(), Some(1), "{attached}");
        let info = body_json(request_raw(b, Method::GET, &format!("/api/exports/vol1?pool=vol1&inc={inc}"), None).await).await;
        assert_eq!(info["rollbacks"].as_u64(), Some(1), "{info}");
        let theirs = head().await;
        assert_ne!(theirs.mark, 0);
        let late = request_raw(c, Method::POST, &accept, None).await;
        assert_eq!(late.status(), StatusCode::CONFLICT);
        assert_eq!(head().await, theirs, "the new writer's mark and token stand");

        assert_eq!(refused["mark"].as_str(), Some(format!("{:032x}", lost.mark).as_str()), "the refusal carries the name: {refused}");
        assert_eq!(refused["since"].as_u64(), Some(lost.mark_since), "{refused}");
        let unnamed = request_raw(c, Method::POST, &format!("/api/exports/vol1/rollback?pool=vol1&inc={inc}"), None).await;
        assert_eq!(unnamed.status(), StatusCode::BAD_REQUEST, "a rollback that names no mark is refused");
    }

    /// A fork of a snapshot whose object is gone while its index entry stands (a snapshot delete's leftover) is a typed 404, not a 500 a
    /// caller retries for ever.
    #[tokio::test]
    async fn a_fork_of_a_snapshot_that_is_gone_is_404() {
        use futures::TryStreamExt;
        let temp = TempDir::new().unwrap();
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let router = create_test_router_with_store(&temp, Arc::clone(&s3)).await;
        assert_eq!(request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await.status(), StatusCode::CREATED);
        let snap = router.snapshot_export("base", None).await.unwrap();
        let inc = router.export_inc("base").unwrap();
        let all: Vec<_> = s3.list(None).map_ok(|m| m.location).try_collect().await.unwrap();
        let key = crate::block::manifest::snapshot_s3_key("base", inc, snap.sequence);
        let object = all.iter().find(|p| p.as_ref().ends_with(&key)).unwrap_or_else(|| panic!("{key} in {all:?}")).clone();
        s3.delete(&object).await.unwrap();
        let body = format!(r#"{{"size_gb": 0.01, "from": "snapshot:base@{}@{}"}}"#, inc_hex(inc), snap.sequence);
        let resp = request(&router, Method::PUT, "/api/exports/child", Some(&body)).await;
        let status = resp.status();
        let said = body_json(resp).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{said}");
        assert!(said["error"].as_str().unwrap().starts_with(SOURCE_NOT_FOUND_PREFIX), "{said}");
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
            body["error"].as_str().unwrap().starts_with(SOURCE_NOT_FOUND_PREFIX),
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
        request_raw(&router, Method::PUT, "/api/exports/vol1?intent=create&holder=1:1&class=instance", Some(r#"{"size_gb": 0.01}"#)).await;
        let resp = request_raw(&router, Method::GET, "/api/resolve/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    /// `GET /api/heads?pool=&node=` lists exactly the heads that node holds, with their holder and class; a missing pool or node is 400.
    #[tokio::test]
    async fn the_heads_route_lists_the_heads_a_node_holds() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let a = body_json(request_raw(&router, Method::PUT, "/api/exports/va?intent=create&pool=shared&holder=1:7&class=instance", Some(r#"{"size_gb": 0.01}"#)).await).await;
        let b = body_json(request_raw(&router, Method::PUT, "/api/exports/vb?intent=create&pool=shared&holder=2:9&class=node_scoped", Some(r#"{"size_gb": 0.01}"#)).await).await;
        let pool = a["pool"].as_str().unwrap().to_string();
        assert_eq!(b["pool"].as_str().unwrap(), pool, "the two volumes share the default pool");
        let got = body_json(request_raw(&router, Method::GET, &format!("/api/heads?pool={pool}&node=1"), None).await).await;
        let rows = got["heads"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "{got}");
        assert_eq!((rows[0]["name"].as_str(), rows[0]["holder"].as_str(), rows[0]["class"].as_str()), (Some("va"), Some("1:7"), Some("instance")));
        assert_eq!(rows[0]["written"], false);
        assert_eq!(rows[0]["inc"], a["inc"], "a row carries the head's incarnation: what a conditional purge presents");
        let got = body_json(request_raw(&router, Method::GET, &format!("/api/heads?pool={pool}&node=2"), None).await).await;
        assert_eq!(got["heads"][0]["class"], "node_scoped");
        assert_eq!(request_raw(&router, Method::GET, "/api/heads?node=1", None).await.status(), StatusCode::BAD_REQUEST);
        assert_eq!(request_raw(&router, Method::GET, &format!("/api/heads?pool={pool}"), None).await.status(), StatusCode::BAD_REQUEST);
    }

    /// `written` covers data that was published and never cut: a consumer deletes heads that read `false`. A clone publishes nothing of its own, and a
    /// detach publishes what a guest wrote, so `false` after a detach means no guest wrote.
    #[tokio::test]
    async fn the_heads_route_says_written_for_published_data() {
        async fn head(router: &Arc<ExportRouter>, pool: &str, name: &str) -> (bool, u64, bool) {
            let got = body_json(request_raw(router, Method::GET, &format!("/api/heads?pool={pool}&node=1"), None).await).await;
            let row = got["heads"].as_array().unwrap().iter().find(|r| r["name"] == name).unwrap_or_else(|| panic!("{name} is not in {got}")).clone();
            let read = router.content_store_for_test(pool).heads().unwrap().read(name).await.unwrap().unwrap();
            (row["written"].as_bool().unwrap(), read.head().published, read.head().mark != 0)
        }
        async fn detach(router: &Arc<ExportRouter>, name: &str) {
            let resp = request(router, Method::DELETE, &format!("/api/exports/{name}"), None).await;
            assert_eq!(resp.status(), StatusCode::OK);
            assert!(body_json(resp).await.get("dropped_blocks").is_none_or(serde_json::Value::is_null));
        }
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let source = request(&router, Method::PUT, "/api/exports/source?intent=create&pool=shared&holder=1:7&class=instance", Some(r#"{"size_gb": 0.01}"#)).await;
        let pool = body_json(source).await["pool"].as_str().unwrap().to_string();
        let guest = router.get_handler("source").await.unwrap();
        guest.write(0, &[0x11; 4096], false).await.unwrap();
        assert_eq!(head(&router, &pool, "source").await, (false, 0, true), "acknowledged, not published: only the mark says so");
        router.drain_export("source").await.unwrap();
        let (written, published, _) = head(&router, &pool, "source").await;
        assert!(published > 0);
        assert!(written, "published and never cut");

        let cut = body_json(request(&router, Method::POST, "/api/exports/source/snapshot", None).await).await;
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{}"}}"#, cut["snapshot_id"].as_str().unwrap());
        for kid in ["idle", "used"] {
            let made = request(&router, Method::PUT, &format!("/api/exports/{kid}?intent=create&pool={pool}&holder=1:7&class=instance"), Some(&from)).await;
            assert_eq!(made.status(), StatusCode::CREATED);
            router.settle_boot_prefetch(kid).await;
            assert_eq!(head(&router, &pool, kid).await, (false, 0, true), "{kid}: a clone publishes nothing of its own");
        }
        router.get_handler("used").await.unwrap().write(0, &[0x22; 4096], false).await.unwrap();
        detach(&router, "idle").await;
        detach(&router, "used").await;
        assert_eq!(head(&router, &pool, "idle").await, (false, 0, false), "no guest wrote");
        let (written, published, mark) = head(&router, &pool, "used").await;
        assert!(written && published > 0 && !mark, "the detach published the guest's write");
    }

    /// The wire shape of `GET /api/heads`, pinned by a literal the instd side parses too (beyond `compute/instd/tests/fixtures/glidefs_heads_response.json`,
    /// byte for byte the same): a change to a field is red here and there.
    #[test]
    fn the_heads_response_wire_shape_is_pinned() {
        const FIXTURE: &str = r#"{"heads":[{"name":"vm-1","inc":"000000000000000000000000000000ab","ver":7,"life":"live","holder":"1:7","class":"instance","written":true,"rollbacks":0}]}"#;
        let parsed: HeadsResponse = serde_json::from_str(FIXTURE).unwrap();
        assert_eq!(serde_json::to_string(&parsed).unwrap(), FIXTURE);
    }

    /// Wraps `InMemory` and fails `put_opts` when armed. Used to simulate
    /// the S3 outage that makes `save_export` return `Err` mid-PUT.
    struct PutFailingStore {
        inner: object_store::memory::InMemory,
        fail_puts: std::sync::atomic::AtomicBool,
        /// While set, every GET fails: a disk or store read error that passes.
        fail_gets: std::sync::atomic::AtomicBool,
        /// The next this-many If-Match PUTs of the volume `vol1`'s head (`Creating -> Live`) fail without landing.
        fail_live_puts: std::sync::atomic::AtomicU32,
        /// While set, the `Creating -> Live` PUT of `vol1`'s head never answers (it signals `live_stalled` first): the create's join is cut off there.
        stall_live: std::sync::atomic::AtomicBool,
        live_stalled: tokio::sync::Notify,
        /// The next this-many DELETEs of the volume `vol1`'s head fail.
        fail_manifest_deletes: std::sync::atomic::AtomicU32,
        /// GETs of any volume head (`.../h/{4 hex}/{name}`) served: a conditional purge reads the head once.
        head_gets: std::sync::atomic::AtomicU32,
        /// The next this-many create-only PUTs of `vol1`'s head LAND and answer an error (the reply is lost).
        lose_create_reply: std::sync::atomic::AtomicU32,
        /// The next this-many create-only PUTs of `vol1`'s head fail without landing, and the read that would settle each fails too.
        fail_create_puts: std::sync::atomic::AtomicU32,
        fail_head_get: std::sync::atomic::AtomicBool,
        /// While set, no PUT answers (each signals `put_stalled` first).
        stall_puts: std::sync::atomic::AtomicBool,
        put_stalled: tokio::sync::Notify,
    }

    impl PutFailingStore {
        fn new() -> Self {
            Self {
                inner: object_store::memory::InMemory::new(),
                fail_puts: std::sync::atomic::AtomicBool::new(false),
                fail_gets: std::sync::atomic::AtomicBool::new(false),
                fail_live_puts: std::sync::atomic::AtomicU32::new(0),
                stall_live: std::sync::atomic::AtomicBool::new(false),
                live_stalled: tokio::sync::Notify::new(),
                fail_manifest_deletes: std::sync::atomic::AtomicU32::new(0),
                head_gets: std::sync::atomic::AtomicU32::new(0),
                lose_create_reply: std::sync::atomic::AtomicU32::new(0),
                fail_create_puts: std::sync::atomic::AtomicU32::new(0),
                fail_head_get: std::sync::atomic::AtomicBool::new(false),
                stall_puts: std::sync::atomic::AtomicBool::new(false),
                put_stalled: tokio::sync::Notify::new(),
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
            if self.stall_puts.load(std::sync::atomic::Ordering::SeqCst) {
                self.put_stalled.notify_one();
                std::future::pending::<()>().await;
            }
            if self.fail_puts.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "PutFailingStore",
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "simulated S3 PUT outage",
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
                    .fetch_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            {
                return Err(object_store::Error::Generic {
                    store: "PutFailingStore",
                    source: Box::new(std::io::Error::other("503 SlowDown: the head was not made live")),
                });
            }
            if location.as_ref().ends_with(&crate::head::key_of("vol1")) && matches!(opts.mode, object_store::PutMode::Create) {
                let take = |n: &std::sync::atomic::AtomicU32| n.fetch_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |n| n.checked_sub(1)).is_ok();
                let lost = |what: &'static str| object_store::Error::Generic { store: "PutFailingStore", source: Box::new(std::io::Error::other(what)) };
                if take(&self.fail_create_puts) {
                    self.fail_head_get.store(true, std::sync::atomic::Ordering::SeqCst);
                    return Err(lost("503: the create-only PUT did not land"));
                }
                if take(&self.lose_create_reply) {
                    self.inner.put_opts(location, payload, opts).await?;
                    return Err(lost("the create-only PUT landed and its reply was lost"));
                }
            }
            self.inner.put_opts(location, payload, opts).await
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
            if self.fail_gets.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::Generic { store: "PutFailingStore", source: Box::new(std::io::Error::from_raw_os_error(5)) });
            }
            if !options.head && location.as_ref().contains("/h/") {
                self.head_gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            if location.as_ref().ends_with(&crate::head::key_of("vol1")) && self.fail_head_get.swap(false, std::sync::atomic::Ordering::SeqCst) {
                return Err(object_store::Error::Generic { store: "PutFailingStore", source: Box::new(std::io::Error::other("503: the head was not read")) });
            }
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            if location.as_ref().ends_with(&format!("/{}", crate::head::key_of("vol1")))
                && self
                    .fail_manifest_deletes
                    .fetch_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |n| n.checked_sub(1))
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

    async fn keys(store: &PutFailingStore) -> Vec<String> {
        use futures::TryStreamExt;
        let all: Vec<object_store::ObjectMeta> = object_store::ObjectStore::list(store, None).try_collect().await.unwrap();
        all.iter().map(|m| m.location.to_string()).collect()
    }

    /// The purge of a failed create fails (a DELETE error): the failure is counted and returned, and the manifest stays for the purge of the
    /// name (`purge_absent_export`: a name with no definition), which deletes it. A failed unwind is never a quiet leak.
    #[tokio::test]
    async fn a_failed_unwind_purge_is_counted_and_left_to_the_purge_of_the_name() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;

        let a = attempt_through_seize(&router).await;
        store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst); // an outage: past the delete's bounded retry
        router.unwind_failed_create(&router.hold_attach("vol1").unwrap(), "nbd", Some(&a)).await.expect_err("the delete outage fails the unwind");
        let left = keys(&store).await;
        assert!(left.iter().any(|k| k.ends_with(&format!("/{}", crate::head::key_of("vol1")))), "the failed purge left the manifest: {left:?}");
        assert!(router.unsaved_unwind_failures() >= 1, "the failure is counted");
        store.fail_manifest_deletes.store(0, std::sync::atomic::Ordering::SeqCst); // the outage ends

        // The create's token: a head the unwind could not delete is unclaimed (an uncut head takes no claim) and holds the creator's token, so a
        // tokenless purge is fenced as it is for any held volume; the owed sweep and instd purge with the token.
        let resp = request(&router, Method::DELETE, "/api/exports/vol1?purge=true&generation=1&lease_revision=1", None).await;
        let status = resp.status();
        let body = http_body_util::BodyExt::collect(resp.into_body()).await.map(|b| b.to_bytes()).unwrap_or_default();
        assert!(status.is_success(), "{status} {}", String::from_utf8_lossy(&body));
        assert!(keys(&store).await.is_empty(), "the purge left objects: {:?}", keys(&store).await);
    }

    /// The unwind of a failed create cannot delete its manifest (the store 503s past its retries): the cleanup is owed, counted, and journaled,
    /// and a later pass finishes it, also in a process that started after the failure (a restart over the same cache dir). Red under
    /// `mut_owed_forgets_failed` (the failed cleanup leaves the books and the manifest stays for ever).
    #[tokio::test]
    async fn a_failed_unwind_is_owed_and_a_later_pass_finishes_it() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;

        let a = attempt_through_seize(&router).await;
        store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst); // an outage: past the delete's bounded retry
        router.unwind_failed_create(&router.hold_attach("vol1").unwrap(), "nbd", Some(&a)).await.expect_err("the delete outage fails the unwind");
        assert!(keys(&store).await.iter().any(|k| k.ends_with(&format!("/{}", crate::head::key_of("vol1")))), "the failed purge left the manifest");
        assert_eq!(router.owed_cleanups(), 1, "the failed cleanup is owed, not left to a purge nobody may send");

        // A restart over the same cache dir resumes it, and its pass deletes the manifest.
        store.fail_manifest_deletes.store(0, std::sync::atomic::Ordering::SeqCst); // the outage ends
        drop(router);
        let restarted = create_test_router_with_store(&temp, store.clone()).await;
        assert_eq!(restarted.owed_cleanups(), 1, "the journal survives the restart");
        restarted.settle_owed().await;
        assert!(keys(&store).await.is_empty(), "the pass left objects: {:?}", keys(&store).await);
        assert_eq!(restarted.owed_cleanups(), 0, "a finished cleanup leaves the books");
        assert_eq!(restarted.owed_journal_failures(), 0);
        let again = create_test_router_with_store(&temp, store.clone()).await;
        assert_eq!(again.owed_cleanups(), 0, "and its journal entry");
    }

    /// A purge whose head DELETE fails answers an error and leaves the head; for a name nothing serves, if the caller never retries,
    /// the owed purge is finished by a later pass with the token it was admitted with.
    #[tokio::test]
    async fn a_failed_purge_is_owed_and_a_later_pass_finishes_it() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);

        store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst); // an outage: past the delete's bounded retry
        // Served here, the head's refusal leaves it served and owes nothing: the caller repeats the purge.
        let resp = request(&router, Method::DELETE, "/api/exports/vol1?purge=true&generation=1&lease_revision=1", None).await;
        assert!(!resp.status().is_success(), "the purge could not finish: {}", resp.status());
        assert!(router.get_handler("vol1").await.is_some());
        assert_eq!(router.owed_cleanups(), 0);
        let resp = request(&router, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);

        store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst);
        let resp = request(&router, Method::DELETE, "/api/exports/vol1?purge=true&generation=1&lease_revision=1", None).await;
        assert!(!resp.status().is_success(), "the purge could not finish: {}", resp.status());
        assert_eq!(router.owed_cleanups(), 1);
        assert!(!keys(&store).await.is_empty());

        // The first replay fails too (the store still 503s): the entry stays, is counted, and waits before the next attempt.
        store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst); // an outage: past the delete's bounded retry
        router.settle_owed().await;
        assert_eq!((router.owed_cleanups(), router.owed_attempts_total()), (1, 1));
        router.settle_owed().await;
        assert_eq!(router.owed_attempts_total(), 1, "an entry still inside its wait was attempted again");
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        store.fail_manifest_deletes.store(0, std::sync::atomic::Ordering::SeqCst); // the outage ends

        router.settle_owed().await;
        assert!(keys(&store).await.is_empty(), "the pass left objects: {:?}", keys(&store).await);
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
    async fn attempt_through_seize(router: &Arc<ExportRouter>) -> crate::block::router::UnsavedAttempt {
        let a = router.begin_unsaved("vol1", "vol1", 1, 1);
        router.create_export_for(blank_config(), false, None, None, Some(&a), None).await.unwrap();
        router.stamp_writer("vol1", &a);
        assert_eq!(router.enforce_attach_fence("vol1", 1, 1, None).await.unwrap(), crate::block::fence::Fence::Grant);
        a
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

        let _ = router.unwind_failed_create(&router.hold_attach("vol1").unwrap(), "nbd", Some(&a)).await;
        let left = keys(&store).await;
        assert!(left.iter().any(|k| k.ends_with(&format!("/{}", crate::head::key_of("vol1")))), "B's live manifest was purged: {left:?}");
    }

    /// The unwind of an attempt whose head is already absent (it ran before, or the attempt wrote nothing) is idempotent and loud on a real
    /// fault only: it returns `Ok`, deletes nothing, and counts no failure (`decide_unsaved`: the claim finds no manifest carrying the nonce, so
    /// `Fenced`, `Know::No`, `unwind_purge` = `Keep`). A second unwind after a first that deleted the head is the same.
    #[tokio::test]
    async fn an_unwind_of_an_already_absent_head_is_ok_and_counts_no_failure() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        // An attempt that never wrote a head.
        let never = router.begin_unsaved("vol1", "vol1", 1, 1);
        router.unwind_failed_create(&router.hold_attach("vol1").unwrap(), "nbd", Some(&never)).await.expect("no head: nothing to delete, not an error");
        // An attempt whose head the first unwind deletes; the second finds it absent.
        let a = attempt_through_seize(&router).await;
        router.unwind_failed_create(&router.hold_attach("vol1").unwrap(), "nbd", Some(&a)).await.expect("the first unwind deletes the head");
        let head = format!("/{}", crate::head::key_of("vol1"));
        assert!(!keys(&store).await.iter().any(|k| k.ends_with(&head)), "the head is gone");
        router.unwind_failed_create(&router.hold_attach("vol1").unwrap(), "nbd", Some(&a)).await.expect("the second unwind finds it absent and is Ok");
        assert_eq!(router.unsaved_unwind_failures(), 0, "an absent head is no failure to count");
    }

    /// The mapping a full ublk server takes to the wire: 507 `ublk_capacity`, and any other
    /// registration failure a 500. Neither is ever a 201.
    #[cfg(target_os = "linux")]
    #[test]
    fn device_registration_failures_are_never_a_created() {
        let full = RouterError::DeviceCapacity { name: "v".into(), held: 4, need: 1, capacity: 4 };
        assert_eq!(device_error_response("v", &full).status(), StatusCode::INSUFFICIENT_STORAGE);
        let other = RouterError::Io(std::io::Error::other("boom"));
        assert_eq!(device_error_response("v", &other).status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    /// A full ublk server fails the PUT with 507 and leaves nothing behind: no deviceless export,
    /// stats at the cap, and a delete frees a slot. Needs root and /dev/ublk-control; fails (never
    /// skips) without them. Run: `sudo -E cargo test -p glidefs --lib ublk_capacity -- --ignored`.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs root and /dev/ublk-control"]
    async fn ublk_capacity_is_a_507_not_a_deviceless_201() {
        assert!(
            ExportRouter::device_available("ublk") && std::fs::File::open("/dev/ublk-control").is_ok(),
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
            request(&router, Method::DELETE, &format!("/api/exports/cap-{i}"), None).await;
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
            ExportRouter::device_available("ublk") && std::fs::File::open("/dev/ublk-control").is_ok(),
            "needs root and /dev/ublk-control"
        );
        let temp = TempDir::new().unwrap();
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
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
            request(&router, Method::DELETE, &format!("/api/exports/q-{i}"), None).await;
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
                let body = format!(r#"{{"size_gb": 0.01, "transport": "ublk", "ublk_queues": {queues}}}"#);
                request(&router, Method::PUT, &format!("/api/exports/q-{i}"), Some(&body)).await
            }
        };
        for i in 0..3 {
            let r = put(i, 4).await;
            let status = r.status();
            assert_eq!(status, StatusCode::CREATED, "4-queue device {i}: {}", body_json(r).await);
        }
        let stats = body_json(request(&router, Method::GET, "/api/stats", None).await).await;
        assert_eq!(stats["ublk_queues"], 12, "three 4-queue devices hold 12 slots, not 3");
        // Past the per-device cap is the caller's mistake, not a full pool.
        let r = put(3, 5).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        // Four 1-queue devices fit in the 4 free slots.
        for i in 3..7 {
            let r = put(i, 1).await;
            let status = r.status();
            assert_eq!(status, StatusCode::CREATED, "1-queue device {i}: {}", body_json(r).await);
        }
        let r = put(7, 1).await;
        assert_eq!(r.status(), StatusCode::INSUFFICIENT_STORAGE, "16 of 16 slots held");
        let r = put(7, 4).await;
        assert_eq!(r.status(), StatusCode::INSUFFICIENT_STORAGE, "a 4-queue device does not fit either, and leaves nothing behind");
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
                assert!(dev.starts_with("/dev/ublkb"), "export {i} created without a device: {body}");
                created += 1;
            } else {
                assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "export {i} past the cap: {body}");
                assert!(body["error"].as_str().unwrap().starts_with("ublk_capacity"), "{body}");
            }
        }
        assert_eq!(created, CAP);

        let listed = body_json(request(&router, Method::GET, "/api/exports", None).await).await;
        assert_eq!(listed["exports"].as_array().unwrap().len(), CAP, "refused exports must not stay registered");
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
        assert!(body["device"].as_str().unwrap_or_default().starts_with("/dev/ublkb"), "{body}");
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

        for url in ["/api/exports/vol1?purge=true", "/api/exports/vol1?purge=true&generation=5&lease_revision=1", "/api/exports/vol1?purge=true&generation=4&lease_revision=9"] {
            let resp = request(&router, Method::DELETE, url, None).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT, "{url}");
        }
        for url in ["/api/exports/vol1/promote", "/api/exports/vol1/promote?generation=5&lease_revision=1"] {
            let resp = request(&router, Method::POST, url, None).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT, "{url}");
        }
        let resp = request(&router, Method::GET, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK, "the refused purge deleted nothing");

        let resp = request(&router, Method::POST, "/api/exports/vol1/promote?generation=5&lease_revision=2", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = request(&router, Method::DELETE, "/api/exports/vol1?purge=true&generation=5&lease_revision=2", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// A data volume's life as instd drives it, on two nodes sharing one store: created with `kind: data_volume`, tagged under its own
    /// name and parked on node A; re-attached on A without a kind (the marker is sticky) and parked again; purged from node B, which never
    /// held it. The kind is in the definition and `GET /api/resolve` answers it; the purge deletes the volume's head (its definition) and
    /// leaves another volume's. It reads no image-index entry: a tag writes none.
    #[tokio::test]
    async fn a_purge_of_a_parked_volume_deletes_its_head() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        async fn kind_of(router: &Arc<ExportRouter>, name: &str) -> Option<ExportKind> {
            let resp = request(router, Method::GET, &format!("/api/exports/{name}"), None).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let r: ExportInfoResponse = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
            r.kind
        }
        for name in ["vol1", "vol2"] {
            let resp = request(&node_a, Method::PUT, &format!("/api/exports/{name}"), Some(r#"{"size_gb": 0.01, "kind": "data_volume"}"#)).await;
            assert_eq!(resp.status(), StatusCode::CREATED);
            let resp = request(&node_a, Method::POST, &format!("/api/exports/{name}/tag"), Some(&format!(r#"{{"tag": "{name}"}}"#))).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let resp = request(&node_a, Method::DELETE, &format!("/api/exports/{name}"), None).await;
            assert_eq!(resp.status(), StatusCode::OK);
        }
        assert_eq!(kind_of(&node_b, "vol1").await, Some(ExportKind::DataVolume), "the definition records the kind");

        // A re-attach that declares no kind keeps the stored one.
        let q = attach_q(&node_a, "vol1", "vol1").await;
        let resp = request(&node_a, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.01}"#)).await;
        assert!(resp.status().is_success(), "{}", resp.status());
        // So does a resize, which rewrites the definition.
        let resp = request(&node_a, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.02}"#)).await;
        assert!(resp.status().is_success(), "{}", resp.status());
        let resp = request(&node_a, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(kind_of(&node_b, "vol1").await, Some(ExportKind::DataVolume), "a re-attach and a resize keep the kind");

        let resp = request(&node_b, Method::DELETE, "/api/exports/vol1?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = request(&node_b, Method::GET, "/api/images/vol1", None).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "a tag writes no image-index entry, and the purge looks for none");
        assert!(node_b.read_definition("vol1", "vol1").await.unwrap().is_none(), "the definition (the head) is gone");
        assert!(node_b.read_definition("vol2", "vol2").await.unwrap().is_some(), "another volume's head stays");
        assert_eq!(kind_of(&node_b, "vol2").await, Some(ExportKind::DataVolume));

        // A purge again is idempotent.
        let resp = request(&node_b, Method::DELETE, "/api/exports/vol1?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// A holder that was fenced out cannot name a manifest: node B takes the volume at a newer generation, then node A's tag (its own name, which is
    /// the live manifest, and another name, which nobody CASes) is `409`, counted, and writes nothing; the holder's own tag still lands. Red under
    /// `mut_tag_unconditional`.
    #[tokio::test]
    async fn a_fenced_holders_tag_is_refused_409_and_writes_nothing() {
        use futures::TryStreamExt;
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let put = |g: u32| format!(r#"{{"size_gb": 0.01, "generation": {g}}}"#);
        assert_eq!(request(&node_a, Method::PUT, "/api/exports/vol1", Some(&put(5))).await.status(), StatusCode::CREATED);
        // Another node takes a volume whose holder never drained: the operator accepts that holder's loss first (bug 22: a fresh cache over an undrained head is refused `CacheLost`).
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
        assert_eq!(request(&node_b, Method::PUT, "/api/exports/vol1", Some(&put(6))).await.status(), StatusCode::CREATED);
        let before: Vec<String> = shared.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
        let refused = crate::head::tag_fenced_total();
        for tag in ["vol1", "rel"] {
            let resp = request(&node_a, Method::POST, "/api/exports/vol1/tag", Some(&format!(r#"{{"tag": "{tag}"}}"#))).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT, "a fenced holder's tag `{tag}` is refused");
        }
        assert_eq!(crate::head::tag_fenced_total(), refused + 2, "each refusal is counted");
        let after: Vec<String> = shared.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
        assert_eq!(before, after, "a refused tag writes nothing");
        let resp = request(&node_b, Method::POST, "/api/exports/vol1/tag", Some(r#"{"tag": "vol1"}"#)).await;
        assert_eq!(resp.status(), StatusCode::OK, "the holder's own tag lands");
    }

    /// A create or an attach that arrives late, after the volume was attached at a newer token and released, is refused on the head it reads
    /// and leaves that head as it is. The directory holds the newer token, so an open under it was granted and marked the head as written here:
    /// until the refusal undid that, a valid attach elsewhere was told `cache_lost` (`mut_open_before_the_fence`).
    #[tokio::test]
    async fn a_late_create_or_attach_leaves_the_head_alone() {
        let temp = TempDir::new().unwrap();
        let node = create_test_router(&temp).await;
        let late = r#"{"size_gb": 0.01, "generation": 3, "lease_revision": 2}"#;
        let newer = r#"{"size_gb": 0.01, "generation": 3, "lease_revision": 3}"#;
        assert_eq!(request(&node, Method::PUT, "/api/exports/vol1", Some(late)).await.status(), StatusCode::CREATED);
        let attach = format!("/api/exports/vol1?{}", attach_q(&node, "vol1", "vol1").await);
        assert_eq!(request(&node, Method::PUT, &attach, Some(newer)).await.status(), StatusCode::OK);
        assert!(request(&node, Method::DELETE, "/api/exports/vol1", None).await.status().is_success());
        let head = || async { node.content_store_for_test("vol1").heads().unwrap().read("vol1").await.unwrap().unwrap() };
        let before = head().await;
        for uri in ["/api/exports/vol1", &attach] {
            let resp = request(&node, Method::PUT, uri, Some(late)).await;
            assert_eq!(resp.status(), StatusCode::CONFLICT);
            let why = body_json(resp).await["error"].as_str().unwrap().to_string();
            assert!(why.contains("(fenced)"), "{why}");
            assert_eq!(head().await.etag, before.etag, "a refused request wrote the head");
        }
        assert_eq!(request(&node, Method::PUT, &attach, Some(newer)).await.status(), StatusCode::CREATED, "the current token attaches");
    }

    /// A purge carrying the overriding token `(u64::MAX, u64::MAX)` (instd's `datavolume:` delete) claims a volume a zombie still holds on
    /// another node at a fenced token: the purge goes through, and afterwards the zombie's drain (its manifest sync) and its release are
    /// refused or write nothing, so no key of the volume is re-created in the store (`manifest_publish::on_conflict`: a purged object is `Gone`).
    #[tokio::test]
    async fn a_maximal_purge_fences_a_zombie_holder_and_nothing_recreates_the_volume() {
        use futures::TryStreamExt;
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let zombie = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let purger = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let resp = request(&zombie, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01, "generation": 5, "lease_revision": 3, "kind": "data_volume"}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&zombie, Method::POST, "/api/exports/vol1/tag", Some(r#"{"tag": "vol1"}"#)).await;
        assert_eq!(resp.status(), StatusCode::OK);

        // A token-0 purge is refused by the holder's token; the maximal one is admitted.
        let resp = request(&purger, Method::DELETE, "/api/exports/vol1?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let max = format!("/api/exports/vol1?purge=true&generation={}&lease_revision={}", u64::MAX, u64::MAX);
        let resp = request(&purger, Method::DELETE, &max, None).await;
        assert_eq!(resp.status(), StatusCode::OK);

        // The zombie writes and drains: the manifest it read is gone, so its sync is refused and nothing is published.
        let handler = zombie.get_handler("vol1").await.unwrap();
        let _ = handler.write(0, &[0xAB; 4096], false).await;
        drop(handler); // a reference held past the teardown makes any removal owed
        let resp = request(&zombie, Method::POST, "/api/exports/vol1/drain", None).await;
        assert!(!resp.status().is_success(), "a fenced zombie's drain must be refused, got {}", resp.status());
        // A retaining release answers promptly (a purged manifest ends the drain as a superseded holder's does) and, with a write it could
        // not commit, reports no detach: it writes nothing.
        let resp = tokio::time::timeout(std::time::Duration::from_secs(30), request(&zombie, Method::DELETE, "/api/exports/vol1", None))
            .await
            .expect("a purged volume's release must end promptly, not retry the drain");
        assert!(!resp.status().is_success(), "a detach owing an uncommittable write is not reported, got {}", resp.status());
        // What instd does for a volume whose lineage is gone: purge this node's copy. No definition is left, so nothing is claimed.
        let resp = request(&zombie, Method::DELETE, "/api/exports/vol1?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(zombie.get_export_info("vol1").await.is_none(), "export dropped");
        assert!(!temp_a.path().join("vol1.cache").exists(), "the zombie's local cache file is gone");

        let keys: Vec<String> = shared.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
        // A pack the zombie uploaded before its publish was refused is garbage by the slot rule (no root names it, its incarnation has no head):
        // a purge deletes no pack (D13) and the `p/` collector reclaims it. Every other key family of the volume stays gone.
        let named: Vec<&String> = keys.iter().filter(|k| !k.contains("/chunks/") && !k.contains("/p/") && !k.ends_with(".purged") && k.contains("vol1")).collect();
        assert!(named.is_empty(), "no key of the purged volume is re-created: {named:?}");
        assert!(purger.read_definition("vol1", "vol1").await.unwrap().is_none());
    }

    /// An export created without a kind records none, and its resolve answer carries none: instd's `datavolume:` delete refuses it.
    #[tokio::test]
    async fn an_export_created_without_a_kind_records_none() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let resp = request(&router, Method::PUT, "/api/exports/vm1", Some(r#"{"size_gb": 0.01}"#)).await;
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

    /// Every refusal a promote's copy verdict can give, and the status it is answered with.
    #[test]
    fn a_refused_promote_source_is_answered_by_its_cause() {
        use glidefs_kernels::copy_verdict::Why;
        for why in [Why::SourceGone, Why::SourceChanged, Why::SourceTombed, Why::HeadOfAnotherInc, Why::HeadPurging, Why::IncTombed, Why::HeadAbsent, Why::CutHeadGone, Why::CutHeadMoved] {
            let want = match why {
                Why::SourceGone | Why::SourceTombed | Why::HeadAbsent | Why::CutHeadGone => 404,
                Why::HeadOfAnotherInc => 409,
                Why::HeadPurging | Why::IncTombed => 410,
                Why::SourceChanged | Why::CutHeadMoved => 503,
            };
            let got = refusal("v", crate::block::router::promote_refused(why, "v", 1, "base")).status().as_u16();
            assert_eq!(got, want, "{why:?}");
        }
    }

    /// A read that failed in passing (a damaged reply: the object is flipped and put back) is not "no such snapshot": 503 `retry_later`, and
    /// the repeat promotes.
    #[tokio::test]
    async fn a_promote_that_gave_up_is_answered_retryable() {
        use futures::TryStreamExt;
        let temp = TempDir::new().unwrap();
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let router = create_test_router_with_store(&temp, Arc::clone(&store)).await;
        request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        let resp = request(&router, Method::POST, "/api/exports/vol1/snapshot", None).await;
        let snap: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let body = format!(r#"{{"base_name": "b", "sequence": {}}}"#, snap["sequence"]);
        let all: Vec<object_store::ObjectMeta> = store.list(None).try_collect().await.unwrap();
        let key = all.into_iter().map(|m| m.location).find(|k| k.as_ref().contains("/s/")).expect("the snapshot's object");
        let good = store.get(&key).await.unwrap().bytes().await.unwrap();
        let mut bad = good.to_vec();
        bad[24] ^= 1;
        store.put(&key, bytes::Bytes::from(bad).into()).await.unwrap();
        let resp = request(&router, Method::POST, "/api/exports/vol1/promote-base", Some(&body)).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(resp.headers().contains_key("Retry-After"));
        store.put(&key, good.into()).await.unwrap();
        let resp = request(&router, Method::POST, "/api/exports/vol1/promote-base", Some(&body)).await;
        assert_eq!(resp.status(), StatusCode::OK);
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
        request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        let resp = request(&router, Method::POST, "/api/exports/vol1/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let seq = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["sequence"].as_u64().unwrap();

        let size = |resp: Response<BoxBody>| async move {
            assert_eq!(resp.status(), StatusCode::OK);
            let b = resp.into_body().collect().await.unwrap().to_bytes();
            serde_json::from_slice::<serde_json::Value>(&b).unwrap()
        };
        let uri = format!("/api/exports/vol1/snapshots/{seq}");
        let live = size(request(&router, Method::GET, &uri, None).await).await;
        assert_eq!(live["stored_bytes"], 0, "a blank volume stores nothing: {live}");

        let gone = request(&router, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(gone.status(), StatusCode::OK);
        let after = size(request(&router, Method::GET, &uri, None).await).await;
        assert_eq!(after["stored_bytes"], 0, "still answers with the export released");

        let missing = request(&router, Method::GET, "/api/exports/vol1/snapshots/9999", None).await;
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
        use futures::TryStreamExt;
        let temp = TempDir::new().unwrap();
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let router = create_test_router_on(&temp, store.clone()).await;
        router.create_export(blank_config(), false, None, None).await.unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let issued = now - 1000 * (glidefs_kernels::snapshot_owner::CLOSED_MARKER_KEEP_SECS as i64 + 1);
        let held = serde_json::json!({"owner": "cap-old", "issued_at_ms": issued}).to_string();

        // The sender already issued the request, but it has never reached this server.
        router.close_snapshot_owner("vol1", "cap-old").await.unwrap();
        let closed: Vec<_> = store.list(None)
            .try_filter(|m| std::future::ready(m.location.filename() == Some("closed")))
            .try_collect().await.unwrap();
        assert_eq!(closed.len(), 1);
        store.delete(&closed[0].location).await.unwrap(); // the marker has aged out
        let late = request(&router, Method::POST, "/api/exports/vol1/snapshot", Some(&held)).await;
        assert_eq!(late.status(), StatusCode::REQUEST_TIMEOUT, "an unread request started a cut after its owner was closed");
        let no_clock = request(&router, Method::POST, "/api/exports/vol1/snapshot", Some(r#"{"owner":"cap-old"}"#)).await;
        assert_eq!(no_clock.status(), StatusCode::BAD_REQUEST);
        let future = serde_json::json!({"owner":"cap-old","issued_at_ms":u64::MAX}).to_string();
        let invalid = request(&router, Method::POST, "/api/exports/vol1/snapshot", Some(&future)).await;
        assert_eq!(invalid.status(), StatusCode::REQUEST_TIMEOUT);

        // A transport error must not turn a tagged cut into an anonymous one.
        let info = router.get_export_info("vol1").await.unwrap();
        let uri = format!("/api/exports/vol1/snapshot?pool={}&inc={}", info.pool, inc_hex(info.inc));
        let broken = http_body_util::StreamBody::new(futures::stream::once(Box::pin(async {
            Err::<hyper::body::Frame<Bytes>, _>(std::io::Error::other("body interrupted"))
        })));
        let req = Request::builder().method(Method::POST).uri(uri).body(broken).unwrap();
        assert_eq!(handle_request(Arc::clone(&router), req).await.unwrap().status(), StatusCode::BAD_REQUEST);
        assert!(router.list_export_snapshots("vol1").await.unwrap().is_empty());
        assert!(router.list_export_snapshots_owned("vol1", Some("cap-old")).await.unwrap().is_empty());

        let mixed = serde_json::json!({"owner":"cap-1","tag":"other","issued_at_ms":now}).to_string();
        assert_eq!(request(&router, Method::POST, "/api/exports/vol1/snapshot", Some(&mixed)).await.status(), StatusCode::BAD_REQUEST);
        let valid = serde_json::json!({"owner":"cap-1", "issued_at_ms": now}).to_string();
        let body = Some(valid.as_str());
        let a = body_json(request(&router, Method::POST, "/api/exports/vol1/snapshot", body).await).await;
        let b = body_json(request(&router, Method::POST, "/api/exports/vol1/snapshot", body).await).await;
        assert_eq!(a["sequence"], b["sequence"], "the same owner's retry is one cut");

        let mine = body_json(request(&router, Method::GET, "/api/exports/vol1/snapshot-owners/cap-1", None).await).await;
        assert_eq!(mine, serde_json::json!([a["sequence"]]));
        let other = body_json(request(&router, Method::GET, "/api/exports/vol1/snapshot-owners/cap-2", None).await).await;
        assert_eq!(other, serde_json::json!([]));

        let bad = request(&router, Method::POST, "/api/exports/vol1/snapshot", Some(&serde_json::json!({"owner":"a/b","issued_at_ms":now}).to_string())).await;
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
        assert_eq!(body_json(request(&router, Method::GET, "/api/exports/fork1", None).await).await["pool"], "source");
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
        let id = body_json(resp).await["snapshot_id"].as_str().unwrap().to_string();

        // A child at generation 1 forks it: granted, and owned at its own token, not the source's.
        let body = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 1, "lease_revision": 1}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/child", Some(&body)).await;
        assert_eq!(resp.status(), StatusCode::CREATED, "a fork into a new name is not fenced by its source's stamp");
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
        assert_eq!(resp.status(), StatusCode::CONFLICT, "the source keeps its own fence");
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
        // Re-attach it by its own record at a lower generation: refused.
        let q = attach_q(&router, "vol1", "vol1").await;
        let resp = request(&router, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 3}"#)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "a re-attach keeps the stamp, so the lower token is fenced");
        // At the owning generation it is granted.
        let resp = request(&router, Method::PUT, &format!("/api/exports/vol1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 5}"#)).await;
        let st = resp.status();
        assert!(st.is_success(), "{st} {}", body_json(resp).await);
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
        assert_eq!(body_json(request(&router, Method::GET, "/api/exports/vm1", None).await).await["pool"], "golden");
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
        request(&r1, Method::PUT, "/api/exports/golden", Some(r#"{"size_gb": 0.1}"#)).await;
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

        let recorded = r1.read_definition("vm1", "golden").await.unwrap().expect("vm1's head holds its definition");

        // The head's definition names the request (0.01 GB), not the size the fork really has (0.1 GB): recovery opens the cache at the manifest's.
        let mut legacy = recorded.clone();
        legacy.size_gb = 0.01;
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
        assert!(resp.status().is_client_error(), "a tag is refused as a create source: {}", resp.status());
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
        rendezvous: std::sync::Mutex<Option<(&'static str, &'static str, Arc<tokio::sync::Barrier>)>>,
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
            self.get_bytes.store(0, std::sync::atomic::Ordering::Relaxed);
            self.seen.lock().unwrap().clear();
        }
        /// Count of `verb` requests whose key contains `needle`.
        fn count(&self, verb: &str, needle: &str) -> usize {
            self.seen.lock().unwrap().iter().filter(|(v, k)| *v == verb && k.contains(needle)).count()
        }
        /// Index in the request log of the first `verb` request whose key contains `needle`.
        fn position(&self, verb: &str, needle: &str) -> Option<usize> {
            self.seen.lock().unwrap().iter().position(|(v, k)| *v == verb && k.contains(needle))
        }
        /// Take the boot-prefetch's requests out of the log and count them: the prefetch is a background task of the create (the
        /// `.boot-set` sidecar GET; this base has no chunks, so no index GETs), awaited by `settle_boot_prefetch` before this is called, so
        /// it never lands in another op's window.
        fn take_boot_prefetch(&self) -> Reqs {
            let mut seen = self.seen.lock().unwrap();
            let n = seen.iter().filter(|(v, k)| *v == "GET" && k.ends_with(".boot-set")).count();
            seen.retain(|(v, k)| !(*v == "GET" && k.ends_with(".boot-set")));
            (n, 0, 0, 0, 0, 0)
        }
        fn total(&self, verb: &str) -> usize {
            self.seen.lock().unwrap().iter().filter(|(v, _)| *v == verb).count()
        }
        /// `verb key` lines, sorted, for a failure message and the before/after table.
        fn table(&self) -> String {
            let mut lines: Vec<String> = self.seen.lock().unwrap().iter().map(|(v, k)| format!("{v} {k}")).collect();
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
            let gate = self.rendezvous.lock().unwrap().as_ref().and_then(|(a, b, bar)| {
                let k = location.to_string();
                (!options.head && (k.contains(a) || k.contains(b))).then(|| Arc::clone(bar))
            });
            if let Some(bar) = gate {
                if tokio::time::timeout(std::time::Duration::from_secs(2), bar.wait()).await.is_err() {
                    return Err(object_store::Error::Generic { store: "CountingStore", source: "rendezvous: the other read was never started".into() });
                }
            }
            self.rtt().await;
            let head = options.head;
            let got = self.inner.get_opts(location, options).await;
            if let (Ok(r), false) = (&got, head) {
                self.get_bytes.fetch_add(r.range.end - r.range.start, std::sync::atomic::Ordering::Relaxed);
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
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.note("LIST", &prefix.cloned().unwrap_or_default());
            self.inner.list(prefix)
        }
        fn list_with_offset(
            &self,
            prefix: Option<&object_store::path::Path>,
            offset: &object_store::path::Path,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.note("LIST", &prefix.cloned().unwrap_or_default());
            self.inner.list_with_offset(prefix, offset)
        }
        async fn list_with_delimiter(&self, prefix: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> {
            self.note("LIST", &prefix.cloned().unwrap_or_default());
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy(&self, from: &object_store::path::Path, to: &object_store::path::Path) -> object_store::Result<()> {
            self.note("COPY", to);
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(&self, from: &object_store::path::Path, to: &object_store::path::Path) -> object_store::Result<()> {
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
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap_or_else(|| panic!("snapshot reply: {body}")).to_string();

        store.reset();
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}"}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/fork1", Some(&from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        eprintln!("== FORK requests ==\n{}", store.table());
        // No object of the definition's own exists (T4.1): the create reads no `export.json` and writes none; its definition rides in the head.
        assert_eq!(store.count("GET", "export.json"), 0, "{}", store.table());
        assert_eq!(store.count("HEAD", "export.json"), 0, "{}", store.table());
        assert_eq!(store.count("PUT", "export.json"), 0, "{}", store.table());
        assert_eq!(store.total("LIST"), 0, "a fork lists nothing:\n{}", store.table());
        // Pin: a fork PUT is 4 GETs (the source's index entry, the snapshot's manifest (uncached since DESIGN-v5.2 T5), and the source volume's
        // head before the child and again with the recheck; a fork of a snapshot has no boot-set, only a base does), 2 HEADs (the recheck of the snapshot's manifest and of its tomb, P7d CT 4.6, after the child head is created), 2 PUTs (the
        // child head `Creating`, the child head `Live`), 0 LISTs. T4.1 removed the name's `export.json` GET (404) and its create-only PUT: was (6, 1, 3, 0).
        assert_eq!((store.total("GET"), store.total("HEAD"), store.total("PUT"), store.total("LIST")), (4, 2, 2, 0), "{}", store.table());
        eprintln!("FORK totals: GET {} LIST {} PUT {} HEAD {} DELETE {}", store.total("GET"), store.total("LIST"), store.total("PUT"), store.total("HEAD"), store.total("DELETE"));

        // Re-attach on a node that does not hold the volume (a second router over the same store): the caller sends no `from`, so the source
        // is blank and costs no request: no index entry is read.
        let temp2 = TempDir::new().unwrap();
        let router2 = create_test_router_with_store(&temp2, store.clone()).await;
        // The child was born with its writer mark and this node leaves it cleanly (bug 23), so the other node's attach proceeds.
        router.detach_export("fork1").await.unwrap();
        store.reset();
        let q = attach_q(&router2, "fork1", "base").await;
        let resp = request(&router2, Method::PUT, &format!("/api/exports/fork1?{q}"), Some(r#"{"size_gb": 0.01}"#)).await;
        assert!(resp.status().is_success(), "re-attach: {}", resp.status());
        assert_eq!(store.count("GET", "index/snapshots/"), 0, "a re-attach with no `from` reads no source:\n{}", store.table());
        // A fork PUT re-sent to a node that does not hold the volume (`from` still set, intent create) reads the source, finds its own head by
        // its definition and adopts it (T4.2): the same `{pool, inc}`, one source GET.
        let router3 = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        // The other node's attach holds the head's writer mark, which router3's directory does not own: its re-sent create is refused (bug 26), and once
        // that node leaves cleanly the same create is the same volume.
        let refused = request(&router3, Method::PUT, "/api/exports/fork1", Some(&from)).await;
        assert_eq!(refused.status(), StatusCode::CONFLICT, "a re-sent fork over another node's mark is refused");
        router2.detach_export("fork1").await.unwrap();
        store.reset();
        let resp = request(&router3, Method::PUT, "/api/exports/fork1", Some(&from)).await;
        assert!(resp.status().is_success(), "re-sent fork: {}", resp.status());
        assert_eq!(store.count("GET", "/ix/"), 1, "{}", store.table());
        store.reset();
        let resp = request(&router, Method::DELETE, "/api/exports/fork1?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        eprintln!("== PURGE requests ==\n{}", store.table());
        eprintln!("PURGE totals: GET {} LIST {} PUT {} HEAD {} DELETE {}", store.total("GET"), store.total("LIST"), store.total("PUT"), store.total("HEAD"), store.total("DELETE"));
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
        let resp = request(&router, Method::PUT, "/api/exports/src", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let entry = serde_json::json!({"name": "old", "pool": "src", "manifest": "old", "kind": "tag"}).to_string();
        store.inner.put(&object_store::path::Path::from("test/index/images/old.json"), entry.into_bytes().into()).await.unwrap();
        store.reset();
        let resp = request(&router, Method::PUT, "/api/exports/kid", Some(r#"{"size_gb": 0.01, "from": "image:old"}"#)).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{}", store.table());
        assert_eq!(store.total("PUT"), 0, "a refused source writes nothing:\n{}", store.table());
    }

    /// D29: a snapshot restored into its own volume's name is refused with 409 and writes nothing.
    #[tokio::test]
    async fn restore_in_place_is_refused_with_409() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        // A node that does not hold `base`: the name is new to it, and the head in the store is the only record.
        let router = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        store.reset();
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}"}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(&from)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "{}", store.table());
        assert_eq!(store.total("PUT"), 0, "a refused restore writes nothing:\n{}", store.table());
    }

    /// The fleet's create and delete: a fork of a source (the index GET is the one `index/images/` is for an image) carrying an attach token, then its purge under that token, against a counting store.
    /// The table is the S3 request count of one sandbox's create and one delete, by verb and key (`GET index/images/` is the shared hot prefix).
    #[tokio::test]
    async fn s3_requests_of_a_tokened_image_fork_and_of_its_purge() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();

        store.reset();
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#);
        let from = from.as_str();
        let resp = request(&router, Method::PUT, "/api/exports/box1", Some(from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        eprintln!("== TOKENED FORK requests ==\n{}", store.table());
        eprintln!("TOKENED FORK totals: GET {} LIST {} PUT {} HEAD {} DELETE {}", store.total("GET"), store.total("LIST"), store.total("PUT"), store.total("HEAD"), store.total("DELETE"));

        store.reset();
        let resp = request(&router, Method::DELETE, "/api/exports/box1?purge=true&generation=2&lease_revision=1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        eprintln!("== TOKENED PURGE requests ==\n{}", store.table());
        eprintln!("TOKENED PURGE totals: GET {} LIST {} PUT {} HEAD {} DELETE {}", store.total("GET"), store.total("LIST"), store.total("PUT"), store.total("HEAD"), store.total("DELETE"));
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
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();

        store.reset();
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/box1", Some(&from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        eprintln!("== TOKENED FORK requests ==\n{}", store.table());
        eprintln!("TOKENED FORK totals: GET {} LIST {} PUT {} HEAD {} DELETE {}", store.total("GET"), store.total("LIST"), store.total("PUT"), store.total("HEAD"), store.total("DELETE"));
        let head_key = format!("/{}", crate::head::key_of("box1"));
        assert_eq!(store.count("PUT", &head_key), 2, "the child head is PUT twice, Creating then Live, never a third time (a seize):\n{}", store.table());
        assert_eq!(store.total("PUT"), 2, "the child head twice, and no definition object:\n{}", store.table());

        // The head carries the caller's token from its first PUT, and the manifest the attempt's nonce, as the seize would have written them.
        let stored = object_store::ObjectStore::get(&store.inner, &object_store::path::Path::from(format!("test/exports/base/{}", crate::head::key_of("box1")))).await.unwrap().bytes().await.unwrap();
        let (fresh, body) = crate::head::decode(&crate::head::key_of("box1"), &stored).unwrap();
        assert_eq!(fresh.head().tok, crate::block::fence::compose_token(2, 1));
        let vm = crate::block::volume_manifest::VolumeManifest::deserialize(&body.manifest).unwrap();
        assert_ne!(vm.writer, 0, "the attempt's nonce rides on the manifest, so its unwind deletes it");

        // The fence is unchanged: a node attaching the name with a lower token is refused, the same token is granted.
        let router2 = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        // The child was born with its writer mark and this node leaves it cleanly (bug 23), so the other node's attach proceeds.
        router.detach_export("box1").await.unwrap();
        let q = attach_q(&router2, "box1", "base").await;
        let resp = request(&router2, Method::PUT, &format!("/api/exports/box1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 9}"#)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "an older token attaches a volume held by (2,1)");
        let resp = request(&router2, Method::PUT, &format!("/api/exports/box1?{q}"), Some(r#"{"size_gb": 0.01, "generation": 2, "lease_revision": 1}"#)).await;
        assert!(resp.status().is_success(), "{}", resp.status());
    }

    /// The fork's `Creating -> Live` PUT runs beside the device registration. When it fails, the create answers 503, the
    /// export (and the device it registered, if any) leaves the map, the child head the create wrote is deleted, and the failure is counted: the
    /// attach is kept only for a head acknowledged `Live` (`attach_kernel::attach_fate`). Red under `mut_attach_answers_before_live` (201 on a `Creating` head).
    /// The same name then creates cleanly.
    #[tokio::test]
    async fn a_fork_whose_live_put_fails_is_unwound_and_answers_503() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        let mut before = keys(&store).await;
        before.sort();

        // Every try fails (`attempts::Site::ManifestRebase`).
        store.fail_live_puts.store(3, std::sync::atomic::Ordering::SeqCst);
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(&from)).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "a head that is not Live is never answered 201");
        assert!(router.get_export_info("vol1").await.is_none(), "the export (and its device) left the map");
        assert!(!router.is_going_live("vol1"), "the name is released");
        assert_eq!(router.unlive_creates(), 1, "the compensation is counted, once");
        assert_eq!(store.fail_live_puts.load(std::sync::atomic::Ordering::SeqCst), 0, "the fault fired");
        let mut after = keys(&store).await;
        after.sort();
        assert_eq!(after, before, "the child head the create wrote was deleted: nothing stays in the store");
        let left: Vec<_> = std::fs::read_dir(temp.path()).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).filter(|f| f.starts_with("vol1.")).collect();
        assert!(left.is_empty(), "nothing stays on the disk for a name nobody may create again: {left:?}");

        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(&from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED, "the retry creates the volume");
        assert_eq!(router.unlive_creates(), 1);
    }

    /// One `Live` PUT the store does not answer is sent again: the create succeeds. Red before: 503 "the head moved under every rebase", for a head
    /// nobody had touched, and the caller's volume unwound.
    #[tokio::test]
    async fn a_fork_whose_live_put_fails_once_is_created() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        assert_eq!(request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        store.fail_live_puts.store(1, std::sync::atomic::Ordering::SeqCst);
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#);
        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(&from)).await;
        assert_eq!(store.fail_live_puts.load(std::sync::atomic::Ordering::SeqCst), 0, "the fault fired");
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(router.unlive_creates(), 0);
    }

    /// A fork's `Live` PUT is unacknowledged: every request that names the export other than the create's own is answered 503 (the PUT, a DELETE,
    /// a GET), for an export that is in the map. Red before: the PUT and DELETE were answered with the export / purged it.
    #[tokio::test]
    async fn a_name_whose_head_is_not_yet_live_answers_503_to_every_request() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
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
        let hold = router.hold_attach("vol1").unwrap();
        let pending = router
            .create_export_deferred(config, false, Some("base"), Some((router.export_inc("base").unwrap(), snap.sequence)), Default::default(), None, None, &hold)
            .await
            .unwrap()
            .expect("a fork into a new name is deferred");
        assert!(router.get_export_info("vol1").await.is_some());
        for (m, uri) in [(Method::PUT, "/api/exports/vol1"), (Method::DELETE, "/api/exports/vol1"), (Method::GET, "/api/exports/vol1"), (Method::POST, "/api/exports/vol1/drain")] {
            let body = (m == Method::PUT).then_some(r#"{"size_gb": 0.01}"#);
            let resp = request(&router, m.clone(), uri, body).await;
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{m} {uri}");
        }
        assert!(router.get_export_info("vol1").await.is_some(), "the DELETE did not purge it");
        drop((pending, hold));
        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_ne!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "released: the re-PUT is answered");
    }

    /// A fork whose source is a held name (`{"from":"volume:<held>"}`) is refused: its head is `Creating`, nobody has acknowledged it.
    #[tokio::test]
    async fn a_fork_from_a_held_volume_is_refused_until_its_head_is_live() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store).await;
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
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
        let hold = router.hold_attach("vol1").unwrap();
        let pending = router.create_export_deferred(config, false, Some("base"), Some((router.export_inc("base").unwrap(), snap.sequence)), Default::default(), None, None, &hold).await.unwrap().expect("deferred");
        let inc = inc_hex(router.head_incarnation("vol1", "base").await.unwrap().expect("the held head"));
        let body = r#"{"size_gb": 0.01, "from": "volume:vol1"}"#;
        let resp = request(&router, Method::PUT, &format!("/api/exports/child?intent=create&holder=1:1&class=instance&from_pool=base&from_inc={inc}"), Some(body)).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(router.get_export_info("child").await.is_none(), "nothing was forked from the held head");
        // The handler holds no check of its own: the source read refuses a `Creating` head, so a fork that read the hold before the
        // source's create inserted it (the window) still gets no copy. Called on the router, below the handler.
        let child = |n: &str| crate::config::ExportConfig { name: n.to_string(), size_gb: 0.01, s3_prefix: Some("base".to_string()), block_size: None, flush_threshold: None, flush_mode: None, transport: None, compaction_cooldown: None, source: None, kind: None, ublk_queues: None };
        let e = router.create_export(child("direct"), false, Some("vol1"), None).await.unwrap_err();
        assert!(matches!(e, RouterError::SourceNotLive(_)), "volume source: {e}");
        let e = router.create_export(child("direct-snap"), false, Some("vol1"), Some((0x7e57u128, 1))).await.unwrap_err();
        assert!(matches!(e, RouterError::SourceNotLive(_)), "snapshot of the volume: {e}");
        assert!(router.get_export_info("direct").await.is_none() && router.get_export_info("direct-snap").await.is_none());
        // Released with the head still `Creating`: the source is still refused (no hold needed). Acknowledged `Live`: the fork is answered.
        drop((pending, hold));
        let resp = request(&router, Method::PUT, &format!("/api/exports/child?intent=create&holder=1:1&class=instance&from_pool=base&from_inc={inc}"), Some(body)).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "a Creating head is refused even with no hold");
    }

    /// A fork of `volume:<name>` cuts the volume, and only its holder can: another node answers 409 `fork_source_not_held` and writes no child.
    #[tokio::test]
    async fn a_fork_of_a_live_volume_held_elsewhere_is_409() {
        let store = Arc::new(CountingStore::default());
        let holder = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        let created = request(&holder, Method::PUT, "/api/exports/vol", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(created.status(), StatusCode::CREATED);
        let rec = body_json(created).await;
        let (pool, inc) = (rec["pool"].as_str().unwrap().to_string(), rec["inc"].as_str().unwrap().to_string());
        let other = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        let resp = request(&other, Method::PUT, &format!("/api/exports/child?from_pool={pool}&from_inc={inc}"), Some(r#"{"size_gb": 0.01, "from": "volume:vol"}"#)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let body = String::from_utf8(resp.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
        assert!(body.contains("fork_source_not_held"), "{body}");
        assert!(other.get_export_info("child").await.is_none());
        // The holder forks it: a cut and a fork of that snapshot.
        let resp = request(&holder, Method::PUT, &format!("/api/exports/child?from_pool={pool}&from_inc={inc}"), Some(r#"{"size_gb": 0.01, "from": "volume:vol"}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    /// The gate reads the one segment that carries a volume name: a snapshot sequence or a manifest prefix equal to a held name is not that volume.
    #[tokio::test]
    async fn the_held_name_gate_reads_only_the_volume_name_segment() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store).await;
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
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
        let hold = router.hold_attach("vol1").unwrap();
        let pending = router.create_export_deferred(config, false, Some("base"), Some((router.export_inc("base").unwrap(), snap.sequence)), Default::default(), None, None, &hold).await.unwrap().expect("deferred");
        for (m, uri) in [(Method::GET, "/api/exports/base/snapshots/vol1"), (Method::HEAD, "/api/manifests/vol1/other"), (Method::HEAD, "/api/manifests/vol1/bases/other"), (Method::GET, "/api/bless/vol1/other")] {
            let resp = request(&router, m.clone(), uri, None).await;
            assert_ne!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{m} {uri}: the held name is not in the volume-name position");
        }
        for (m, uri) in [(Method::HEAD, "/api/manifests/p/vol1"), (Method::HEAD, "/api/manifests/p/bases/vol1"), (Method::GET, "/api/bless/p/vol1"), (Method::GET, "/api/profile/p/vol1"), (Method::GET, "/api/exports/vol1/snapshots")] {
            let resp = request(&router, m.clone(), uri, None).await;
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{m} {uri}");
        }
        drop((pending, hold));
    }

    /// A bless that failed in the background answers `failed` and why, not the 404 of a base nobody asked for; asking again starts it again.
    #[tokio::test]
    async fn a_failed_bless_says_so_until_it_is_asked_for_again() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router(&temp).await;
        let uri = "/api/bless/pfx/img";
        assert_eq!(request(&router, Method::GET, uri, None).await.status(), StatusCode::NOT_FOUND, "nobody asked for it");
        for _ in 0..2 {
            let resp = request(&router, Method::POST, uri, Some(r#"{"oci_image": "127.0.0.1:1/never/there:tag", "insecure": true}"#)).await;
            assert_eq!(resp.status(), StatusCode::ACCEPTED);
            let status = tokio::time::timeout(std::time::Duration::from_secs(60), async {
                loop {
                    let resp = request(&router, Method::GET, uri, None).await;
                    assert_eq!(resp.status(), StatusCode::OK);
                    let body = resp.into_body().collect().await.unwrap().to_bytes();
                    let status: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    if status["state"] != "pulling" {
                        return status;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the bless ends");
            assert_eq!(status["state"], "failed");
            assert_eq!(status["oci_image"], "127.0.0.1:1/never/there:tag");
            assert!(status["error"].as_str().unwrap().contains("OCI pull error"), "{status}");
        }
        assert_eq!(router.bless_failures(), 2);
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
            let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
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
            let hold = router.hold_attach("vol1").unwrap();
            let pending = router.create_export_deferred(config, false, Some("base"), Some((router.export_inc("base").unwrap(), snap.sequence)), Default::default(), None, None, &hold).await.unwrap().expect("deferred");
            let guard = AttachGuard::new(&router, hold, "nbd", false, None, Some(pending));
            (router, guard)
        });
        assert!(router.is_going_live("vol1"));
        drop(guard); // this thread is in no runtime: the unwind runs on a private one
        assert!(!router.is_going_live("vol1"), "released after the unwind");
        assert!(rt.block_on(router.get_export_info("vol1")).is_none(), "the export left the map");
        assert_eq!(router.unlive_creates(), 1, "counted");
    }


    /// A create cut off (its client gone) while its head's `Live` PUT is unacknowledged is unwound whole: the
    /// export leaves the map, the `Creating` head is deleted, the name is released, and it is counted with the live failures.
    #[tokio::test]
    async fn a_create_cut_off_before_its_head_is_live_unwinds_the_head_it_made() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        let mut before = keys(&store).await;
        before.sort();

        store.stall_live.store(true, std::sync::atomic::Ordering::SeqCst);
        {
            // Called directly: the PUT handler runs the create in a spawned task that a client going away does not cancel
            // (`handle_request`), so the guard's drop is reached by cancelling the create itself (task abort, shutdown, panic).
            let put_req: CreateVolumeRequest = serde_json::from_str(&format!(r#"{{"size_gb": 0.01, "generation": 2, "lease_revision": 1}}"#)).unwrap();
            let from_ref = FromRef::parse(Some(&format!("snapshot:{id}"))).unwrap();
            let mut req = Box::pin(create_or_attach_volume(&router, "vol1", &put_req, &from_ref, None, Intent::Create, None, None, crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance)));
            tokio::select! {
                _ = &mut req => panic!("the create answered while its Live PUT never does"),
                _ = store.live_stalled.notified() => {}
            }
            drop(req); // the client went away with the join in flight
        }
        store.stall_live.store(false, std::sync::atomic::Ordering::SeqCst); // the unwind's own head PUTs answer
        for _ in 0..500 {
            if !router.is_going_live("vol1") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(!router.is_going_live("vol1"), "the spawned unwind ran and released the name");
        assert!(router.get_export_info("vol1").await.is_none(), "the export left the map");
        assert_eq!(router.unlive_creates(), 1, "counted with the live failures");
        let mut after = keys(&store).await;
        after.sort();
        assert_eq!(after, before, "the Creating head is gone");
    }

    /// The config the `PUT` handler builds for a create of `vol1` (the head records it: a repeated create adopts only the same one).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn ublk_config(router: &Arc<ExportRouter>, from: Option<&str>) -> (crate::config::ExportConfig, crate::block::registry::ResolvedSource) {
        let from_ref = FromRef::parse(from).unwrap();
        let src = router.resolve_source(&from_ref, None).await.unwrap();
        let mut config = blank_config();
        config.s3_prefix = src.pool.clone();
        config.transport = Some("ublk".to_string());
        config.source = from_ref.as_source();
        (config, src)
    }

    /// The first create of `vol1` over ublk, step by step as the `PUT` handler runs it (no kernel device is needed), with a flushed write,
    /// then a drain and a detach: the volume answered 201, holds acknowledged data and is attached nowhere.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn made_written_and_detached(router: &Arc<ExportRouter>, from: Option<&str>) {
        let who = crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance);
        let (config, src) = ublk_config(router, from).await;
        let pool = config.s3_prefix.clone().unwrap_or_else(|| "vol1".to_string());
        let hold = router.hold_attach("vol1").unwrap();
        let a = router.begin_unsaved("vol1", &pool, 1, 1);
        let intake = crate::block::router::Intake { base: src.base, ..Default::default() };
        let pending = router.create_export_deferred(config, false, src.manifest_name.as_deref(), src.snapshot_sequence, intake, Some(&a), Some(who), &hold).await.unwrap();
        router.stamp_writer("vol1", &a);
        assert_eq!(router.enforce_attach_fence_on("vol1", 1, 1, Some(who), None).await.unwrap(), crate::block::fence::Fence::Grant);
        if let Some(p) = pending {
            p.handle().live().await.unwrap();
        }
        drop(hold);
        let handler = router.get_handler("vol1").await.unwrap();
        handler.write(0, &[0x5A; 4096], false).await.unwrap();
        handler.flush().unwrap();
        drop(handler); // a detach waits for every holder of the cache
        let resp = request(router, Method::POST, "/api/exports/vol1/drain", None).await;
        assert_eq!(resp.status(), StatusCode::OK, "{}", body_json(resp).await);
        let resp = request(router, Method::DELETE, "/api/exports/vol1", None).await;
        assert!(resp.status().is_success(), "detach: {} {}", resp.status(), body_json(resp).await);
        assert!(router.get_export_info("vol1").await.is_none());
    }

    /// How the repeated create ends after it adopted the head.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[derive(Clone, Copy, PartialEq)]
    enum Dies {
        /// Its device is refused.
        Register,
        /// Its future is dropped while the device is registering.
        ClientGone,
    }

    /// A repeated create of `vol1` waits at its device's registration; `snapshot` publishes the manifest there (any commit does), then it dies.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    async fn repeat_the_create(router: &Arc<ExportRouter>, from: Option<&str>, snapshot: bool, dies: Dies) {
        use std::sync::atomic::Ordering::SeqCst;
        let fault = router.ublk_server_mutex().lock().await.register_fault();
        fault.mode.store(1, SeqCst);
        let body = match from {
            Some(f) => format!(r#"{{"size_gb": 0.01, "transport": "ublk", "generation": 1, "lease_revision": 1, "from": "{f}"}}"#),
            None => r#"{"size_gb": 0.01, "transport": "ublk", "generation": 1, "lease_revision": 1}"#.to_string(),
        };
        let from_ref = FromRef::parse(from).unwrap();
        let put_req: CreateVolumeRequest = serde_json::from_str(&body).unwrap();
        let who = crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance);
        let mut create = Box::pin(create_or_attach_volume(router, "vol1", &put_req, &from_ref, None, Intent::Create, None, None, who));
        let registering = async {
            while router.ublk_server_mutex().try_lock().map(|u| u.pending_count() != 1).unwrap_or(true) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            r = &mut create => panic!("the create answered {} before its device", r.status()),
            _ = registering => {}
        }
        if snapshot {
            let resp = request(router, Method::POST, "/api/exports/vol1/snapshot", None).await;
            assert_eq!(resp.status(), StatusCode::OK);
        }
        match dies {
            Dies::Register => {
                fault.gate.add_permits(1);
                let resp = create.await;
                assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
            }
            Dies::ClientGone => {
                drop(create);
                fault.gate.add_permits(1);
                for _ in 0..500 {
                    if router.hold_attach("vol1").is_some() {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        }
        assert!(router.get_export_info("vol1").await.is_none(), "the export left the map");
    }

    async fn head_of_vol1(router: &Arc<ExportRouter>, pool: &str) -> Option<u128> {
        router.head_incarnation("vol1", pool).await.unwrap()
    }

    /// Every source a create takes, every way the repeated create can end. The volume was answered 201, holds acknowledged data and was
    /// detached: a later create of it that adopts its head and fails must leave that head.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ublk_reserve_a_repeated_create_that_fails_never_deletes_the_head_it_adopted() {
        let mut lost = Vec::new();
        for source in ["blank", "snapshot", "image"] {
            for (snapshot, dies) in [(false, Dies::Register), (true, Dies::Register), (true, Dies::ClientGone)] {
                let temp = TempDir::new().unwrap();
                let router = create_test_router_with_store(&temp, Arc::new(PutFailingStore::new())).await;
                let from = match source {
                    "blank" => None,
                    _ => {
                        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
                        assert_eq!(resp.status(), StatusCode::CREATED);
                        let snap = body_json(request(&router, Method::POST, "/api/exports/base/snapshot", None).await).await;
                        if source == "image" {
                            let seq = snap["sequence"].as_u64().unwrap();
                            let resp = request(&router, Method::POST, "/api/exports/base/promote-base", Some(&format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#))).await;
                            assert_eq!(resp.status(), StatusCode::OK);
                            Some("image:ubuntu".to_string())
                        } else {
                            Some(format!("snapshot:{}", snap["snapshot_id"].as_str().unwrap()))
                        }
                    }
                };
                let pool = if source == "blank" { "vol1" } else { "base" };
                made_written_and_detached(&router, from.as_deref()).await;
                let inc = head_of_vol1(&router, pool).await.expect("the volume's head");
                repeat_the_create(&router, from.as_deref(), snapshot, dies).await;
                if head_of_vol1(&router, pool).await != Some(inc) {
                    lost.push(format!("{source} snapshot={snapshot} client_gone={}", dies == Dies::ClientGone));
                }
            }
        }
        assert!(lost.is_empty(), "the head of a detached volume with acknowledged data was deleted: {lost:?}");
    }

    /// A create on another node does not adopt the head: another holder's volume is `name_exists`, and the head is untouched.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test]
    async fn ublk_reserve_a_create_on_another_node_is_refused_and_touches_nothing() {
        let (temp, other) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        made_written_and_detached(&router, None).await;
        let before = head_of_vol1(&router, "vol1").await;
        let b = create_test_router_with_store(&other, store.clone()).await;
        let resp = request(&b, Method::PUT, "/api/exports/vol1?holder=2:1&class=instance", Some(r#"{"size_gb": 0.01, "transport": "ublk", "generation": 1, "lease_revision": 1}"#)).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        assert_eq!(head_of_vol1(&b, "vol1").await, before);
    }

    /// The liveness side: the create that wrote the head, and only fails, still deletes it, its head write's reply lost or not.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ublk_reserve_the_create_that_wrote_the_head_deletes_it_when_it_fails() {
        for reply_lost in [false, true] {
            let temp = TempDir::new().unwrap();
            let store = Arc::new(PutFailingStore::new());
            let router = create_test_router_with_store(&temp, store.clone()).await;
            store.lose_create_reply.store(u32::from(reply_lost), std::sync::atomic::Ordering::SeqCst);
            repeat_the_create(&router, None, true, Dies::Register).await;
            assert_eq!(head_of_vol1(&router, "vol1").await, None, "reply_lost={reply_lost}: the failed create left its head");
        }
    }

    /// A create's unwind that could not delete its head is owed. A later create that adopts the head and is answered 201 ends that debt: the
    /// sweep must not delete the volume it now is, attached or detached again.
    #[tokio::test]
    async fn an_owed_unwind_is_settled_by_the_create_that_adopts_its_head() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let who = crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance);
        // A create over NBD, step by step as the handler runs it, whose unwind cannot delete the head.
        let a = router.begin_unsaved("vol1", "vol1", 1, 1);
        {
            let hold = router.hold_attach("vol1").unwrap();
            router.create_export_deferred(blank_config(), false, None, None, Default::default(), Some(&a), Some(who), &hold).await.unwrap();
            router.stamp_writer("vol1", &a);
            assert_eq!(router.enforce_attach_fence_on("vol1", 1, 1, Some(who), None).await.unwrap(), crate::block::fence::Fence::Grant);
            router.get_handler("vol1").await.unwrap().write(0, &[0x5A; 4096], false).await.unwrap();
            assert_eq!(request(&router, Method::POST, "/api/exports/vol1/drain", None).await.status(), StatusCode::OK);
            store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst);
            router.unwind_failed_create(&hold, "nbd", Some(&a)).await.expect_err("the delete outage fails the unwind");
        }
        assert_eq!(router.owed_cleanups(), 1);
        store.fail_manifest_deletes.store(0, std::sync::atomic::Ordering::SeqCst);
        let resp = request(&router, Method::PUT, "/api/exports/vol1", Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#)).await;
        let adopted = resp.status();
        let inc = head_of_vol1(&router, "vol1").await;
        assert_eq!(adopted, StatusCode::CREATED);
        // A write the volume acknowledged and has not published, then the daemon dies: the sweep of its successor runs before the volume is back.
        let handler = router.get_handler("vol1").await.unwrap();
        handler.write(4096, &[0x77; 4096], false).await.unwrap();
        handler.flush().unwrap();
        drop((handler, router));
        let restarted = create_test_router_with_store(&temp, store.clone()).await;
        restarted.settle_owed().await;
        assert_eq!(head_of_vol1(&restarted, "vol1").await, inc, "the sweep deleted a volume answered 201, with acknowledged writes in its cache");
    }

    /// A create that adopted an existing head deletes nothing when it fails, even once it has published that head's manifest under its own
    /// nonce (a snapshot taken while its device was registering does). Red under `mut_unwind_deletes_adopted`.
    #[tokio::test]
    async fn an_unwind_of_a_create_that_adopted_the_head_deletes_nothing() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store).await;
        attempt_through_seize(&router).await;
        router.get_handler("vol1").await.unwrap().write(0, &[0x5A; 4096], false).await.unwrap();
        assert_eq!(request(&router, Method::POST, "/api/exports/vol1/drain", None).await.status(), StatusCode::OK);
        assert!(request(&router, Method::DELETE, "/api/exports/vol1", None).await.status().is_success());
        let inc = head_of_vol1(&router, "vol1").await.expect("the volume's head");
        let again = attempt_through_seize(&router).await;
        assert_eq!(request(&router, Method::POST, "/api/exports/vol1/snapshot", None).await.status(), StatusCode::OK);
        router.unwind_failed_create(&router.hold_attach("vol1").unwrap(), "nbd", Some(&again)).await.unwrap();
        assert_eq!(head_of_vol1(&router, "vol1").await, Some(inc), "the head of a volume with acknowledged data was deleted");
    }

    /// Two nodes fork one snapshot into one name. The second's create-only PUT is not answered and did not land, nor is the read that would
    /// settle it: the `Creating` head its rollback then reads holds the first's bytes, not its own, so it is left, and the first goes live on it.
    /// Red under `mut_rollback_deletes_other`.
    #[tokio::test]
    async fn an_unanswered_fork_never_deletes_the_child_another_create_wrote() {
        let (temp, other) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        assert_eq!(request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await.status(), StatusCode::CREATED);
        let snap = router.snapshot_export("base", None).await.unwrap();
        let from = Some((router.export_inc("base").unwrap(), snap.sequence));
        let mut config = blank_config();
        config.s3_prefix = Some("base".to_string());
        let b = create_test_router_with_store(&other, store.clone()).await;
        let hold = router.hold_attach("vol1").unwrap();
        let pending = router.create_export_deferred(config.clone(), false, Some("base"), from, Default::default(), None, None, &hold).await.unwrap().expect("deferred");
        store.fail_create_puts.store(1, std::sync::atomic::Ordering::SeqCst);
        let hold_b = b.hold_attach("vol1").unwrap();
        assert!(b.create_export_deferred(config, false, Some("base"), from, Default::default(), None, None, &hold_b).await.is_err());
        pending.handle().live().await.expect("the first create's child stands");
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
        let resp = request(&router, Method::PUT, "/api/exports/golden", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/golden/snapshot", None).await;
        let seq = body_json(resp).await["sequence"].as_u64().unwrap();
        let resp = request(&router, Method::POST, "/api/exports/golden/promote-base", Some(&format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#))).await;
        assert_eq!(resp.status(), StatusCode::OK);
        // The base's boot-set: 50 000 device blocks.
        let boot_key = {
            let k = store.seen.lock().unwrap().iter().rev().find(|(v, k)| *v == "PUT" && k.ends_with("manifests/bases/ubuntu")).map(|(_, k)| k.clone()).expect("the base PUT");
            format!("{k}.boot-set")
        };
        let blocks: Vec<u64> = (0..50_000u64).map(|i| i * 3).collect();
        let boot = crate::block::manifest::serialize_block_list(&blocks);
        use object_store::ObjectStore as _;
        store.inner.put(&object_store::path::Path::from(boot_key.as_str()), boot.clone().into()).await.unwrap();

        let n: usize = std::env::var("BENCH_N").ok().and_then(|v| v.parse().ok()).unwrap_or(30);
        let rtt: u64 = std::env::var("BENCH_RTT_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10);
        store.latency_ms.store(rtt, std::sync::atomic::Ordering::Relaxed);
        let mut ms = Vec::new();
        let mut bytes = Vec::new();
        for i in 0..n {
            store.reset();
            let t = std::time::Instant::now();
            let resp = request(&router, Method::PUT, &format!("/api/exports/bf{i}"), Some(r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#)).await;
            ms.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(resp.status(), StatusCode::CREATED, "{}", store.table());
            // The boot prefetch runs after the PUT returns: let its reads finish before the bytes are read.
            for _ in 0..200 {
                if store.count("GET", ".boot-set") > 0 { break; }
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
        let (p50, p95) = (sorted[sorted.len() / 2], sorted[(sorted.len() * 95 / 100).min(sorted.len() - 1)]);
        let (h304, h200) = router.base_cache().hits();
        eprintln!(
            "BENCH base fork n={n} rtt={rtt}ms: create p50 {p50:.1} ms p95 {p95:.1} ms; GET body bytes per fork: cold {cold}, warm p50 {} max {} (boot-set {} B); cache 304={h304} 200={h200}",
            warm[warm.len() / 2], warm[warm.len() - 1], boot.len()
        );
        assert!(h304 as usize >= 2 * (n - 1), "every warm fork revalidated its manifest and boot-set with a 304: {h304} of {}", 2 * (n - 1));
        assert!(warm[warm.len() - 1] < (boot.len() / 4) as u64, "a warm fork reads neither the manifest nor the boot-set body: {warm:?}");
        assert!(cold >= boot.len() as u64, "a cold node reads the boot-set once");
    }

    /// DESIGN-v5.2 T1.2: a fork of a base is born Live. `create_kernel::step(Req::Base, ..)` needs no recheck, so the child head is ONE create-only
    /// PUT (Live): no Creating head, no recheck HEAD of the base's manifest, no Live CAS. Red under `mut_base_fork_creating`.
    #[tokio::test]
    async fn a_base_fork_is_born_live() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/golden", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/golden/snapshot", None).await;
        let seq = body_json(resp).await["sequence"].as_u64().unwrap();
        let resp = request(&router, Method::POST, "/api/exports/golden/promote-base", Some(&format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#))).await;
        assert_eq!(resp.status(), StatusCode::OK);
        store.reset();
        let resp = request(&router, Method::PUT, "/api/exports/vm1", Some(r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let head = crate::head::key_of("vm1");
        assert_eq!(store.count("PUT", &format!("/{head}")), 1, "the child head is one PUT:\n{}", store.table());
        assert_eq!(store.count("HEAD", "manifests/bases/ubuntu"), 0, "a base fork rechecks nothing:\n{}", store.table());
        assert_eq!(store.total("HEAD"), 0, "{}", store.table());
        // Pin the whole fork: the head is ONE PUT (was a Creating PUT then a Live CAS PUT) and it carries the definition (T4.1: no `export.json` PUT): 1 PUT,
        // 0 HEAD, 0 LIST. The GETs are the index entry (which carries the base's manifest, T1.9) and the boot-set, each a conditional read of the base cache.
        assert_eq!((store.total("HEAD"), store.total("PUT"), store.total("LIST")), (0, 1, 0), "a base fork is one PUT (the head, which holds the definition):\n{}", store.table());
        let resp = request(&router, Method::GET, "/api/exports/vm1", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// DESIGN-v5.2 T1.9 / L11, T-COUNTS "create from a base ... R2": a create from a base reads the base's index entry (the manifest is inside it) and its
    /// boot-set, and no object under `manifests/bases/` but the boot-set, on a cold node and on a warm one. Red when the create reads the base's manifest object.
    #[tokio::test]
    async fn a_create_from_a_base_reads_its_entry_and_its_boot_set_only() {
        let store = Arc::new(CountingStore::default());
        let warm = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        assert_eq!(request(&warm, Method::PUT, "/api/exports/golden", Some(r#"{"size_gb": 0.01}"#)).await.status(), StatusCode::CREATED);
        let seq = body_json(request(&warm, Method::POST, "/api/exports/golden/snapshot", None).await).await["sequence"].as_u64().unwrap();
        let promote = format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#);
        assert_eq!(request(&warm, Method::POST, "/api/exports/golden/promote-base", Some(&promote)).await.status(), StatusCode::OK);
        let cold = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        for (label, router) in [("cold", &cold), ("warm", &warm), ("warm again", &warm)] {
            store.reset();
            let name = format!("v-{}", label.replace(' ', "-"));
            let resp = request(router, Method::PUT, &format!("/api/exports/{name}"), Some(r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#)).await;
            assert_eq!(resp.status(), StatusCode::CREATED, "{label}:\n{}", store.table());
            router.settle_boot_prefetch(&name).await;
            assert_eq!(store.total("GET"), 2, "{label}: a create from a base is the entry and the boot-set, 2 GETs:\n{}", store.table());
            assert_eq!(store.count("GET", "index/images/ubuntu"), 1, "{label}: the base's entry:\n{}", store.table());
            assert_eq!(store.count("GET", "manifests/bases/ubuntu"), 1, "{label}: the boot-set is the only object read under manifests/bases/:\n{}", store.table());
            assert_eq!(store.count("GET", "manifests/bases/ubuntu.boot-set"), 1, "{label}:\n{}", store.table());
        }
    }


    /// DESIGN-v5.2 T-COUNTS, the three ops a sandbox's life has besides create-from-a-base: a fork from a snapshot (`W2 R6 D1`; a purge by a node that does not
    /// hold the head is R2, admission's read and the gate's: `expect_ver` makes it one, an existing cost this test pins, not one this change adds), an attach of an existing head on another node (`R1 W1`) and a deep sleep's owned cut (`W4 R1 H2 L1`: the owner marker, the snapshot, its index entry and the commit; the retry check, the index entry's HEAD and the owner list). Exact counts on
    /// the in-memory store (the test store's conditional DELETE is HEAD + DELETE; S3's is one request). Heads are S3 objects here: on DynamoDB each head
    /// GET or PUT is the same count of MetaStore calls.
    ///
    /// The fork's reads: the snapshot's index entry (it carries the pool), the source head (the Creating check), the snapshot object, the tomb and the
    /// recheck's HEAD of the snapshot, the recheck's source head. A fork of a snapshot has no boot-set to prefetch (only a base has one). The attach is
    /// the route's one head read: the create and the fence decide on it. The cut reads the head once (its recheck).
    #[tokio::test]
    async fn request_budget_snapshot_fork_attach_and_deep_sleep_cut() {
        let store = Arc::new(CountingStore::default());
        let a = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        let b = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        assert_eq!(request(&a, Method::PUT, "/api/exports/golden", Some(r#"{"size_gb": 0.01}"#)).await.status(), StatusCode::CREATED);
        let mut got: Vec<(&'static str, Reqs)> = Vec::new();
        let op = |got: &mut Vec<(&'static str, Reqs)>, label: &'static str| {
            got.push((label, reqs_of(&store)));
            store.reset();
        };
        // Deep sleep's cut: owned, nothing dirty.
        store.reset();
        let resp = request(&a, Method::POST, "/api/exports/golden/snapshot", Some(&serde_json::json!({"owner":"sleep-1","issued_at_ms":chrono::Utc::now().timestamp_millis()}).to_string())).await;
        assert_eq!(resp.status(), StatusCode::OK, "{}", store.table());
        let id = body_json(resp).await["snapshot_id"].as_str().unwrap().to_string();
        op(&mut got, "deep sleep cut (owned), nothing dirty");
        // A fork from that snapshot on the source's node, then on another node.
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}", "generation": 2, "lease_revision": 1}}"#);
        for (node, kid, create, prefetch, purge) in [
            (&a, "kid-a", "fork from a snapshot: create", "fork from a snapshot: boot prefetch", "fork from a snapshot: purge, held"),
            (&b, "kid-b", "fork from a snapshot, another node: create", "fork from a snapshot, another node: boot prefetch", "fork from a snapshot, another node: purge, held"),
        ] {
            store.reset();
            let resp = request(node, Method::PUT, &format!("/api/exports/{kid}"), Some(&from)).await;
            assert_eq!(resp.status(), StatusCode::CREATED, "{}", store.table());
            node.settle_boot_prefetch(kid).await;
            let pre = store.take_boot_prefetch();
            op(&mut got, create);
            got.push((prefetch, pre));
            let resp = request(node, Method::DELETE, &format!("/api/exports/{kid}?purge=true&generation=2&lease_revision=1"), None).await;
            assert_eq!(resp.status(), StatusCode::OK, "{}", store.table());
            op(&mut got, purge);
        }
        // A purge by a node that does not hold the head: it reads the head first.
        assert_eq!(request(&a, Method::PUT, "/api/exports/kid-c", Some(&from)).await.status(), StatusCode::CREATED);
        let pool = a.get_export_info("kid-c").await.unwrap().pool;
        let inc = inc_hex(a.head_incarnation("kid-c", &pool).await.unwrap().unwrap());
        store.reset();
        let resp = request(&b, Method::DELETE, &format!("/api/exports/kid-c?purge=true&generation=2&lease_revision=1&pool={pool}&inc={inc}"), None).await;
        assert_eq!(resp.status(), StatusCode::OK, "{}", store.table());
        op(&mut got, "fork from a snapshot: purge, not held");
        // Attach on another node: after a clean detach on A, and while A still holds the head.
        let q = |pool: &str, inc: &str| format!("intent=attach&pool={pool}&inc={inc}&holder=2:1&class=instance");
        let at = r#"{"size_gb": 0.01, "generation": 2, "lease_revision": 1}"#;
        assert_eq!(request(&a, Method::PUT, "/api/exports/sleeper", Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#)).await.status(), StatusCode::CREATED);
        assert_eq!(request(&a, Method::DELETE, "/api/exports/sleeper", None).await.status(), StatusCode::OK);
        let inc = inc_hex(a.head_incarnation("sleeper", "sleeper").await.unwrap().unwrap());
        store.reset();
        let resp = request(&b, Method::PUT, &format!("/api/exports/sleeper?{}", q("sleeper", &inc)), Some(at)).await;
        assert!(resp.status().is_success(), "{}", store.table());
        b.settle_boot_prefetch("sleeper").await;
        let pre = store.take_boot_prefetch();
        op(&mut got, "attach on another node, after a clean detach");
        got.push(("attach on another node: boot prefetch", pre));
        assert_eq!(request(&a, Method::PUT, "/api/exports/held", Some(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#)).await.status(), StatusCode::CREATED);
        let inc = inc_hex(a.head_incarnation("held", "held").await.unwrap().unwrap());
        // The holder never drained and its cache is on another node: the operator accepts its loss first (bug 22), outside the measured request.
        b.rollback_standing_for_test("held", "held").await.unwrap();
        store.reset();
        let resp = request(&b, Method::PUT, &format!("/api/exports/held?{}", q("held", &inc)), Some(at)).await;
        assert!(resp.status().is_success(), "{}", store.table());
        op(&mut got, "attach on another node, the old holder still holds it");
        let moved = check_budget("snapshot fork, attach, deep sleep cut", &got, PATHS_BUDGET);
        assert!(moved.is_empty(), "the request budget of the snapshot fork, the attach and the deep sleep cut moved:\n{}", moved.join("\n"));
    }

    const PATHS_BUDGET: &[(&str, Reqs)] = &[
        ("deep sleep cut (owned), nothing dirty", (1, 2, 4, 1, 0, 0)),
        ("fork from a snapshot: create", (4, 2, 2, 0, 0, 0)),
        ("fork from a snapshot: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("fork from a snapshot: purge, held", (0, 1, 0, 0, 1, 0)),
        ("fork from a snapshot, another node: create", (4, 2, 2, 0, 0, 0)),
        ("fork from a snapshot, another node: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("fork from a snapshot, another node: purge, held", (0, 1, 0, 0, 1, 0)),
        ("fork from a snapshot: purge, not held", (2, 1, 0, 0, 1, 0)),
        ("attach on another node, after a clean detach", (1, 0, 1, 0, 0, 0)),
        ("attach on another node: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("attach on another node, the old holder still holds it", (1, 0, 1, 0, 0, 0)),
    ];

    /// A blank create is decided by `create_kernel::step(Req::Blank, ..)`: no recheck is needed, so the head is ONE create-only PUT and is born
    /// `Live` (a `Creating` head is never served and nothing completes a blank one). Red under `mut_blank_bypasses_step`.
    #[tokio::test]
    async fn a_blank_create_is_born_live_through_step() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/blank1", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let head = crate::head::key_of("blank1");
        assert_eq!(store.count("PUT", &format!("/{head}")), 1, "the head is one create-only PUT:\n{}", store.table());
        let cs = crate::block::content_store::ContentStore::new_for_test(store.clone() as Arc<dyn object_store::ObjectStore>, "test/exports/blank1");
        let read = cs.heads().unwrap().read("blank1").await.unwrap().expect("the head exists");
        assert_eq!(read.head().life, crate::head::HeadLife::Live, "a blank create is born Live");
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
        let entry = crate::block::registry::SnapshotEntry { id: evil.clone(), pool: "golden".into(), volume: "bases/ubuntu".into(), inc: 1, sequence: 1, label: None, parent: None };
        store.inner.put(&crate::block::registry::snapshot_index_path("test", &evil).unwrap(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
        store.reset();
        let resp = request(&router, Method::PUT, "/api/exports/vm2", Some(&format!(r#"{{"size_gb": 0.01, "from": "snapshot:{evil}"}}"#))).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(store.total("PUT"), 0, "a refused fork writes nothing:\n{}", store.table());
    }

    /// A base whose object changed under a warm node is read in full by the next fork (the store answers 200, `cache_kernel::serve` replaces the
    /// entry): no stale manifest is ever served. Red under `mut_cache_serves_without_revalidation` and `mut_cache_keeps_on_200`.
    #[tokio::test]
    async fn a_changed_base_is_refetched_on_a_warm_node() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/golden", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/golden/snapshot", None).await;
        let seq = body_json(resp).await["sequence"].as_u64().unwrap();
        let resp = request(&router, Method::POST, "/api/exports/golden/promote-base", Some(&format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#))).await;
        assert_eq!(resp.status(), StatusCode::OK);
        // The base lives in its index entry (T1.9): the object that moves under a warm node is the entry.
        let path = crate::block::registry::image_index_path("test", "ubuntu");
        let from = r#"{"size_gb": 0.01, "from": "image:ubuntu"}"#;
        for name in ["w0", "w1"] {
            let resp = request(&router, Method::PUT, &format!("/api/exports/{name}"), Some(from)).await;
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
        assert_eq!(router.base_cache().hits().0, h304, "the moved base was not a 304:\n{}", store.table());
        assert!(store.get_bytes.load(std::sync::atomic::Ordering::Relaxed) > 0, "the new object was read in full:\n{}", store.table());
        let resp = request(&router, Method::PUT, "/api/exports/w3", Some(from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(router.base_cache().hits().0, h304 + 1, "the entry was replaced: the next fork is a 304 again");
    }

    /// Requests of one op, as (GET, HEAD, PUT, LIST, DELETE, COPY).
    type Reqs = (usize, usize, usize, usize, usize, usize);

    fn reqs_of(store: &CountingStore) -> Reqs {
        (store.total("GET"), store.total("HEAD"), store.total("PUT"), store.total("LIST"), store.total("DELETE"), store.total("COPY"))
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

    /// T7 (commit_needed + one drain) moved three numbers to 0 PUTs: a clean detach writes no manifest (the drain, the tag and the delete's head writes are elided
    /// commits; the tag's image-index entry went with P6a-1). It is not write-free: every attach sets the head's writer mark (`cache_loss::mark_to_set`) and
    /// every clean detach clears it (`FreshEvent::Clear`), so each attach/detach cycle costs one GET and one CAS more than the elided commits, in steady
    /// state and not only at a volume's birth (the retaining delete's row below).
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
    /// P6a-2 (the head is the definition) moved three rows against the layout-v51 base: create from a base lost the name's `export.json` GET (404) and its
    /// create-only PUT (3,0,2,0,0,0 -> 2,0,1,0,0,0); the churn's re-attach is `intent=attach` with the record `{pool, inc}`, which reads the head and writes
    /// nothing, where a create-from-the-tag read the image entry and the head and wrote the head (4,1,1 -> 2,0,0); and the held purge lost the `export.json`
    /// DELETE (the layout-v51 purge's D3 -> D2, after #330's purge_plan: head and image-entry deletes remain). Each is the measured count on the in-memory store (exact).
    ///
    /// T4.1 (export.json deleted) moved three numbers, one per row of S3-BUDGET: create from a base lost the name's `export.json` GET (404) and its
    /// create-only PUT (4,1,3,0,0 -> 3,1,2,0,0: the head twice, no definition), and the held purge lost the `export.json` DELETE (D5 -> D4). The churn's re-attach is now what instd sends, `intent=attach` with the record `{pool, inc}`
    /// (a create-from-the-tag onto its own head is `name_exists`): it reads the head and one more object and writes nothing (was a create: 4,1,1), and with no
    /// create-from-tag there is no `index/images/{vol}` entry for the purge to delete (D4 -> D3). Those two are the op's change, not T4.1's.
    ///
    /// Row 5.5 (`gc_scan`): a cut writes no `copy.epoch`, so every op that cuts is one PUT cheaper than before (cut 4 -> 3, tag 5 -> 4, fork of a live volume 8 -> 7).
    ///
    /// Re-pinned after #308/#314 (the base went red at 337d7c5c): "cut, nothing dirty" is PUT 4 because #314's W-cut (`commit_cut`, CE-11) commits
    /// the head (`h/<hash>/<vol>`, the 4th PUT) even when no block is dirty, so every cut owns a slot; the rest is the snapshot
    /// manifest and its `index/snapshots` entry. "churn: reattach" is LIST 0 because #314 deleted the attach's `cut_sequences` seeding
    /// (`seed_sequence`), the two LISTs of `snapshots/<vol>` and `snapshot-owners/<vol>`.
    /// The purge lost its image-entry sweep GET (nothing writes `index/images/{volume}`: GET 2 -> 1; the one left is the head the slow path claims on). The
    /// HEAD of every purge row is the TEST store's conditional DELETE (`StoreCondDelete`: HEAD, compare, DELETE); production's S3 `If-Match` DELETE is one request.
    /// The tag is one GET dearer (`HeadHandle::holds`: it reads the stored head to refuse a fenced holder's tag, `a_fenced_holders_tag_is_refused_409_and_writes_nothing`).
    /// T1.9 (the base's manifest inside its entry) moved "create from a base" and "ephemeral: create from a base" from GET 2 to GET 1: the entry is the one read
    /// (with the boot-set's prefetch line a create from a base is 2 GETs, the design's R2).
    /// Reattach from the tag is one PUT dearer (bug 22): the attach's seize carries the writer mark (`FreshEvent::Seize { mark }`), where an equal token from
    /// the same holder used to write nothing. A detach of a head with no mark costs no request (`HeadHandle::clear_mark` reads the version it owns).
    const BUDGET_WARM: &[(&str, Reqs)] = &[
        ("create from a base", (1, 0, 1, 0, 0, 0)),
        ("create: boot prefetch", (1, 0, 0, 0, 0, 0)),
        ("cut, nothing dirty", (1, 1, 3, 0, 0, 0)),
        ("tag: a cut and a pointer", (5, 1, 4, 0, 0, 0)),
        ("fork of a live volume: cut + snapshot fork", (6, 3, 6, 1, 1, 0)), // T4.1: no export.json GET or definition PUT
        ("fork of a live volume: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("snapshot delete: tomb", (0, 0, 1, 1, 1, 0)),
        ("detach clean: drain", (0, 0, 0, 0, 0, 0)),
        ("detach clean: tag", (1, 0, 0, 0, 0, 0)),
        ("detach clean: retaining delete", (1, 0, 1, 0, 0, 0)), // the drain clears the head's writer mark, which every attach sets (steady state, every cycle; bug 22/23): one GET and one CAS
        ("churn: reattach from the tag", (1, 0, 1, 0, 0, 0)),
        ("churn: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("purge, held on this node", (1, 1, 2, 2, 2, 0)),
    ];
    const BUDGET_COLD: &[(&str, Reqs)] = &[
        ("create from a base", (1, 0, 1, 0, 0, 0)),
        ("create: boot prefetch", (1, 0, 0, 0, 0, 0)),
        ("cut, nothing dirty", (1, 1, 3, 0, 0, 0)),
        ("tag: a cut and a pointer", (5, 1, 4, 0, 0, 0)),
        ("fork of a live volume: cut + snapshot fork", (6, 3, 6, 1, 1, 0)), // T4.1: no export.json GET or definition PUT
        ("fork of a live volume: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("snapshot delete: tomb", (0, 0, 1, 1, 1, 0)),
        ("detach clean: drain", (0, 0, 0, 0, 0, 0)),
        ("detach clean: tag", (1, 0, 0, 0, 0, 0)),
        ("detach clean: retaining delete", (1, 0, 1, 0, 0, 0)), // the drain clears the head's writer mark, which every attach sets (steady state, every cycle; bug 22/23): one GET and one CAS
        ("churn: reattach from the tag", (1, 0, 1, 0, 0, 0)),
        ("churn: boot prefetch", (0, 0, 0, 0, 0, 0)),
        ("purge, held on this node", (1, 1, 2, 2, 2, 0)),
    ];

    /// One sandbox's life on `router`, measured op by op on `store`: create from the base `ubuntu`, a cut of the clean volume, a clean detach
    /// (drain, tag, retaining delete), the churn's re-attach from its tag, and the purge while held.
    async fn drive_sandbox_life(router: &Arc<ExportRouter>, store: &CountingStore, vol: &str) -> Vec<(&'static str, Reqs)> {
        let mut out = Vec::new();
        let op = |out: &mut Vec<(&'static str, Reqs)>, label: &'static str, store: &CountingStore| {
            out.push((label, reqs_of(store)));
            store.reset();
        };
        store.reset();
        let from = r#"{"size_gb": 0.01, "from": "image:ubuntu", "generation": 2, "lease_revision": 1}"#;
        let resp = request(router, Method::PUT, &format!("/api/exports/{vol}"), Some(from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED, "create {vol}:\n{}", store.table());
        // The caller's record of the volume (T4.12): a fork of it names `{from_pool, from_inc}`.
        let rec = body_json(resp).await;
        let (src_pool, src_inc) = (rec["pool"].as_str().unwrap().to_string(), rec["inc"].as_str().unwrap().to_string());
        router.settle_boot_prefetch(vol).await;
        let prefetch = store.take_boot_prefetch();
        op(&mut out, "create from a base", store);
        out.push(("create: boot prefetch", prefetch));
        let resp = request(router, Method::POST, &format!("/api/exports/{vol}/snapshot"), None).await;
        assert_eq!(resp.status(), StatusCode::OK, "cut {vol}:\n{}", store.table());
        op(&mut out, "cut, nothing dirty", store);
        let resp = request(router, Method::POST, &format!("/api/exports/{vol}/tag"), Some(&format!(r#"{{"tag": "{vol}-pin"}}"#))).await;
        assert_eq!(resp.status(), StatusCode::OK, "tag a cut {vol}:\n{}", store.table());
        op(&mut out, "tag: a cut and a pointer", store);
        // A fork of the live volume (CT 3.5): a cut of it and a fork of that snapshot, the cut deleted after. The child is purged unbudgeted.
        let child = format!("{vol}-fork");
        let fork = format!(r#"{{"size_gb": 0.01, "from": "volume:{vol}", "generation": 2, "lease_revision": 1}}"#);
        let resp = request(router, Method::PUT, &format!("/api/exports/{child}?from_pool={src_pool}&from_inc={src_inc}"), Some(&fork)).await;
        assert_eq!(resp.status(), StatusCode::CREATED, "fork {vol}:\n{}", store.table());
        router.settle_boot_prefetch(&child).await;
        let prefetch = store.take_boot_prefetch();
        op(&mut out, "fork of a live volume: cut + snapshot fork", store);
        out.push(("fork of a live volume: boot prefetch", prefetch));
        let resp = request(router, Method::DELETE, &format!("/api/exports/{child}?purge=true&generation=2&lease_revision=1"), None).await;
        assert_eq!(resp.status(), StatusCode::OK, "purge the fork of {vol}:\n{}", store.table());
        store.reset();
        let resp = request(router, Method::DELETE, &format!("/api/exports/{vol}/snapshots/1"), None).await;
        assert_eq!(resp.status(), StatusCode::OK, "snapshot delete {vol}:\n{}", store.table());
        op(&mut out, "snapshot delete: tomb", store);
        let resp = request(router, Method::POST, &format!("/api/exports/{vol}/drain"), None).await;
        assert_eq!(resp.status(), StatusCode::OK, "drain {vol}:\n{}", store.table());
        op(&mut out, "detach clean: drain", store);
        let resp = request(router, Method::POST, &format!("/api/exports/{vol}/tag"), Some(&format!(r#"{{"tag": "{vol}"}}"#))).await;
        assert_eq!(resp.status(), StatusCode::OK, "tag {vol}:\n{}", store.table());
        op(&mut out, "detach clean: tag", store);
        let pool = router.get_export_info(vol).await.expect("attached").pool;
        let resp = request(router, Method::DELETE, &format!("/api/exports/{vol}"), None).await;
        assert_eq!(resp.status(), StatusCode::OK, "retaining delete {vol}:\n{}", store.table());
        op(&mut out, "detach clean: retaining delete", store);
        // The churn's re-attach is an attach by the record instd holds ({pool, inc}); the head's incarnation is read outside the op.
        let inc = inc_hex(router.head_incarnation(vol, &pool).await.unwrap().expect("the parked head"));
        store.reset();
        let again = r#"{"size_gb": 0.01, "generation": 2, "lease_revision": 1}"#;
        let resp = request(router, Method::PUT, &format!("/api/exports/{vol}?intent=attach&pool={pool}&inc={inc}&holder=1:1&class=instance"), Some(again)).await;
        assert!(resp.status().is_success(), "reattach {vol}:\n{}", store.table());
        router.settle_boot_prefetch(vol).await;
        let prefetch = store.take_boot_prefetch();
        op(&mut out, "churn: reattach from the tag", store);
        out.push(("churn: boot prefetch", prefetch));
        let resp = request(router, Method::DELETE, &format!("/api/exports/{vol}?purge=true&generation=2&lease_revision=1"), None).await;
        assert_eq!(resp.status(), StatusCode::OK, "purge {vol}:\n{}", store.table());
        op(&mut out, "purge, held on this node", store);
        out
    }

    /// The ops that moved off their budget, as one line each (empty: every op is exactly on budget). Prints the table either way.
    fn check_budget(name: &str, got: &[(&'static str, Reqs)], want: &[(&str, Reqs)]) -> Vec<String> {
        let mut table = String::new();
        let mut bad = Vec::new();
        for (i, (label, g)) in got.iter().enumerate() {
            let (wl, w) = want[i];
            assert_eq!(*label, wl, "{name}: the budget table and the drive are in the same order");
            table.push_str(&format!("  {label:<34} GET {} HEAD {} PUT {} LIST {} DELETE {} COPY {}   (budget {w:?})\n", g.0, g.1, g.2, g.3, g.4, g.5));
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
        assert_eq!(request(&warm, Method::PUT, "/api/exports/golden", Some(r#"{"size_gb": 0.01}"#)).await.status(), StatusCode::CREATED);
        let seq = body_json(request(&warm, Method::POST, "/api/exports/golden/snapshot", None).await).await["sequence"].as_u64().unwrap();
        let promote = format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#);
        assert_eq!(request(&warm, Method::POST, "/api/exports/golden/promote-base", Some(&promote)).await.status(), StatusCode::OK);

        let mut moved = check_budget("warm node", &drive_sandbox_life(&warm, &store, "box-warm").await, BUDGET_WARM);

        // A node that has read nothing: every cache is empty, the store is the same.
        let cold = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        moved.extend(check_budget("cold node", &drive_sandbox_life(&cold, &store, "box-cold").await, BUDGET_COLD));
        assert!(moved.is_empty(), "the request budget moved (exact, in either direction): update the number deliberately and say why:\n{}", moved.join("\n"));
    }

    /// The EPHEMERAL cycle's budget (DESIGN-v5.1 s11: "ephemeral create+delete, from a base": PUT head + DELETE-if = 2 requests, +1 GET if the
    /// deleter lacks the head's version): create from a blessed base, the boot prefetch, then a purge with no cut and no tag (the sandbox's writes
    /// never flush: there is no HTTP write path, and a clean volume writes nothing). Exact, warm and cold, like `BUDGET_WARM`.
    const EPHEMERAL_WARM: &[(&str, Reqs)] = &[
        ("ephemeral: create from a base", (1, 0, 1, 0, 0, 0)),
        ("ephemeral: boot prefetch", (1, 0, 0, 0, 0, 0)),
        ("ephemeral: purge, never cut", (0, 1, 0, 0, 1, 0)),
    ];
    const EPHEMERAL_COLD: &[(&str, Reqs)] = &[
        ("ephemeral: create from a base", (1, 0, 1, 0, 0, 0)),
        ("ephemeral: boot prefetch", (1, 0, 0, 0, 0, 0)),
        ("ephemeral: purge, never cut", (0, 1, 0, 0, 1, 0)),
    ];

    /// One ephemeral sandbox on `router`: create from `image:ubuntu`, its boot prefetch, and the purge, each measured on `store`.
    async fn drive_ephemeral_life(router: &Arc<ExportRouter>, store: &CountingStore, vol: &str) -> Vec<(&'static str, Reqs)> {
        let mut out = Vec::new();
        store.reset();
        let from = r#"{"size_gb": 0.01, "from": "image:ubuntu", "generation": 2, "lease_revision": 1}"#;
        let resp = request(router, Method::PUT, &format!("/api/exports/{vol}"), Some(from)).await;
        assert_eq!(resp.status(), StatusCode::CREATED, "create {vol}:\n{}", store.table());
        router.settle_boot_prefetch(vol).await;
        let prefetch = store.take_boot_prefetch();
        out.push(("ephemeral: create from a base", reqs_of(store)));
        out.push(("ephemeral: boot prefetch", prefetch));
        store.reset();
        let resp = request(router, Method::DELETE, &format!("/api/exports/{vol}?purge=true&generation=2&lease_revision=1"), None).await;
        assert_eq!(resp.status(), StatusCode::OK, "purge {vol}:\n{}", store.table());
        out.push(("ephemeral: purge, never cut", reqs_of(store)));
        eprintln!("{}", store.table());
        out
    }

    /// The request budget of the ephemeral cycle: exact counts on a warm node and on a cold one.
    #[tokio::test]
    async fn request_budget_ephemeral() {
        let store = Arc::new(CountingStore::default());
        let warm = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        assert_eq!(request(&warm, Method::PUT, "/api/exports/golden", Some(r#"{"size_gb": 0.01}"#)).await.status(), StatusCode::CREATED);
        let seq = body_json(request(&warm, Method::POST, "/api/exports/golden/snapshot", None).await).await["sequence"].as_u64().unwrap();
        let promote = format!(r#"{{"sequence": {seq}, "base_name": "ubuntu"}}"#);
        assert_eq!(request(&warm, Method::POST, "/api/exports/golden/promote-base", Some(&promote)).await.status(), StatusCode::OK);
        let mut moved = check_budget("ephemeral, warm node", &drive_ephemeral_life(&warm, &store, "eph-warm").await, EPHEMERAL_WARM);
        let cold = create_test_router_with_store(&TempDir::new().unwrap(), store.clone()).await;
        moved.extend(check_budget("ephemeral, cold node", &drive_ephemeral_life(&cold, &store, "eph-cold").await, EPHEMERAL_COLD));
        assert!(moved.is_empty(), "the ephemeral request budget moved (exact, in either direction):\n{}", moved.join("\n"));
    }

    /// The purge of an export this node holds deletes on the head version the node holds, with no GET (`held_purge`). A node whose head was taken by
    /// a newer holder still holds the old version: its purge is refused 409 by the conditional DELETE (the version moved), the fresh read answers
    /// `Fenced`, and the newer holder's head is untouched.
    #[tokio::test]
    async fn a_purge_on_a_held_version_that_moved_is_refused_and_deletes_nothing() {
        let shared: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (temp_a, temp_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let node_a = create_test_router_with_store(&temp_a, Arc::clone(&shared)).await;
        let node_b = create_test_router_with_store(&temp_b, Arc::clone(&shared)).await;
        let put = |g: u32| format!(r#"{{"size_gb": 0.01, "generation": {g}}}"#);
        assert_eq!(request(&node_a, Method::PUT, "/api/exports/vol1", Some(&put(5))).await.status(), StatusCode::CREATED);
        // Another node takes a volume whose holder never drained: the operator accepts that holder's loss first (bug 22: a fresh cache over an undrained head is refused `CacheLost`).
        node_b.rollback_standing_for_test("vol1", "vol1").await.unwrap();
        assert_eq!(request(&node_b, Method::PUT, "/api/exports/vol1", Some(&put(6))).await.status(), StatusCode::CREATED);
        let resp = request(&node_a, Method::DELETE, "/api/exports/vol1?purge=true&generation=5&lease_revision=0", None).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "a purge on a held version that moved is refused");
        assert!(node_b.read_definition("vol1", "vol1").await.unwrap().is_some(), "the newer holder's head is untouched");
        let resp = request(&node_b, Method::DELETE, "/api/exports/vol1?purge=true&generation=6&lease_revision=0", None).await;
        assert_eq!(resp.status(), StatusCode::OK, "the holder's own purge lands");
        assert!(node_b.read_definition("vol1", "vol1").await.unwrap().is_none());
    }

    /// Hermetic bench (run with `-- --ignored --nocapture`): 60 fork PUTs against a store that holds every GET and PUT for 10 ms, as S3 would.
    /// Prints p50 and p95 of the PUT's latency.
    #[tokio::test]
    #[ignore]
    async fn bench_fork_put_with_store_latency() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/base", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/base/snapshot", None).await;
        let body: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = body["snapshot_id"].as_str().unwrap().to_string();
        let rtt: u64 = std::env::var("BENCH_RTT_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10);
        store.latency_ms.store(rtt, std::sync::atomic::Ordering::Relaxed);
        let from = format!(r#"{{"size_gb": 0.01, "from": "snapshot:{id}"}}"#);
        let mut ms = Vec::new();
        for i in 0..60 {
            let t = std::time::Instant::now();
            let resp = request(&router, Method::PUT, &format!("/api/exports/bf{i}"), Some(&from)).await;
            ms.push(t.elapsed().as_secs_f64() * 1e3);
            assert_eq!(resp.status(), StatusCode::CREATED);
        }
        ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
        eprintln!("BENCH fork PUT n=60 {rtt}ms/request: p50 {:.1} ms p95 {:.1} ms", ms[29], ms[56]);
    }

    /// A purge deletes no snapshot object (D13): after a cut and a purge the snapshot's object is still in the store, its index entry is gone,
    /// and the incarnation tomb says the snapshots are dead. `mut_purge_deletes_snapshot_object` (the gate) turns the gate red.
    #[tokio::test]
    async fn a_purge_deletes_no_snapshot_object_and_puts_the_inc_tomb() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/vol", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let resp = request(&router, Method::POST, "/api/exports/vol/snapshot", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        store.reset();
        let resp = request(&router, Method::DELETE, "/api/exports/vol?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        use futures::TryStreamExt;
        let keys: Vec<String> = object_store::ObjectStore::list(store.as_ref(), None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
        assert!(keys.iter().any(|k| k.contains("/s/") && !k.ends_with(".purged")), "the snapshot object stays for the collector: {keys:?}");
        assert!(keys.iter().any(|k| k.ends_with(".purged")), "the incarnation tomb: {keys:?}");
        assert!(!keys.iter().any(|k| k.contains("/ix/")), "the index entry went: {keys:?}");
        assert_eq!(store.count("DELETE", "/s/"), 0, "{}", store.table());
    }

    /// A never-snapshotted volume's purge is one conditional DELETE of its head: no claim PUT, no LIST, no inc tomb
    /// (`mut_fast_path_claims` makes it claim first and turns this red).
    #[tokio::test]
    async fn a_never_snapshotted_volumes_purge_is_one_delete() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(CountingStore::default());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let resp = request(&router, Method::PUT, "/api/exports/vol", Some(r#"{"size_gb": 0.01}"#)).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        store.reset();
        let resp = request(&router, Method::DELETE, "/api/exports/vol?purge=true", None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(store.total("PUT"), 0, "{}", store.table());
        assert_eq!(store.total("LIST"), 0, "{}", store.table());
        assert_eq!(store.count("DELETE", "/h/"), 1, "{}", store.table());
        assert_eq!(store.count("DELETE", ".purged"), 0, "{}", store.table());
    }

    // ---- one attach of a name at a time (`attach_kernel::attach_admit`) -----------------------------------------------------------------------------

    /// One `PUT` of `vol1` below the HTTP handler, so a test can drop it: blank create, token (`generation`, 1), holder (1, `claim`).
    async fn put_vol1(router: Arc<ExportRouter>, generation: u64, claim: u64) -> (StatusCode, String) {
        let put_req: CreateVolumeRequest = serde_json::from_str(&format!(r#"{{"size_gb": 0.01, "generation": {generation}, "lease_revision": 1}}"#)).unwrap();
        let from = FromRef::parse(None).unwrap();
        let resp = create_or_attach_volume(&router, "vol1", &put_req, &from, None, Intent::Create, None, None, crate::head::Holder::new(1, claim, crate::head::HeadClass::Instance)).await;
        let status = resp.status();
        (status, String::from_utf8(resp.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap())
    }

    /// The first attach of `vol1`, stopped between its map lookup (no export) and its create.
    async fn first_attach_held_at_the_lookup(
        router: &Arc<ExportRouter>,
        generation: u64,
    ) -> (std::pin::Pin<Box<impl std::future::Future<Output = (StatusCode, String)>>>, Arc<crate::block::router::LookupGate>) {
        let gate = Arc::new(crate::block::router::LookupGate::default());
        router.set_lookup_gate(Some(Arc::clone(&gate)));
        let mut first = Box::pin(put_vol1(Arc::clone(router), generation, 1));
        tokio::select! {
            r = &mut first => panic!("the first attach answered at the seam: {r:?}"),
            _ = gate.reached.notified() => {}
        }
        router.set_lookup_gate(None);
        (first, gate)
    }

    /// How the first attach ends.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum FirstEnds {
        /// Its token is older than the second's: the fence refuses it.
        OlderToken,
        /// The same token, and its fence's head write fails.
        StoreError,
        /// Its client is gone: the future is dropped mid-fence.
        Dropped,
    }

    /// Two attaches of one name both find no export. Whichever way the first then ends, an export the second was answered success for is still
    /// served, and the second is either answered that or told to retry. Red under `mut_attach_no_hold`: the first's unwind removes it.
    #[tokio::test]
    async fn a_failed_attach_never_tears_down_the_export_another_attach_serves() {
        for ends in [FirstEnds::OlderToken, FirstEnds::StoreError, FirstEnds::Dropped] {
            let temp = TempDir::new().unwrap();
            let store = Arc::new(PutFailingStore::new());
            let router = create_test_router_with_store(&temp, store.clone()).await;
            let (older, newer) = if ends == FirstEnds::OlderToken { (2, 3) } else { (3, 3) };
            let (mut first, gate) = first_attach_held_at_the_lookup(&router, older).await;
            let second = put_vol1(Arc::clone(&router), newer, 2).await;
            store.set_fail(ends == FirstEnds::StoreError);
            store.stall_puts.store(ends == FirstEnds::Dropped, std::sync::atomic::Ordering::SeqCst);
            gate.release.notify_one();
            tokio::select! {
                _ = &mut first => {}
                _ = store.put_stalled.notified() => {}
            }
            drop(first);
            store.set_fail(false);
            store.stall_puts.store(false, std::sync::atomic::Ordering::SeqCst);
            // A dropped attach's unwind is a task: give it its turn.
            for _ in 0..100 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            if second.0.is_success() {
                assert!(router.is_attached("vol1"), "{ends:?}: the second attach was answered {} and its export is gone", second.0);
            } else {
                assert_eq!(second.0, StatusCode::SERVICE_UNAVAILABLE, "{ends:?}: {}", second.1);
                assert!(second.1.contains("retry_later:"), "{ends:?}: {}", second.1);
            }
            // The retry is answered once the first has ended: the name was released, whichever way it ended.
            let retry = put_vol1(Arc::clone(&router), newer, 2).await;
            assert!(retry.0.is_success(), "{ends:?}: the retry: {retry:?}");
            assert!(router.is_attached("vol1"), "{ends:?}");
        }
    }

    /// The hold is kept while the unwind of a dropped attach runs: a second attach meanwhile is told to retry, and is admitted after it.
    #[tokio::test]
    async fn a_dropped_attach_holds_its_name_until_it_is_unwound() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router_with_store(&temp, Arc::new(PutFailingStore::new())).await;
        let hold = router.hold_attach("vol1").unwrap();
        router.create_export(crate::config::ExportConfig { name: "vol1".into(), ..blank_config() }, false, None, None).await.unwrap();
        let guard = AttachGuard::new(&router, hold, "nbd", false, None, None);
        drop(guard); // unsaved: the unwind is spawned and has not run
        let (status, body) = put_vol1(Arc::clone(&router), 1, 1).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        for _ in 0..500 {
            if let Some(free) = router.hold_attach("vol1") {
                drop(free);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(!router.is_attached("vol1"), "unwound before the name was released");
        let after = put_vol1(Arc::clone(&router), 1, 1).await;
        assert_ne!(after.0, StatusCode::SERVICE_UNAVAILABLE, "admitted after the unwind: {after:?}");
    }

    // ---- a cleanup that runs late never touches a volume someone else now has ----------------------------------------------------------------------

    /// Attempt A (holder 1:1, token (1, 1), as `put_vol1(.., 1, 1)` sends) writes `vol1`'s head, fails, and its unwind fails too: the unwind is owed.
    async fn a_create_whose_unwind_is_owed(router: &Arc<ExportRouter>, store: &PutFailingStore) {
        let who = crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance);
        let a = router.begin_unsaved("vol1", "vol1", 1, 1);
        let hold = router.hold_attach("vol1").unwrap();
        router.create_export_deferred(blank_config(), false, None, None, Default::default(), Some(&a), Some(who), &hold).await.unwrap();
        router.stamp_writer("vol1", &a);
        assert_eq!(router.enforce_attach_fence_on("vol1", 1, 1, Some(who), None).await.unwrap(), crate::block::fence::Fence::Grant);
        store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst);
        router.unwind_failed_create(&hold, "nbd", Some(&a)).await.expect_err("the delete outage fails the unwind");
        store.fail_manifest_deletes.store(0, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(router.owed_cleanups(), 1);
    }

    fn journal(temp: &TempDir) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        std::fs::read_dir(temp.path().join("owed")).unwrap().map(|e| e.unwrap().path()).map(|p| (p.clone(), std::fs::read(p).unwrap())).collect()
    }

    async fn head_exists(store: &PutFailingStore) -> bool {
        keys(store).await.iter().any(|k| k.ends_with(&format!("/{}", crate::head::key_of("vol1"))))
    }

    /// A later create (and a later attach) adopts the head and is answered 201; the journal entry's removal is lost (a disk error: the file is put
    /// back), the daemon restarts, and its pass runs before the export is live again. The volume stays.
    #[tokio::test]
    async fn an_owed_unwind_never_deletes_the_volume_a_later_request_adopted() {
        for intent in [Intent::Create, Intent::Attach] {
            let temp = TempDir::new().unwrap();
            let store = Arc::new(PutFailingStore::new());
            let router = create_test_router_with_store(&temp, store.clone()).await;
            a_create_whose_unwind_is_owed(&router, &store).await;
            let owed = journal(&temp);
            assert_eq!(owed.len(), 1);

            let inc = router.head_incarnation("vol1", "vol1").await.unwrap().expect("A's head");
            let put_req: CreateVolumeRequest = serde_json::from_str(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#).unwrap();
            let from = FromRef::parse(None).unwrap();
            let record = (intent == Intent::Attach).then(|| "vol1".to_string());
            let who = crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance);
            let resp = create_or_attach_volume(&router, "vol1", &put_req, &from, None, intent, record, (intent == Intent::Attach).then_some(inc), who).await;
            assert_eq!(resp.status(), StatusCode::CREATED, "{intent:?}");

            for (path, bytes) in &owed {
                std::fs::write(path, bytes).unwrap();
            }
            drop(router);
            let restarted = create_test_router_with_store(&temp, store.clone()).await;
            assert_eq!(restarted.owed_cleanups(), 1, "{intent:?}: the entry survived");
            restarted.settle_owed().await;
            assert!(head_exists(&store).await, "{intent:?}: the replay deleted the adopter's volume");
            assert_eq!(restarted.owed_cleanups(), 0, "{intent:?}: and the entry is over");
        }
    }

    /// A purge the store would not finish is owed; after a restart a later attach at the same token adopts the head, serves it and detaches. The
    /// replay leaves the volume, also when the entry's removal was lost (a disk error: the file is put back).
    #[tokio::test]
    async fn an_owed_purge_never_deletes_the_volume_a_later_request_attached() {
        for lost_removal in [false, true] {
            for intent in [Intent::Create, Intent::Attach] {
                let temp = TempDir::new().unwrap();
                let store = Arc::new(PutFailingStore::new());
                let router = create_test_router_with_store(&temp, store.clone()).await;
                assert_eq!(put_vol1(Arc::clone(&router), 1, 1).await.0, StatusCode::CREATED);
                let inc = router.head_incarnation("vol1", "vol1").await.unwrap().expect("the head");
                // Detached: its head holds no writer mark, so a later attach is granted.
                assert_eq!(request(&router, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);
                store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst);
                let purge = "/api/exports/vol1?purge=true&generation=1&lease_revision=1";
                assert!(!request(&router, Method::DELETE, purge, None).await.status().is_success());
                store.fail_manifest_deletes.store(0, std::sync::atomic::Ordering::SeqCst);
                assert_eq!(router.owed_cleanups(), 1, "the purge is owed");
                let owed = journal(&temp);
                drop(router);
                let mut router = create_test_router_with_store(&temp, store.clone()).await;
                let put_req: CreateVolumeRequest = serde_json::from_str(r#"{"size_gb": 0.01, "generation": 1, "lease_revision": 1}"#).unwrap();
                let record = (intent == Intent::Attach).then(|| "vol1".to_string());
                let who = crate::head::Holder::new(1, 1, crate::head::HeadClass::Instance);
                let from = FromRef::parse(None).unwrap();
                let resp = create_or_attach_volume(&router, "vol1", &put_req, &from, None, intent, record, (intent == Intent::Attach).then_some(inc), who).await;
                let status = resp.status();
                let body = String::from_utf8(resp.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
                assert_eq!(status, StatusCode::CREATED, "{intent:?} lost_removal={lost_removal}: {body}");
                assert_eq!(request(&router, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);
                if lost_removal {
                    for (path, bytes) in &owed {
                        std::fs::write(path, bytes).unwrap();
                    }
                    drop(router);
                    router = create_test_router_with_store(&temp, store.clone()).await;
                    assert_eq!(router.owed_cleanups(), 1, "the entry survived");
                }
                router.settle_owed().await;
                assert!(head_exists(&store).await, "{intent:?} lost_removal={lost_removal}: the replay deleted the attached volume");
                assert_eq!(router.owed_cleanups(), 0, "and the entry is over");
            }
        }
    }

    /// The store takes no write while a create adopts a head whose unwind is owed: it is not answered success, and the unwind stays owed.
    #[tokio::test]
    async fn an_adoption_that_cannot_write_the_head_is_not_answered() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        a_create_whose_unwind_is_owed(&router, &store).await;
        store.set_fail(true);
        let answered = put_vol1(Arc::clone(&router), 1, 1).await;
        store.set_fail(false);
        assert!(!answered.0.is_success(), "answered with the head still the failed create's: {answered:?}");
        assert!(!router.is_attached("vol1"));
        assert_eq!(router.owed_cleanups(), 1, "nobody has the volume: the unwind is still owed");
    }

    /// A dropped attach that has not taken an owed head over is never kept.
    #[tokio::test]
    async fn an_attach_dropped_before_it_took_an_owed_head_over_is_unwound() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        a_create_whose_unwind_is_owed(&router, &store).await;
        let hold = router.hold_attach("vol1").unwrap();
        router.create_export(blank_config(), false, None, None).await.unwrap();
        let mut guard = AttachGuard::new(&router, hold, "nbd", false, None, None);
        guard.saved = true;
        drop(guard);
        for _ in 0..500 {
            if router.hold_attach("vol1").is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(!router.is_attached("vol1"), "kept, with the head still the failed create's");
        assert_eq!(router.owed_cleanups(), 1);
    }

    /// A DELETE that arrives while an attach of the name is in flight removes nothing and says so: 503 `retry_later`. Answered Ok, the attach
    /// would go on to install and serve the export. Repeated after the attach ended, it removes it.
    #[tokio::test]
    async fn a_delete_during_an_attach_is_told_to_retry() {
        for purge in ["?purge=true&generation=1&lease_revision=1", ""] {
            let temp = TempDir::new().unwrap();
            let router = create_test_router_with_store(&temp, Arc::new(PutFailingStore::new())).await;
            let (mut first, gate) = first_attach_held_at_the_lookup(&router, 1).await;
            let uri = format!("/api/exports/vol1{purge}");
            let early = request(&router, Method::DELETE, &uri, None).await;
            assert_eq!(early.status(), StatusCode::SERVICE_UNAVAILABLE, "{purge:?}");
            gate.release.notify_one();
            assert_eq!(first.as_mut().await.0, StatusCode::CREATED);
            let after = request(&router, Method::DELETE, &uri, None).await;
            assert_eq!(after.status(), StatusCode::OK, "{purge:?}");
            assert!(!router.is_attached("vol1"));
        }
    }

    /// An attach whose client went away holds the name until its unwind ran: a DELETE meanwhile is told to retry, and is answered after it.
    #[tokio::test]
    async fn a_delete_after_a_dropped_attach_is_admitted_once_it_is_unwound() {
        let temp = TempDir::new().unwrap();
        let router = create_test_router_with_store(&temp, Arc::new(PutFailingStore::new())).await;
        let hold = router.hold_attach("vol1").unwrap();
        router.create_export(blank_config(), false, None, None).await.unwrap();
        drop(AttachGuard::new(&router, hold, "nbd", false, None, None)); // unsaved: the unwind is spawned and has not run
        let early = request(&router, Method::DELETE, "/api/exports/vol1", None).await;
        assert_eq!(early.status(), StatusCode::SERVICE_UNAVAILABLE);
        for _ in 0..500 {
            if router.hold_attach("vol1").is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(request(&router, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);
    }

    /// The pass that replays an owed purge waits for an attach of the name that is in flight, as the DELETE route does; it never waits for itself.
    #[tokio::test]
    async fn an_owed_purge_waits_for_an_attach_in_flight() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        assert_eq!(put_vol1(Arc::clone(&router), 1, 1).await.0, StatusCode::CREATED);
        // Detached first: a purge of a served export that the head does not answer changes nothing and owes nothing.
        assert_eq!(request(&router, Method::DELETE, "/api/exports/vol1", None).await.status(), StatusCode::OK);
        store.fail_manifest_deletes.store(100, std::sync::atomic::Ordering::SeqCst);
        let resp = request(&router, Method::DELETE, "/api/exports/vol1?purge=true&generation=1&lease_revision=1", None).await;
        assert!(!resp.status().is_success());
        assert_eq!(router.owed_cleanups(), 1);

        let (mut first, gate) = first_attach_held_at_the_lookup(&router, 1).await;
        router.settle_owed().await;
        assert_eq!(router.owed_attempts_total(), 0, "the owed purge ran under an attach in flight");
        store.fail_manifest_deletes.store(0, std::sync::atomic::Ordering::SeqCst);
        gate.release.notify_one();
        let answered = first.as_mut().await;
        router.settle_owed().await;
        assert_eq!(router.owed_cleanups(), 0, "{answered:?}");
    }

    /// A second create of a new volume cannot delete the head the first made. Without the hold: the second finds the first's export, stamps its own
    /// attempt's nonce on the shared manifest, a publish carries it to the head, and the unwind of its own failure purges the volume as its own.
    #[tokio::test]
    async fn a_second_create_never_purges_the_head_the_first_made() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PutFailingStore::new());
        let router = create_test_router_with_store(&temp, store.clone()).await;
        let (mut late, gate) = first_attach_held_at_the_lookup(&router, 3).await;
        let answered = put_vol1(Arc::clone(&router), 3, 2).await;
        if answered.0.is_success() {
            write_block(&router, 0, 0x11).await;
            let (cache, cs, vm) = {
                let e = router.exports_map().get("vol1").expect("attached");
                (Arc::clone(&e.cache), Arc::clone(&e.content_store), Arc::clone(&e.volume_manifest))
            };
            let before = vm.read().writer;
            let flushing = cache.flush_lock().lock().await;
            gate.release.notify_one();
            // The late one stamps its nonce and stops at the flush lock.
            tokio::select! {
                r = &mut late => panic!("answered while the flush lock is held: {r:?}"),
                _ = async { while vm.read().writer == before { tokio::task::yield_now().await; } } => {}
            }
            cache.sync_manifest_locked(&cs, &vm).await.unwrap();
            // Its fence's head write never answers and its client goes: the unwind is spawned with the late one's attempt.
            store.stall_puts.store(true, std::sync::atomic::Ordering::SeqCst);
            drop(flushing);
            tokio::select! {
                r = &mut late => panic!("answered with its head write stalled: {r:?}"),
                _ = store.put_stalled.notified() => {}
            }
            drop(late);
            drop((cache, cs, vm)); // the teardown waits for the export's last holder
            store.stall_puts.store(false, std::sync::atomic::Ordering::SeqCst);
            for _ in 0..100 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        } else {
            gate.release.notify_one();
            assert_eq!(late.await.0, StatusCode::CREATED);
        }
        assert!(router.head_incarnation("vol1", "vol1").await.unwrap().is_some(), "the head of a volume answered 201 was purged");
        assert!(router.is_attached("vol1"));
    }
}
