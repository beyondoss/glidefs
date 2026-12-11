//! The metadata store: a per-key linearizable register and a complete listing, the one interface GlideFS's metadata layouts (v1 or v2)
//! are written against. Nothing in the data path calls it yet; see `ARCHITECTURE.md` (section "Metadata store") for the contract table.
//!
//! The trait is the object-store contract (`tests/store_contract/spec.rs`) in production terms, and nothing more:
//!
//! | call | contract clause |
//! |---|---|
//! | [`MetaStore::create`] | C1 create-only |
//! | [`MetaStore::put_if`] | C2 if-match, C3 atomic |
//! | [`MetaStore::delete_if`] | C7 delete-if-match |
//! | [`MetaStore::get`] | C4 current reads, C5 etag names content |
//! | [`MetaStore::list`] | C8 complete list (order NOT assumed) |
//!
//! Every call answers with its reply or with [`Failure::Ambiguous`] (C10: the call may or may not have applied, at any time after it
//! returned). A caller that gets `Ambiguous` reads the key back before it acts again; it never assumes either outcome. Only a failure that
//! says the call did NOT apply (an oversized value, a key no backend can hold) is [`Failure::Refused`].
//!
//! Three backends, one config enum ([`MetaStoreConfig`], S3 Standard by default): [`objects::ObjectMetaStore`] on S3 Standard and on an S3
//! Express directory bucket (the same code, a different endpoint and session), and [`dynamo::DynamoMetaStore`]. `tests/store_contract`
//! runs the conformance suite on the production types; [`probe`] runs the clauses against the configured backend at startup.
pub mod dynamo;
pub mod objects;
pub mod probe;

pub use objects::CondDelete;

use async_trait::async_trait;
use bytes::Bytes;
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// A version of a key. Opaque: only [`MetaStore::put_if`] and [`MetaStore::delete_if`] compare it, and only for equality (C5: one etag
/// names one version, one version has one etag).
pub type Etag = String;

/// The largest value any backend takes. DynamoDB's item limit is 400 KB; every backend enforces the same bound, so a layout never depends on
/// which store it runs on.
pub const MAX_VALUE_BYTES: usize = 256 * 1024;

/// A key's current value and the version that names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versioned {
    pub value: Bytes,
    pub etag: Etag,
}

/// What [`MetaStore::create`] answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Created {
    /// The key was absent and now holds the value, at this version.
    Created(Etag),
    /// The key was present: nothing changed. (A retrying client may see its own landed create answered this way, C10.)
    AlreadyExists,
}

/// What [`MetaStore::put_if`] answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cas {
    /// The key held the version named: it now holds the value, at this version.
    Put(Etag),
    /// The key holds another version, or none (a 404 is folded in): nothing changed.
    Precondition,
}

/// Why a call has no reply.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    /// A transport error, a timeout, a 5xx or a throttle (C10, C12): the call may or may not have applied. Counted in
    /// `glidefs_metastore_ambiguous_total`.
    #[error("ambiguous: {0}")]
    Ambiguous(String),
    /// The call did not apply and cannot: an oversized value or an invalid key.
    #[error("refused: {0}")]
    Refused(String),
}

pub type Result<T> = std::result::Result<T, Failure>;

#[async_trait]
pub trait MetaStore: Send + Sync {
    /// C1: write `value` at `key` iff the key is absent.
    async fn create(&self, key: &str, value: Bytes) -> Result<Created>;
    /// C2, C3: write `value` at `key` iff it holds the version `etag` names.
    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas>;
    /// C7: remove `key` iff it holds the version `etag` names. `true`: removed, or already absent. `false`: another version stands, left.
    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool>;
    /// C4, C5: the key's value and version as of the call (read your writes, monotonic reads), or `None` if it is absent.
    async fn get(&self, key: &str) -> Result<Option<Versioned>>;
    /// C8: every key under `prefix` (a whole-segment prefix: `a/b` matches `a/b/c`, not `a/bc`; `""` matches every key), in no order. A key
    /// present throughout the call is in the answer; a key written or removed during it may or may not be.
    async fn list(&self, prefix: &str) -> Result<Vec<String>>;
    /// The backend's name, for logs and metrics.
    fn backend(&self) -> &'static str;
}

/// A key is a non-empty `/`-separated path of non-empty segments, none `.` or `..`, with the characters an object key may carry.
fn parse_key(key: &str) -> Result<Path> {
    if key.is_empty() {
        return Err(Failure::Refused("empty key".into()));
    }
    if key.starts_with('/') || key.ends_with('/') {
        return Err(Failure::Refused(format!("key {key:?} starts or ends with '/'")));
    }
    Path::parse(key).map_err(|e| Failure::Refused(format!("key {key:?}: {e}")))
}

/// A listing prefix: [`parse_key`], or empty (every key).
fn parse_prefix(prefix: &str) -> Result<Path> {
    if prefix.is_empty() { Ok(Path::default()) } else { parse_key(prefix) }
}

fn check_value(value: &Bytes) -> Result<()> {
    if value.len() > MAX_VALUE_BYTES {
        return Err(Failure::Refused(format!("value of {} bytes exceeds {MAX_VALUE_BYTES}", value.len())));
    }
    Ok(())
}

static AMBIGUOUS: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];
const BACKENDS: [&str; 2] = ["object", "dynamo"];

/// An ambiguous call: counted and returned, never retried here (a retry that lands twice is the caller's to reason about).
fn ambiguous(backend: &'static str, op: &str, why: impl std::fmt::Display) -> Failure {
    AMBIGUOUS[BACKENDS.iter().position(|b| *b == backend).unwrap_or(0)].fetch_add(1, Relaxed);
    Failure::Ambiguous(format!("{backend} {op}: {why}"))
}

/// The Prometheus text for the metastore counters.
pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write;
    let _ = writeln!(out, "# HELP glidefs_metastore_ambiguous_total Metadata store calls that ended without saying whether they applied, by backend");
    let _ = writeln!(out, "# TYPE glidefs_metastore_ambiguous_total counter");
    for (i, b) in BACKENDS.iter().enumerate() {
        let _ = writeln!(out, "glidefs_metastore_ambiguous_total{{backend=\"{b}\"}} {}", AMBIGUOUS[i].load(Relaxed));
    }
    probe::write_prometheus(out);
}

/// Which backend holds the metadata. S3 Standard is the default and the only required store.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
pub enum MetaStoreConfig {
    /// S3 Standard: the `metastore/` prefix of the storage URL.
    #[default]
    S3,
    /// An S3 Express One Zone directory bucket (`s3://name--usw2-az1--x-s3/prefix`): the same code as S3 Standard, with the express endpoint
    /// and session.
    S3Express { url: String },
    /// DynamoDB: one table (hash key `pk` S, range key `sk` S), one partition key per namespace. `endpoint` overrides the regional one.
    Dynamo { table: String, region: String, #[serde(default)] namespace: Option<String>, #[serde(default)] endpoint: Option<String> },
}

/// Build the configured backend. `storage_url` and `options` are the storage section's (credentials, region, endpoint); S3 Standard lives
/// under the storage URL, the others name their own place.
pub fn open(
    cfg: &MetaStoreConfig,
    storage_url: &url::Url,
    options: Vec<(String, String)>,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
) -> anyhow::Result<Arc<dyn MetaStore>> {
    match cfg {
        MetaStoreConfig::S3 => {
            let mut url = storage_url.clone();
            let path = format!("{}/metastore", url.path().trim_end_matches('/'));
            url.set_path(&path);
            Ok(Arc::new(objects::ObjectMetaStore::s3(&url, options, connect_timeout, request_timeout)?))
        }
        MetaStoreConfig::S3Express { url } => {
            let url: url::Url = url.parse()?;
            let mut options = options;
            options.push(("aws_s3_express".into(), "true".into()));
            Ok(Arc::new(objects::ObjectMetaStore::s3(&url, options, connect_timeout, request_timeout)?))
        }
        MetaStoreConfig::Dynamo { table, region, namespace, endpoint } => {
            let ns = namespace.clone().unwrap_or_else(|| format!("glidefs{}", storage_url.path().trim_end_matches('/')));
            Ok(Arc::new(dynamo::DynamoMetaStore::new(table, region, &ns, endpoint.as_deref(), options, request_timeout)?))
        }
    }
}
