//! The metadata store: a per-key linearizable register and a complete listing, the one interface GlideFS's metadata layouts (v1 or v2)
//! are written against. The volume head register is its data-path caller (`ContentStore::heads`); see `ARCHITECTURE.md` (section "Metadata store") for the contract table.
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
//! Three backends, behind a config enum ([`MetaStoreConfig`]): the bucket itself ([`objects::ObjectMetaStore`], the default), DynamoDB ([`dynamo`])
//! and Google Firestore ([`firestore`]), the last two paired with the bucket ([`paired`]). S3 Express is dropped (D17). `tests/store_contract` runs the conformance suite on the production types; [`probe`] runs the clauses against the configured backend at startup.
pub mod dynamo;
pub mod firestore;
pub mod objects;
pub mod paired;
pub mod probe;
#[cfg(test)]
mod s3_stub_tests;
#[cfg(test)]
pub(crate) mod dynamo_tests;
#[cfg(test)]
mod firestore_tests;

pub use objects::{CondDelete, CreateOnlyMultipart};
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
#[cfg(any(test, feature = "test-utils"))]
pub use test_utils::{MemMetaStore, StoreCondDelete};

use async_trait::async_trait;
use bytes::Bytes;
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// A version of a key. Opaque: only [`MetaStore::put_if`] and [`MetaStore::delete_if`] compare it, and only for equality.
///
/// On the object backend an ETag names CONTENT (S3: the MD5 of a single-part PUT, E-s3-etag-content): a purge and re-create, or an
/// A -> B -> A rewrite, with identical bytes yields the same ETag, and a stale `put_if` or `delete_if` then lands (ABA). One etag names one
/// version only when its bytes are unique: every value a layout writes carries an incarnation or a generation that makes it so.
pub type Etag = String;

/// The largest value the object backend takes: a head with its manifest inline is one S3 object, about 1.1 MB for the volumes the layout is
/// sized for (DESIGN-v5.1 s2: "S3: always Inline"). The bound is each backend's own ([`MetaStore::max_value_bytes`]): DynamoDB's item limit is
/// 400 KB, and a head larger than it spills its manifest to an `m/` object, so a layout asks the store, never a constant.
pub const OBJECT_MAX_VALUE_BYTES: usize = 11 * 1024 * 1024 / 10;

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
    /// The key was present (read back after the refusal): nothing changed.
    AlreadyExists,
    /// The create did not apply: the key was removed while it was in flight (S3: a create-only 409, or a refusal followed by an absent
    /// read), and it is absent now. A fact, not an instruction: the caller's kernel decides whether to re-create (an inc tomb is
    /// re-created; a snapshot must not be, D26 DIS-1).
    DeletedConcurrently,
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
    /// Whether ANY volume head exists in this store (`h/{4 hex}/{vol}` at the root or under `exports/{pool}/`): the CE-I question a DynamoDB process
    /// asks of the S3 metastore. The default lists everything; the object store asks one LIST page per head prefix, not a scan.
    async fn any_head(&self) -> Result<bool> {
        Ok(self.list("").await?.iter().any(|k| is_head_key(k)))
    }
    /// The backend's name, for logs and metrics.
    fn backend(&self) -> &'static str;
    /// The largest value this backend takes (a larger one is [`Failure::Refused`], never truncated). A head whose body is larger than it must
    /// spill its manifest, or its commit fails visibly.
    fn max_value_bytes(&self) -> usize;
    /// Called before every GRANT: `HeadRegister::create`, `attach`/`attach_on` (each loop try) and `HeadHandle::resolve` (the wake resolve). A commit
    /// by a writer that already holds a head through one of those is NOT gated: its CAS names the exact version and incarnation it holds, so it
    /// either fails or matches that state. A backend whose table identity can change under a running
    /// process (DynamoDB: a same-name restore, CE-D1) validates it here and refuses the grant (before any write) when it is not the paired one. S3: nothing.
    async fn before_grant(&self) -> Result<()> {
        Ok(())
    }
    /// The backend's pairing check as a collector's pass asks it (DESIGN-v5.1 s10: "at the start of every GC pass"): `Some(verdict)` of
    /// `ddb_meta::pair_verdict` over a fresh DescribeTable and both sentinel copies; `None` for a backend with no table to pair (S3 Standard: the
    /// pass checks that `P/store.pair` is absent).
    async fn pairing(&self) -> Option<glidefs_kernels::ddb_meta::PairVerdict> {
        None
    }
}

/// One pool's view of the daemon's metadata store: every key lives under `scope/`, so pools that share one store (one DynamoDB table, one
/// `metastore/` prefix) never share a key. A listing answers keys relative to the scope.
pub struct Scoped {
    store: Arc<dyn MetaStore>,
    scope: String,
}

impl Scoped {
    pub fn new(store: Arc<dyn MetaStore>, scope: &str) -> Self {
        Self { store, scope: scope.trim_matches('/').to_string() }
    }

    fn key(&self, key: &str) -> String {
        if self.scope.is_empty() { key.to_string() } else { format!("{}/{key}", self.scope) }
    }
}

#[async_trait]
impl MetaStore for Scoped {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        self.store.create(&self.key(key), value).await
    }
    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        self.store.put_if(&self.key(key), etag, value).await
    }
    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        self.store.delete_if(&self.key(key), etag).await
    }
    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        self.store.get(&self.key(key)).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let under = if prefix.is_empty() { self.scope.clone() } else { self.key(prefix) };
        let keys = self.store.list(&under).await?;
        if self.scope.is_empty() {
            return Ok(keys);
        }
        keys.into_iter()
            .map(|k| k.strip_prefix(&format!("{}/", self.scope)).map(str::to_string).ok_or_else(|| Failure::Ambiguous(format!("{k} is not under {}", self.scope))))
            .collect()
    }
    fn backend(&self) -> &'static str {
        self.store.backend()
    }
    fn max_value_bytes(&self) -> usize {
        self.store.max_value_bytes()
    }
    async fn before_grant(&self) -> Result<()> {
        self.store.before_grant().await
    }
    async fn pairing(&self) -> Option<glidefs_kernels::ddb_meta::PairVerdict> {
        self.store.pairing().await
    }
}

/// A key is a non-empty `/`-separated path of non-empty segments, none `.` or `..`, with the characters an object key may carry.
/// The request bound of a head write (create, put-if, delete-if) on every backend, and of every DynamoDB request. A head is one small object:
/// past this the call is ambiguous (the caller re-reads). S3 head READS keep the configured bound: their client retries them.
pub const HEAD_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// The request bound a head write runs under, whatever the configured bound is.
pub fn head_write_timeout(configured: Option<Duration>) -> Option<Duration> {
    if cfg!(feature = "mut_head_write_unbounded") { configured } else { Some(HEAD_WRITE_TIMEOUT) }
}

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

/// The bound check every backend runs before a write. Mutation `mut_metastore_cap_ignored`: no bound, so an oversized value reaches the store.
fn check_value(max: usize, value: &Bytes) -> Result<()> {
    if value.len() > max && !cfg!(feature = "mut_metastore_cap_ignored") {
        return Err(Failure::Refused(format!("value of {} bytes exceeds {max}", value.len())));
    }
    Ok(())
}

static AMBIGUOUS: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];
const BACKENDS: [&str; 3] = ["object", dynamo::BACKEND, firestore::BACKEND];

/// Whether a backend is a table beside the bucket (paired with it, small values): its heads spill a large manifest to an `m/` object and its
/// collector starts a pass with the pairing check. What the kernels call `ddb`.
pub fn is_table(backend: &str) -> bool {
    backend == dynamo::BACKEND || backend == firestore::BACKEND
}

/// An ambiguous call: counted and returned, never retried here (a retry that lands twice is the caller's to reason about).
fn ambiguous(backend: &'static str, op: &str, why: impl std::fmt::Display) -> Failure {
    AMBIGUOUS[BACKENDS.iter().position(|b| *b == backend).unwrap_or(0)].fetch_add(1, Relaxed);
    Failure::Ambiguous(format!("{backend} {op}: {why}"))
}

/// `h/{4 hex}/{vol}` at the root of the metastore or under `exports/{pool}/`: a volume's head (`head.rs`).
pub fn is_head_key(k: &str) -> bool {
    let seg: Vec<&str> = k.split('/').collect();
    let at = |i: usize| seg.len() > i + 2 && seg[i] == "h" && seg[i + 1].len() == 4 && seg[i + 1].bytes().all(|b| b.is_ascii_hexdigit());
    at(0) || (seg.len() > 2 && seg[0] == "exports" && (1..seg.len()).any(|i| at(i)))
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
    paired::write_prometheus(out);
}

/// Which backend holds the metadata. S3 Standard is the default and the only required store.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
pub enum MetaStoreConfig {
    /// S3 Standard: the `metastore/` prefix of the storage URL.
    #[default]
    S3,
    /// DynamoDB (the durable fallback, DESIGN-v5.1 s10): one table made by `scripts/ddb-table/up.sh`, keys under `pool`. The S3 side of the pairing
    /// sentinel lives in the storage URL's metastore, as for S3 Standard.
    Dynamodb { table: String, pool: String, region: Option<String> },
    /// Google Firestore: a Native-mode database made by `scripts/firestore/up.sh`, keys in the collection `pool`, with the `[gcp]` credentials (or the
    /// machine's own identity). Paired with the storage URL's metastore as DynamoDB is.
    Firestore { project: String, database: String, pool: String },
}

/// Build the configured backend. `storage_url` and `options` are the storage section's (credentials, region, endpoint); S3 Standard lives
/// under the storage URL, the others name their own place.
pub async fn open(
    cfg: &MetaStoreConfig,
    storage_url: &url::Url,
    options: Vec<(String, String)>,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
) -> anyhow::Result<Arc<dyn MetaStore>> {
    match cfg {
        MetaStoreConfig::S3 => Ok(Arc::new(bucket(storage_url, options, connect_timeout, request_timeout)?)),
        MetaStoreConfig::Dynamodb { table, pool, region } => {
            let s3 = Arc::new(bucket(storage_url, options.clone(), connect_timeout, request_timeout)?);
            connected(dynamo::DdbMetaStore::open(table, pool, s3, options, region.clone(), connect_timeout, request_timeout)?).await
        }
        MetaStoreConfig::Firestore { project, database, pool } => {
            let s3 = Arc::new(bucket(storage_url, options.clone(), connect_timeout, request_timeout)?);
            connected(firestore::FsMetaStore::open(project, database, pool, s3, options, connect_timeout, request_timeout)?).await
        }
    }
}

/// The table's clauses and the pairing hold before anything is built on it: a restored or foreign table is refused here.
async fn connected<T: paired::Table + 'static>(store: paired::Paired<T>) -> anyhow::Result<Arc<dyn MetaStore>> {
    store.connect(Duration::from_secs(1), Duration::from_secs(30)).await?;
    Ok(Arc::new(store))
}

/// The `metastore/` prefix of the storage URL.
fn bucket(storage_url: &url::Url, options: Vec<(String, String)>, connect_timeout: Option<Duration>, request_timeout: Option<Duration>) -> anyhow::Result<objects::ObjectMetaStore> {
    let mut url = storage_url.clone();
    let path = format!("{}/metastore", url.path().trim_end_matches('/'));
    url.set_path(&path);
    objects::ObjectMetaStore::open(&url, options, connect_timeout, request_timeout)
}

/// `glidefs metastore pair`: the explicit, idempotent first pairing of the configured table (DynamoDB, Firestore) with the storage URL's metastore
/// (DESIGN-v5.1 s10). Refuses a table already paired to another store, a non-empty head store (either side) and a config with no table.
/// `repair`: the FA-operator re-pair instead ("restored, I accept the loss"; the way out of an item with no S3 copy).
pub async fn pair(
    cfg: &MetaStoreConfig,
    storage_url: &url::Url,
    options: Vec<(String, String)>,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
    repair: bool,
) -> anyhow::Result<()> {
    async fn act<T: paired::Table>(store: paired::Paired<T>, repair: bool) -> anyhow::Result<()> {
        Ok(if repair { store.repair().await? } else { store.pair().await? })
    }
    let s3 = Arc::new(bucket(storage_url, options.clone(), connect_timeout, request_timeout)?);
    match cfg {
        MetaStoreConfig::S3 => anyhow::bail!("pairing is for `[metastore] backend = \"dynamodb\"` or `\"firestore\"`; this config keeps its heads in the bucket, which has no pairing"),
        MetaStoreConfig::Dynamodb { table, pool, region } => act(dynamo::DdbMetaStore::open(table, pool, s3, options, region.clone(), connect_timeout, request_timeout)?, repair).await,
        MetaStoreConfig::Firestore { project, database, pool } => act(firestore::FsMetaStore::open(project, database, pool, s3, options, connect_timeout, request_timeout)?, repair).await,
    }
}
